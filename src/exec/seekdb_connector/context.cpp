/*
 * Copyright (c) 2026 OceanBase.
 * Portions Copyright 2026, Sirius Contributors.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include "context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/query_result.hpp"
#include "exec/context_access.hpp"
#include "helper/type_conversions.hpp"
#include "log/logging.hpp"
#include "memory/sirius_memory_reservation_manager.hpp"
#include "op/scan/arrow/arrow_import_ingestible.hpp"
#include "pin_table.hpp"
#include "scan_manager/sirius_scan_manager.hpp"
#include "sirius_context.hpp"
#include "source_factory.hpp"
#include <api/simpatico_codegen.hpp>
#include <filesystem>
#include <fstream>
#include <map>
#include <numeric>
#include <optional>
#include <regex>
#include <set>
#include <string_view>

namespace sirius::exec::seekdb_connector {
namespace {
std::string stream_view(uint64_t id) {
  return "main.sirius_stream_" + std::to_string(id);
}

void query(duckdb::Connection &connection, const std::string &sql) {
  auto response = connection.Query(sql);
  if (response->HasError()) response->ThrowError();
}

void validate_arrow_input(const ArrowInput &input) {
  if (input.id > INT64_MAX || input.names.empty() || input.names.size() != input.types.size() ||
      input.snapshot_identity.empty() || !input.next || input.max_batch_rows <= 0 ||
      input.max_batch_rows > INT32_MAX || !input.max_batch_bytes ||
      input.max_batch_bytes > (1ULL << 30)) {
    throw std::invalid_argument("invalid bounded Arrow input declaration");
  }
  std::set<std::string> names;
  for (const auto &name : input.names) {
    if (name.empty() || !names.insert(name).second)
      throw std::invalid_argument("Arrow input column names must be nonempty and unique");
  }
}

arrow_scan_input arrow_binding(duckdb::ClientContext &client, ArrowInput &input) {
  using namespace op::scan;
  arrow_scan_input binding;
  binding.names = input.names;
  auto &source = binding.source;
  source = std::make_shared<external_arrow_binding>();
  source->snapshot = std::make_shared<std::string const>(input.snapshot_identity);
  source->checkpoint_identity = input.checkpoint_identity;
  source->checkpoint_column_ids = input.checkpoint_column_ids;
  auto &program = source->program;
  // The scan factory replaces these local IDs with its bound scan contract.
  program.contract = input.id + 1;
  program.generation = 1;
  for (const auto &name : input.types) {
    auto type = duckdb::TransformStringToLogicalType(name, client);
    auto physical = sirius::get_cudf_type(type);
    if (!physical || cudf::is_nested(*physical))
      throw std::invalid_argument("unsupported external Arrow type: " + name);
    int precision = 0;
    if (type.id() == duckdb::LogicalTypeId::DECIMAL) {
      precision = duckdb::DecimalType::GetWidth(type);
      physical = cudf::data_type{cudf::type_id::DECIMAL128, -duckdb::DecimalType::GetScale(type)};
    }
    program.output_types.push_back(*physical);
    program.decimal_precisions.push_back(precision);
    binding.types.push_back(sirius::from_duckdb(type));
  }
  program.input_types = program.output_types;
  source->producer = make_query_owner_arrow_producer(
      program, arrow_push_limits{input.max_batch_rows, input.max_batch_bytes,
                                 input.max_batch_bytes, input.max_batch_bytes},
      [next = std::move(input.next), max_batch_bytes = input.max_batch_bytes]()
          -> std::optional<offered_arrow_input> {
        auto batch = next();
        if (!batch.owner) return std::nullopt;
        return offered_arrow_input{
            batch.schema, batch.array, std::move(batch.owner), max_batch_bytes, {}};
      });
  return binding;
}

std::string pin_compression_plan(const std::string &directory, const ArrowInput &input) {
  if (directory.empty()) return {};
  const auto path = std::filesystem::path(directory) / (input.pin_name + ".txt");
  if (!std::filesystem::exists(path)) return {};
  std::ifstream file(path);
  if (!file) throw std::runtime_error("Cannot open SeekDB pin compression plan: " + path.string());
  std::string text;
  for (std::string line; std::getline(file, line);) text += line + '\n';
  if (file.bad() || !file.eof())
    throw std::runtime_error("Cannot read SeekDB pin compression plan: " + path.string());

  // Legacy table plans identify blocks with '# column: name' comments.
  static const std::regex separator{R"(^ *--- *\r?$)", std::regex::multiline};
  static const std::regex label{R"(^[ \t]*#[ \t]*column:[ \t]*(\w+)\b)", std::regex::multiline};
  std::map<std::string, std::string> named;
  std::size_t unnamed = 0;
  for (std::sregex_token_iterator it(text.begin(), text.end(), separator, -1), end; it != end; ++it) {
    const auto block = it->str();
    auto plans = simpatico::split_plan_dsl(block);
    if (plans.empty()) continue;
    std::smatch match;
    if (!std::regex_search(block, match, label)) {
      ++unnamed;
    } else if (!named.emplace(match[1].str(), std::move(plans.front())).second) {
      throw std::invalid_argument("Duplicate column in SeekDB pin compression plan: " + path.string());
    }
  }
  if (named.empty() && unnamed == input.names.size()) return text;
  if (named.empty() || unnamed != 0) {
    throw std::invalid_argument("Invalid column layout in SeekDB pin compression plan: " + path.string());
  }

  std::string plan;
  for (const auto &name : input.names) {
    if (!plan.empty()) plan += "\n---\n";
    const auto it = named.find(name);
    plan += it == named.end() ? "input -> identity" : it->second;
  }
  return plan;
}

void pin_checkpoint(duckdb::ClientContext &client, const ArrowInput &input,
                    const arrow_scan_input &bound) {
  using namespace op::scan;
  using namespace scan_manager;
  using cucascade::memory::Tier;
  const auto &source = *bound.source;

  auto engine = client.registered_state->Get<duckdb::SiriusContext>("sirius_state");
  auto &manager = engine->get_scan_manager();
  bool loaded = false;
  duckdb::vector<duckdb::ColumnIndex> requested;
  for (auto id : input.checkpoint_column_ids) requested.emplace_back(id);
  manager.visit_pinned_entries([&](std::string_view key, const pinned_entry &entry) {
    if (key != input.pin_name) return true;
    loaded = entry.cache_info.checkpoint_arrow_identity == input.checkpoint_identity &&
             !entry.cache_info.column_projection_for(requested).empty();
    return false;
  });
  if (loaded) return;

  duckdb::SiriusContext::StandaloneQueryScope window(
      *engine, client, "pin_seekdb_checkpoint", query_admission::access::maintenance);
  auto &memory = engine->get_memory_manager();
  const auto host = memory.get_memory_spaces_for_tier(Tier::HOST);
  const auto device = memory.get_memory_spaces_for_tier(Tier::GPU);
  if (host.empty() || device.empty()) throw std::runtime_error("Arrow pin needs Host and GPU memory");
  auto *host_space = const_cast<cucascade::memory::memory_space *>(host.front());

  host_reservation_provider reservations(memory);
  auto ledger = std::make_unique<preparation_ledger>(reservations);
  const auto envelope = arrow_preparation_envelope(*source.producer);
  const auto decision = ledger->admit(
      {&envelope, 1}, memory_space_id{Tier::HOST, host_space->get_device_id()});
  auto admission = std::make_shared<preparation_admission>(std::move(ledger), decision);

  arrow_import_binding binding;
  binding.program = source.program;
  binding.profiles = std::make_shared<physical_profile_table>();
  binding.read_identity = source.snapshot;
  binding.display_name = input.pin_name;
  binding.checkpoint_identity = input.checkpoint_identity;
  binding.checkpoint_column_ids = input.checkpoint_column_ids;
  binding.column_names = input.names;
  binding.output_columns.resize(input.names.size());
  std::iota(binding.output_columns.begin(), binding.output_columns.end(), 0);
  binding.admission = admission;
  arrow_import_ingestible reader(std::move(binding), source.producer);
  reader.attach_preparation_ledger(admission->consume());

  std::vector<cucascade::memory::memory_space *> gpu_spaces;
  std::unordered_map<int, cucascade::memory::memory_space *> host_spaces;
  for (auto *space : device) {
    gpu_spaces.push_back(const_cast<cucascade::memory::memory_space *>(space));
    host_spaces.emplace(space->get_device_id(), host_space);
  }
  const auto &settings = duckdb::session_compression_config(client);
  compression_pin_config compression;
  compression.enabled = settings.enable_pin_table_compression;
  compression.min_batch_size_bytes = settings.min_batch_size_bytes;
  compression.max_compressed_fraction = settings.max_compressed_fraction;
  compression.column_names = input.names;
  if (compression.enabled) {
    compression.plan_dsl = pin_compression_plan(settings.input_plan_dir, input);
  }

  auto column_types = to_duckdb_vec(bound.types);
  auto const chunk_target_bytes = duckdb::session_operator_params(client).scan_task_batch_size;
  auto result = materialize_pin_to_host(
      reader, gpu_spaces, host_spaces, manager.get_host_pin_placement(),
      *manager.io_ctx(), column_types, compression, {}, chunk_target_bytes);
  reader.finish_preparation();
  const auto stored_bytes = std::accumulate(result.chunks.begin(), result.chunks.end(), std::size_t{0},
      [](std::size_t total, const auto &chunk) { return total + chunk->get_size_in_bytes(); });
  manager.insert_pinned_entry_host(input.pin_name,
      cache_entry_info::from(reader.table_info()), std::move(result.chunks), *host_space,
      std::move(column_types), std::move(result.chunk_stats), std::move(result.column_storage));
  window.finish();
  SIRIUS_LOG_INFO("Pinned SeekDB checkpoint Arrow input '{}' ({} chunks, {} bytes, target {} bytes, explicit compression plan: {})",
                  input.checkpoint_identity, result.base_row_count_per_chunk.size(), stored_bytes,
                  chunk_target_bytes, !compression.plan_dsl.empty());
}

} // namespace

Context::Context(const std::string &config_path)
    : engine_(sirius::ffi::make_context_from_config(config_path)) {
  sirius::exec::context_access::run(*engine_, [&](duckdb::Connection &connection, const auto &) {
    register_arrow_scan(*connection.context->db);
    // SeekDB rounds decimal division to the declared scale. DuckDB's decimal
    // division returns DOUBLE, so divide the scaled integers and restore the scale.
    for (const auto *sql : {
        R"SQL(CREATE MACRO sirius_decimal_quotient(n, d) AS (
          n // nullif(d, 0) + CASE
            WHEN (CASE WHEN n < 0 THEN 0 - (n % nullif(d, 0)) ELSE n % nullif(d, 0) END)
                 >= (CASE WHEN d < 0 THEN 0 - d ELSE d END) // 2
                  + (CASE WHEN d < 0 THEN 0 - d ELSE d END) % 2
            THEN CASE WHEN (n < 0) <> (d < 0) THEN -1 ELSE 1 END
            ELSE 0 END))SQL",
        R"SQL(CREATE MACRO sirius_decimal_divide(n, d, np, dp, nf, df, unit, target) AS (
          cast_to_type(sirius_decimal_quotient(CAST(n * np AS HUGEINT) * CAST(nf AS HUGEINT),
                                              CAST(d * dp AS HUGEINT) * CAST(df AS HUGEINT)), target) * unit))SQL"}) {
      auto result = connection.Query(sql);
      if (result->HasError()) result->ThrowError();
    }
  });
}
Context::~Context() = default;

void Context::pin_arrow_input(ArrowInput input) {
  validate_arrow_input(input);
  context_access::run(*engine_, [&](duckdb::Connection &connection, const auto &) {
    auto binding = arrow_binding(*connection.context, input);
    pin_checkpoint(*connection.context, input, binding);
  });
}

duckdb::unique_ptr<duckdb::QueryResult> Context::execute_substrait_arrow(
    const std::string &plan, std::vector<ArrowInput> inputs) {
  if (inputs.empty())
    throw std::invalid_argument("Arrow execution requires inputs");
  std::set<std::uint64_t> ids;
  for (const auto &input : inputs) {
    validate_arrow_input(input);
    if (!ids.insert(input.id).second || input.snapshot_identity != inputs.front().snapshot_identity)
      throw std::invalid_argument("inconsistent Arrow input identities");
  }
  duckdb::unique_ptr<duckdb::QueryResult> result;
  sirius::exec::context_access::run(*engine_, [&](duckdb::Connection &connection, const auto &lower) {
    duckdb::ClientContext &client = *connection.context;
    auto catalog = duckdb::make_shared_ptr<arrow_scan_catalog>();
    if (client.registered_state->Get<arrow_scan_catalog>(arrow_scan_catalog::key))
      throw std::logic_error("Arrow scan registry is already active");
    struct InputScope {
      duckdb::ClientContext &client;
      ~InputScope() { client.registered_state->Remove(arrow_scan_catalog::key); }
    } scope{client};
    client.registered_state->Insert(arrow_scan_catalog::key, catalog);
    std::vector<std::shared_ptr<external_arrow_binding>> bindings;
    for (auto &input : inputs) {
      auto binding = arrow_binding(client, input);
      bindings.push_back(binding.source);
      catalog->inputs.emplace(input.id, std::make_shared<const arrow_scan_input>(std::move(binding)));
    }
    for (const auto &input : inputs) {
      query(connection, "CREATE VIEW " + stream_view(input.id) +
                        " AS SELECT * FROM seekdb_scan(" + std::to_string(input.id) + ")");
    }
    fragment_spec spec;
    spec.plan_source = [&](duckdb::ClientContext &) { return lower(plan); };
    streaming_fragment fragment(client, std::move(spec));
    fragment.build();
    for (const auto &binding : bindings) {
      if (!binding->used)
        throw std::invalid_argument("plan does not read a declared Arrow input");
    }
    fragment.run();
    result = fragment.take_result();
    if (!result) throw std::runtime_error("Missing Sirius result");
    if (result->HasError()) result->ThrowError();
    for (const auto &input : inputs) query(connection, "DROP VIEW " + stream_view(input.id));
  });
  return result;
}

} // namespace sirius::exec::seekdb_connector
