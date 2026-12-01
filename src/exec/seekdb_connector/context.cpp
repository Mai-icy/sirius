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
#include "source_factory.hpp"
#include <optional>
#include <set>

namespace sirius::exec::seekdb_connector {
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

duckdb::unique_ptr<duckdb::QueryResult> Context::execute_substrait_arrow(
    const std::string &plan, std::vector<ArrowInput> inputs) {
  using namespace sirius::op::scan;
  if (inputs.empty())
    throw std::invalid_argument("Arrow execution requires inputs");
  std::set<std::uint64_t> ids;
  for (auto const &input : inputs) {
    if (input.id > INT64_MAX || !ids.insert(input.id).second ||
        input.names.empty() || input.names.size() != input.types.size() ||
        input.snapshot_identity.empty() ||
        input.snapshot_identity != inputs.front().snapshot_identity ||
        !input.next || input.max_batch_rows <= 0 ||
        input.max_batch_rows > INT32_MAX || !input.max_batch_bytes ||
        input.max_batch_bytes > (1ULL << 30)) {
      throw std::invalid_argument("invalid bounded Arrow input declaration");
    }
    std::set<std::string> names;
    for (auto const &name : input.names) {
      if (name.empty() || !names.insert(name).second)
        throw std::invalid_argument(
            "Arrow input column names must be nonempty and unique");
    }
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
      auto bound = std::make_shared<external_arrow_binding>();
      bound->snapshot =
          std::make_shared<std::string const>(input.snapshot_identity);
      auto &program = bound->program;
      // The producer validates schema only. The trusted scan factory replaces
      // these ingress-local ids with the actual query scan contract.
      program.contract = input.id + 1;
      program.generation = 1;
      arrow_scan_input binding;
      binding.names = input.names;
      for (auto const &name : input.types) {
        auto type = duckdb::TransformStringToLogicalType(name, client);
        auto physical = sirius::get_cudf_type(type);
        if (!physical || cudf::is_nested(*physical))
          throw std::invalid_argument("unsupported external Arrow type: " +
                                      name);
        int precision = 0;
        if (type.id() == duckdb::LogicalTypeId::DECIMAL) {
          precision = duckdb::DecimalType::GetWidth(type);
          physical = cudf::data_type{cudf::type_id::DECIMAL128,
                                     -duckdb::DecimalType::GetScale(type)};
        }
        program.output_types.push_back(*physical);
        program.decimal_precisions.push_back(precision);
        binding.types.push_back(sirius::from_duckdb(type));
      }
      program.input_types = program.output_types;
      // Independent limits cover the foreign backing, admitted copy and host
      // normalization. These are reserved together across every input source.
      bound->producer = make_query_owner_arrow_producer(
          program,
          arrow_push_limits{input.max_batch_rows, input.max_batch_bytes,
                            input.max_batch_bytes, input.max_batch_bytes},
          [next = std::move(input.next)]() -> std::optional<offered_arrow_input> {
            auto batch = next();
            if (!batch.owner) return std::nullopt;
            return offered_arrow_input{
                batch.schema, batch.array, std::move(batch.owner), batch.retained_bytes, {}};
          });
      binding.source = bound;
      catalog->inputs.emplace(input.id,
                              std::make_shared<const arrow_scan_input>(std::move(binding)));
      bindings.push_back(bound);
    }
    for (auto const &input : inputs) {
      auto sql = "CREATE OR REPLACE VIEW main.sirius_stream_" +
                 std::to_string(input.id) +
                 " AS SELECT * FROM seekdb_scan(" +
                 std::to_string(input.id) + ")";
      auto response = connection.Query(sql);
      if (response->HasError())
        response->ThrowError();
    }
    sirius::exec::fragment_spec spec;
    spec.plan_source = [&](duckdb::ClientContext &) {
      return lower(plan);
    };
    sirius::exec::streaming_fragment fragment(client, std::move(spec));
    fragment.build();
    for (auto const &binding : bindings) {
      if (!binding->used)
        throw std::invalid_argument(
            "plan does not read a declared Arrow input");
    }
    fragment.run();
    result = fragment.take_result();
    for (auto const &input : inputs) {
      auto response = connection.Query("DROP VIEW main.sirius_stream_" +
                                       std::to_string(input.id));
      if (response->HasError())
        response->ThrowError();
    }
  });
  if (!result) throw std::runtime_error("Missing Sirius result");
  if (result->HasError()) result->ThrowError();
  return result;
}

} // namespace sirius::exec::seekdb_connector
