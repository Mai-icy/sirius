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
#include "source_factory.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "expression/ast/cast.hpp"
#include "expression/ast/reference.hpp"
#include "helper/type_conversions.hpp"
#include "op/scan/arrow/arrow_import_ingestible.hpp"
#include "op/scan/dynamic_filter_merge.hpp"
#include "op/sirius_physical_table_scan.hpp"
#include "planner/sirius_plan_projection_utils.hpp"
#include "scan_manager/sirius_scan_manager.hpp"
#include "sirius_context.hpp"
#include "transparent/read_view_registry.hpp"

#include <numeric>
#include <optional>

namespace sirius::exec::seekdb_connector {
namespace {
namespace scans = sirius::op::scan;
namespace sm = sirius::scan_manager;
using table_scan = sirius::op::sirius_physical_table_scan;

struct arrow_scan_bind_data final : duckdb::FunctionData {
  arrow_scan_bind_data(std::uint64_t id,
                       std::shared_ptr<const arrow_scan_input> input)
      : id(id), input(std::move(input)) {}

  duckdb::unique_ptr<duckdb::FunctionData> Copy() const override {
    return duckdb::make_uniq<arrow_scan_bind_data>(id, input);
  }

  bool Equals(const duckdb::FunctionData &other) const override {
    auto const *bound = dynamic_cast<const arrow_scan_bind_data *>(&other);
    return bound && id == bound->id && input == bound->input;
  }

  std::uint64_t id;
  std::shared_ptr<const arrow_scan_input> input;
};

duckdb::unique_ptr<duckdb::FunctionData> bind_arrow_scan(
    duckdb::ClientContext &context, duckdb::TableFunctionBindInput &args,
    duckdb::vector<duckdb::LogicalType> &types,
    duckdb::vector<duckdb::Identifier> &names) {
  if (args.inputs.size() != 1 || args.inputs[0].IsNull())
    throw duckdb::InvalidInputException("seekdb_scan requires one input id");
  auto const id = args.inputs[0].GetValue<std::int64_t>();
  auto catalog = context.registered_state->Get<arrow_scan_catalog>(
      arrow_scan_catalog::key);
  if (!catalog || id < 0)
    throw duckdb::InvalidInputException("seekdb_scan requires a query-local input");
  auto found = catalog->inputs.find(static_cast<std::uint64_t>(id));
  if (found == catalog->inputs.end())
    throw duckdb::InvalidInputException("seekdb_scan input was not declared");

  auto const &schema = *found->second;
  types = sirius::to_duckdb_vec(schema.types);
  for (auto const &name : schema.names)
    names.emplace_back(name);
  return duckdb::make_uniq<arrow_scan_bind_data>(id, found->second);
}

void execute_arrow_on_cpu(duckdb::ClientContext &,
                          duckdb::TableFunctionInput &, duckdb::DataChunk &) {
  throw duckdb::InvalidInputException("seekdb_scan requires a Sirius GPU plan");
}

duckdb::unique_ptr<duckdb::NodeStatistics> arrow_scan_cardinality(
    duckdb::ClientContext &context, const duckdb::FunctionData *data) {
  const auto &identity = data->Cast<arrow_scan_bind_data>().input->source->checkpoint_identity;
  if (identity.empty()) return nullptr;
  auto engine = context.registered_state->Get<duckdb::SiriusContext>("sirius_state");
  if (!engine) return nullptr;

  // A pin covers every row of the checkpoint, even when it stores only some columns.
  std::optional<duckdb::idx_t> rows;
  engine->get_scan_manager().visit_pinned_entries([&](std::string_view, const sm::pinned_entry &entry) {
    if (entry.cache_info.checkpoint_arrow_identity != identity) return true;
    rows = entry.num_rows;
    return false;
  });
  return rows ? duckdb::make_uniq<duckdb::NodeStatistics>(*rows) : nullptr;
}

bool verify_arrow_binding(const duckdb::BaseTableFunction &,
                          const duckdb::FunctionData *data,
                          duckdb::ClientContext &context) {
  auto const *bound = dynamic_cast<const arrow_scan_bind_data *>(data);
  auto catalog = context.registered_state->Get<arrow_scan_catalog>(
      arrow_scan_catalog::key);
  if (!bound || !catalog)
    return false;
  auto found = catalog->inputs.find(bound->id);
  return found != catalog->inputs.end() && found->second == bound->input;
}

scans::bound_read_view capture_arrow_view(const duckdb::BoundTableFunction &,
                                       const duckdb::FunctionData *data,
                                       duckdb::ClientContext &) {
  auto const &bound = data->Cast<arrow_scan_bind_data>();
  auto const &schema = *bound.input;
  scans::bound_read_identity identity;
  identity.source = {kArrowScanFunction, scans::source_kind::stream_source,
                     "arrow_host_flat_v1"};
  identity.bound_types = sirius::to_duckdb_vec(schema.types);
  identity.bound_names.assign(schema.names.begin(), schema.names.end());
  auto const &snapshot = *bound.input->source->snapshot;
  identity.data_view = scans::provider_read_identity{
      std::to_string(bound.id) + ":" + snapshot};
  scans::bound_read_view view;
  view.identity = scans::make_bound_read_identity(std::move(identity), {});
  view.replay_policy = {kArrowScanFunction,
                        sirius::transparent::byte_source_class::stream, false,
                        "External Arrow input is single-use"};
  return view;
}

std::vector<std::size_t> output_columns(const table_scan &scan) {
  if (scan.table_filters && scan.table_filters->HasFilters())
    throw std::invalid_argument("seekdb_scan requires filters above the scan");
  if (scan.column_ids.size() == 1 &&
      scan.column_ids.front().GetPrimaryIndex() ==
          duckdb::COLUMN_IDENTIFIER_EMPTY)
    return {};

  auto const &input =
      *scan.bind_data->Cast<arrow_scan_bind_data>().input;
  std::vector<std::size_t> positions(scan.projection_ids.begin(),
                                     scan.projection_ids.end());
  if (positions.empty()) {
    positions.resize(scan.column_ids.size());
    std::iota(positions.begin(), positions.end(), 0);
  }
  if (scan.projected_output_count > positions.size())
    throw std::invalid_argument("seekdb_scan projection width mismatch");
  positions.resize(scan.projected_output_count);
  for (auto &position : positions) {
    auto const &column = scan.column_ids.at(position);
    auto const index = column.GetPrimaryIndex();
    if (column.IsVirtualColumn() || column.HasChildren() ||
        index >= input.types.size())
      throw std::invalid_argument("seekdb_scan output column is outside its Arrow schema");
    position = index;
  }
  return positions;
}

std::optional<sm::preparation_request>
prepare_arrow_scan(table_scan &scan, const sirius::operator_params &,
                   duckdb::ClientContext &) {
  auto input = scan.bind_data->Cast<arrow_scan_bind_data>().input;
  auto source = input->source;
  if (source->used)
    throw duckdb::InvalidInputException(
        "Arrow source read more than once; declare a separate reader for each scan occurrence");

  scans::arrow_import_binding binding;
  binding.program = source->program;
  binding.program.contract = scan.contract_id;
  auto const &contract = scan.read_views->entry(scan.contract_id);
  binding.program.generation =
      contract.window_id.value_or(contract.finalize_generation);
  binding.read_identity = input;
  binding.profiles = scan.read_views->profiles;
  binding.display_name = kArrowScanFunction;
  binding.checkpoint_identity = source->checkpoint_identity;
  binding.checkpoint_column_ids = source->checkpoint_column_ids;
  binding.column_names = input->names;
  binding.output_columns = output_columns(scan);
  binding.program.output_types.clear();
  for (auto column : binding.output_columns)
    binding.program.output_types.push_back(binding.program.input_types->at(column));

  source->used = true;
  return sm::preparation_request{
      scans::arrow_preparation_envelope(*source->producer),
      [](sm::preparation_ledger &) {},
      [&scan, source, binding = std::move(binding)](
          std::shared_ptr<sm::preparation_admission> admission) mutable {
        if (!binding.program.output_types.empty())
          scan.set_physical_types(binding.program.output_types);
        binding.admission = std::move(admission);
        auto driver = std::make_shared<scans::arrow_import_ingestible>(
            std::move(binding), source->producer);
        scan.read_views->bind_split_validator(scan.contract_id,
                                             driver->materializer().validator);
        scan.prepared_ingestible = std::move(driver);
      },
      [&scan, source]() noexcept {
        scan.prepared_ingestible.reset();
        source->used = false;
      }};
}

duckdb::unique_ptr<sirius::op::sirius_physical_operator>
lower_arrow_scan(table_scan &scan, const sirius::operator_params &params,
                 duckdb::ClientContext &context,
                 scans::dynamic_filter_apply_mode mode) {
  auto logical_types = scan.types;
  std::vector<std::size_t> normalized_columns;
  for (std::size_t column = 0; column < scan.types.size(); ++column) {
    auto &type = scan.types[column];
    if (type.is_decimal() && type.decimal_precision() <= 18) {
      type = sirius::logical_type::make_decimal(38, type.decimal_scale());
      normalized_columns.push_back(column);
    }
  }
  // Skip masks on widened decimals conservatively. Unchanged join keys can
  // still use the dynamic filters already registered for this scan.
  if (scan.sirius_dynamic_filters && !normalized_columns.empty())
    scan.sirius_dynamic_filters->ignore_columns(normalized_columns);
  auto leaf = sirius::planner::lower_prepared_scan(
      std::move(scan.prepared_ingestible), scan, params, context, mode);
  if (normalized_columns.empty())
    return leaf;

  duckdb::vector<std::unique_ptr<sirius::ast::node>> expressions;
  for (std::size_t i = 0; i < logical_types.size(); ++i) {
    auto expr = std::make_unique<sirius::ast::node>(
        sirius::ast::reference{static_cast<std::uint32_t>(i), scan.types[i]});
    if (scan.types[i] != logical_types[i]) {
      expr = std::make_unique<sirius::ast::node>(
          sirius::ast::cast{std::move(expr), logical_types[i]});
    }
    expressions.push_back(std::move(expr));
  }
  return sirius::planner::push_projection(
      std::move(leaf), logical_types, std::move(expressions),
      scan.estimated_cardinality);
}
} // namespace

duckdb::TableFunction arrow_scan_function() {
  duckdb::TableFunction function(kArrowScanFunction, {duckdb::LogicalType::BIGINT},
                                 execute_arrow_on_cpu, bind_arrow_scan);
  function.projection_pushdown = true;
  function.cardinality = arrow_scan_cardinality;
  return function;
}

void register_arrow_scan(duckdb::DatabaseInstance &db) {
  auto transaction = duckdb::CatalogTransaction::GetSystemTransaction(db);
  auto &catalog = duckdb::Catalog::GetSystemCatalog(db);
  duckdb::CreateTableFunctionInfo info(arrow_scan_function());
  info.on_conflict = duckdb::OnCreateConflict::IGNORE_ON_CONFLICT;
  catalog.CreateTableFunction(transaction, info);
}

sirius::planner::connector arrow_scan_connector() {
  return {.function_name = kArrowScanFunction,
          .kind = scans::source_kind::stream_source,
          .registry_profile = "arrow_host_flat_v1",
          .bind_data_matches = [](const duckdb::FunctionData *data) {
            return dynamic_cast<const arrow_scan_bind_data *>(data) != nullptr;
          },
          .lower = lower_arrow_scan,
          .filter_mode = scans::dynamic_filter_apply_mode::MEMBERSHIP_MASKS_ONLY,
          .byte_source = sirius::transparent::byte_source_class::stream,
          .permits_cpu_replay = false,
          .selector_outside_bind_data = false,
          .decline_reason = nullptr,
          .provider = std::nullopt,
          .certify = [](const scans::bound_table_scan &, const table_scan &scan,
                        duckdb::ClientContext &,
                        sirius::planner::scan_contract_provenance &) {
            scans::certification_result result;
            try {
              (void)output_columns(scan);
              result.verdict = scans::eligibility_verdict::supported;
              result.later_checks = scans::check_bit(scans::later_check::host_staged);
              result.semantic_columns = scan.semantic_columns;
            } catch (const std::invalid_argument &error) {
              result.verdict = scans::eligibility_verdict::unsupported;
              result.reason = scans::verdict_reason::carrier_missing;
              result.reason_text = error.what();
            }
            return result;
          },
          .verify_binding = verify_arrow_binding,
          .capture = capture_arrow_view,
          .prepare = prepare_arrow_scan};
}
} // namespace sirius::exec::seekdb_connector
