/*
 * Copyright (c) 2026 OceanBase.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include "context.hpp"
#include <sirius-c/context/seekdb_owner.h>
#include "duckdb/common/arrow/arrow.hpp"

#include "exec/arrow_result_stream.hpp"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <set>
#include <string>
#include <thread>

namespace sirius::exec::seekdb_connector {
namespace {

constexpr size_t result_batch_rows = 8192;

struct InputSchema {
  ArrowSchema schema{};
  ~InputSchema() { if (schema.release) schema.release(&schema); }
};

struct InputStream {
  ArrowArrayStream stream{};
  std::shared_ptr<InputSchema> schema = std::make_shared<InputSchema>();
  ~InputStream() { if (stream.release) stream.release(&stream); }
};

struct Batch {
  std::shared_ptr<InputSchema> schema;
  ArrowArray array{};
  ~Batch() { if (array.release) array.release(&array); }
};

std::string duckdb_type(const std::string &format)
{
  if (format == "c") return "TINYINT";
  if (format == "s") return "SMALLINT";
  if (format == "i") return "INTEGER";
  if (format == "l") return "BIGINT";
  if (format == "f") return "FLOAT";
  if (format == "g") return "DOUBLE";
  if (format == "u") return "VARCHAR";
  if (format == "tdD") return "DATE";
  if (format.size() > 2 && format.substr(0, 2) == "d:")
    return "DECIMAL(" + format.substr(2) + ")";
  throw std::invalid_argument("Unsupported source Arrow format");
}

ArrowInput bind_input(const SiriusOwnerRequest &request, const SiriusOwnerInput &scan)
{
  ArrowInput input;
  input.id = scan.id;
  input.snapshot_identity = request.snapshot;
  input.max_batch_rows = request.max_batch_rows;
  input.max_batch_bytes = request.max_batch_bytes;
  if (!scan.columns || !scan.column_count || scan.column_count > 64)
    throw std::invalid_argument("Invalid Arrow scan column declaration");
  for (size_t i = 0; i < scan.column_count; ++i) {
    const auto &field = scan.columns[i];
    if (!field.name || !field.format)
      throw std::invalid_argument("Missing Arrow column name or format");
    input.names.emplace_back(field.name);
    input.types.push_back(duckdb_type(field.format));
  }

  input.next = [&, scan, stream = std::shared_ptr<InputStream>{},
                owner = std::this_thread::get_id()]() mutable -> ArrowBatch {
    if (std::this_thread::get_id() != owner)
      throw std::logic_error("Sirius called the seekdb input off its SQL owner thread");
    // Open the registered stream on first demand, after plan validation.
    if (!stream) {
      stream = std::make_shared<InputStream>();
      const int status = request.open_scan(request.source, scan.id, &stream->stream);
      if (status || !stream->stream.release || !stream->stream.get_schema || !stream->stream.get_next)
        throw std::runtime_error("Cannot open seekdb Arrow input (" + std::to_string(status) + ")");
      if (stream->stream.get_schema(&stream->stream, &stream->schema->schema))
        throw std::runtime_error("Cannot obtain seekdb Arrow input schema");
      const auto &schema = stream->schema->schema;
      if (!schema.release || !schema.format || std::strcmp(schema.format, "+s") ||
          !schema.children || schema.n_children != static_cast<int64_t>(scan.column_count))
        throw std::invalid_argument("Unexpected seekdb Arrow input schema");
      for (size_t i = 0; i < scan.column_count; ++i) {
        const auto *field = schema.children[i];
        const auto &expected = scan.columns[i];
        if (!field || !field->name || !field->format ||
            std::strcmp(expected.name, field->name) || std::strcmp(expected.format, field->format))
          throw std::invalid_argument("seekdb Arrow input schema disagrees with the plan");
      }
    }
    auto batch = std::make_shared<Batch>();
    batch->schema = stream->schema;
    if (stream->stream.get_next(&stream->stream, &batch->array)) {
      const auto message = stream->stream.get_last_error
          ? stream->stream.get_last_error(&stream->stream) : nullptr;
      throw std::runtime_error(message ? message : "seekdb Arrow reader failed");
    }
    if (!batch->array.release) return {};
    return {&batch->schema->schema, &batch->array, std::move(batch)};
  };
  return input;
}

Context &context()
{
  static auto instance = [] {
    const auto *config = std::getenv("SEEKDB_SIRIUS_CONFIG");
    if (!config || !*config) throw std::runtime_error("Set SEEKDB_SIRIUS_CONFIG");
    return std::make_unique<Context>(config);
  }();
  return *instance;
}

void bind_checkpoint(ArrowInput &input, const SiriusOwnerCheckpoint &checkpoint)
{
  if (!checkpoint.database_id || !checkpoint.table_id || !checkpoint.schema_version ||
      !checkpoint.column_ids)
    throw std::invalid_argument("Invalid checkpoint Arrow pin identity");
  input.pin_name = "seekdb_checkpoint:" + std::to_string(checkpoint.database_id) +
                   ":" + std::to_string(checkpoint.table_id);
  input.checkpoint_identity = input.pin_name + ":" +
      std::to_string(checkpoint.schema_version) + ":" + input.snapshot_identity;
  std::set<std::uint64_t> ids;
  for (size_t i = 0; i < input.names.size(); ++i) {
    const auto id = checkpoint.column_ids[i];
    if (!id || id > SIZE_MAX || !ids.insert(id).second)
      throw std::invalid_argument("Invalid or repeated Arrow checkpoint column ID");
    input.checkpoint_column_ids.push_back(static_cast<std::size_t>(id));
  }
}

int pin_input(const SiriusOwnerRequest *request, const SiriusOwnerCheckpoint *checkpoint,
              char *error, size_t capacity) noexcept
{
  if (!error || !capacity) return -1;
  error[0] = '\0';
  try {
    if (!request || !checkpoint || !request->snapshot || !*request->snapshot ||
        !request->open_scan || !request->inputs || request->input_count != 1)
      throw std::invalid_argument("Invalid Arrow checkpoint pin request");
    auto input = bind_input(*request, request->inputs[0]);
    bind_checkpoint(input, *checkpoint);
    context().pin_arrow_input(std::move(input));
    return 0;
  } catch (const std::exception &exception) {
    std::snprintf(error, capacity, "%s", exception.what());
  } catch (...) {
    std::snprintf(error, capacity, "Unknown Sirius pin error");
  }
  return -1;
}

int execute_impl(const SiriusOwnerRequest *request, const SiriusOwnerCheckpoint *checkpoints,
                 ArrowArrayStream *out, char *error, size_t capacity) noexcept
{
  if (!error || !capacity) return -1;
  error[0] = '\0';
  try {
    if (!request || !out || out->release || !request->snapshot || !*request->snapshot ||
        !request->open_scan || !request->plan || !request->plan_size ||
        request->plan_size > 16 * 1024 * 1024 || !request->inputs ||
        !request->input_count || request->input_count > 64 ||
        !request->output_columns || request->output_columns > 1024)
      throw std::invalid_argument("Invalid owner-thread query request");
    std::vector<ArrowInput> inputs;
    inputs.reserve(request->input_count);
    for (size_t i = 0; i < request->input_count; ++i) {
      auto input = bind_input(*request, request->inputs[i]);
      if (checkpoints) bind_checkpoint(input, checkpoints[i]);
      inputs.push_back(std::move(input));
    }
    auto query = context().execute_substrait_arrow(
        std::string(request->plan, request->plan_size), std::move(inputs));
    if (query->ColumnCount() != request->output_columns)
      throw std::invalid_argument("Sirius result width disagrees with the seekdb query");
    export_arrow_result(std::move(query), *out, result_batch_rows);
    return 0;
  } catch (const std::exception &exception) {
    std::snprintf(error, capacity, "%s", exception.what());
  } catch (...) {
    std::snprintf(error, capacity, "Unknown Sirius execution error");
  }
  return -1;
}

int execute(const SiriusOwnerRequest *request, ArrowArrayStream *out,
            char *error, size_t capacity) noexcept
{
  return execute_impl(request, nullptr, out, error, capacity);
}

} // namespace
} // namespace sirius::exec::seekdb_connector

extern "C" __attribute__((visibility("default")))
const SiriusOwnerApi *seekdb_sirius_owner_api_v4(void)
{
  using namespace sirius::exec::seekdb_connector;
  static const SiriusOwnerApi api{4, execute};
  return &api;
}

extern "C" __attribute__((visibility("default")))
int seekdb_sirius_owner_execute_checkpoint_v1(
    const SiriusOwnerRequest *request, const SiriusOwnerCheckpoint *checkpoints,
    ArrowArrayStream *out, char *error, size_t capacity)
{
  if (!checkpoints) {
    if (error && capacity) std::snprintf(error, capacity, "Missing Arrow checkpoint inputs");
    return -1;
  }
  return sirius::exec::seekdb_connector::execute_impl(request, checkpoints, out, error, capacity);
}

extern "C" __attribute__((visibility("default")))
int seekdb_sirius_owner_pin_checkpoint_v1(
    const SiriusOwnerRequest *request, const SiriusOwnerCheckpoint *checkpoint,
    char *error, size_t capacity)
{
  return sirius::exec::seekdb_connector::pin_input(request, checkpoint, error, capacity);
}
