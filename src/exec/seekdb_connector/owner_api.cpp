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

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/query_result.hpp"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>

struct SiriusOwnerResult {
  duckdb::unique_ptr<duckdb::QueryResult> query;
  duckdb::unique_ptr<duckdb::DataChunk> chunk;
  std::vector<std::string> values;
  size_t position = 0;
};

namespace sirius::exec::seekdb_connector {
namespace {

struct InputStream {
  ArrowArrayStream stream{};
  ArrowSchema schema{};
  ~InputStream()
  {
    if (schema.release) schema.release(&schema);
    if (stream.release) stream.release(&stream);
  }
};

struct Batch {
  std::shared_ptr<InputStream> input;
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
      if (stream->stream.get_schema(&stream->stream, &stream->schema))
        throw std::runtime_error("Cannot obtain seekdb Arrow input schema");
      const auto &schema = stream->schema;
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
    batch->input = stream;
    if (stream->stream.get_next(&stream->stream, &batch->array)) {
      const auto message = stream->stream.get_last_error
          ? stream->stream.get_last_error(&stream->stream) : nullptr;
      throw std::runtime_error(message ? message : "seekdb Arrow reader failed");
    }
    if (!batch->array.release) return {};
    return {&stream->schema, &batch->array, std::move(batch), request.max_batch_bytes};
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

int execute(const SiriusOwnerRequest *request, SiriusOwnerResult **out,
            char *error, size_t capacity) noexcept
{
  if (!error || !capacity) return -1;
  error[0] = '\0';
  try {
    if (!request || !out || *out || !request->snapshot || !*request->snapshot ||
        !request->open_scan || !request->plan || !request->plan_size ||
        request->plan_size > 16 * 1024 * 1024 || !request->inputs ||
        !request->input_count || request->input_count > 64 ||
        !request->output_columns || request->output_columns > 1024)
      throw std::invalid_argument("Invalid owner-thread query request");
    std::vector<ArrowInput> inputs;
    inputs.reserve(request->input_count);
    for (size_t i = 0; i < request->input_count; ++i)
      inputs.push_back(bind_input(*request, request->inputs[i]));
    auto query = context().execute_substrait_arrow(
        std::string(request->plan, request->plan_size), std::move(inputs));
    if (query->ColumnCount() != request->output_columns)
      throw std::invalid_argument("Sirius result width disagrees with the seekdb query");
    auto result = std::make_unique<SiriusOwnerResult>();
    result->query = std::move(query);
    result->values.resize(request->output_columns);
    *out = result.release();
    return 0;
  } catch (const std::exception &exception) {
    std::snprintf(error, capacity, "%s", exception.what());
  } catch (...) {
    std::snprintf(error, capacity, "Unknown Sirius execution error");
  }
  return -1;
}

int next(SiriusOwnerResult *result, SiriusOwnerCell *cells, size_t width,
         char *error, size_t capacity) noexcept
{
  if (!error || !capacity) return -1;
  error[0] = '\0';
  try {
    if (!result || !cells || result->values.size() != width)
      throw std::invalid_argument("Invalid Sirius result destination");
    while (!result->chunk || result->position == result->chunk->size()) {
      result->chunk = result->query->Fetch();
      result->position = 0;
      if (result->query->HasError()) throw std::runtime_error(result->query->GetError());
      if (!result->chunk) return 0;
    }
    for (size_t i = 0; i < width; ++i) {
      auto value = result->chunk->GetValue(i, result->position);
      if (value.IsNull()) {
        cells[i] = {nullptr, 0, 1};
      } else {
        auto &text = result->values[i];
        text = value.type().id() == duckdb::LogicalTypeId::VARCHAR
            ? value.GetValue<std::string>() : value.ToString();
        cells[i] = {text.data(), text.size(), 0};
      }
    }
    ++result->position;
    return 1;
  } catch (const std::exception &exception) {
    std::snprintf(error, capacity, "%s", exception.what());
  } catch (...) {
    std::snprintf(error, capacity, "Unknown Sirius result error");
  }
  return -1;
}

void release(SiriusOwnerResult *result) { delete result; }

} // namespace
} // namespace sirius::exec::seekdb_connector

extern "C" __attribute__((visibility("default")))
const SiriusOwnerApi *seekdb_sirius_owner_api_v3(void)
{
  using namespace sirius::exec::seekdb_connector;
  static const SiriusOwnerApi api{3, execute, next, release};
  return &api;
}
