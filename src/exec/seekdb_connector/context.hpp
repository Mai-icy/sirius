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
#pragma once
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "duckdb/common/unique_ptr.hpp"

struct ArrowArray;
struct ArrowSchema;

namespace duckdb { class QueryResult; }
namespace sirius::ffi { class Context; }
namespace sirius::exec::seekdb_connector {
/// An immutable Arrow C Data record batch supplied by a host database. Pointers
/// address ArrowSchema / ArrowArray; owner retains their complete backing and
/// may be released by an import worker. Metadata must be absent.
/// An empty owner denotes end of input (a zero-row batch is still a batch).
struct ArrowBatch {
  const ArrowSchema *schema = nullptr;
  const ArrowArray *array = nullptr;
  std::shared_ptr<void> owner;
};

/// A single-use, snapshot-bound input. The host must keep its read transaction
/// alive through execution and supply only rows visible to that transaction.
/// Sirius does not interpret or refresh snapshot_identity. Each scan
/// occurrence, including both sides of a self join, needs a distinct id and
/// reader.
struct ArrowInput {
  std::uint64_t id = 0;
  std::vector<std::string> names;
  std::vector<std::string> types;
  std::string snapshot_identity;
  std::string checkpoint_identity;
  std::string pin_name;
  std::vector<std::size_t> checkpoint_column_ids;
  std::int64_t max_batch_rows = 65536;
  std::uint64_t max_batch_bytes = 16 * 1024 * 1024;
  /// Read on the seekdb SQL thread, after planning and input admission.
  std::function<ArrowBatch()> next;
};

// Internal to the seekdb connector.
class Context {
public:
  explicit Context(const std::string &config_path);
  ~Context();
  void pin_arrow_input(ArrowInput input);
  Context(const Context &) = delete;
  Context &operator=(const Context &) = delete;
  /// Execute on the SQL owner thread and return a materialized result.
  duckdb::unique_ptr<duckdb::QueryResult> execute_substrait_arrow(
      const std::string &plan, std::vector<ArrowInput> inputs);

private:
  std::unique_ptr<sirius::ffi::Context> engine_;
};
} // namespace sirius::exec::seekdb_connector
