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
#pragma once
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

struct ArrowArrayStream;

struct SiriusOwnerColumn {
  const char *name;
  const char *format; // Arrow C Data format string.
};

struct SiriusOwnerInput {
  uint64_t id;
  const struct SiriusOwnerColumn *columns;
  size_t column_count;
};

// The bound Substrait plan and input declarations are borrowed during execute.
// Each named read refers to its input as sirius_stream_<id>.
struct SiriusOwnerRequest {
  const char *plan;
  size_t plan_size;
  const struct SiriusOwnerInput *inputs;
  size_t input_count;
  const char *snapshot;
  size_t output_columns;
  int64_t max_batch_rows;
  uint64_t max_batch_bytes;
  void *source;
  // Called at most once per scan, on the thread that calls execute.
  // The caller keeps its source state alive until execute returns.
  int (*open_scan)(void *, uint64_t id, struct ArrowArrayStream *);
};

struct SiriusOwnerApi {
  uint32_t version;
  // Pass an initialized, empty stream. On success it owns the materialized
  // query result and the caller must release it using the Arrow C Stream ABI.
  int (*execute)(const struct SiriusOwnerRequest *, struct ArrowArrayStream *,
                 char *error, size_t error_capacity);
};

const struct SiriusOwnerApi *seekdb_sirius_owner_api_v4(void);

// Frozen table identity and stable column IDs in request input order.
struct SiriusOwnerCheckpoint {
  uint64_t database_id;
  uint64_t table_id;
  uint64_t schema_version;
  const uint64_t *column_ids;
};

int seekdb_sirius_owner_execute_checkpoint_v1(
    const struct SiriusOwnerRequest *, const struct SiriusOwnerCheckpoint *,
    struct ArrowArrayStream *, char *, size_t);

// Pin one unfiltered checkpoint input. The request has no plan or output.
int seekdb_sirius_owner_pin_checkpoint_v1(
    const struct SiriusOwnerRequest *, const struct SiriusOwnerCheckpoint *,
    char *, size_t);

#ifdef __cplusplus
}
#endif
