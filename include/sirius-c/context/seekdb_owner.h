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
struct SiriusOwnerResult;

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

struct SiriusOwnerCell {
  const char *data;
  size_t size;
  int is_null;
};

struct SiriusOwnerApi {
  uint32_t version;
  int (*execute)(const struct SiriusOwnerRequest *, struct SiriusOwnerResult **,
                 char *, size_t);
  // 1 for a row, 0 for EOF, -1 for error. Cell pointers last until the next call.
  int (*next)(struct SiriusOwnerResult *, struct SiriusOwnerCell *, size_t,
              char *, size_t);
  void (*release)(struct SiriusOwnerResult *);
};

const struct SiriusOwnerApi *seekdb_sirius_owner_api_v3(void);

#ifdef __cplusplus
}
#endif
