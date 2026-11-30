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

// Immutable plan views. The host owns every referenced node, array, and string.
struct SiriusPlanString {
  const char *data;
  size_t size;
};

enum SiriusPlanTypeKind {
  SIRIUS_TYPE_BOOL,
  SIRIUS_TYPE_I8,
  SIRIUS_TYPE_I16,
  SIRIUS_TYPE_I32,
  SIRIUS_TYPE_I64,
  SIRIUS_TYPE_FP32,
  SIRIUS_TYPE_FP64,
  SIRIUS_TYPE_DATE,
  SIRIUS_TYPE_STRING,
  SIRIUS_TYPE_DECIMAL,
  SIRIUS_TYPE_NUMBER,
};

struct SiriusPlanType {
  enum SiriusPlanTypeKind kind;
  int32_t precision;
  int32_t scale;
};

enum SiriusPlanValueKind {
  SIRIUS_VALUE_NULL,
  SIRIUS_VALUE_BOOL,
  SIRIUS_VALUE_INTEGER,
  SIRIUS_VALUE_STRING,
  SIRIUS_VALUE_NUMBER, // Exact numeric text for values outside the signed integer carrier.
};

struct SiriusPlanValue {
  enum SiriusPlanValueKind kind;
  int64_t integer;
  struct SiriusPlanString text;
};

enum SiriusPlanFunction {
  SIRIUS_FN_EQUAL,
  SIRIUS_FN_NOT_EQUAL,
  SIRIUS_FN_LT,
  SIRIUS_FN_LTE,
  SIRIUS_FN_GT,
  SIRIUS_FN_GTE,
  SIRIUS_FN_AND,
  SIRIUS_FN_OR,
  SIRIUS_FN_NOT,
  SIRIUS_FN_IS_NULL,
  SIRIUS_FN_IS_NOT_NULL,
  SIRIUS_FN_COUNT,
  SIRIUS_FN_SUM,
};

enum SiriusPlanExprKind {
  SIRIUS_EXPR_FIELD,
  SIRIUS_EXPR_LITERAL,
  SIRIUS_EXPR_PARAMETER,
  SIRIUS_EXPR_CAST,
  SIRIUS_EXPR_CALL,
};

struct SiriusPlanExpr;
struct SiriusPlanExprs {
  const struct SiriusPlanExpr *items;
  size_t count;
};

struct SiriusPlanExpr {
  enum SiriusPlanExprKind kind;
  struct SiriusPlanType type;
  int64_t index; // Field ordinal or parameter index.
  struct SiriusPlanValue value;
  enum SiriusPlanFunction function;
  struct SiriusPlanExprs arguments;
};

struct SiriusPlanMeasure {
  enum SiriusPlanFunction function;
  struct SiriusPlanType type;
  struct SiriusPlanExprs arguments;
};

enum SiriusPlanRelationKind {
  SIRIUS_REL_READ,
  SIRIUS_REL_FILTER,
  SIRIUS_REL_PROJECT,
  SIRIUS_REL_AGGREGATE,
};

struct SiriusPlanRelation {
  enum SiriusPlanRelationKind kind;
  const struct SiriusPlanRelation *input;
  struct SiriusPlanString table;
  const struct SiriusPlanString *columns;
  size_t column_count;
  // Filter condition, projection list, or grouping keys.
  struct SiriusPlanExprs expressions;
  const struct SiriusPlanMeasure *measures;
  size_t measure_count;
};

struct SiriusOwnerColumn {
  const char *name;
  const char *format;
};

struct SiriusOwnerTable {
  const char *name;
  const struct SiriusOwnerColumn *columns;
  size_t column_count;
};

// The plan and bound parameters are borrowed for the duration of execute.
struct SiriusOwnerRequest {
  const struct SiriusPlanRelation *plan;
  const struct SiriusPlanValue *parameters;
  size_t parameter_count;
  const struct SiriusOwnerTable *tables;
  size_t table_count;
  const char *snapshot;
  size_t output_columns;
  int64_t max_batch_rows;
  uint64_t max_batch_bytes;
  void *source;
  // Called at most once per scan, on the thread that calls execute.
  // The caller keeps its source state alive until execute returns.
  int (*open_scan)(void *, size_t table, const uint32_t *, size_t,
                   struct ArrowArrayStream *);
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

const struct SiriusOwnerApi *seekdb_sirius_owner_api_v2(void);

#ifdef __cplusplus
}
#endif
