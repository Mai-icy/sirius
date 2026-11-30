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
#include "owner_plan.hpp"

#include "google/protobuf/stubs/common.h"
#include "substrait/plan.pb.h"

#include <algorithm>
#include <charconv>
#include <limits>
#include <map>
#include <stdexcept>
#include <string_view>

namespace sirius::exec::seekdb_connector {
namespace {

std::string_view text(SiriusPlanString value)
{
  if (!value.size) return {};
  if (!value.data) throw std::invalid_argument("Missing owner-thread plan text");
  return {value.data, value.size};
}

std::string literal_text(const SiriusPlanValue &value)
{
  if (value.kind == SIRIUS_VALUE_INTEGER) return std::to_string(value.integer);
  if (value.kind == SIRIUS_VALUE_STRING || value.kind == SIRIUS_VALUE_NUMBER)
    return std::string(text(value.text));
  throw std::invalid_argument("Expected a string or numeric plan literal");
}

int64_t integer(const SiriusPlanValue &value)
{
  if (value.kind == SIRIUS_VALUE_INTEGER) return value.integer;
  if (value.kind != SIRIUS_VALUE_STRING && value.kind != SIRIUS_VALUE_NUMBER)
    throw std::invalid_argument("Expected a signed plan integer");
  const auto str = text(value.text);
  if (str.empty()) throw std::invalid_argument("Empty plan integer");
  int64_t result;
  const auto end = str.data() + str.size();
  const auto parsed = std::from_chars(str.data(), end, result);
  if (parsed.ec != std::errc() || parsed.ptr != end)
    throw std::invalid_argument("Expected a signed plan integer");
  return result;
}

void validate_decimal(int64_t precision, int64_t scale)
{
  if (precision < 1 || precision > 38 || scale < 0 || scale > precision)
    throw std::invalid_argument("Unsupported Decimal plan type");
}

void plan_type(substrait::Type &out, SiriusPlanType type)
{
  const auto nullable = substrait::Type::NULLABILITY_NULLABLE;
  switch (type.kind) {
    case SIRIUS_TYPE_BOOL: out.mutable_bool_()->set_nullability(nullable); break;
    case SIRIUS_TYPE_I8: out.mutable_i8()->set_nullability(nullable); break;
    case SIRIUS_TYPE_I16: out.mutable_i16()->set_nullability(nullable); break;
    case SIRIUS_TYPE_I32: out.mutable_i32()->set_nullability(nullable); break;
    case SIRIUS_TYPE_I64: out.mutable_i64()->set_nullability(nullable); break;
    case SIRIUS_TYPE_FP32: out.mutable_fp32()->set_nullability(nullable); break;
    case SIRIUS_TYPE_FP64: out.mutable_fp64()->set_nullability(nullable); break;
    case SIRIUS_TYPE_DATE: out.mutable_date()->set_nullability(nullable); break;
    case SIRIUS_TYPE_STRING: out.mutable_string()->set_nullability(nullable); break;
    case SIRIUS_TYPE_DECIMAL: {
      validate_decimal(type.precision, type.scale);
      auto *decimal = out.mutable_decimal();
      decimal->set_precision(type.precision);
      decimal->set_scale(type.scale);
      decimal->set_nullability(nullable);
      break;
    }
    default: throw std::invalid_argument("Unsupported owner-thread plan type");
  }
}

void read_type(substrait::Type &out, std::string_view format)
{
  if (format.size() > 2 && format.substr(0, 2) == "d:") {
    const auto comma = format.find(',');
    if (comma == std::string_view::npos) throw std::invalid_argument("Invalid Decimal format");
    SiriusPlanType type{SIRIUS_TYPE_DECIMAL, 0, 0};
    const auto split = format.data() + comma;
    const auto end = format.data() + format.size();
    const auto p = std::from_chars(format.data() + 2, split, type.precision);
    const auto s = std::from_chars(split + 1, end, type.scale);
    if (p.ec != std::errc() || p.ptr != split || s.ec != std::errc() || s.ptr != end)
      throw std::invalid_argument("Invalid Decimal format");
    plan_type(out, type);
    return;
  }
  static const std::map<std::string_view, SiriusPlanTypeKind> names{
    {"c", SIRIUS_TYPE_I8}, {"s", SIRIUS_TYPE_I16}, {"i", SIRIUS_TYPE_I32},
    {"l", SIRIUS_TYPE_I64}, {"f", SIRIUS_TYPE_FP32}, {"g", SIRIUS_TYPE_FP64},
    {"tdD", SIRIUS_TYPE_DATE}, {"u", SIRIUS_TYPE_STRING}};
  const auto name = names.find(format);
  if (name == names.end()) throw std::invalid_argument("Unsupported source Arrow format");
  plan_type(out, {name->second, 0, 0});
}

template <class T>
T narrow(int64_t value)
{
  if (value < std::numeric_limits<T>::min() || value > std::numeric_limits<T>::max())
    throw std::invalid_argument("Plan literal is outside its declared type");
  return static_cast<T>(value);
}

inline void append_little_endian(std::string &out, uint64_t value, unsigned width) {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
  out.append(reinterpret_cast<const char *>(&value), width);
#else
  for (unsigned i = 0; i < width; ++i) out.push_back(static_cast<char>(value >> (8 * i)));
#endif
}

inline void append_decimal128(std::string &out, const char *text, size_t length,
                                  unsigned precision, unsigned scale) {
  if (!length || !precision || precision > 38 || scale > precision)
    throw std::invalid_argument("Invalid Sirius decimal shape");
  size_t pos = 0; bool negative = text[0] == '-';
  if (negative || text[0] == '+') ++pos;
  bool dot = false, digit = false; unsigned fractional = 0;
  unsigned __int128 value = 0, bound = 1;
  for (unsigned i = 0; i < precision; ++i) bound *= 10;
  for (; pos < length; ++pos) {
    const char c = text[pos];
    if (c == '.' && !dot) { dot = true; continue; }
    if (c < '0' || c > '9') throw std::invalid_argument("Invalid Sirius decimal value");
    digit = true;
    if (dot && fractional >= scale) {
      if (c != '0') throw std::invalid_argument("Sirius decimal scale mismatch");
      continue;
    }
    if (value > (bound - 1 - (c - '0')) / 10)
      throw std::overflow_error("Sirius decimal precision exceeded");
    value = value * 10 + (c - '0');
    if (dot) ++fractional;
  }
  if (!digit) throw std::invalid_argument("Empty Sirius decimal value");
  while (fractional++ < scale) {
    if (value > (bound - 1) / 10) throw std::overflow_error("Sirius decimal precision exceeded");
    value *= 10;
  }
  if (negative) value = 0 - value;
  append_little_endian(out, static_cast<uint64_t>(value), 8);
  append_little_endian(out, static_cast<uint64_t>(value >> 64), 8);
}

void decimal_literal(substrait::Expression::Literal &out, const std::string &value,
                     int64_t precision, int64_t scale)
{
  validate_decimal(precision, scale);
  std::string bytes;
  append_decimal128(bytes, value.data(), value.size(), precision, scale);
  auto *decimal = out.mutable_decimal();
  decimal->set_value(bytes);
  decimal->set_precision(precision);
  decimal->set_scale(scale);
}

int integer_width(SiriusPlanType type)
{
  switch (type.kind) {
    case SIRIUS_TYPE_I8: return 8;
    case SIRIUS_TYPE_I16: return 16;
    case SIRIUS_TYPE_I32: return 32;
    case SIRIUS_TYPE_I64: return 64;
    default: return 0;
  }
}

void literal(substrait::Expression::Literal &out, const SiriusPlanValue &value, SiriusPlanType type)
{
  if (value.kind == SIRIUS_VALUE_NULL) {
    plan_type(*out.mutable_null(), type);
    return;
  }
  switch (type.kind) {
    case SIRIUS_TYPE_STRING: {
      auto string = literal_text(value);
      if (string.size() > std::numeric_limits<int>::max() ||
          !duckdb::google::protobuf::internal::IsStructurallyValidUTF8(string.data(), string.size()))
        throw std::invalid_argument("Invalid UTF-8 plan string");
      out.set_string(std::move(string));
      break;
    }
    case SIRIUS_TYPE_BOOL:
      if (value.kind != SIRIUS_VALUE_BOOL) throw std::invalid_argument("Expected a boolean plan literal");
      out.set_boolean(value.integer != 0);
      break;
    case SIRIUS_TYPE_I8: out.set_i8(narrow<int8_t>(integer(value))); break;
    // The pinned Substrait reader accepts i16 column types and i32 literals.
    case SIRIUS_TYPE_I16: out.set_i32(narrow<int16_t>(integer(value))); break;
    case SIRIUS_TYPE_I32: out.set_i32(narrow<int32_t>(integer(value))); break;
    case SIRIUS_TYPE_I64: out.set_i64(integer(value)); break;
    case SIRIUS_TYPE_DATE: out.set_date(narrow<int32_t>(integer(value))); break;
    case SIRIUS_TYPE_DECIMAL: decimal_literal(out, literal_text(value), type.precision, type.scale); break;
    case SIRIUS_TYPE_NUMBER: {
      const auto number = literal_text(value);
      const auto dot = number.find('.');
      const size_t sign = !number.empty() && (number.front() == '-' || number.front() == '+');
      const size_t scale = dot == std::string::npos ? 0 : number.size() - dot - 1;
      const size_t digits = number.size() - sign - (dot != std::string::npos);
      decimal_literal(out, number, std::max<size_t>(1, digits), scale);
      break;
    }
    default: throw std::invalid_argument("Unsupported owner-thread plan literal");
  }
}

const char *function_name(SiriusPlanFunction function)
{
  switch (function) {
    case SIRIUS_FN_EQUAL: return "equal";
    case SIRIUS_FN_NOT_EQUAL: return "not_equal";
    case SIRIUS_FN_LT: return "lt";
    case SIRIUS_FN_LTE: return "lte";
    case SIRIUS_FN_GT: return "gt";
    case SIRIUS_FN_GTE: return "gte";
    case SIRIUS_FN_AND: return "and";
    case SIRIUS_FN_OR: return "or";
    case SIRIUS_FN_NOT: return "not";
    case SIRIUS_FN_IS_NULL: return "is_null";
    case SIRIUS_FN_IS_NOT_NULL: return "is_not_null";
    case SIRIUS_FN_COUNT: return "count";
    case SIRIUS_FN_SUM: return "sum";
  }
  throw std::invalid_argument("Unknown owner-thread function");
}

class Encoder {
public:
  explicit Encoder(const SiriusOwnerRequest &request) : request_(request) {}

  OwnerPlan encode()
  {
    plan_.mutable_version()->set_minor_number(78);
    plan_.mutable_version()->set_producer("seekdb-owner-v2");
    auto *rel = plan_.add_relations()->mutable_root();
    const auto width = relation(request_.plan, *rel->mutable_input(), 0);
    if (scans_.empty() || width != request_.output_columns)
      throw std::invalid_argument("Owner-thread plan input/output schema mismatch");
    for (size_t i = 0; i < width; ++i) rel->add_names("c" + std::to_string(i));
    return {plan_.SerializeAsString(), std::move(scans_)};
  }

private:
  uint32_t function(SiriusPlanFunction id)
  {
    auto [position, inserted] = functions_.try_emplace(id, functions_.size() + 1);
    if (inserted) {
      auto *entry = plan_.add_extensions()->mutable_extension_function();
      entry->set_name(function_name(id));
      entry->set_function_anchor(position->second);
    }
    return position->second;
  }

  void expression(const SiriusPlanExpr &node, substrait::Expression &out, size_t width, int depth = 0)
  {
    if (depth >= 128) throw std::invalid_argument("Invalid owner-thread expression");
    switch (node.kind) {
      case SIRIUS_EXPR_FIELD: {
        if (node.index < 0 || static_cast<size_t>(node.index) >= width)
          throw std::invalid_argument("Plan field is outside its input");
        auto *ref = out.mutable_selection();
        ref->mutable_root_reference();
        ref->mutable_direct_reference()->mutable_struct_field()->set_field(node.index);
        break;
      }
      case SIRIUS_EXPR_LITERAL:
        literal(*out.mutable_literal(), node.value, node.type);
        break;
      case SIRIUS_EXPR_PARAMETER:
        if (node.index < 0 || static_cast<size_t>(node.index) >= request_.parameter_count)
          throw std::invalid_argument("Unbound owner-thread plan parameter");
        literal(*out.mutable_literal(), request_.parameters[node.index], node.type);
        break;
      case SIRIUS_EXPR_CAST: {
        if (node.arguments.count != 1 || !node.arguments.items)
          throw std::invalid_argument("Invalid owner-thread cast argument");
        const auto &source = node.arguments.items[0];
        const auto original = integer_width(source.type);
        if (!original || original > integer_width(node.type))
          throw std::invalid_argument("Owner-thread casts support widening signed integers");
        auto *cast = out.mutable_cast();
        expression(source, *cast->mutable_input(), width, depth + 1);
        plan_type(*cast->mutable_type(), node.type);
        cast->set_failure_behavior(substrait::Expression::Cast::FAILURE_BEHAVIOR_THROW_EXCEPTION);
        break;
      }
      case SIRIUS_EXPR_CALL: {
        if (node.function == SIRIUS_FN_COUNT || node.function == SIRIUS_FN_SUM)
          throw std::invalid_argument("Unsupported owner-thread scalar function");
        auto *call = out.mutable_scalar_function();
        call->set_function_reference(function(node.function));
        plan_type(*call->mutable_output_type(), node.type);
        arguments(node.arguments, *call, width, depth + 1);
        break;
      }
      default: throw std::invalid_argument("Unsupported owner-thread expression");
    }
  }

  template<class Function>
  void arguments(SiriusPlanExprs args, Function &out, size_t width, int depth)
  {
    if (args.count && !args.items) throw std::invalid_argument("Missing owner-thread function arguments");
    for (size_t i = 0; i < args.count; ++i)
      expression(args.items[i], *out.add_arguments()->mutable_value(), width, depth);
  }

  size_t read(const SiriusPlanRelation &node, substrait::ReadRel &out)
  {
    if (!scans_.empty()) throw std::invalid_argument("Owner-thread plans support one scan");
    const auto name = text(node.table);
    const auto *end = request_.tables + request_.table_count;
    const auto *table = std::find_if(request_.tables, end, [&](const SiriusOwnerTable &entry) {
      return name == entry.name;
    });
    if (table == end || !table->column_count)
      throw std::invalid_argument("Missing owner-thread source");
    OwnerScan scan{static_cast<size_t>(table - request_.tables), {}};
    if (node.column_count && !node.columns) throw std::invalid_argument("Missing owner-thread columns");
    for (size_t i = 0; i < node.column_count; ++i) {
      const auto name = text(node.columns[i]);
      const auto *last = table->columns + table->column_count;
      const auto *match = std::find_if(table->columns, last, [&](const SiriusOwnerColumn &field) {
        return name == field.name;
      });
      if (match == last) throw std::invalid_argument("Unknown owner-thread input column");
      const auto index = static_cast<uint32_t>(match - table->columns);
      if (std::find(scan.columns.begin(), scan.columns.end(), index) != scan.columns.end())
        throw std::invalid_argument("Duplicate owner-thread input column");
      scan.columns.push_back(index);
    }
    if (scan.columns.empty()) scan.columns.push_back(0);
    out.mutable_named_table()->add_names("sirius_stream_" + std::to_string(scans_.size()));
    auto *schema = out.mutable_base_schema();
    schema->mutable_struct_()->set_nullability(substrait::Type::NULLABILITY_REQUIRED);
    for (auto index : scan.columns) {
      const auto &column = table->columns[index];
      schema->add_names(column.name);
      read_type(*schema->mutable_struct_()->add_types(), column.format);
    }
    const auto width = scan.columns.size();
    scans_.push_back(std::move(scan));
    return width;
  }

  size_t relation(const SiriusPlanRelation *node, substrait::Rel &out, int depth)
  {
    if (!node || depth >= 128)
      throw std::invalid_argument("Invalid owner-thread relation");
    const auto exprs = node->expressions;
    if (exprs.count && !exprs.items) throw std::invalid_argument("Missing owner-thread expressions");
    switch (node->kind) {
      case SIRIUS_REL_READ: return read(*node, *out.mutable_read());
      case SIRIUS_REL_FILTER: {
        if (exprs.count != 1) throw std::invalid_argument("Invalid owner-thread filter condition");
        auto *filter = out.mutable_filter();
        const auto width = relation(node->input, *filter->mutable_input(), depth + 1);
        expression(exprs.items[0], *filter->mutable_condition(), width);
        return width;
      }
      case SIRIUS_REL_PROJECT: {
        auto *project = out.mutable_project();
        const auto width = relation(node->input, *project->mutable_input(), depth + 1);
        auto *emit = project->mutable_common()->mutable_emit();
        for (size_t i = 0; i < exprs.count; ++i) {
          expression(exprs.items[i], *project->add_expressions(), width);
          emit->add_output_mapping(width + i);
        }
        return exprs.count;
      }
      case SIRIUS_REL_AGGREGATE: {
        auto *aggregate = out.mutable_aggregate();
        const auto width = relation(node->input, *aggregate->mutable_input(), depth + 1);
        auto *grouping = aggregate->add_groupings();
        for (size_t i = 0; i < exprs.count; ++i) {
          expression(exprs.items[i], *aggregate->add_grouping_expressions(), width);
          grouping->add_expression_references(i);
        }
        if (node->measure_count && !node->measures)
          throw std::invalid_argument("Missing owner-thread aggregate measures");
        for (size_t i = 0; i < node->measure_count; ++i) {
          const auto &measure = node->measures[i];
          if (measure.function != SIRIUS_FN_COUNT && measure.function != SIRIUS_FN_SUM)
            throw std::invalid_argument("Owner-thread aggregates support COUNT and SUM");
          auto *fn = aggregate->add_measures()->mutable_measure();
          fn->set_phase(substrait::AGGREGATION_PHASE_INITIAL_TO_RESULT);
          fn->set_invocation(substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL);
          fn->set_function_reference(function(measure.function));
          plan_type(*fn->mutable_output_type(), measure.type);
          arguments(measure.arguments, *fn, width, 0);
        }
        return exprs.count + node->measure_count;
      }
    }
    throw std::invalid_argument("Unsupported owner-thread relation");
  }

  const SiriusOwnerRequest &request_;
  substrait::Plan plan_;
  std::map<SiriusPlanFunction, uint32_t> functions_;
  std::vector<OwnerScan> scans_;
};

} // namespace

OwnerPlan encode_owner_plan(const SiriusOwnerRequest &request)
{
  if (!request.plan || (request.parameter_count && !request.parameters) ||
      !request.tables || request.table_count == 0 || request.table_count > 64 ||
      request.output_columns == 0 || request.output_columns > 1024)
    throw std::invalid_argument("Invalid owner-thread query declaration");
  return Encoder(request).encode();
}

} // namespace sirius::exec::seekdb_connector
