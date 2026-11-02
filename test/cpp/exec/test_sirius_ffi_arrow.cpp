/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#include "sirius/ffi.hpp"

#include <catch.hpp>
#include <duckdb/common/arrow/arrow.hpp>
#include <substrait/plan.pb.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <memory>
#include <source_location>
#include <vector>

namespace {
std::string config_path()
{
  return (std::filesystem::path(std::source_location::current().file_name()).parent_path() /
          "../scan/memory.yaml")
    .string();
}

// No DuckDB table or file is created by these fixtures. Arrow buffers belong
// entirely to the embedding host and may outlive its next() callback.
struct integer_batch {
  ArrowSchema root{}, column{};
  ArrowArray array{}, values{};
  ArrowSchema* schemas[1]{&column};
  ArrowArray* arrays[1]{&values};
  const void* root_buffers[1]{nullptr};
  const void* buffers[2]{nullptr, nullptr};
  std::vector<int64_t> data;
  explicit integer_batch(std::vector<int64_t> input) : data(std::move(input))
  {
    root.format     = "+s";
    root.n_children = 1;
    root.children   = schemas;
    root.release    = [](ArrowSchema* s) { s->release = nullptr; };
    column.format   = "l";
    column.name     = "a";
    column.flags    = ARROW_FLAG_NULLABLE;
    column.release  = root.release;
    array.length = values.length = data.size();
    array.n_buffers              = 1;
    array.buffers                = root_buffers;
    array.n_children             = 1;
    array.children               = arrays;
    array.release                = [](ArrowArray* a) { a->release = nullptr; };
    values.n_buffers             = 2;
    values.buffers               = buffers;
    values.release               = array.release;
    buffers[1]                   = data.data();
  }
};

sirius::ffi::ArrowInput input(uint64_t id, std::vector<std::vector<int64_t>> batches)
{
  auto data    = std::make_shared<std::vector<std::vector<int64_t>>>(std::move(batches));
  auto index   = std::make_shared<size_t>(0);
  auto stopped = std::make_shared<std::atomic<bool>>(false);
  sirius::ffi::ArrowInput result;
  result.id                = id;
  result.names             = {"a"};
  result.types             = {"BIGINT"};
  result.snapshot_identity = "host-test-transaction-1";
  result.max_batch_rows    = 64;
  result.max_batch_bytes   = 65536;
  result.next              = [=]() -> sirius::ffi::ArrowBatch {
    if (*stopped || *index == data->size()) return {};
    auto owner = std::make_shared<integer_batch>((*data)[(*index)++]);
    return {reinterpret_cast<uintptr_t>(&owner->root),
            reinterpret_cast<uintptr_t>(&owner->array),
            owner,
            sizeof(integer_batch) + owner->data.capacity() * sizeof(int64_t)};
  };
  result.cancel = [=] { *stopped = true; };
  return result;
}

void read(substrait::Rel* rel, uint64_t id)
{
  rel->mutable_read()->mutable_named_table()->add_names("sirius_stream_" + std::to_string(id));
}

void field(substrait::Expression* expression, int i)
{
  expression->mutable_selection()->mutable_direct_reference()->mutable_struct_field()->set_field(i);
  expression->mutable_selection()->mutable_root_reference();
}

std::string plan(bool count = false, bool join = false)
{
  substrait::Plan p;
  auto* root = p.add_relations()->mutable_root();
  root->add_names(count ? "n" : "a");
  auto* rel = root->mutable_input();
  if (count) {
    auto* fn = p.add_extensions()->mutable_extension_function();
    fn->set_function_anchor(1);
    fn->set_name("count");
    auto* agg = rel->mutable_aggregate();
    agg->add_groupings();
    auto* measure = agg->add_measures()->mutable_measure();
    measure->set_function_reference(1);
    measure->set_phase(substrait::AGGREGATION_PHASE_INITIAL_TO_RESULT);
    measure->set_invocation(
      substrait::AggregateFunction_AggregationInvocation_AGGREGATION_INVOCATION_ALL);
    measure->mutable_output_type()->mutable_i64()->set_nullability(
      substrait::Type_Nullability_NULLABILITY_REQUIRED);
    rel = agg->mutable_input();
  }
  if (join) {
    auto* fn = p.add_extensions()->mutable_extension_function();
    fn->set_function_anchor(2);
    fn->set_name("equal");
    auto* j = rel->mutable_join();
    j->set_type(substrait::JoinRel_JoinType_JOIN_TYPE_INNER);
    read(j->mutable_left(), 0);
    read(j->mutable_right(), 1);
    auto* eq = j->mutable_expression()->mutable_scalar_function();
    eq->set_function_reference(2);
    field(eq->add_arguments()->mutable_value(), 0);
    field(eq->add_arguments()->mutable_value(), 1);
    eq->mutable_output_type()->mutable_bool_()->set_nullability(
      substrait::Type_Nullability_NULLABILITY_NULLABLE);
  } else {
    read(rel, 0);
  }
  return p.SerializeAsString();
}

std::vector<int64_t> execute(sirius::ffi::Context& context,
                             std::string const& bytes,
                             std::vector<sirius::ffi::ArrowInput> sources)
{
  ArrowArrayStream stream{};
  struct guard {
    ArrowArrayStream& s;
    ~guard()
    {
      if (s.release) s.release(&s);
    }
  } cleanup{stream};
  context.execute_substrait_arrow(bytes, std::move(sources), reinterpret_cast<uintptr_t>(&stream));
  std::vector<int64_t> result;
  while (true) {
    ArrowArray batch{};
    REQUIRE(stream.get_next(&stream, &batch) == 0);
    if (!batch.release) break;
    auto const& col = *batch.children[0];
    auto* values    = static_cast<int64_t const*>(col.buffers[1]);
    for (int64_t i = 0; i < col.length; ++i)
      result.push_back(values[col.offset + i]);
    batch.release(&batch);
  }
  std::sort(result.begin(), result.end());
  return result;
}
}  // namespace

TEST_CASE("FFI bounded Arrow reads stream through GPU scan", "[isolated_context][ffi_arrow]")
{
  auto context = sirius::ffi::make_context_from_config(config_path());
  CHECK(execute(*context, plan(), {input(0, {{1, 2}, {3}, {4, 5}})}) ==
        std::vector<int64_t>{1, 2, 3, 4, 5});
  CHECK(execute(*context, plan(true), {input(0, {{1, 2}, {3}, {4, 5}})}) ==
        std::vector<int64_t>{5});
  CHECK(execute(*context, plan(true), {input(0, {})}) == std::vector<int64_t>{0});
  CHECK(execute(*context,
                plan(true, true),
                {input(0, {{1, 2}, {2, 3}}), input(1, {{2}, {2, 4}})}) == std::vector<int64_t>{4});
  substrait::Plan anti;
  REQUIRE(anti.ParseFromString(plan(true, true)));
  auto* join = anti.mutable_relations(0)
                 ->mutable_root()
                 ->mutable_input()
                 ->mutable_aggregate()
                 ->mutable_input()
                 ->mutable_join();
  join->set_type(substrait::JoinRel_JoinType_JOIN_TYPE_LEFT_ANTI);
  CHECK(execute(*context, anti.SerializeAsString(), {input(0, {{1, 2, 3}}), input(1, {{2, 4}})}) ==
        std::vector<int64_t>{2});
  join->set_type(substrait::JoinRel_JoinType_JOIN_TYPE_RIGHT_ANTI);
  CHECK(execute(*context, anti.SerializeAsString(), {input(0, {{1, 2, 3}}), input(1, {{2, 4}})}) ==
        std::vector<int64_t>{1});
  substrait::Plan limited;
  auto* root = limited.add_relations()->mutable_root();
  root->add_names("a");
  auto* fetch = root->mutable_input()->mutable_fetch();
  read(fetch->mutable_input(), 0);
  fetch->mutable_count_expr()->mutable_literal()->set_i64(1);
  fetch->mutable_offset_expr()->mutable_literal()->set_i64(1);
  CHECK(execute(*context, limited.SerializeAsString(), {input(0, {{11, 22, 33}})}) ==
        std::vector<int64_t>{22});
}

TEST_CASE("FFI Arrow failures cancel readers and allow another query",
          "[isolated_context][ffi_arrow]")
{
  auto context = sirius::ffi::make_context_from_config(config_path());
  auto unused  = input(1, {{8}});
  auto called  = std::make_shared<std::atomic<bool>>(false);
  unused.next  = [=]() -> sirius::ffi::ArrowBatch {
    *called = true;
    throw std::runtime_error("unused");
  };
  REQUIRE_THROWS(execute(*context, plan(), {input(0, {{1}}), unused}));
  CHECK_FALSE(*called);
  auto other_snapshot              = input(1, {{8}});
  other_snapshot.snapshot_identity = "other-transaction";
  REQUIRE_THROWS(execute(*context, plan(true, true), {input(0, {{1}}), other_snapshot}));
  auto broken = input(0, {});
  broken.next = []() -> sirius::ffi::ArrowBatch { throw std::runtime_error("host reader failed"); };
  REQUIRE_THROWS_WITH(execute(*context, plan(true), {broken}),
                      Catch::Matchers::ContainsSubstring("host reader failed"));
  auto drift  = input(0, {{1}});
  drift.types = {"DOUBLE"};
  REQUIRE_THROWS(execute(*context, plan(), {drift}));
  CHECK(execute(*context, plan(true), {input(0, {{1, 2}})}) == std::vector<int64_t>{2});
}
