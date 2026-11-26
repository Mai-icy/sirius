/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#pragma once
#include "exec/streaming_fragment.hpp"
#include "sirius/ffi.hpp"

namespace duckdb { class Connection; }
namespace sirius::exec {
// Borrow the connection and plan lowerer for one synchronous transaction.
// The callback must not retain either argument or re-enter the Context.
struct context_access {
  using plan_lowerer = std::function<bound_plan(std::string const&)>;
  using operation = std::function<void(duckdb::Connection&, plan_lowerer const&)>;
  static void run(ffi::Context&, operation const&);
};
}  // namespace sirius::exec
