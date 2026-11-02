/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "op/scan/arrow/arrow_batch_producer.hpp"

namespace sirius::exec {
// Query-local trusted binding. Source schema and snapshot identity are fixed
// before lowering; produced batches cannot replace either of them.
struct external_arrow_binding {
  op::scan::materialization_program program;
  std::shared_ptr<op::scan::arrow_push_queue> producer;
  std::shared_ptr<scan_manager::preparation_admission> admission;
  std::shared_ptr<std::string const> snapshot;
  bool used = false;
};
}  // namespace sirius::exec
