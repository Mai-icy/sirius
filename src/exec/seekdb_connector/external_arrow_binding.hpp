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

#include "op/scan/arrow/arrow_batch_producer.hpp"

namespace sirius::exec::seekdb_connector {
// Query-local trusted binding. Source schema and snapshot identity are fixed
// before lowering; produced batches cannot replace either of them.
struct external_arrow_binding {
  sirius::op::scan::materialization_program program;
  std::shared_ptr<sirius::op::scan::arrow_batch_producer> producer;
  std::shared_ptr<std::string const> snapshot;
  std::string checkpoint_identity;
  std::vector<std::size_t> checkpoint_column_ids;
  bool used = false;
};
} // namespace sirius::exec::seekdb_connector
