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

#include <sirius-c/context/seekdb_owner.h>

#include <string>
#include <vector>

namespace sirius::exec::seekdb_connector {

struct OwnerScan {
  size_t table;
  std::vector<uint32_t> columns;
};

struct OwnerPlan {
  std::string substrait;
  std::vector<OwnerScan> scans;
};

OwnerPlan encode_owner_plan(const SiriusOwnerRequest &request);

} // namespace sirius::exec::seekdb_connector
