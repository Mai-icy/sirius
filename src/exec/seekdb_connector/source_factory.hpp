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
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/common/vector.hpp"
#include "external_arrow_binding.hpp"
#include "helper/logical_type.hpp"
#include "planner/connector_registry.hpp"

#include <map>

namespace sirius::exec::seekdb_connector {
inline constexpr char kArrowScanFunction[] = "seekdb_scan";

struct arrow_scan_input {
  std::vector<std::string> names;
  duckdb::vector<sirius::logical_type> types;
  std::shared_ptr<external_arrow_binding> source;
};

class arrow_scan_catalog final : public duckdb::ClientContextState {
public:
  static constexpr char key[] = "host_connector.arrow_scan_catalog";
  std::map<std::uint64_t, std::shared_ptr<const arrow_scan_input>> inputs;
};

duckdb::TableFunction arrow_scan_function();
void register_arrow_scan(duckdb::DatabaseInstance &db);
sirius::planner::connector arrow_scan_connector();
}
