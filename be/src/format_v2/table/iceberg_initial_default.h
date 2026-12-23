// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <vector>

#include "common/status.h"
#include "exprs/vexpr_fwd.h"

namespace doris::format {
struct ColumnDefinition;
}

namespace doris::format::iceberg {

// Attach typed initial defaults to a projected field and its descendants.
Status prepare_iceberg_initial_default_exprs(ColumnDefinition* column);

// The path starts at the first field absent from the data file. A null expression means the
// leaf is NULL regardless of the parent, so the caller can avoid reading the parent column.
Status build_iceberg_missing_key_default(const std::vector<ColumnDefinition>& path,
                                         bool require_complete_metadata, VExprSPtr* literal);

} // namespace doris::format::iceberg
