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

#include <cstdint>
#include <memory>
#include <span>
#include <string_view>

#include "common/status.h"

namespace arrow {
class Array;
}

namespace doris {
class IColumn;
}

namespace doris::format::lance {

// Append logical FILE references. A zero external length stays NULL until FL_GET_BINARY
// resolves a handle. The URI is for display, the source ID and row ID locate the content.
Status append_lance_blob_descriptors(const std::shared_ptr<arrow::Array>& descriptors,
                                     std::span<const uint64_t> row_ids,
                                     std::string_view column_name, uint32_t source_id,
                                     IColumn& output_column);

} // namespace doris::format::lance
