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

#include <compare>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"

struct LanceBatch;
struct LanceDataset;
struct LanceScanner;
struct LanceFtsQueryContext;

namespace arrow {
class Schema;
} // namespace arrow

namespace doris {
class TFileScanRangeParams;
class TFileRangeDesc;
} // namespace doris

namespace doris::format::lance {

struct LanceDatasetDeleter {
    void operator()(LanceDataset* dataset) const;
};

struct LanceScannerDeleter {
    void operator()(LanceScanner* scanner) const;
};

struct LanceFtsQueryContextDeleter {
    void operator()(LanceFtsQueryContext* context) const;
};

struct LanceBatchDeleter {
    void operator()(LanceBatch* batch) const;
};

// Import the physical Arrow schema owned by a Lance dataset. The caller owns the resulting
// shared schema and may cache it for operations that need physical Arrow types.
Status import_lance_dataset_schema(LanceDataset* dataset, std::shared_ptr<arrow::Schema>* schema);

// A reader reuses one dataset. Old FEs send its URI and version on every range.
// The requested version (zero for latest) stays distinct from the version actually opened.
struct LanceDatasetKey {
    std::string uri;
    int64_t version = 0;
    std::map<std::string, std::string> storage_options;

    auto operator<=>(const LanceDatasetKey&) const = default;
    // Capture the first split's identity. Later splits must match it without changing the key.
    Status init_or_check_match(const TFileScanRangeParams& scan_params,
                               const TFileRangeDesc& range);
    Status require_fixed_version(std::string_view operation) const;
    // The null-terminated key/value pairs borrow this key's strings until open returns.
    Status storage_option_pointers(std::vector<const char*>* option_ptrs) const;
};

Status validate_dataset_params(const TFileScanRangeParams& scan_params);
std::string display_lance_uri(const std::string& uri);
bool lance_blob_storage_is_local(std::string_view uri);

// Copy and release lance-c's thread-local error message before returning a Doris status.
Status lance_error(std::string_view operation);

} // namespace doris::format::lance
