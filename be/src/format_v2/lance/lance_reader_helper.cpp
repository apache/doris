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

#include "format_v2/lance/lance_reader_helper.h"

#include <arrow/c/bridge.h>
#include <arrow/type.h>
#include <fmt/format.h>
#include <lance/lance.h>

#include <algorithm>
#include <cctype>
#include <limits>

#include "common/logging.h"
#include "format_v2/lance/lance_scan_types.h"
#include "gen_cpp/PlanNodes_types.h"

namespace doris::format::lance {

Status import_lance_dataset_schema(LanceDataset* dataset, std::shared_ptr<arrow::Schema>* schema) {
    DORIS_CHECK(dataset != nullptr);
    DORIS_CHECK(schema != nullptr);

    ArrowSchema arrow_schema {};
    if (lance_dataset_schema(dataset, &arrow_schema) != 0) {
        return lance_error("get Lance dataset schema");
    }
    auto imported_schema = arrow::ImportSchema(&arrow_schema);
    if (!imported_schema.ok()) {
        if (arrow_schema.release != nullptr) {
            arrow_schema.release(&arrow_schema);
        }
        return Status::InternalError("import Lance Arrow schema failed: {}",
                                     imported_schema.status().message());
    }
    *schema = std::move(imported_schema).ValueUnsafe();
    return Status::OK();
}

void LanceDatasetDeleter::operator()(LanceDataset* dataset) const {
    lance_dataset_close(dataset);
}

void LanceScannerDeleter::operator()(LanceScanner* scanner) const {
    lance_scanner_close(scanner);
}

void LanceFtsQueryContextDeleter::operator()(LanceFtsQueryContext* context) const {
    lance_fts_query_context_close(context);
}

void LanceBatchDeleter::operator()(LanceBatch* batch) const {
    lance_batch_free(batch);
}

Status LanceSplit::parse_fragment_ids_and_segment_uuids(const TLanceFileDesc& split_params) {
    fragment_ids.clear();
    index_segment_uuids.clear();
    if (split_params.__isset.fragment_ids) {
        fragment_ids.reserve(split_params.fragment_ids.size());
        for (const auto fragment_id : split_params.fragment_ids) {
            if (fragment_id < 0) {
                return Status::InvalidArgument("Lance fragment id must be non-negative: {}",
                                               fragment_id);
            }
            fragment_ids.emplace_back(static_cast<uint64_t>(fragment_id));
        }
    }
    if (!split_params.__isset.index_segment_uuids) {
        return Status::OK();
    }
    if (split_params.index_segment_uuids.size() > std::numeric_limits<size_t>::max() / UUID_SIZE) {
        return Status::InvalidArgument("too many Lance index segment UUIDs");
    }
    index_segment_uuids.reserve(split_params.index_segment_uuids.size() * UUID_SIZE);
    for (const auto& segment_uuid : split_params.index_segment_uuids) {
        if (segment_uuid.size() != UUID_SIZE) {
            return Status::InvalidArgument("Lance index segment UUID must contain 16 bytes, got {}",
                                           segment_uuid.size());
        }
        index_segment_uuids.insert(index_segment_uuids.end(), segment_uuid.begin(),
                                   segment_uuid.end());
    }
    return Status::OK();
}

Status LanceDatasetKey::storage_option_pointers(std::vector<const char*>* option_ptrs) const {
    DORIS_CHECK(option_ptrs != nullptr);
    option_ptrs->clear();
    option_ptrs->reserve(storage_options.size() * 2 + 1);
    for (const auto& [option_name, option_value] : storage_options) {
        // Both values cross a C-string boundary. Reject embedded NULs instead of silently opening
        // a different dataset configuration from the one validated and used by the FE.
        if (option_name.find('\0') != std::string::npos ||
            option_value.find('\0') != std::string::npos) {
            return Status::InvalidArgument(
                    "Lance storage option '{}' contains a NUL and cannot reach lance-c",
                    option_name.substr(0, option_name.find('\0')));
        }
        option_ptrs->emplace_back(option_name.c_str());
        option_ptrs->emplace_back(option_value.c_str());
    }
    option_ptrs->emplace_back(nullptr);
    return Status::OK();
}

Status lance_error(std::string_view operation) {
    const char* raw_message = lance_last_error_message();
    std::string message = raw_message == nullptr ? "" : raw_message;
    if (raw_message != nullptr) {
        lance_free_string(raw_message);
    }
    if (message.empty()) {
        message = fmt::format("error_code={}", static_cast<int>(lance_last_error_code()));
    }
    return Status::InternalError("{} failed: {}", operation, message);
}

namespace {
bool has_dataset_identity(const TFileScanRangeParams& scan_params) {
    return scan_params.__isset.lance_scan_params &&
           (scan_params.lance_scan_params.__isset.dataset_uri ||
            scan_params.lance_scan_params.__isset.version);
}

template <typename Params>
Status validate_identity(const Params& params) {
    if (!params.__isset.dataset_uri || params.dataset_uri.empty() ||
        params.dataset_uri.find('\0') != std::string::npos || !params.__isset.version ||
        params.version < 0) {
        return Status::InvalidArgument(
                "Lance scans require a dataset URI and a non-negative version in TLanceScanParams");
    }
    return Status::OK();
}
} // namespace

Status validate_dataset_params(const TFileScanRangeParams& scan_params) {
    // Both fields absent means the reader must resolve the legacy range at split time.
    return has_dataset_identity(scan_params) ? validate_identity(scan_params.lance_scan_params)
                                             : Status::OK();
}

Status LanceDatasetKey::init_or_check_match(const TFileScanRangeParams& scan_params,
                                            const TFileRangeDesc& range) {
    const auto& lance_scan_params = scan_params.lance_scan_params;
    const bool use_legacy_range = !has_dataset_identity(scan_params);
    const auto& split_params = range.table_format_params.lance_params;
    if (use_legacy_range) {
        if (!range.__isset.table_format_params || !range.table_format_params.__isset.lance_params ||
            !split_params.__isset.dataset_uri || !split_params.__isset.version) {
            return Status::InvalidArgument("Old FE Lance split has no dataset URI or version");
        }
        RETURN_IF_ERROR(validate_identity(split_params));
    } else {
        RETURN_IF_ERROR(validate_identity(lance_scan_params));
    }
    const auto& requested_uri =
            use_legacy_range ? split_params.dataset_uri : lance_scan_params.dataset_uri;
    const auto requested_version =
            use_legacy_range ? split_params.version : lance_scan_params.version;
    const bool has_storage_options = scan_params.__isset.lance_scan_params &&
                                     lance_scan_params.__isset.lance_storage_options;
    if (uri.empty()) {
        uri = requested_uri;
        version = requested_version;
        if (has_storage_options) {
            storage_options = lance_scan_params.lance_storage_options;
        }
    } else if (uri != requested_uri || version != requested_version ||
               (has_storage_options ? storage_options != lance_scan_params.lance_storage_options
                                    : !storage_options.empty())) {
        return Status::InvalidArgument(
                "Lance reader cannot mix dataset snapshots or storage options");
    }
    return Status::OK();
}

Status LanceDatasetKey::require_fixed_version(std::string_view operation) const {
    if (version <= 0) {
        return Status::InvalidArgument(
                "Lance {} requires a fixed positive dataset version, but got {}", operation,
                version);
    }
    return Status::OK();
}

// A dataset URI without its query string or a password in its user information, either of which
// may carry credentials, for errors and profiles. A user part without a password stays: Azure
// URIs name the container there (abfss://container@account...).
std::string display_lance_uri(const std::string& uri) {
    std::string display = uri.substr(0, uri.find('?'));
    const auto authority = display.find("://");
    if (authority != std::string::npos) {
        const auto start = authority + 3;
        const auto at = display.find('@', start);
        const auto colon = display.find(':', start);
        if (at != std::string::npos && at < display.find('/', start) && colon < at) {
            display.erase(start, at + 1 - start);
        }
    }
    return display;
}

bool lance_blob_storage_is_local(std::string_view uri) {
    const auto end = uri.find("://");
    if (end == std::string_view::npos || end == 0) {
        return true;
    }
    std::string scheme(uri.substr(0, end));
    std::ranges::transform(scheme, scheme.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return scheme == "file" || scheme == "memory";
}

} // namespace doris::format::lance
