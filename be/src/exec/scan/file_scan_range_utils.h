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

#include "common/status.h"
#include "gen_cpp/PlanNodes_types.h"
#include "util/private_rpc_tls.h"

namespace doris {

// Return only static classifications: malformed wire payloads must not enter error messages.
inline const char* file_encryption_validation_error(const TFileEncryptionInfo& info) {
    if (!info.__isset.version) {
        return "File encryption [INVALID_DESCRIPTOR]";
    }
    if (info.version != 1 && info.version != 2) {
        return "File encryption [UNSUPPORTED_VERSION]";
    }
    const auto length = info.key.size();
    if (!info.__isset.key || (length != 16 && length != 24 && length != 32) ||
        !info.__isset.aad_prefix || info.aad_prefix.size() > 65536) {
        return "File encryption [INVALID_DESCRIPTOR]";
    }
    if (info.__isset.column_keys) {
        if (info.version != 2 || info.column_keys.size() > 65536) {
            return "File encryption [INVALID_COLUMN_KEYS]";
        }
        for (const auto& [ordinal, key] : info.column_keys) {
            if (ordinal < 0 || (ordinal & 65535) > 32767 ||
                (key.size() != 16 && key.size() != 24 && key.size() != 32)) {
                return "File encryption [INVALID_COLUMN_KEYS]";
            }
        }
    }
    return nullptr;
}

inline bool is_file_encryption_format(TFileFormatType::type format) {
    return format == TFileFormatType::FORMAT_PARQUET_PME ||
           format == TFileFormatType::FORMAT_ORC_ENCRYPTED_DELETES;
}

inline Status validate_file_scan_support(const TFileScanRangeParams& params,
                                         const TFileRangeDesc* range = nullptr) {
    const auto format = range != nullptr && range->__isset.format_type ? range->format_type
                                                                       : params.format_type;
    // Deprecated table markers must never fall through to plain file reads: that would lose
    // Hive transaction visibility and LakeSoul merge semantics, including in metadata counts.
    auto validate_table = [format](const TTableFormatFileDesc& table) -> Status {
        if (table.table_format_type == "transactional_hive") {
            return Status::NotSupported("Hive transactional table reads are no longer supported");
        }
        if (table.table_format_type == "lakesoul") {
            return Status::NotSupported("LakeSoul reads are no longer supported");
        }
        if (table.__isset.iceberg_params) {
            const auto& iceberg = table.iceberg_params;
            bool encrypted = iceberg.__isset.encryption_info;
            if (encrypted && format == TFileFormatType::FORMAT_ORC_ENCRYPTED_DELETES) {
                return Status::NotSupported("File encryption [UNSUPPORTED_FILE_FORMAT]");
            }
            if (encrypted) {
                if (const auto* error = file_encryption_validation_error(iceberg.encryption_info)) {
                    return Status::InvalidArgument(error);
                }
            }
            if (iceberg.__isset.delete_files) {
                for (const auto& file : iceberg.delete_files) {
                    if (file.__isset.encryption_info) {
                        if (const auto* error =
                                    file_encryption_validation_error(file.encryption_info)) {
                            return Status::InvalidArgument(error);
                        }
                        encrypted = true;
                    }
                }
            }
            // A plaintext data file can have encrypted deletes. Older readers ignore optional keys,
            // so every such range must use the explicit native-encryption wire format.
            if (encrypted && !is_file_encryption_format(format)) {
                return Status::NotSupported("File encryption [READ_UNAVAILABLE]");
            }
        }
        return Status::OK();
    };
    if (params.__isset.table_format_params) {
        RETURN_IF_ERROR(validate_table(params.table_format_params));
    }
    if (range != nullptr && range->__isset.table_format_params) {
        RETURN_IF_ERROR(validate_table(range->table_format_params));
    }
    if (is_file_encryption_format(format) && !rpc_tls::supports_native_file_encryption()) {
        return Status::NotSupported("File encryption [READ_UNAVAILABLE]");
    }
    if (format == TFileFormatType::FORMAT_AVRO) {
        return Status::NotSupported("Avro file reads are no longer supported");
    }
    return Status::OK();
}

inline bool can_ignore_not_found_file(const TFileRangeDesc& range, bool ignore_not_found) {
    // Iceberg ranges belong to a committed snapshot, not a stale directory listing. Skipping a
    // missing data or delete file would silently return an incomplete or incorrect snapshot.
    return ignore_not_found && !(range.__isset.table_format_params &&
                                 range.table_format_params.table_format_type == "iceberg");
}

} // namespace doris
