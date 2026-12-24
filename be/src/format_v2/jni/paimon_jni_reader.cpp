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

#include "format_v2/jni/paimon_jni_reader.h"

#include <string_view>

#include "core/block/block.h"
#include "core/data_type/data_type_file.h"
#include "format_v2/paimon/paimon_file_column_builder.h"
#include "format_v2/predicate_snapshot.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "util/string_util.h"
#include "util/uid_util.h"

namespace doris::format::paimon {
namespace {

constexpr char PAIMON_SPLIT[] = "paimon_split";
constexpr char PAIMON_PREDICATE[] = "paimon_predicate";
constexpr char SERIALIZED_TABLE[] = "serialized_table";
constexpr char SERIALIZED_TABLE_CACHE_KEY[] = "serialized_table_cache_key";
constexpr char PAIMON_BLOB_MAX_SIZE[] = "paimon_blob_max_size";
constexpr std::string_view PAIMON_OPTION_PREFIX = "paimon.";
constexpr std::string_view HADOOP_OPTION_PREFIX = "hadoop.";
constexpr std::string_view DORIS_ENABLE_JNI_IO_MANAGER = "jni.enable_jni_io_manager";
constexpr std::string_view DORIS_JNI_IO_MANAGER_TMP_DIR = "jni.io_manager.tmp_dir";
constexpr std::string_view PAIMON_JNI_SCANNER_IO_TMP_DIR = "paimon_jni_scanner_io_tmp";
constexpr std::string_view VARIANT_ACCESS_PATH_PREFIX = "variant_access_path.";

const std::string* get_paimon_predicate(const TFileScanRangeParams* scan_params,
                                        const TPaimonFileDesc& paimon_params) {
    if (scan_params != nullptr && scan_params->__isset.paimon_predicate &&
        !scan_params->paimon_predicate.empty()) {
        return &scan_params->paimon_predicate;
    }
    if (paimon_params.__isset.paimon_predicate && !paimon_params.paimon_predicate.empty()) {
        return &paimon_params.paimon_predicate;
    }
    return nullptr;
}

} // namespace

Status PaimonJniReader::validate_scan_range(const TFileRangeDesc& range) const {
    if (!range.__isset.table_format_params) {
        return Status::InternalError("missing table_format_params for paimon jni reader");
    }
    if (!range.table_format_params.__isset.paimon_params) {
        return Status::InternalError("missing paimon_params for paimon jni reader");
    }
    if (!range.table_format_params.paimon_params.__isset.paimon_split ||
        range.table_format_params.paimon_params.paimon_split.empty()) {
        return Status::InternalError(
                "missing paimon_split for paimon jni reader, possibly caused by FE/BE protocol "
                "mismatch");
    }
    if (range.table_format_params.paimon_params.__isset.reader_type &&
        range.table_format_params.paimon_params.reader_type != TPaimonReaderType::PAIMON_JNI) {
        return Status::InternalError(
                "invalid reader_type for paimon jni reader, possibly caused by FE/BE protocol "
                "mismatch");
    }
    if (_scan_params == nullptr || !_scan_params->__isset.serialized_table ||
        _scan_params->serialized_table.empty()) {
        return Status::InternalError(
                "missing serialized_table for paimon jni reader, possibly caused by FE/BE "
                "protocol mismatch");
    }
    if (get_paimon_predicate(_scan_params, range.table_format_params.paimon_params) == nullptr) {
        return Status::InternalError(
                "missing paimon_predicate for paimon jni reader, possibly caused by FE/BE "
                "protocol mismatch");
    }
    return Status::OK();
}

Jni::PluginRef PaimonJniReader::plugin_ref() const {
    return Jni::plugin::PAIMON_SCANNER;
}

Status PaimonJniReader::build_scanner_params(std::map<std::string, std::string>* params) const {
    DORIS_CHECK(params != nullptr);
    DORIS_CHECK(_scan_params != nullptr);
    params->clear();

    const auto& paimon_params = _current_range.table_format_params.paimon_params;
    const auto* paimon_predicate = get_paimon_predicate(_scan_params, paimon_params);
    DORIS_CHECK(paimon_predicate != nullptr);
    (*params)[PAIMON_SPLIT] = paimon_params.paimon_split;
    // Java executes this optional copy before producing a block. Scanner still owns
    // the full query filters, including the rows needed to validate lambda inputs.
    if (!_predicate_snapshot->scanner_only()) {
        (*params)[PAIMON_PREDICATE] = *paimon_predicate;
    }
    (*params)[SERIALIZED_TABLE] = _scan_params->serialized_table;
    // if old Version FE not have set it, generate uuid in BE, so no need to compatible
    (*params)[SERIALIZED_TABLE_CACHE_KEY] =
            _scan_params->__isset.serialized_table_cache_key &&
                            !_scan_params->serialized_table_cache_key.empty()
                    ? _scan_params->serialized_table_cache_key
                    : generate_uuid_string();
    (*params)[PAIMON_BLOB_MAX_SIZE] = std::to_string(
            _runtime_state != nullptr ? _runtime_state->query_options().paimon_blob_max_size
                                      : TQueryOptions().paimon_blob_max_size);

    if (_scan_params->__isset.paimon_options && !_scan_params->paimon_options.empty()) {
        for (const auto& kv : _scan_params->paimon_options) {
            (*params)[std::string(PAIMON_OPTION_PREFIX) + kv.first] = kv.second;
        }
    } else if (paimon_params.__isset.paimon_options) {
        // Rolling upgrades can pair this BE with an older FE that only sends options per split.
        for (const auto& kv : paimon_params.paimon_options) {
            (*params)[std::string(PAIMON_OPTION_PREFIX) + kv.first] = kv.second;
        }
    }
    const std::string enable_io_manager_key =
            std::string(PAIMON_OPTION_PREFIX) + std::string(DORIS_ENABLE_JNI_IO_MANAGER);
    const std::string io_manager_tmp_dir_key =
            std::string(PAIMON_OPTION_PREFIX) + std::string(DORIS_JNI_IO_MANAGER_TMP_DIR);
    auto enable_io_manager_it = params->find(enable_io_manager_key);
    if (enable_io_manager_it != params->end() && iequal(enable_io_manager_it->second, "true") &&
        params->find(io_manager_tmp_dir_key) == params->end()) {
        DORIS_CHECK(_runtime_state != nullptr);
        // Keep Format V2 consistent with the legacy JNI path. Paimon creates and
        // removes its own paimon-* child directory under these Doris storage-root scoped
        // parent directories.
        (*params)[io_manager_tmp_dir_key] =
                build_default_io_manager_tmp_dirs(_runtime_state->exec_env()->store_paths());
    }
    if (_scan_params->__isset.properties && !_scan_params->properties.empty()) {
        for (const auto& kv : _scan_params->properties) {
            (*params)[std::string(HADOOP_OPTION_PREFIX) + kv.first] = kv.second;
        }
    } else if (paimon_params.__isset.hadoop_conf) {
        for (const auto& kv : paimon_params.hadoop_conf) {
            (*params)[std::string(HADOOP_OPTION_PREFIX) + kv.first] = kv.second;
        }
    }
    for (size_t column_idx = 0; column_idx < _projected_columns.size(); ++column_idx) {
        const auto& access_paths = _projected_columns[column_idx].variant_access_paths;
        for (size_t path_idx = 0; path_idx < access_paths.size(); ++path_idx) {
            (*params)[std::string(VARIANT_ACCESS_PATH_PREFIX) + std::to_string(column_idx) + "." +
                      std::to_string(path_idx)] =
                    JniDataBridge::encode_schema_values(access_paths[path_idx]);
        }
    }
    // TODO: Remove legacy split-level paimon_predicate, paimon_options and hadoop_conf from thrift
    // after the minimum supported FE always sends their scan-level replacements.
    return Status::OK();
}

Status PaimonJniReader::finalize_jni_block(Block* jni_block, Block* output_block, size_t* rows) {
    const auto& split = _current_range.table_format_params.paimon_params;
    if (split.__isset.blob_read_source_id) {
        if (split.blob_read_source_id <= 0) {
            return Status::InvalidArgument("Invalid Paimon FILE read source ID");
        }
        // This Java batch belongs to _current_range. Bind before base finalization evaluates
        // FL_GET_BINARY conjuncts or moves the values into a block shared with other splits.
        for (size_t i = 0; i < jni_columns().size(); ++i) {
            if (contains_file_type(jni_columns()[i].output_type)) {
                RETURN_IF_ERROR(bind_paimon_file_references(
                        &jni_block->get_by_position(i).column,
                        static_cast<uint32_t>(split.blob_read_source_id)));
            }
        }
    }
    return JniTableReader::finalize_jni_block(jni_block, output_block, rows);
}

std::string PaimonJniReader::build_default_io_manager_tmp_dirs(
        const std::vector<StorePath>& store_paths) {
    std::vector<std::string> tmp_dirs;
    tmp_dirs.reserve(store_paths.size());
    for (const auto& store_path : store_paths) {
        tmp_dirs.push_back(store_path.path + "/" + std::string(PAIMON_JNI_SCANNER_IO_TMP_DIR));
    }
    DORIS_CHECK(!tmp_dirs.empty());
    return join(tmp_dirs, ":");
}

} // namespace doris::format::paimon
