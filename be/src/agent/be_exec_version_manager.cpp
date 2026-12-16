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

#include "agent/be_exec_version_manager.h"

#include "common/exception.h"

namespace doris {

namespace {

int get_function_version(const std::map<std::string, std::set<int>>& function_versions,
                         int be_exec_version, const std::string& function_name) {
    auto it = function_versions.find(function_name);
    if (it == function_versions.end()) {
        // 0 means no version-specific behavior is registered.
        return 0;
    }

    auto version_it = it->second.lower_bound(be_exec_version);
    if (version_it == it->second.end()) {
        return 0;
    }

    return *version_it;
}

} // namespace

Status BeExecVersionManager::check_be_exec_version(int be_exec_version) {
    if (be_exec_version > max_be_exec_version || be_exec_version < min_be_exec_version) {
        return Status::InternalError(
                "Received be_exec_version is not supported, be_exec_version={}, "
                "min_be_exec_version={}, max_be_exec_version={}, maybe due to FE version not "
                "match with BE.",
                be_exec_version, min_be_exec_version, max_be_exec_version);
    }
    return Status::OK();
}

int BeExecVersionManager::get_function_compatibility(int be_exec_version,
                                                     std::string function_name) {
    check_function_restriction(be_exec_version, function_name);
    return get_function_version(_function_change_map, be_exec_version, function_name);
}

int BeExecVersionManager::get_function_alternative(int be_exec_version, std::string function_name) {
    return get_function_version(_function_alternative_map, be_exec_version, function_name);
}

void BeExecVersionManager::check_function_restriction(int be_exec_version,
                                                      const std::string& function_name) {
    auto it = _function_restrict_map.find(function_name);
    if (it != _function_restrict_map.end() && be_exec_version < it->second) {
        throw Exception(Status::InternalError(
                "function {} does not support be exec versions before {}, input_be_exec_version={}",
                function_name, it->second, be_exec_version));
    }
}

void BeExecVersionManager::check_function_compatibility(int current_be_exec_version,
                                                        int data_be_exec_version,
                                                        std::string function_name) {
    if (get_function_compatibility(current_be_exec_version, function_name) ==
        get_function_compatibility(data_be_exec_version, function_name)) {
        return;
    }

    throw Exception(Status::InternalError(
            "agg state data with {} is not supported, "
            "current_be_exec_version={}, data_be_exec_version={}, need to rebuild the data "
            "or set the be_exec_version={} in fe.conf temporary",
            function_name, current_be_exec_version, data_be_exec_version, data_be_exec_version));
}

/**
 * When we have some breaking change for execute engine, we should update be_exec_version.
 * NOTICE: The change could only be dont in X.Y.0 version. and if you introduced new version number N,
 *  remember remove version N-1's all REUSEABLE changes in master branch only. REUSEABLE means scalar or agg functions' replacement.
 *  If not, the old replacement will happens in the new version which is wrong.
 *
 * 0: not contain be_exec_version.
 * 1: start from doris 1.2.0
 *    a. remove ColumnString terminating zero.
 *    b. runtime filter use new hash method.
 * 2: start from doris 2.0.0
 *    a. function month/day/hour/minute/second's return type is changed to smaller type.
 *    b. in order to solve agg of sum/count is not compatibility during the upgrade process
 *    c. change the string hash method in runtime filter
 *    d. elt function return type change to nullable(string)
 *    e. add repeat_max_num in repeat function
 * 3: start from doris 2.0.0 (by some mistakes)
 *    a. aggregation function do not serialize bitmap to string.
 *    b. support window funnel mode.
 * 4: start from doris 2.1.0
 *    a. ignore this line, window funnel mode should be enabled from 2.0.
 *    b. array contains/position/countequal function return nullable in less situations.
 *    c. cleared old version of Version 2.
 *    d. unix_timestamp function support timestamp with float for datetimev2, and change nullable mode.
 *    e. change shuffle serialize/deserialize way 
 *    f. shrink some function's nullable mode.
 *    g. do local merge of remote runtime filter
 *    h. "now": ALWAYS_NOT_NULLABLE -> DEPEND_ON_ARGUMENTS
 *
 * 5: start from doris 3.0.0
 *    a. change some agg function nullable property: PR #37215
 *
 * 6: start from doris 3.0.1 and 2.1.6
 *    a. change the impl of percentile (need fix)
 *    b. clear old version of version 3->4
 *    c. change FunctionIsIPAddressInRange from AlwaysNotNullable to DependOnArguments
 *    d. change variant serde to fix PR #38413
 *
 * 7: start from doris 3.0.2
 *    a. window funnel logic change
 *    b. support const column in serialize/deserialize function: PR #41175
 */

// /////////////////////////////////////////////////////////////////////////////
// ATTN: !!! BE EXEC VERSION IS A VERY SENSITIVE COMPATIBILITY FIELD !!!
// 1. We should avoid abusing be_exec_version, especially not using it to handle
//    compatibility issues of functions (use function aliases for that instead).
// 2. Do not fork versions in past releases; all new be exec versions should
//    first go into master before entering new release versions.
// !!! DO NOT CHANGE IT UNLESS YOU ARE 100% SURE WHAT YOU ARE DOING !!!
// /////////////////////////////////////////////////////////////////////////////

// 10: start from doris 4.0.3
//   a. use new fixed object serialization way.
// 11: start from master
//   a. enforce Iceberg SQL MERGE cardinality only when every executing BE supports it.
// 12: start from master
//   a. support Variant columns and delete-only writer omission in Iceberg SQL MERGE.
// 13: start from master
//   a. support strict ownership hash routing for external table sink writers.
//   b. support Paimon default fixed-bucket routing in the external sink exchange.
// 14: start from master
//   a. support TIMESTAMP_NS in Thrift descriptors and PBlock exchange.
// 15: start from master
//   a. distinguish Hive OpenCSVSerde row semantics from generic CSV decoding during upgrades.
// 16: start from master
//   a. support Paimon table writes.
// 17: start from master
//   a. use exact logical frames for map_agg_v2 aggregate state serialization.
// 18: start from master
//   a. support Iceberg partition transform routing in the external sink exchange.
// 19: start from master
//   a. support hashing VARBINARY values in a shuffle or partition exchange.
// 20: start from master
//   a. read Lance dataset row locations (ROW_VERSION::LANCE_DATASET_ROW_ID) in Top-N lazy
//      materialization; an older BE reads them as file-local row locations and fetches wrong rows.

// 21: native nullable intermediate columns for both unary and variadic aggregation.
//     Persisted nullable AGG_STATE keeps its String column representation and reads legacy bytes.
// 22: pack fixed-width MIN/MAX/ANY and AVG intermediate columns. AGG_STATE keeps its layout.
const int BeExecVersionManager::max_be_exec_version = USE_PACKED_AGGREGATE_STATES_VERSION;
const int BeExecVersionManager::min_be_exec_version = 0;
std::map<std::string, std::set<int>> BeExecVersionManager::_function_change_map {};
std::map<std::string, std::set<int>> BeExecVersionManager::_function_alternative_map {};
std::map<std::string, int> BeExecVersionManager::_function_restrict_map;
} // namespace doris
