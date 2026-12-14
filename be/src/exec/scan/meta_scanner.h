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

#include <gen_cpp/Data_types.h>
#include <gen_cpp/Types_types.h>

#include <cstdint>
#include <set>
#include <vector>

#include "common/factory_creator.h"
#include "common/global_types.h"
#include "common/status.h"
#include "exec/scan/scanner.h"
#include "format/generic_reader.h"

namespace doris {
class RuntimeProfile;
class RuntimeState;
class TFetchSchemaTableDataRequest;
class TMetaScanRange;
class TScanRange;
class TScanRangeParams;
class TupleDescriptor;

class Block;
class VExprContext;
} // namespace doris

namespace doris {
class MetaScanner : public Scanner {
    ENABLE_FACTORY_CREATOR(MetaScanner);

public:
    MetaScanner(RuntimeState* state, ScanLocalStateBase* local_state, TupleId tuple_id,
                const TScanRangeParams& scan_range, int64_t limit, RuntimeProfile* profile,
                TUserIdentity user_identity, std::set<std::string> current_roles);

    Status _open_impl(RuntimeState* state) override;
    Status close(RuntimeState* state) override;
    Status init(RuntimeState* state, const VExprContextSPtrs& conjuncts) override;

protected:
    Status _get_block_impl(RuntimeState* state, Block* block, bool* eos) override;

private:
    Status _fill_block_with_remote_data(const std::vector<MutableColumnPtr>& columns);
    Status _fetch_metadata(const TMetaScanRange& meta_scan_range);
    Status _build_backends_metadata_request(const TMetaScanRange& meta_scan_range,
                                            TFetchSchemaTableDataRequest* request);
    Status _build_frontends_metadata_request(const TMetaScanRange& meta_scan_range,
                                             TFetchSchemaTableDataRequest* request);
    Status _build_frontends_disks_metadata_request(const TMetaScanRange& meta_scan_range,
                                                   TFetchSchemaTableDataRequest* request);
    Status _build_workload_sched_policy_metadata_request(const TMetaScanRange& meta_scan_range,
                                                         TFetchSchemaTableDataRequest* request);
    Status _build_catalogs_metadata_request(const TMetaScanRange& meta_scan_range,
                                            TFetchSchemaTableDataRequest* request);
    Status _build_materialized_views_metadata_request(const TMetaScanRange& meta_scan_range,
                                                      TFetchSchemaTableDataRequest* request);
    Status _build_partitions_metadata_request(const TMetaScanRange& meta_scan_range,
                                              TFetchSchemaTableDataRequest* request);
    Status _build_jobs_metadata_request(const TMetaScanRange& meta_scan_range,
                                        TFetchSchemaTableDataRequest* request);
    Status _build_tasks_metadata_request(const TMetaScanRange& meta_scan_range,
                                         TFetchSchemaTableDataRequest* request);
    Status _build_queries_metadata_request(const TMetaScanRange& meta_scan_range,
                                           TFetchSchemaTableDataRequest* request);
    Status _build_partition_values_metadata_request(const TMetaScanRange& meta_scan_range,
                                                    TFetchSchemaTableDataRequest* request);
    // Pure request assembly, kept static so unit tests can exercise it without
    // constructing a full Scanner/RuntimeState graph.
    static Status _build_connector_table_function_metadata_request(
            const TMetaScanRange& meta_scan_range, const TUserIdentity& user_identity,
            const std::set<std::string>& current_roles, TFetchSchemaTableDataRequest* request);
    static Status _build_lance_index_entries_metadata_request(
            const TMetaScanRange& meta_scan_range, const TUserIdentity& user_identity,
            const std::set<std::string>& current_roles, TFetchSchemaTableDataRequest* request);
    bool _meta_eos;
    TupleId _tuple_id;
    TUserIdentity _user_identity;
    // SU narrowing: the session's active role subset, forwarded on every metadata request so the
    // FE narrows its privilege checks to it. Empty = not narrowed.
    std::set<std::string> _current_roles;
    // Stamps who is asking (and the narrowing, if any) on a metadata request.
    void _set_session_identity(TMetadataTableRequestParams* params) const;
    static void _set_session_identity(const TUserIdentity& user_identity,
                                      const std::set<std::string>& current_roles,
                                      TMetadataTableRequestParams* params);
    const TupleDescriptor* _tuple_desc = nullptr;
    std::vector<TRow> _batch_data;
    const TScanRange& _scan_range;

    // for reading metadata using reader from be
    std::unique_ptr<GenericReader> _reader;

    std::unordered_map<std::string, uint32_t> _src_block_name_to_idx;
};
} // namespace doris
