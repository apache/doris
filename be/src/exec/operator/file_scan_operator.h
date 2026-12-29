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

#include <stdint.h>

#include <mutex>
#include <string>

#include "common/logging.h"
#include "common/status.h"
#include "exec/operator/operator.h"
#include "exec/operator/scan_operator.h"
#include "exec/scan/split_source_connector.h"
#include "format/format_common.h"

namespace doris::io {
struct FileCacheProfileReporter;
}

namespace doris::format::parquet {
class ParquetProfileCache;
}

namespace doris {
#include "common/compile_check_begin.h"
class FileScanner;
class FileScannerV2;
} // namespace doris

namespace doris {

class FileScanOperatorX;
class FileScanLocalState final : public ScanLocalState<FileScanLocalState> {
public:
    using Parent = FileScanOperatorX;
    using Base = ScanLocalState<FileScanLocalState>;
    ENABLE_FACTORY_CREATOR(FileScanLocalState);
    FileScanLocalState(RuntimeState* state, OperatorXBase* parent);
    ~FileScanLocalState() override;

    Status init(RuntimeState* state, LocalStateInfo& info) override;
    Status close(RuntimeState* state) override;

    Status _process_conjuncts(RuntimeState* state) override;
    Status _init_scanners(std::list<ScannerSPtr>* scanners) override;
    void set_scan_ranges(RuntimeState* state,
                         const std::vector<TScanRangeParams>& scan_ranges) override;
    int parent_id() { return _parent->node_id(); }
    std::string name_suffix() const override;
    int max_scanners_concurrency(RuntimeState* state) const override;
    int min_scanners_concurrency(RuntimeState* state) const override;
    ScannerScheduler* scan_scheduler(RuntimeState* state) const override;
    static bool should_use_file_scanner_v2(const TQueryOptions& query_options, bool is_load,
                                           const TFileScanRangeParams& scan_params);
#ifdef BE_TEST
    static bool TEST_should_use_file_scanner_v2(const TQueryOptions& query_options, bool is_load,
                                                const TFileScanRangeParams& scan_params);
    static bool TEST_can_generate_physical_splits(const TQueryOptions& query_options, bool is_load,
                                                  const TFileScanRangeParams& scan_params,
                                                  const TFileRangeDesc& range) {
        return _can_generate_physical_splits(query_options, is_load, scan_params, range);
    }
    static int TEST_adjust_scanner_count(int requested, int initial_ranges,
                                         bool can_generate_physical_splits) {
        return _adjust_scanner_count(requested, initial_ranges, can_generate_physical_splits);
    }
#endif

private:
    friend class FileScanner;
    friend class FileScannerV2;
    PushDownType _should_push_down_bloom_filter() const override {
        return PushDownType::UNACCEPTABLE;
    }
    PushDownType _should_push_down_topn_filter() const override {
        return PushDownType::PARTIAL_ACCEPTABLE;
    }
    bool _push_down_topn(const RuntimePredicate& predicate) override;
    static bool _can_generate_physical_splits(const TQueryOptions& query_options, bool is_load,
                                              const TFileScanRangeParams& scan_params,
                                              const TFileRangeDesc& range);
    static int _adjust_scanner_count(int requested, int initial_ranges,
                                     bool can_generate_physical_splits);

    PushDownType _should_push_down_is_null_predicate(VectorizedFnCall* fn_call) const override {
        return fn_call->fn().name.function_name == "is_null_pred" ||
                               fn_call->fn().name.function_name == "is_not_null_pred"
                       ? PushDownType::PARTIAL_ACCEPTABLE
                       : PushDownType::UNACCEPTABLE;
    }
    PushDownType _should_push_down_in_predicate() const override {
        return PushDownType::PARTIAL_ACCEPTABLE;
    }
    PushDownType _should_push_down_binary_predicate(
            VectorizedFnCall* fn_call, VExprContext* expr_ctx, Field& constant_val,
            const std::set<std::string> fn_name) const override;
    const io::FileCacheProfileReporter& file_cache_profile_reporter();
    std::once_flag _file_cache_profile_initialized;
    std::unique_ptr<io::FileCacheProfileReporter> _file_cache_profile_reporter;
    std::shared_ptr<SplitSourceConnector> _split_source = nullptr;
    std::unique_ptr<format::parquet::ParquetProfileCache> _parquet_profile_cache;
    int _max_scanners;
    // A in memory cache to save some common components
    // of the this scan node. eg:
    // 1. iceberg delete file
    // 2. parquet file meta
    // KVCache<std::string> _kv_cache;
    std::unique_ptr<ShardedKVCache> _kv_cache;
    TupleId _output_tuple_id = -1;
    RuntimeProfile::Counter* _condition_cache_hit_counter = nullptr;
    RuntimeProfile::Counter* _condition_cache_filtered_rows_counter = nullptr;
};

class FileScanOperatorX final : public ScanOperatorX<FileScanLocalState> {
public:
    FileScanOperatorX(ObjectPool* pool, const TPlanNode& tnode, int operator_id,
                      const DescriptorTbl& descs, int parallel_tasks)
            : ScanOperatorX<FileScanLocalState>(pool, tnode, operator_id, descs, parallel_tasks),
              _table_name(tnode.file_scan_node.__isset.table_name ? tnode.file_scan_node.table_name
                                                                  : "") {
        _output_tuple_id = tnode.file_scan_node.tuple_id;
    }

    Status prepare(RuntimeState* state) override;

    // There's only one scan range for each backend in batch split mode. Each backend only starts up one ScanNode instance.
    int parallelism(RuntimeState* state) const override {
        return _batch_split_mode ? 1 : ScanOperatorX<FileScanLocalState>::parallelism(state);
    }

    int get_column_id(const std::string& col_name) const override {
        int column_id_counter = 0;
        for (const auto& slot : _output_tuple_desc->slots()) {
            if (slot->col_name() == col_name) {
                return column_id_counter;
            }
            column_id_counter++;
        }
        return column_id_counter;
    }

private:
    friend class FileScanLocalState;

    const std::string _table_name;
    bool _batch_split_mode = false;
};

#include "common/compile_check_end.h"
} // namespace doris
