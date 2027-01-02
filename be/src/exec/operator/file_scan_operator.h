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

    Status _process_conjuncts(RuntimeState* state) override;
    Status _init_scanners(std::list<ScannerSPtr>* scanners) override;
    void set_scan_ranges(RuntimeState* state,
                         const std::vector<TScanRangeParams>& scan_ranges) override;
    int parent_id() { return _parent->node_id(); }
    std::string name_suffix() const override;
    int max_scanners_concurrency(RuntimeState* state) const override;
    int min_scanners_concurrency(RuntimeState* state) const override;
    ScannerScheduler* scan_scheduler(RuntimeState* state) const override;
#ifdef BE_TEST
    static bool TEST_can_generate_physical_splits(bool is_load,
                                                  const TFileScanRangeParams& scan_params,
                                                  const TFileRangeDesc& range) {
        return _can_generate_physical_splits(is_load, scan_params, range);
    }
    static int TEST_adjust_scanner_count(int requested, int initial_ranges,
                                         bool can_generate_physical_splits) {
        return _adjust_scanner_count(requested, initial_ranges, can_generate_physical_splits);
    }
#endif

private:
    friend class FileScannerV2;
    PushDownType _should_push_down_bloom_filter() const override {
        return PushDownType::UNACCEPTABLE;
    }
    PushDownType _should_push_down_topn_filter() const override {
        return PushDownType::PARTIAL_ACCEPTABLE;
    }
    bool _push_down_topn(const RuntimePredicate& predicate) override;
    static bool _can_generate_physical_splits(bool is_load, const TFileScanRangeParams& scan_params,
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
    TupleId _output_tuple_id = -1;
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

    bool can_push_down_column_predicate(const SlotDescriptor* slot) const override;

private:
    friend class FileScanLocalState;

    const std::string _table_name;
    bool _batch_split_mode = false;
    // What this scan node's readers parse once and reuse across splits: iceberg delete files,
    // deletion vectors, the keys of a fluss union read's log tails. One cache for every instance of
    // the node on this backend, so a split reuses what a split in another instance already read;
    // splits are dealt to instances with no regard for which delete file or bucket they share.
    std::unique_ptr<ShardedKVCache> _kv_cache;
};

/// Instantiated once in scan_operator.cpp; suppresses per-TU implicit instantiation.
extern template class ScanOperatorX<FileScanLocalState>;
extern template class ScanLocalState<FileScanLocalState>;

} // namespace doris
