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
#include "format_v2/itable_reader.h"
#include "runtime/runtime_profile.h"
namespace doris::format {
struct ReadProfile {
    RuntimeProfile::Counter* total_timer = nullptr;
    RuntimeProfile::Counter* init_timer = nullptr;
    RuntimeProfile::Counter* num_delete_files = nullptr;
    RuntimeProfile::Counter* num_delete_rows = nullptr;
    RuntimeProfile::Counter* parse_delete_file_time = nullptr;
    RuntimeProfile::Counter* equality_delete_index_cache_hit_count = nullptr;
    RuntimeProfile::Counter* equality_delete_index_cache_miss_count = nullptr;
    RuntimeProfile::Counter* equality_delete_hash_index_memory = nullptr;
    RuntimeProfile::Counter* decoded_dv_cache_hit_count = nullptr;
    RuntimeProfile::Counter* decoded_dv_cache_miss_count = nullptr;
    RuntimeProfile::Counter* dv_file_cache_hit_count = nullptr;
    RuntimeProfile::Counter* dv_file_cache_miss_count = nullptr;
    RuntimeProfile::Counter* dv_file_cache_peer_read_count = nullptr;
    RuntimeProfile::Counter* exec_timer = nullptr;
    RuntimeProfile::Counter* prepare_split_timer = nullptr;
    RuntimeProfile::Counter* finalize_timer = nullptr;
    RuntimeProfile::Counter* create_reader_timer = nullptr;
    RuntimeProfile::Counter* pushdown_agg_timer = nullptr;
    RuntimeProfile::Counter* open_reader_timer = nullptr;
    RuntimeProfile::Counter* refresh_conjuncts_timer = nullptr;
    RuntimeProfile::Counter* runtime_filter_partition_prune_timer = nullptr;
    RuntimeProfile::Counter* runtime_filter_partition_pruned_range_counter = nullptr;
    RuntimeProfile::Counter* close_timer = nullptr;
    RuntimeProfile::Counter* file_reader_total_timer = nullptr;
    RuntimeProfile::Counter* file_reader_init_timer = nullptr;
    RuntimeProfile::Counter* file_reader_schema_timer = nullptr;
    RuntimeProfile::Counter* file_reader_mapper_timer = nullptr;
    RuntimeProfile::Counter* file_reader_open_timer = nullptr;
    RuntimeProfile::Counter* file_reader_refresh_timer = nullptr;
    RuntimeProfile::Counter* file_reader_get_block_timer = nullptr;
    RuntimeProfile::Counter* file_reader_aggregate_timer = nullptr;
    RuntimeProfile::Counter* file_reader_close_timer = nullptr;
};

// Common query runtime and split semantics for native, JNI and Arrow execution.
// This class owns no physical FileReader, column mapper, delete state or cache bitmap.
class TableReaderRuntime : public ITableReader {
public:
    Status init(TableReadOptions&& options) override;
    void set_batch_size(size_t batch_size) override;
    Status prepare_split(const SplitReadOptions& options) override;
    Status refresh_conjuncts(
            VExprContextSPtrs conjuncts,
            std::optional<uint64_t> condition_cache_digest = std::nullopt,
            bool all_runtime_filters_applied = false,
            std::shared_ptr<const PredicateSnapshot> predicate_snapshot = nullptr) override;
    bool current_split_pruned() const override { return _current_split_pruned; }
    bool current_split_uses_metadata_count() const override {
        return _current_split_uses_metadata_count;
    }
    Status build_physical_splits(const FileScanSplit&, std::vector<FileScanSplit>*, bool*) override;
    Status abort_split() override;
    Status close() override;
    int64_t condition_cache_hit_count() const override { return _condition_cache_hit_count; }
    std::string debug_string() const override;
    Status annotate_projected_column(const TFileScanSlotInfo&, ProjectedColumnBuildContext*,
                                     ColumnDefinition*) const override;
    Status validate_projected_columns(const ProjectedColumnBuildContext&) const override {
        return Status::OK();
    }
#ifdef BE_TEST
    void TEST_set_condition_cache_hit_count(int64_t hits) { _condition_cache_hit_count = hits; }
    size_t TEST_batch_size() const { return _batch_size; }
    bool TEST_conjuncts_empty() const { return _conjuncts.empty(); }
#endif
protected:
    void _init_profile_counters();
    Status _evaluate_partition_prune_conjuncts(const VExprContextSPtrs&, bool*);
    static bool _is_safe_to_pre_execute(const VExprContextSPtr&);
    Status _build_partition_prune_block(Block*) const;
    bool _is_table_level_count_active() const;
    Status _materialize_count_rows(size_t rows, Block* block) const;
    Status _materialize_next_count_batch(int64_t* remaining_rows, Block* block) const;
    Status _read_count_batch(int64_t* remaining_rows, Block* block, bool* eos);
    Status _read_table_level_count(Block* block, bool* eos);
    void _record_scan_rows(size_t rows);
    static void _truncate_char_or_varchar_column(Block* block, size_t idx, int len);
    std::vector<ColumnDefinition> _projected_columns;
    std::map<std::string, Field> _partition_values;
    VExprContextSPtrs _conjuncts;
    ReadProfile _profile;
    TFileScanRangeParams* _scan_params = nullptr;
    std::shared_ptr<io::IOContext> _io_ctx;
    RuntimeState* _runtime_state = nullptr;
    RuntimeProfile* _scanner_profile = nullptr;
    std::shared_ptr<const FileReaderServices> _file_reader_services;
    const std::vector<SlotDescriptor*>* _file_slot_descs = nullptr;
    FileFormat _format = FileFormat::PARQUET;
    TPushAggOp::type _push_down_agg_type = TPushAggOp::type::NONE;
    std::optional<std::vector<GlobalIndex>> _push_down_count_columns;
    std::shared_ptr<const PredicateSnapshot> _predicate_snapshot;
    size_t _batch_size = 0;
    int64_t _condition_cache_hit_count = 0;
    uint64_t _initial_condition_cache_digest = 0;
    uint64_t _condition_cache_digest = 0;
    // Only an explicit per-split digest proves that the key covers the latest RF snapshot.
    bool _condition_cache_digest_covers_current_split = false;
    int64_t _remaining_table_level_count = -1;
    // This is an executed shortcut, not a format capability or the requested aggregate opcode.
    bool _current_split_uses_metadata_count = false;
    // Irreversible synthetic rows are safe only after every assigned filter has arrived.
    bool _all_runtime_filters_applied_for_split = true;
    std::optional<GlobalRowIdContext> _global_rowid_context;
    std::optional<std::vector<int64_t>> _row_ids;
    bool _current_split_pruned = false;
};
} // namespace doris::format
