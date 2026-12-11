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
// It remains abstract: each execution model supplies get_block() and its resource lifecycle.
class TableReaderRuntime : public ITableReader {
public:
    // Store query-scoped options and establish counters before derived initialization is timed.
    Status init(TableReadOptions&& options) override;
    // Normalize and retain the size hint; derived readers forward it to their active children.
    void set_batch_size(size_t batch_size) override;
    // Install split snapshots/partitions, reset terminal COUNT state, and evaluate safe partition
    // pruning or table-metadata COUNT. Derived implementations own prior physical-reader cleanup.
    Status prepare_split(const SplitReadOptions& options) override;
    // Update shared snapshot/digest state; derived readers prepare executable predicates and
    // propagate compatible changes to their own physical reader or active child.
    Status refresh_conjuncts(
            VExprContextSPtrs conjuncts,
            std::optional<uint64_t> condition_cache_digest = std::nullopt,
            bool all_runtime_filters_applied = false,
            std::shared_ptr<const PredicateSnapshot> predicate_snapshot = nullptr) override;
    // Expose the result of the shared partition-pruning phase.
    bool current_split_pruned() const override { return _current_split_pruned; }
    // Shared preparation selects table-metadata COUNT; native readers also report file aggregates.
    bool current_split_uses_aggregate_pushdown() const override {
        return _current_split_uses_aggregate_pushdown;
    }
    // Default to no refinement without I/O. Native implementations or wrappers can override it.
    Status build_physical_splits(const FileScanSplit&, std::vector<FileScanSplit>*, bool*) override;
    // Reset shared split flags/count state only; derived implementations release their resources.
    Status abort_split() override;
    // Apply the shared abort reset only. This cannot close a JNI/Arrow/native resource it does not own.
    Status close() override;
    // Keep cumulative hit accounting separate from split-state reset.
    int64_t condition_cache_hit_count() const override { return _condition_cache_hit_count; }
    // Report the shared format state; derived readers may append implementation diagnostics.
    std::string debug_string() const override;
    // Supply common table-global identities/default metadata using the pre-init build context.
    Status annotate_projected_column(const TFileScanSlotInfo&, ProjectedColumnBuildContext*,
                                     ColumnDefinition*) const override;
#ifndef NDEBUG
    // Shared annotation imposes no additional whole-projection invariant.
    void validate_projected_columns(const ProjectedColumnBuildContext&) const override {}
#endif
#ifdef BE_TEST
    void TEST_set_condition_cache_hit_count(int64_t hits) { _condition_cache_hit_count = hits; }
    size_t TEST_batch_size() const { return _batch_size; }
    bool TEST_conjuncts_empty() const { return _conjuncts.empty(); }
#endif
protected:
    // Register stable query/file counter names; do not change public Profile paths with class names.
    void _init_profile_counters();
    // Prepare and evaluate independent partition-pruning clones against a synthetic one-row block.
    Status _evaluate_partition_prune_conjuncts(const VExprContextSPtrs&, bool*);
    // Admit only expressions whose early evaluation preserves observable evaluation semantics.
    static bool _is_safe_to_pre_execute(const VExprContextSPtr&);
    // Materialize partition values in table-global coordinates for early predicate evaluation.
    Status _build_partition_prune_block(Block*) const;
    // Treat both pending rows and terminal zero as an active table-metadata COUNT shortcut.
    bool _is_table_level_count_active() const;
    // Fill synthetic cardinality carriers with the caller's existing schema and non-NULL defaults.
    Status _materialize_count_rows(size_t rows, Block* block) const;
    // Emit one query-bounded synthetic batch and decrease the remaining metadata cardinality.
    Status _materialize_next_count_batch(int64_t* remaining_rows, Block* block) const;
    // Share COUNT iteration between table/file shortcuts; terminal zero stays EOF until reset.
    Status _read_count_batch(int64_t* remaining_rows, Block* block, bool* eos);
    // Consume the table-level count selected by shared split preparation, without opening storage.
    Status _read_table_level_count(Block* block, bool* eos);
    // Charge returned physical rows to scanner-owned I/O statistics when those services exist.
    void _record_scan_rows(size_t rows);
    // Enforce a declared character bound while preserving NULL maps and copy-on-write ownership.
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
    bool _current_split_uses_aggregate_pushdown = false;
    // Irreversible synthetic rows are safe only after every assigned filter has arrived.
    bool _all_runtime_filters_applied_for_split = true;
    std::optional<GlobalRowIdContext> _global_rowid_context;
    std::optional<std::vector<int64_t>> _row_ids;
    bool _current_split_pruned = false;
};
} // namespace doris::format
