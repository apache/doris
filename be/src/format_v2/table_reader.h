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

#include <algorithm>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/cast_set.h"
#include "common/exception.h"
#include "common/logging.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_nullable.h"
#include "core/field.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vexpr_fwd.h"
#include "format/table/deletion_vector.h"
#include "format_v2/column_data.h"
#include "format_v2/column_mapper.h"
#include "format_v2/expr/delete_predicate.h"
#include "format_v2/file_reader.h"
#include "format_v2/file_reader_factory.h"
#include "format_v2/file_scan_context.h"
#include "format_v2/schema_projection.h"
#include "format_v2/table_reader_runtime.h"
#include "gen_cpp/PlanNodes_types.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "storage/segment/condition_cache.h"

namespace doris {
class Block;
struct DeleteFileDesc;
class RuntimeState;
class ShardedKVCache;
} // namespace doris

namespace doris::format {

namespace parquet {
class ParquetProfileCache;
}

using DeleteRows = std::vector<int64_t>;
class PredicateSnapshot;

// Row-level predicates on table/global schema. They are rewritten to file-local expressions when
// possible, and remain the source of row-level filtering after localization.
struct TableFilter {
    VExprContextSPtr conjunct;
    std::vector<GlobalIndex> global_indices;
    bool metadata_pruning_safe = true;
};

struct ScanTask {
    virtual ~ScanTask() = default;

    std::unique_ptr<io::FileDescription> data_file;
    std::shared_ptr<const FileContext> file_context = nullptr;
    int64_t format_split_id = -1;
    int64_t format_split_id_end = -1;
};

// One declaration phase produces the schema and matching/default/virtual-column rules.
// Only TableColumnMapper turns this plan into local identities and materialization mappings.
struct TableFileMappingPlan {
    std::vector<ColumnDefinition> schema;
    TableColumnMapperOptions options;
};

// Native table-reader implementation of ITableReader.
// This layer owns common table-level orchestration, such as split iteration, dynamic partition
// pruning, delete handling and conversion from file-local blocks to table-schema blocks. Concrete
// table-format readers only need to provide format-specific hooks for opening readers and parsing
// split metadata.
class TableReader : public TableReaderRuntime {
public:
    explicit TableReader(FileReadSemantics semantics = {}) : _file_semantics(semantics) {}
    ~TableReader() override = default;

    // Initialize common runtime options for the table reader. Subclasses may call this from their
    // own init(options); table-format schema and split metadata are provided later per split.
    Status init(TableReadOptions&& options) override;

    // FileScannerV2 adjusts this before each get_block() using an adaptive bytes-per-row estimate.
    // Store it here as well as forwarding to the current reader so newly opened split readers start
    // with the latest predicted batch size.
    void set_batch_size(size_t batch_size) override;

#ifdef BE_TEST
    size_t TEST_batch_size() const { return _batch_size; }
    void TEST_set_condition_cache_hit_count(int64_t hits) { _condition_cache_hit_count = hits; }
    bool TEST_current_data_file_is_immutable() const {
        DORIS_CHECK(_current_task != nullptr);
        DORIS_CHECK(_current_task->data_file != nullptr);
        return _current_task->data_file->is_immutable;
    }
    bool TEST_conjuncts_empty() const { return _conjuncts.empty(); }
#endif

    // Prepare for reading a new split/task.
    // 1. Pass a new split/task to reader, which will be used in subsequent open_reader() to initialize the underlying file reader.
    // 2. Parse delete predicates from split/task information, which will be used for later dynamic filtering and delete handling.
    Status prepare_split(const SplitReadOptions& options) override;

    // Refresh row-level predicates for an already prepared split. Physical readers that support
    // this operation decide the safe boundary at which the new immutable request becomes active.
    // A supplied digest describes this exact conjunct snapshot for condition-cache isolation. RF
    // completeness is monotonic within one split and enables safe COUNT(*) placeholder elision.
    Status refresh_conjuncts(
            VExprContextSPtrs conjuncts,
            std::optional<uint64_t> condition_cache_digest = std::nullopt,
            bool all_runtime_filters_applied = false,
            std::shared_ptr<const format::PredicateSnapshot> predicate_snapshot = nullptr) override;

    bool current_split_pruned() const override;
    bool current_split_uses_metadata_count() const override;

    // Refine a prepared source split into format-specific physical children. The default
    // implementation currently handles native Parquet; wrappers dispatch to their active child.
    Status build_physical_splits(const FileScanSplit& source_split,
                                 std::vector<FileScanSplit>* splits, bool* was_split) override;

    // Discard the active split after the caller decides an error is ignorable, for example a
    // stale external-table file listing that returns NOT_FOUND. The next prepare_split() must start
    // with no concrete reader or split-local state left from the failed split.
    Status abort_split() override;

    // Public entry point for reading a table-schema block. The base class opens the current reader,
    // advances across EOF, and closes exhausted readers. Subclasses provide protected hooks for
    // table-format-specific behavior.
    Status get_block(Block* block, bool* eos) override;

    // Close the table reader and the currently active file reader. Subclasses that hold additional
    // table-format resources should override this and call TableReader::close() first.
    Status close() override;

    int64_t condition_cache_hit_count() const override;

    std::string debug_string() const override;

    Status validate_projected_columns(const ProjectedColumnBuildContext& context) const override;

protected:
    // The prepared resource remains owned by the scan task. Table-format readers mark it when their
    // snapshot protocol guarantees that a file path is never overwritten with different bytes.
    // This guarantee lets readers safely build cache keys without mtime; it must not be used for
    // ordinary Hive/TVF files whose paths may be overwritten in place.
    void mark_current_data_file_immutable();

    std::optional<ColumnDefinition> _find_table_column_by_field_id(
            int32_t field_id, DataTypePtr type, bool include_historical_schemas) const;
    std::optional<std::vector<ColumnDefinition>> _find_table_column_path_by_field_id(
            int32_t field_id, DataTypePtr leaf_type, bool include_historical_schemas) const;
    std::optional<std::vector<ColumnDefinition>> _find_table_column_identity_path_by_field_id(
            int32_t field_id, bool include_historical_schemas) const;

    // Parse deletion vector information from table format specific file description.
    virtual Status _parse_deletion_vector_file(const TTableFormatFileDesc& t_desc,
                                               DeleteFileDesc* desc, bool* has_delete_file);

    // Advance to the next reader. This closes the current reader first and then opens the next
    // concrete reader. Subclasses should not duplicate this loop.
    Status create_next_reader(bool* eos);
    Status _prepare_native_batch(Block* block, bool* eos, bool* produced);
    Status _try_aggregate_batch(Block* block, bool* eos, bool* produced);
    Status _read_native_batch(Block* block, bool* has_rows);
    virtual Status create_file_reader(std::unique_ptr<FileReader>* reader);
    virtual Status plan_file_mapping(TableFileMappingPlan* plan);
    virtual Status validate_file_mapping(const TableColumnMapper&) const;

    // Open the concrete reader for the current split/task and build the file-local scan request.
    Status open_reader();
    Status _prepare_file_mapping();
    Status _build_file_scan_request(FileScanRequest* request);
    Status _prepare_file_block(const FileScanRequest& request);
    // Consumer-specific output preparation cannot replace native opening or cleanup.
    virtual Status prepare_output_materializer();
    virtual Status materialize_output(Block* block, size_t rows);

    Status _build_table_filters_from_conjuncts();
    Status _open_local_filter_exprs(const FileScanRequest& file_request);
    Status _init_reader_condition_cache(const FileScanRequest& file_request);
    void _finalize_reader_condition_cache();
    std::optional<uint64_t> _current_predicate_snapshot_digest() const;
    // Return the file-local predicate digest only when its row bitmap is cacheable. Table formats
    // must reject unstable physical bindings (such as Iceberg positional ID fallback), even when
    // the scanner and localized expression digests stay unchanged.
    virtual std::optional<uint64_t> _condition_cache_localized_digest(
            const FileScanRequest& file_request) const;

    Status _evaluate_constant_filters(bool* can_filter_all);

    bool _table_filter_has_only_constant_entries(const TableFilter& table_filter) const;

    Status _build_constant_filter_block(const TableFilter& table_filter, Block* eval_block);

    Status _materialize_constant_filter_column(ConstantIndex constant_index, ColumnPtr* column);

    static bool _filter_result_filters_all(const ColumnPtr& filter_column);

    virtual Status customize_file_scan_request(FileScanRequest* file_request);

    bool _is_file_level_count_active() const;

    Status _read_file_level_count(Block* block, bool* eos);

    void _append_file_scan_column(FileScanRequest* request, LocalColumnId column_id,
                                  std::vector<LocalColumnIndex>* scan_columns);

    // Append DeletePredicate to file scan request if there are deletes. The predicate will be evaluated in file reader level and filter out deleted rows before returning data to table reader.
    Status _append_delete_predicate(FileScanRequest* request);

    // Close the current concrete reader. This hook is called by both create_next_reader() and
    // close(), so it should remain idempotent.
    Status close_current_reader();

    // Materialize the projected schema. Subclasses may then transform its columns and rows
    // into their output schema; the active reader remains alive until this hook returns.
    Status finalize_chunk(Block* block, const size_t rows);

    // Materialize virtual columns in the table block, such as Iceberg _row_id and
    // _last_updated_sequence_number. This runs after normal column materialization so finalize
    // expressions can reference those virtual columns.
    virtual Status materialize_virtual_columns(Block* table_block);

#ifndef NDEBUG
    Status _check_file_block_columns(std::string_view stage, size_t rows);

    Status _check_table_block_columns(std::string_view stage, const Block* block,
                                      size_t rows) const;
#endif

    Status _truncate_char_or_varchar_columns(Block* block);

    // Return true when the table schema has a bounded CHAR/VARCHAR length that is stricter than
    // the file-side type. Examples:
    // - table VARCHAR(10), file VARCHAR(20): truncate to 10;
    // - table VARCHAR(10), file STRING: truncate to 10 because STRING has no declared bound;
    // - table STRING, any file type: no truncation because the target has no bound.
    static bool _should_truncate_char_or_varchar_column(const ColumnMapping& mapping);

    Status _try_materialize_aggregate_pushdown_rows(Block* block, bool* pushed_down);

    virtual bool _supports_aggregate_pushdown(TPushAggOp::type agg_type) const;

    static ColumnPtr _detach_column(ColumnPtr column);

    static ColumnPtr _take_and_detach_block_column(Block* block, int position);

    static Status _align_column_nullability(ColumnPtr* column, const DataTypePtr& table_type,
                                            const NullMap* nullable_parent_null_map = nullptr);

    static Status _execute_default_expr_without_root_type_check(
            const VExprContextSPtr& default_expr, const Block* block,
            ColumnWithTypeAndName* result_data);

    Status _cast_column_to_type(ColumnPtr* column, const DataTypePtr& file_type,
                                const DataTypePtr& table_type, const std::string& column_name,
                                bool truncate_datetimev2_precision = false) const;

    Status _try_materialize_scalar_cast_with_runtime_nullability(const ColumnMapping& mapping,
                                                                 const Block* current_block,
                                                                 ColumnPtr* column,
                                                                 bool* handled) const;

    Status _materialize_present_child_mapping_column(
            const ColumnMapping& mapping, const ColumnPtr& file_column, const size_t rows,
            ColumnPtr* column, const NullMap* nullable_parent_null_map = nullptr);

    Status _materialize_default_or_missing_column(
            const ColumnMapping& mapping, const Block* current_block, const size_t rows,
            ColumnPtr* column, const NullMap* nullable_parent_null_map = nullptr);

    Status _materialize_mapping_column(const ColumnMapping& mapping, Block* current_block,
                                       const size_t rows, ColumnPtr* column,
                                       bool take_projection_result = false);

    Status _materialize_complex_mapping_column(const ColumnMapping& mapping,
                                               const ColumnPtr& file_column, const size_t rows,
                                               ColumnPtr* column,
                                               const NullMap* nullable_parent_null_map = nullptr);

    static std::vector<const ColumnMapping*> _present_child_mappings_in_file_order(
            const std::vector<ColumnMapping>& child_mappings);

    static size_t _file_child_ordinal_for_mapping(
            const ColumnMapping& mapping, const ColumnMapping& child_mapping,
            const std::vector<const ColumnMapping*>& file_ordered_children) {
        DORIS_CHECK(child_mapping.file_local_id.has_value());
        if (!mapping.projected_file_children.empty()) {
            const auto child_it = std::ranges::find_if(
                    mapping.projected_file_children, [&](const ColumnDefinition& file_child) {
                        return file_child.file_local_id() == *child_mapping.file_local_id;
                    });
            DORIS_CHECK(child_it != mapping.projected_file_children.end());
            return static_cast<size_t>(
                    std::distance(mapping.projected_file_children.begin(), child_it));
        }
        const auto child_it = std::ranges::find(file_ordered_children, &child_mapping);
        DORIS_CHECK(child_it != file_ordered_children.end());
        return static_cast<size_t>(std::distance(file_ordered_children.begin(), child_it));
    }

    static std::vector<const ColumnMapping*> _child_mappings_in_table_type_order(
            const ColumnMapping& mapping, const DataTypeStruct& table_type);

    static const IColumn* _nested_column_if_nullable(const ColumnPtr& column,
                                                     const NullMap** null_map) {
        DORIS_CHECK(column.get() != nullptr);
        if (const auto* nullable_column = check_and_get_column<ColumnNullable>(*column)) {
            if (null_map != nullptr) {
                *null_map = &nullable_column->get_null_map_data();
            }
            return &nullable_column->get_nested_column();
        }
        return column.get();
    }

    static bool _requires_parent_null_map_for_alignment(const ColumnPtr& column,
                                                        const DataTypePtr& table_type);

    static bool _requires_parent_null_map_for_alignment_at(const ColumnPtr& column,
                                                           const DataTypePtr& table_type,
                                                           const size_t row);

    static bool _requires_collection_parent_null_map(const NullMap* parent_null_map,
                                                     const ColumnPtr& column,
                                                     const DataTypePtr& table_type);

    template <typename Offsets>
    static bool _parent_null_map_hides_collection_entries(const NullMap* container_null_map,
                                                          const NullMap* ancestor_null_map,
                                                          const size_t rows,
                                                          const Offsets& offsets) {
        if (container_null_map == nullptr && ancestor_null_map == nullptr) {
            return false;
        }
        DORIS_CHECK(container_null_map == nullptr || container_null_map->size() == rows);
        DORIS_CHECK(ancestor_null_map == nullptr || ancestor_null_map->size() == rows);
        DORIS_CHECK(offsets.size() == rows);
        size_t begin = 0;
        for (size_t row = 0; row < rows; ++row) {
            const size_t end = offsets[row];
            const bool hidden = (container_null_map != nullptr && (*container_null_map)[row]) ||
                                (ancestor_null_map != nullptr && (*ancestor_null_map)[row]);
            // A hidden collection row protects descendants only when its offset span is nonempty.
            if (hidden && end > begin) {
                return true;
            }
            begin = end;
        }
        return false;
    }

    template <typename Offsets>
    static bool _requires_collection_parent_null_map(const NullMap* parent_null_map,
                                                     const ColumnPtr& column,
                                                     const DataTypePtr& table_type,
                                                     const size_t rows, const Offsets& offsets) {
        if (parent_null_map == nullptr) {
            return false;
        }
        DORIS_CHECK(parent_null_map->size() == rows);
        DORIS_CHECK(offsets.size() == rows);
        DORIS_CHECK(offsets.empty() || offsets.back() == column->size());
        size_t begin = 0;
        for (size_t row = 0; row < rows; ++row) {
            const size_t end = offsets[row];
            if ((*parent_null_map)[row]) {
                // Only ancestor-hidden entries can consume this projection. Restricting the probe
                // to their spans avoids scanning visible payload covered by nearer nullable masks.
                for (size_t child_row = begin; child_row < end; ++child_row) {
                    if (_requires_parent_null_map_for_alignment_at(column, table_type, child_row)) {
                        return true;
                    }
                }
            }
            begin = end;
        }
        return false;
    }

    template <typename Offsets>
    static const NullMap* _project_collection_parent_null_map_for_hidden_entries(
            const NullMap* container_null_map, const NullMap* ancestor_null_map, const size_t rows,
            const Offsets& offsets, const size_t child_rows, NullMap* const projected_null_map) {
        if (!_parent_null_map_hides_collection_entries(container_null_map, ancestor_null_map, rows,
                                                       offsets)) {
            // Nullable collection wrappers expose a null-map even when every row is present; avoid
            // allocating entry-coordinate scratch unless a hidden row owns physical entries.
            return nullptr;
        }
        projected_null_map->resize(child_rows);
        std::fill(projected_null_map->begin(), projected_null_map->end(), 0);
        size_t begin = 0;
        for (size_t row = 0; row < rows; ++row) {
            const size_t end = offsets[row];
            const bool hidden = (container_null_map != nullptr && (*container_null_map)[row]) ||
                                (ancestor_null_map != nullptr && (*ancestor_null_map)[row]);
            if (hidden) {
                // Collection masks use row coordinates; descendants need the same invariant
                // projected through offsets so hidden physical payload cannot fail validation.
                std::fill(projected_null_map->begin() + begin, projected_null_map->begin() + end,
                          1);
            }
            begin = end;
        }
        DORIS_CHECK(begin == child_rows);
        return projected_null_map;
    }

    Status _materialize_struct_mapping_column(const ColumnMapping& mapping,
                                              const ColumnPtr& file_column, const size_t rows,
                                              ColumnPtr* column,
                                              const NullMap* nullable_parent_null_map = nullptr);

    Status _materialize_array_mapping_column(const ColumnMapping& mapping,
                                             const ColumnPtr& file_column, const size_t rows,
                                             ColumnPtr* column,
                                             const NullMap* nullable_parent_null_map = nullptr);

    Status _materialize_map_mapping_column(const ColumnMapping& mapping,
                                           const ColumnPtr& file_column, const size_t rows,
                                           ColumnPtr* column,
                                           const NullMap* nullable_parent_null_map = nullptr);

    Status _open_mapping_expr_tree(const ColumnMapping& mapping, const RowDescriptor& row_desc);

    Status _open_mapping_exprs();

    Status _build_file_aggregate_request(TPushAggOp::type agg_type,
                                         FileAggregateRequest* request) const;

    const ColumnMapping& _push_down_count_mapping() const {
        DORIS_CHECK(_push_down_count_columns.has_value());
        DORIS_CHECK(_push_down_count_columns->size() == 1);
        const auto mapping_it =
                std::ranges::find(_data_reader.column_mapper->mappings(),
                                  _push_down_count_columns->front(), &ColumnMapping::global_index);
        // FileScannerV2 translates FE SlotIds through the same projected-column list used to build
        // the mapper, so a missing mapping is an FE/BE contract violation rather than a fallback.
        DORIS_CHECK(mapping_it != _data_reader.column_mapper->mappings().end());
        return *mapping_it;
    }

    Status _materialize_aggregate_pushdown_rows(TPushAggOp::type agg_type,
                                                const FileAggregateResult& file_result,
                                                Block* block);

    struct FileBlockColumn {
        LocalColumnId file_column_id = LocalColumnId::invalid();
        std::string name;
        DataTypePtr type;
    };

    struct DataReader {
        std::unique_ptr<FileReader> reader;
        std::unique_ptr<TableColumnMapper> column_mapper;
        // Schema of the data file, also including virtual column (row position).
        std::vector<ColumnDefinition> file_schema;
        std::vector<FileColumnReadBinding> output_bindings;
        // Layout of the block returned by file reader, determined by column mapping and file
        // schema. It is used for file reader to materialize columns into correct type and position.
        std::vector<FileBlockColumn> file_block_layout;
        Block block_template;
    };
    const FileReadSemantics _file_semantics;
    FileDecodeOptions _decode_options;
    DataReader _data_reader;
    // Latest immutable request queued to the physical reader. The file-block layout remains fixed
    // for the split even while predicates are refreshed at a reader-defined granule boundary.
    std::shared_ptr<FileScanRequest> _file_scan_request;
    std::unique_ptr<ScanTask> _current_task;
    std::optional<TFileEncryptionInfo> _current_file_encryption;
    // Range-level compression has higher priority than scan-param compression. TVF/load can keep
    // the logical format as CSV/TEXT while carrying the concrete compression such as GZ or LZO on
    // each TFileRangeDesc, matching the old FileScanner reader contract.
    TFileCompressType::type _current_range_compress_type = TFileCompressType::UNKNOWN;
    std::optional<TUniqueId> _current_range_load_id;
    TFileRangeDesc _current_file_range_desc;
    std::shared_ptr<io::FileSystemProperties> _system_properties;
    // Predicates built from scan conjuncts before file-level localization.
    std::vector<TableFilter> _table_filters;
    // Number of localized filters before the first unsafe conjunct in the original row-level
    // order. This differs from scanning `_table_filters` for safety because slotless predicates are
    // intentionally absent from that vector but must still act as ordering barriers.
    size_t _constant_pruning_safe_filter_count = 0;
    // Parsed from row-position based delete files, including position delete and deletion vector.
    DeleteRows* _delete_rows = nullptr;
    std::shared_ptr<DeletionVector> _deletion_vector;
    segment_v2::ConditionCache::ExternalCacheKey _condition_cache_key;
    std::shared_ptr<std::vector<bool>> _condition_cache;
    std::shared_ptr<ConditionCacheContext> _condition_cache_ctx;
    std::optional<std::pair<int64_t, int64_t>> _condition_cache_source_range;
    std::shared_ptr<ConditionCacheSplitContext> _condition_cache_split_context;
    bool _condition_cache_split_participating = false;
    bool _condition_cache_split_invalid = false;
    bool _condition_cache_initialized = false;
    bool _current_reader_reached_eof = false;
    int64_t _remaining_file_level_count = -1;
    bool _aggregate_pushdown_tried = false;
    std::optional<FileAggregateResult> _metadata_aggregate_result;
    TableColumnMapperOptions _mapper_options;

private:
    static std::optional<std::string> _get_int96_timezone_override(
            const TFileScanRangeParams* params);

    static const ColumnDefinition* _find_column_definition(
            const std::vector<ColumnDefinition>& schema, LocalColumnId column_id);

    static bool _can_push_down_minmax_for_mapping(const ColumnMapping& mapping);

    static Status build_aggregate_projection(const ColumnMapping& mapping,
                                             LocalColumnIndex* projection);

    static Status _insert_aggregate_projection_value(const LocalColumnIndex& projection,
                                                     const Field& value, IColumn* column);

    // Parse a DV into its compressed bitmap. Position delete files continue to use _delete_rows.
    Status _parse_delete_predicates(const SplitReadOptions& options);
};

} // namespace doris::format
