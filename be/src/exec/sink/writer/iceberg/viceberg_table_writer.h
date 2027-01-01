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

#include <gen_cpp/DataSinks_types.h>
#include <gtest/gtest_prod.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>

#include "common/atomic_shared_ptr.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/column/column_vector.h"
#include "core/string_ref.h"
#include "exec/sink/writer/iceberg/partition_data.h"
#include "exec/sink/writer/iceberg/partition_transformers.h"
#include "exprs/vexpr_fwd.h"
#include "format/table/iceberg/partition_spec_parser.h"
#include "format/table/iceberg/schema_parser.h"
#include "runtime/runtime_profile.h"

namespace doris {

namespace io {
class FileSystem;
}

class ObjectPool;
class RuntimeState;

class IColumn;
class IPartitionWriterBase;
class VIcebergSortWriter;
struct ColumnWithTypeAndName;

class VIcebergTableWriter {
public:
    using PartitionWriterSnapshot = std::vector<std::shared_ptr<VIcebergSortWriter>>;

    VIcebergTableWriter(const TDataSink& t_sink, const VExprContextSPtrs& output_exprs);

    virtual ~VIcebergTableWriter() = default;

    Status init_properties(ObjectPool* pool, const RowDescriptor& row_desc) {
        _row_desc = &row_desc;
        return Status::OK();
    }

    virtual Status open(RuntimeState* state, RuntimeProfile* profile);

    virtual Status write(RuntimeState* state, Block& block);

    Status write_prepared_block(Block& block);

    virtual Status close(Status);

    void defer_file_cleanup_until_outer_close() { _defer_file_cleanup_until_outer_close = true; }

    virtual void finish_deferred_file_cleanup(Status outer_status);

    bool is_rewrite_compaction() const { return _write_type == TIcebergWriteType::REWRITE; }

    TIcebergWriteType::type write_type() const { return _write_type; }

    size_t get_reserve_mem_size(RuntimeState* state, bool eos) const;

    std::shared_ptr<const PartitionWriterSnapshot> partition_writers_snapshot() const {
        return _partition_writer_snapshot.load();
    }

    // Getter for the current partition writer.
    // Used by SpillIcebergTableSinkLocalState to access the current writer for
    // memory management operations (get_reserve_mem_size, revocable_mem_size, etc.).
    // Returns a snapshot by value. The spill/revoke path may inspect the current writer
    // independently of the pipeline task, so callers must hold their own copy while operating
    // on it instead of dereferencing the underlying member directly.
    std::shared_ptr<IPartitionWriterBase> current_writer() const { return _current_writer.load(); }

private:
    friend class IcebergTableSinkOperatorTest;
    FRIEND_TEST(VIcebergTableWriterTest, RejectMissingPartitionSource);
    FRIEND_TEST(VIcebergTableWriterTest, ResolvesNestedPartitionSource);
    FRIEND_TEST(VIcebergTableWriterTest, RejectsRequiredNullBeforeWriterCreation);
    FRIEND_TEST(VIcebergTableWriterTest, RejectsNestedRequiredNullBeforeWriterCreation);

    // The currently active partition writer (may be VIcebergPartitionWriter or VIcebergSortWriter).
    // Updated during write() to track which writer received the most recent data.
    // Wrapped in atomic_shared_ptr because revoke_memory / get_revocable_mem_size may run
    // independently of the pipeline task that assigns to it.
    doris::atomic_shared_ptr<IPartitionWriterBase> _current_writer;
    mutable doris::atomic_shared_ptr<const PartitionWriterSnapshot> _partition_writer_snapshot;
    class IcebergPartitionColumn {
    public:
        IcebergPartitionColumn(const iceberg::PartitionField& field,
                               const PrimitiveType& source_type, int source_idx,
                               std::vector<size_t> child_indices,
                               std::unique_ptr<PartitionColumnTransform> partition_column_transform)
                : _field(field),
                  _source_type(source_type),
                  _source_idx(source_idx),
                  _child_indices(std::move(child_indices)),
                  _partition_column_transform(std::move(partition_column_transform)) {}

    public:
        const iceberg::PartitionField& field() const { return _field; }

        const PrimitiveType& source_type() const { return _source_type; }
        int source_idx() const { return _source_idx; }
        const std::vector<size_t>& child_indices() const { return _child_indices; }

        const PartitionColumnTransform& partition_column_transform() const {
            return *_partition_column_transform;
        }

        PartitionColumnTransform& partition_column_transform() {
            return *_partition_column_transform;
        }

    private:
        const iceberg::PartitionField& _field;
        PrimitiveType _source_type;
        int _source_idx;
        std::vector<size_t> _child_indices;
        std::unique_ptr<PartitionColumnTransform> _partition_column_transform;
    };

    // The node-based writer map owns these groups. Rehashing the map and growing a
    // permutation both preserve the address of the group for the entire dispatch.
    struct PartitionRows {
        explicit PartitionRows(size_t first) : positions {first} {}
        PartitionRows(const PartitionRows&) = delete;
        PartitionRows& operator=(const PartitionRows&) = delete;

        IColumn::Permutation positions;
    };

    // Only the index is bounded. Once full, existing entries remain usable and
    // uncached keys still go through the canonical writer lookup.
    class PartitionRouteIndex {
    public:
        explicit PartitionRouteIndex(const Block& block);

        struct Lookup {
            PartitionRows* match;
            uint8_t* vacant;
            uint64_t tag;
        };

        Lookup find(size_t row);
        void insert(const Lookup& result, PartitionRows& group);

    private:
        struct Field {
            const IColumn* values;
            const UInt8* nulls;
            enum class Floating { NONE, FLOAT32, FLOAT64 } floating;

            std::optional<StringRef> at(size_t row) const;
        };

        Field _describe(size_t i) const;

        Field _field(size_t i) const;
        uint64_t _int_key(size_t row) const;
        uint64_t _hash(size_t row) const;
        bool _equal(size_t a, size_t b) const;

        static constexpr unsigned ROOT_BITS = 8;
        struct Entry {
            uint64_t tag;
            PartitionRows* group;
        };
        // Match the default writer limit without tying correctness to the runtime setting.
        static constexpr size_t CAPACITY = 128;
        static_assert(CAPACITY <= UINT8_MAX);
        // Zero denotes an empty link. Store one-based indices only after filling the entry.
        std::array<uint8_t, 1 << ROOT_BITS> _roots {};
        std::array<Entry, CAPACITY> _entries;
        std::array<std::array<uint8_t, 2>, CAPACITY> _children;
        size_t _used = 0;
        // Inline descriptors are a convenience, not a limit on key width.
        std::array<Field, 16> _fields;
        const Block& _block;
        const ColumnInt32* _ints = nullptr;
        const UInt8* _nulls = nullptr;
    };

    std::vector<IcebergPartitionColumn> _to_iceberg_partition_columns();
    ColumnWithTypeAndName _nested_partition_source(
            const Block& block, const IcebergPartitionColumn& partition_column) const;

    std::string _partition_to_writer_key(const doris::iceberg::StructLike& data);
    std::string _partition_to_path(const doris::iceberg::StructLike& data);
    std::string _escape(const std::string& path);
    std::vector<std::string> _partition_values(const doris::iceberg::StructLike& data);

    // Initialize static partition values from Thrift config
    void _init_static_partition_values();
    // Build static partition path from static partition values
    std::string _build_static_partition_path();

    std::shared_ptr<IPartitionWriterBase> _create_partition_writer(
            Block* transformed_block, int position, const std::string* file_name = nullptr,
            int file_name_index = 0);

    IcebergPartitionData _get_partition_data(Block* block, int position);
    std::string _partition_value_to_human_string(size_t index, const std::any& value);

    std::any _get_iceberg_partition_value(const PrimitiveType& type_desc,
                                          const ColumnWithTypeAndName& partition_column,
                                          int position);

    std::string _compute_file_name();

    Status _select_block(doris::Block& block, const IColumn::Permutation& rows,
                         doris::Block* output_block);

    Status _write_prepared_block(Block& output_block);
    Status _process_row_lineage_columns(Block& block);
    void _cleanup_closed_files();

    // Currently it is a copy, maybe it is better to use move semantics to eliminate it.
    const VExprContextSPtrs& _vec_output_expr_ctxs;
    TDataSink _t_sink;
    RuntimeState* _state = nullptr;
    RuntimeProfile* _operator_profile = nullptr;

    // Target file size in bytes for controlling when to split files
    int64_t _target_file_size_bytes = 0;
    TIcebergWriteType::type _write_type = TIcebergWriteType::INSERT;
    int _row_id_column_idx = -1;
    int _last_updated_seq_num_column_idx = -1;

    std::shared_ptr<doris::iceberg::Schema> _schema;
    std::unique_ptr<doris::iceberg::PartitionSpec> _partition_spec;

    std::set<size_t> _non_write_columns_indices;
    std::vector<IcebergPartitionColumn> _iceberg_partition_columns;

    // Static partition values for each partition column (indexed by column index)
    // If _partition_column_is_static[i] is true, this stores the static value.
    std::vector<std::string> _partition_column_static_values;
    std::vector<std::string> _partition_column_static_path_values;
    // Flags to indicate if the partition column at index i is static
    std::vector<uint8_t> _partition_column_is_static;

    // Whether any static partition columns are specified
    bool _has_static_partition = false;
    // Whether ALL partition columns are statically specified (full static mode)
    // If false but _has_static_partition is true, it's partial static (hybrid) mode
    bool _is_full_static_partition = false;
    // Pre-computed static partition path prefix (for full static mode, this is the complete path)
    std::string _static_partition_path;
    // Pre-computed static partition value list (for full static mode only)
    std::vector<std::string> _static_partition_value_list;

    std::unordered_map<std::string, std::shared_ptr<IPartitionWriterBase>> _partitions_to_writers;
    // Rolled writers are no longer active, so retain their physical paths until statement outcome is known.
    std::vector<std::pair<std::shared_ptr<io::FileSystem>, std::string>> _closed_files;
    bool _defer_file_cleanup_until_outer_close = false;
    VExprContextSPtrs _write_output_vexpr_ctxs;
    size_t _row_count = 0;
    const RowDescriptor* _row_desc = nullptr;

    // profile counters
    int64_t _send_data_ns = 0;
    int64_t _partition_writers_dispatch_ns = 0;
    int64_t _partition_writers_write_ns = 0;
    int64_t _close_ns = 0;
    int64_t _write_file_count = 0;

    RuntimeProfile::Counter* _written_rows_counter = nullptr;
    RuntimeProfile::Counter* _send_data_timer = nullptr;
    RuntimeProfile::Counter* _partition_writers_dispatch_timer = nullptr;
    RuntimeProfile::Counter* _partition_writers_write_timer = nullptr;
    RuntimeProfile::Counter* _partition_writers_count = nullptr;
    RuntimeProfile::Counter* _open_timer = nullptr;
    RuntimeProfile::Counter* _close_timer = nullptr;
    RuntimeProfile::Counter* _write_file_counter = nullptr;
};
} // namespace doris
