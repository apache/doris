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

#include <gen_cpp/segment_v2.pb.h>

#include <functional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/status.h"
#include "core/column/column.h"
#include "exec/common/variant_util.h"
#include "storage/index/indexed_column_writer.h"
#include "storage/segment/column_writer.h"
#include "storage/segment/variant/nested_group_provider.h"
#include "storage/segment/variant/nested_group_routing_plan.h"
#include "storage/segment/variant/variant_statistics.h"
#include "storage/segment/variant/variant_streaming_compaction_writer.h"
#include "storage/tablet/tablet_schema.h"

namespace doris {

class ColumnVariant;
class OlapBlockDataConvertor;
struct VariantColumnData;
namespace segment_v2 {

#include "common/compile_check_begin.h"

class ColumnWriter;
class ScalarColumnWriter;
class VariantV2ColumnWriter;
class VariantShredder;
struct VariantShreddedColumns;

// Write already serialized binary data of variant columns into storage.
class VariantBinaryWriter {
public:
    virtual ~VariantBinaryWriter() = default;
    virtual Status init(const TabletColumn* parent_column, int bucket_num, int& column_id,
                        const ColumnWriterOptions& opts, SegmentFooterPB* footer) = 0;
    virtual Status append_data(const TabletColumn* parent_column, const ColumnVariant& src,
                               size_t num_rows, OlapBlockDataConvertor* converter) = 0;
    virtual Status append_shredded(const TabletColumn* parent_column,
                                   const VariantShreddedColumns& shredded, size_t num_rows,
                                   OlapBlockDataConvertor* converter) = 0;
    virtual Status finish() = 0;
    virtual Status write_data() = 0;
    virtual Status write_ordinal_index() = 0;
    virtual Status write_zone_map() = 0;
    virtual Status write_inverted_index() = 0;
    virtual Status write_bloom_filter_index() = 0;
    virtual uint64_t estimate_buffer_size() const = 0;
    // Sums `getter`, one of the ColumnWriter data bytes getters, over the owned column writers.
    virtual uint64_t get_total_data_pages_bytes(ColumnWriter::DataBytesGetter getter) const = 0;
    virtual void merge_stats_to(VariantStatistics* stats) const = 0;
};

class VariantDocWriter : public VariantBinaryWriter {
public:
    ~VariantDocWriter() override = default;
    Status init(const TabletColumn* parent_column, int bucket_num, int& column_id,
                const ColumnWriterOptions& opts, SegmentFooterPB* footer) override;
    Status append_data(const TabletColumn* parent_column, const ColumnVariant& src, size_t num_rows,
                       OlapBlockDataConvertor* converter) override;
    Status append_shredded(const TabletColumn* parent_column,
                           const VariantShreddedColumns& shredded, size_t num_rows,
                           OlapBlockDataConvertor* converter) override;
    Status finish() override;
    Status write_data() override;
    Status write_ordinal_index() override;
    Status write_zone_map() override;
    Status write_inverted_index() override;
    Status write_bloom_filter_index() override;
    uint64_t estimate_buffer_size() const override;
    uint64_t get_total_data_pages_bytes(ColumnWriter::DataBytesGetter getter) const override;
    void merge_stats_to(VariantStatistics* stats) const override;

private:
    Status _write_materialized_subcolumn(const TabletColumn& parent_column, std::string_view path,
                                         ColumnVariant::Subcolumn& subcolumn, size_t num_rows,
                                         OlapBlockDataConvertor* converter, int& column_id,
                                         const std::vector<uint32_t>* rowids);
    Status _write_doc_value_column(
            const TabletColumn& parent_column, const ColumnVariant& src, size_t num_rows,
            OlapBlockDataConvertor* converter,
            const phmap::flat_hash_map<StringRef, uint32_t, StringRefHash>& column_stats);

    const TabletColumn* _parent_column = nullptr;
    ColumnWriterOptions _opts;
    int _bucket_num = 0;
    int _first_column_id = -1;
    std::vector<std::unique_ptr<ColumnWriter>> _doc_value_column_writers;
    std::vector<ColumnWriterOptions> _doc_value_column_opts;
    std::vector<std::unique_ptr<ColumnWriter>> _subcolumn_writers;
    std::vector<TabletIndexes> _subcolumns_indexes;
    std::vector<ColumnWriterOptions> _subcolumn_opts;
    VariantStatistics _stats;
};

// Unifies writing of Variant sparse data in two modes:
// 1) Single sparse column: one Map(String,String) column `__DORIS_VARIANT_SPARSE__`
// 2) Bucketized sparse columns: N Map columns `__DORIS_VARIANT_SPARSE__.b{i}`
//
// Responsibilities:
// - Initialize column writers and metas (consuming column_id identically to previous logic)
// - Convert and append Variant's serialized sparse data to storage writers
// - Emit per-column (or per-bucket) sparse path statistics and set meta num_rows
//
// Invariants:
// - `_first_column_id` stores the column_id assigned to the first sparse meta created by init*
//   and is used to bind converter column ids deterministically.
// - Single mode: convert src.get_sparse_column() and append to the single writer, populate
//   out_stats (merged) and write stats to meta
// - Bucket mode: materialize N ColumnMap temporaries, distribute entries by
//   variant_util::variant_sparse_shard_of(path), convert and append per bucket, and write
//   per-bucket stats to metas
class UnifiedSparseColumnWriter : public VariantBinaryWriter {
public:
    ~UnifiedSparseColumnWriter() override = default;
    Status init(const TabletColumn* parent_column, int bucket_num, int& column_id,
                const ColumnWriterOptions& opts, SegmentFooterPB* footer) override;
    Status append_data(const TabletColumn* parent_column, const ColumnVariant& src, size_t num_rows,
                       OlapBlockDataConvertor* converter) override;
    Status append_shredded(const TabletColumn* parent_column,
                           const VariantShreddedColumns& shredded, size_t num_rows,
                           OlapBlockDataConvertor* converter) override;
    uint64_t estimate_buffer_size() const override;
    Status finish() override;
    Status write_data() override;
    Status write_ordinal_index() override;
    Status write_zone_map() override;
    Status write_inverted_index() override;
    Status write_bloom_filter_index() override;
    uint64_t get_total_data_pages_bytes(ColumnWriter::DataBytesGetter getter) const override;
    void merge_stats_to(VariantStatistics* stats) const override;

private:
    // Initialize single sparse column writer and consume one column_id.
    Status init_single(const TabletColumn& sparse_column, int& column_id,
                       const ColumnWriterOptions& base_opts, SegmentFooterPB* footer);

    // Initialize N bucket writers and consume N column_ids.
    Status init_buckets(int bucket_num, const TabletColumn& parent_column, int& column_id,
                        const ColumnWriterOptions& base_opts, SegmentFooterPB* footer);

    Status append_single_sparse(const ColumnVariant& src, size_t num_rows,
                                OlapBlockDataConvertor* converter,
                                const TabletColumn& parent_column);

    Status append_bucket_sparse(const ColumnVariant& src, size_t num_rows,
                                OlapBlockDataConvertor* converter,
                                const TabletColumn& parent_column);

    // Single sparse writer and its options/meta
    std::unique_ptr<ColumnWriter> _single_writer;
    ColumnWriterOptions _single_opts;
    // Bucketized sparse writers and their options/metas (size == bucket_num)
    std::vector<std::unique_ptr<ColumnWriter>> _bucket_writers;
    std::vector<ColumnWriterOptions> _bucket_opts;
    // remember assigned column ids for conversion
    int _first_column_id = -1;
    int _bucket_num = 0;
    VariantStatistics _stats;
};

class VariantV1ColumnWriter {
public:
    VariantV1ColumnWriter(const ColumnWriterOptions& opts, const TabletColumn* column);
    ~VariantV1ColumnWriter();
    Status finalize();
    Status init();
    bool is_finalized() const;
    bool has_streaming_compaction_writer_for_test() const {
        return _streaming_compaction_writer != nullptr;
    }

    Status append_data(const uint8_t** ptr, size_t num_rows);

    Status finish();
    Status write_data();
    Status write_ordinal_index();
    Status write_zone_map();
    Status write_inverted_index();
    Status write_bloom_filter_index();
    uint64_t estimate_buffer_size();
    // Sums `getter`, one of the ColumnWriter data bytes getters, over every column writer of this
    // variant: the root, the materialized subcolumns and the sparse or doc value columns.
    uint64_t get_total_data_pages_bytes(ColumnWriter::DataBytesGetter getter) const;
    Status append_nullable(const uint8_t* null_map, const uint8_t** ptr, size_t num_rows);

private:
    Status _for_each_column_writer(const std::function<Status(ColumnWriter*)>& func);
    bool _can_use_nested_group_streaming_compaction() const;
    Status _ensure_materialized_variant_finalized();
    void _assert_ready_for_index_writes() const;
    Status _process_root_column(ColumnVariant* ptr, OlapBlockDataConvertor* converter,
                                size_t num_rows, int& column_id);
    // Write parse-time subcolumns. This remains the path for nested group, legacy flatten nested,
    // and ordinary VARIANT writes that do not use temporary doc-value staging.
    Status _process_subcolumns(ColumnVariant* ptr, OlapBlockDataConvertor* converter,
                               size_t num_rows, int& column_id);
    // Write plain non-doc VARIANT temporary doc-value staging: selected paths become materialized
    // subcolumns and the remaining paths are emitted to sparse payload columns.
    Status _process_regular_doc_value_staging(ColumnVariant* ptr, OlapBlockDataConvertor* converter,
                                              size_t num_rows, int& column_id);
    Status _process_doc_value_column(ColumnVariant* ptr, OlapBlockDataConvertor* converter,
                                     size_t num_rows, int& column_id);

    Status _process_binary_column(ColumnVariant* ptr, OlapBlockDataConvertor* converter,
                                  size_t num_rows, int& column_id);
    // prepare a column for finalize
    doris::ColumnVariant::MutablePtr _column;
    doris::ColumnUInt8::MutablePtr _null_column;
    ColumnWriterOptions _opts;
    const TabletColumn* _tablet_column = nullptr;
    bool _is_finalized = false;
    // for root column
    std::unique_ptr<ColumnWriter> _root_writer;
    std::vector<std::unique_ptr<ColumnWriter>> _subcolumn_writers;
    std::vector<ColumnWriterOptions> _subcolumn_opts;
    uint64_t _materialized_raw_data_bytes = 0;
    uint64_t _materialized_uncompressed_data_bytes = 0;
    uint64_t _materialized_compressed_data_bytes = 0;
    std::unique_ptr<VariantBinaryWriter> _binary_writer;
    // hold the references of subcolumns indexes
    std::vector<TabletIndexes> _subcolumns_indexes;

    // hold the references of subcolumns info
    std::unordered_map<std::string, TabletSchema::SubColumnInfo> _subcolumns_info;
    std::unique_ptr<NestedGroupWriteProvider> _nested_group_provider;
    VariantStatistics _statistics;
    NestedGroupRoutingPlan _nested_group_routing_plan;
    std::unique_ptr<VariantStreamingCompactionWriter> _streaming_compaction_writer;
};

// Selects the storage writer once from the first physical input column. The tablet schema remains
// format-agnostic: V1 and V2 execution columns both persist the same compatible segment layout.
class VariantColumnWriterImpl {
public:
    VariantColumnWriterImpl(ColumnWriterOptions opts, const TabletColumn* column);
    ~VariantColumnWriterImpl();

    Status finalize();
    Status init();
    bool is_finalized() const;
    bool has_streaming_compaction_writer_for_test() const;

    Status append_data(const uint8_t** ptr, size_t num_rows);
    Status append_nullable(const uint8_t* null_map, const uint8_t** ptr, size_t num_rows);

    Status finish();
    Status write_data();
    Status write_ordinal_index();
    Status write_zone_map();
    Status write_inverted_index();
    Status write_bloom_filter_index();
    uint64_t estimate_buffer_size();
    uint64_t get_total_data_pages_bytes(ColumnWriter::DataBytesGetter getter) const;

private:
    Status _ensure_writer(const VariantColumnData& column);
    Status _ensure_writer_for_empty_segment();
    Status _initialize_v1_writer();

    ColumnWriterOptions _opts;
    const TabletColumn* _tablet_column = nullptr;
    VariantWriterInputFormat _input_format = VariantWriterInputFormat::UNSET;
    bool _initialized = false;
    std::unique_ptr<VariantV1ColumnWriter> _v1_writer;
    std::unique_ptr<VariantV2ColumnWriter> _v2_writer;
};

class VariantDocCompactWriter : public ColumnWriter {
public:
    explicit VariantDocCompactWriter(const ColumnWriterOptions& opts, TabletColumnPtr column);

    ~VariantDocCompactWriter() override;

    Status init() override;
    bool is_finalized() const { return _is_finalized; }

    Status append_data(const uint8_t** ptr, size_t num_rows) override;

    uint64_t estimate_buffer_size() override;

    Status finish() override;
    Status write_data() override;
    Status write_ordinal_index() override;

    Status write_zone_map() override;

    Status write_inverted_index() override;
    Status write_bloom_filter_index() override;
    ordinal_t get_next_rowid() const override { return _next_rowid; }

    uint64_t get_raw_data_bytes() const override {
        return _get_total_data_pages_bytes(&ColumnWriter::get_raw_data_bytes);
    }

    uint64_t get_total_uncompressed_data_pages_bytes() const override {
        return _get_total_data_pages_bytes(&ColumnWriter::get_total_uncompressed_data_pages_bytes);
    }

    uint64_t get_total_compressed_data_pages_bytes() const override {
        return _get_total_data_pages_bytes(&ColumnWriter::get_total_compressed_data_pages_bytes);
    }

    Status append_nulls(size_t num_rows) override {
        return Status::NotSupported("variant writer can not append_nulls");
    }
    Status append_nullable(const uint8_t* null_map, const uint8_t** ptr, size_t num_rows) override;

    Status finish_current_page() override {
        return Status::NotSupported("variant writer has no data, can not finish_current_page");
    }

    Status finalize();

private:
    template <typename Func>
    uint64_t _get_total_data_pages_bytes(Func func) const {
        uint64_t size = std::invoke(func, _doc_value_column_writer.get());
        for (const auto& writer : _subcolumn_writers) {
            size += std::invoke(func, writer.get());
        }
        return size;
    }

    Status _append(const uint8_t* null_map, const uint8_t** ptr, size_t num_rows);
    Status _ensure_input_format(const VariantColumnData& column);
    Status _initialize_v2_shredder();
    Status _write_materialized_subcolumn(const TabletColumn& parent_column, std::string_view path,
                                         ColumnVariant::Subcolumn& subcolumn, size_t num_rows,
                                         OlapBlockDataConvertor* converter, int& column_id,
                                         const std::vector<uint32_t>* rowids);
    Status _write_materialized_subcolumns(const TabletColumn& parent_column,
                                          const VariantShreddedColumns& shredded,
                                          OlapBlockDataConvertor* converter, size_t num_rows,
                                          int& column_id);
    Status _write_doc_value_column(const TabletColumn& parent_column, int bucket_value,
                                   const ColumnPtr& source_column, const DataTypePtr& source_type,
                                   OlapBlockDataConvertor* converter, int column_id,
                                   size_t num_rows);
    Status _finalize_v1(const TabletColumn& parent_column, size_t num_rows,
                        OlapBlockDataConvertor* converter, int& column_id);
    Status _finalize_v2(const TabletColumn& parent_column, size_t num_rows,
                        OlapBlockDataConvertor* converter, int& column_id);

    ordinal_t _next_rowid = 0;
    VariantWriterInputFormat _input_format = VariantWriterInputFormat::UNSET;
    ColumnVariant::MutablePtr _v1_column;
    std::unique_ptr<VariantShredder> _v2_shredder;
    size_t _num_rows = 0;
    ColumnWriterOptions _opts;
    bool _is_finalized = false;
    bool _data_written = false;
    std::unique_ptr<ColumnWriter> _doc_value_column_writer;
    std::vector<std::unique_ptr<ColumnWriter>> _subcolumn_writers;
    std::vector<TabletIndexes> _subcolumns_indexes;
    std::vector<ColumnWriterOptions> _subcolumn_opts;
};

// Legacy test/helper entrypoint. New writer code should use
// variant_writer_helpers::init_column_meta directly.
void _init_column_meta(ColumnMetaPB* meta, uint32_t column_id, const TabletColumn& column,
                       const ColumnWriterOptions& opts);

#include "common/compile_check_end.h"

} // namespace segment_v2
} // namespace doris
