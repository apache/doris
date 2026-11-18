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
#include <sys/types.h>

#include <atomic>
#include <map>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "core/column/column_variant.h"
#include "core/column/subcolumn_tree.h"
#include "nested_group_provider.h"
#include "nested_group_reader.h"
#include "storage/index/indexed_column_reader.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/page_handle.h"
#include "storage/segment/variant/binary_column_reader.h"
#include "storage/segment/variant/hierarchical_data_iterator.h"
#include "storage/segment/variant/variant_external_meta_reader.h"
#include "storage/segment/variant/variant_statistics.h"
#include "storage/tablet/tablet_schema.h"
#include "util/json/path_in_data.h"

namespace roaring {
class Roaring;
}

namespace doris {

class TabletIndex;
class StorageReadOptions;
class TabletSchema;
struct OlapReaderStatistics;

namespace segment_v2 {

#include "common/compile_check_begin.h"

class ColumnIterator;
class InvertedIndexIterator;
class InvertedIndexFileReader;
class ColumnReaderCache;
class NestedGroupReadProvider;
class NestedOffsetsMappingIndex;

/**
 * BinaryColumnCache provides a caching layer for sparse column data access.
 * 
 * The "shared" aspect refers to the ability to share cached column data between
 * multiple iterators or readers that access the same column (SPARSE_COLUMN_PATH). This reduces
 * redundant I/O operations and memory usage when multiple consumers need the
 * same column data.
 * 
 * Key features:
 * - Caches column data after reading to avoid repeated I/O
 * - Maintains state to track the current data validity
 * - Supports both sequential (next_batch) and random (read_by_rowids) access patterns
 * - Optimizes performance by reusing cached data when possible
 * 
 * The cache operates in different states:
 * - INVALID: Cache is uninitialized
 * - INITED: Iterator is initialized but no data cached
 * - SEEKED_NEXT_BATCHED: Data cached from sequential read
 * - READ_BY_ROWIDS: Data cached from random access read
 */
struct BinaryColumnCache {
    const ColumnIteratorUPtr binary_column_iterator = nullptr;
    MutableColumnPtr binary_column = nullptr;

    enum class State : uint8_t {
        INVALID = 0,
        INITED = 1,
        SEEKED_NEXT_BATCHED = 2,
        READ_BY_ROWIDS = 3,
    };
    State state = State::INVALID;

    ordinal_t offset = 0;              // Current offset position for sequential reads
    std::unique_ptr<rowid_t[]> rowids; // Cached row IDs for random access reads
    size_t length = 0;                 // Length of cached data

    BinaryColumnCache() = default;
    BinaryColumnCache(ColumnIteratorUPtr _column_iterator, MutableColumnPtr _column)
            : binary_column_iterator(std::move(_column_iterator)),
              binary_column(std::move(_column)) {}

    Status init(const ColumnIteratorOptions& opts) {
        if (state >= State::INITED) {
            return Status::OK();
        }
        reset(State::INITED);
        return binary_column_iterator->init(opts);
    }

    Status seek_to_ordinal(ordinal_t ord) {
        // in the different batch, we need to reset the state to SEEKED_NEXT_BATCHED
        if (state == State::SEEKED_NEXT_BATCHED && offset == ord) {
            return Status::OK();
        }
        reset(State::SEEKED_NEXT_BATCHED);
        RETURN_IF_ERROR(binary_column_iterator->seek_to_ordinal(ord));
        offset = ord;
        return Status::OK();
    }

    Status next_batch(size_t* _n, bool* _has_null) {
        // length is 0, means data is not cached, need to read from iterator
        if (length != 0) {
            DCHECK(state == State::SEEKED_NEXT_BATCHED);
            *_n = length;
            return Status::OK();
        }
        binary_column->clear();
        DCHECK(state == State::SEEKED_NEXT_BATCHED);
        RETURN_IF_ERROR(binary_column_iterator->next_batch(_n, binary_column, _has_null));
        length = *_n; // update length
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* _rowids, const size_t _count) {
        // if rowsids or count is different from cached data, need to read from iterator
        // in the different batch, we need to reset the state to READ_BY_ROWIDS
        if (is_read_by_rowids(_rowids, _count)) {
            return Status::OK();
        }
        reset(State::READ_BY_ROWIDS);
        RETURN_IF_ERROR(binary_column_iterator->read_by_rowids(_rowids, _count, binary_column));
        length = _count;                              // update length
        rowids = std::make_unique<rowid_t[]>(_count); // update rowids
        std::copy(_rowids, _rowids + _count, rowids.get());
        return Status::OK();
    }

    void reset(State _state) {
        state = _state;
        offset = 0;
        length = 0;
        binary_column->clear();
        rowids.reset();
    }

    bool is_read_by_rowids(const rowid_t* _rowids, const size_t _count) const {
        if (state != State::READ_BY_ROWIDS) {
            return false;
        }
        if (length != _count) {
            return false;
        }
        return std::equal(_rowids, _rowids + _count, rowids.get());
    }

    ordinal_t get_current_ordinal() const { return binary_column_iterator->get_current_ordinal(); }
};

using BinaryColumnCacheSPtr = std::shared_ptr<BinaryColumnCache>;

// key is column path, value is the binary column cache
// column path: SPARSE_COLUMN_PATH, DOC_VALUE_COLUMN_PATH
using PathToBinaryColumnCache = std::unordered_map<std::string, BinaryColumnCacheSPtr>;
using PathToBinaryColumnCacheUPtr = std::unique_ptr<PathToBinaryColumnCache>;

// NestedGroupReader is defined in nested_group_reader.h

class VariantColumnReader : public ColumnReader {
public:
    Status healthy_status() const override;

    uint32_t path_encoding() const { return _path_encoding; }

    VariantColumnReader() = default;

    Status init(const ColumnReaderOptions& opts, ColumnMetaAccessor* accessor,
                const std::shared_ptr<SegmentFooterPB>& footer, int32_t column_uid,
                uint64_t num_rows, io::FileReaderSPtr file_reader,
                OlapReaderStatistics* stats = nullptr,
                const io::IOContext* source_io_ctx = nullptr);

    Status new_iterator(ColumnIteratorUPtr* iterator, const TabletColumn* col,
                        const StorageReadOptions* opt, bool enable_read_ahead = false) override;

    Status new_iterator(ColumnIteratorUPtr* iterator, const TabletColumn* col,
                        const StorageReadOptions* opt, ColumnReaderCache* column_reader_cache,
                        PathToBinaryColumnCache* binary_column_cache_ptr = nullptr);

    virtual const SubcolumnColumnMetaInfo::Node* get_subcolumn_meta_by_path(
            const PathInData& relative_path) const;

    ~VariantColumnReader() override = default;

    FieldType get_meta_type() override { return FieldType::OLAP_FIELD_TYPE_VARIANT; }

    const VariantStatistics* get_stats() const { return _statistics.get(); }

    // Expose raw root column reader for test assertions (e.g., dedup checks).
    const std::shared_ptr<ColumnReader>& get_root_column_reader() const {
        return _root_column_reader;
    }

    int64_t get_metadata_size() const override;

    // Return shared_ptr to ensure the lifetime of TabletIndex objects
    TabletIndexes find_subcolumn_tablet_indexes(const TabletColumn& target_column,
                                                const DataTypePtr& data_type,
                                                OlapReaderStatistics* stats = nullptr,
                                                const TabletSchema* read_schema = nullptr);

    bool exist_in_sparse_column(const PathInData& path) const;

    bool is_exceeded_sparse_column_limit() const;

    const SubcolumnColumnMetaInfo* get_subcolumns_meta_info() const {
        return _subcolumns_meta_info.get();
    }

    // Get the types of all subcolumns in the variant column.
    void get_subcolumns_types(
            std::unordered_map<PathInData, DataTypes, PathInData::Hash>* subcolumns_types) const;

    // Get the typed paths in the variant column.
    void get_typed_paths(std::unordered_set<std::string>* typed_paths) const;

    // Get the nested paths in the variant column.
    void get_nested_paths(std::unordered_set<PathInData, PathInData::Hash>* nested_paths) const;

    // Infer the storage data type for a variant subcolumn using full StorageReadOptions
    // (reader type, tablet schema, etc). This shares the same decision logic as
    // `_build_read_plan`, but does not create any iterator.
    Status infer_data_type_for_path(DataTypePtr* type, const TabletColumn& column,
                                    const StorageReadOptions& opts,
                                    ColumnReaderCache* column_reader_cache);

    // Create a ColumnReader for a sub-column identified by `relative_path`.
    // This method will first try inline footer.columns via footer_ordinal and then
    // fall back to external meta if available. Callers do not need to care about
    // the underlying layout (inline vs external).
    Status create_path_reader(const PathInData& relative_path, const ColumnReaderOptions& opts,
                              ColumnMetaAccessor* accessor, const SegmentFooterPB& footer,
                              const io::FileReaderSPtr& file_reader, uint64_t num_rows,
                              std::shared_ptr<ColumnReader>* out,
                              OlapReaderStatistics* stats = nullptr,
                              const io::IOContext* source_io_ctx = nullptr);

    // Try create a ColumnReader from externalized meta (path -> ColumnMetaPB bytes) if present.
    // Only used internally by create_path_reader. External callers should not rely
    // on external meta details directly.
    Status create_reader_from_external_meta(const std::string& path,
                                            const ColumnReaderOptions& opts,
                                            const io::FileReaderSPtr& file_reader,
                                            uint64_t num_rows, std::shared_ptr<ColumnReader>* out,
                                            OlapReaderStatistics* stats = nullptr,
                                            const io::IOContext* source_io_ctx = nullptr);

    // Ensure external meta is loaded only once across concurrent callers.
    Status load_external_meta_once(OlapReaderStatistics* stats = nullptr,
                                   const io::IOContext* source_io_ctx = nullptr);

    // Determine whether `path` is a strict prefix of any existing subcolumn path.
    // Consider three sources:
    // 1) Extracted subcolumns in `_subcolumns_meta_info`
    // 2) Sparse column statistics in `_statistics->sparse_column_non_null_size`
    // 3) Externalized metas via `_ext_meta_reader`
    Status has_prefix_path(const PathInData& relative_path, bool* has_prefix,
                           OlapReaderStatistics* stats = nullptr,
                           const io::IOContext* io_ctx = nullptr) const;

    // NestedGroup support
    // Get NestedGroup reader for a given array path
    const NestedGroupReader* get_nested_group_reader(const std::string& array_path) const;

    // Find nested group and child path by string path (without is_nested flag)
    // Returns: (nested_group_reader, child_path) or (nullptr, "") if not found
    // This method iterates through all registered nested groups and checks if
    // the path starts with any nested group's path prefix.
    // Example: path="items.id" with nested group "items" -> returns (items_reader, "id")
    // Example: path="id" with nested group kRootNestedGroupPath -> returns (root_reader, "id")
    std::pair<const NestedGroupReader*, std::string> find_nested_group_for_path(
            const std::string& path) const;

    // Collect the chain of nested groups from outer to inner for multi-level nested paths.
    // Returns: (success, chain of nested group readers from outer to inner, child column path)
    // Example: path="level1.level2.deep_id" returns (true, [level1_reader, level2_reader], "deep_id")
    std::tuple<bool, std::vector<const NestedGroupReader*>, std::string> collect_nested_group_chain(
            const std::string& path) const;

    // Get all NestedGroup readers
    const NestedGroupReaders& get_nested_group_readers() const { return _nested_group_readers; }

private:
    // Legacy external keys flatten literal dots, so a tree miss alone is inconclusive.
    bool _has_complete_path_tree() const {
        return _path_encoding == 1 && _external_meta_loaded.load(std::memory_order_acquire);
    }

    // Internal unlocked helpers. Caller must hold `_subcolumns_meta_mutex` when using them.
    bool _is_exceeded_sparse_column_limit_unlocked() const;
    Status _has_prefix_path_unlocked(const PathInData& relative_path, bool* has_prefix,
                                     OlapReaderStatistics* stats = nullptr,
                                     const io::IOContext* io_ctx = nullptr) const;

    // Describe how a variant sub-path should be read. This is a logical plan only and
    // does not create any concrete ColumnIterator.
    enum class ReadKind {
        ROOT_FLAT,          // root variant using `VariantRootColumnIterator`
        LEGACY_V2_PATH,     // project an escaped path from a reconstructed legacy root
        HIERARCHICAL,       // hierarchical merge (root + subcolumns + sparse)
        HIERARCHICAL_DOC,   // hierarchical merge (root + doc)
        LEAF,               // direct leaf reader
        BINARY_EXTRACT,     // extract single path from sparse column
        SPARSE_MERGE,       // merge subcolumns into sparse column
        DEFAULT_NESTED,     // fill nested subcolumn using sibling nested column
        DEFAULT_FILL,       // default iterator when path not exist
        DOC_COMPACT,        // read from doc value column when compaction read
        NESTED_GROUP_WHOLE, // read whole NestedGroup as array<variant>
        NESTED_GROUP_CHILD  // read child from NestedGroup (single or multi-level)
    };

    struct ReadPlan {
        ReadKind kind {ReadKind::DEFAULT_FILL};
        DataTypePtr type;
        // Some root reads still need a final merge with NestedGroup readers even after the actual
        // source iterator kind has been chosen by the planner.
        bool needs_root_merge = false;

        // path & meta context
        PathInData relative_path;
        const SubcolumnColumnMetaInfo::Node* node = nullptr;
        const SubcolumnColumnMetaInfo::Node* root = nullptr;

        // readers for LEAF / sparse cases
        std::shared_ptr<ColumnReader> leaf_column_reader;
        std::shared_ptr<ColumnReader> binary_column_reader;

        // sparse extras
        std::string binary_cache_key;
        std::optional<uint32_t> bucket_index;

        // NestedGroup fields
        std::string nested_child_path; // child path within NestedGroup
        std::string
                nested_group_pruned_path; // prefix path within NestedGroup for object reconstruction
        std::vector<const NestedGroupReader*>
                nested_group_chain; // for nested groups (single or multi-level)
        std::optional<NestedGroupPathFilter> nested_group_path_filter;
    };

    // Build read plan for flat-leaf (compaction/checksum) mode. Only decides the
    // resulting type and how to read, without creating iterators.
    Status _build_read_plan_flat_leaves(ReadPlan* plan, const TabletColumn& col,
                                        const StorageReadOptions* opts,
                                        ColumnReaderCache* column_reader_cache,
                                        PathToBinaryColumnCache* binary_column_cache_ptr);

    // Build read plan for the general hierarchical reading mode.
    Status _build_read_plan(ReadPlan* plan, const TabletColumn& target_col,
                            const StorageReadOptions* opt, ColumnReaderCache* column_reader_cache,
                            PathToBinaryColumnCache* binary_column_cache_ptr);

    static bool _need_read_flat_leaves(const StorageReadOptions* opts,
                                       const TabletColumn& target_col);
    bool _can_use_nested_group_read_path() const;
    // Only root-path reads need the extra merge; child-path reads are already served by the
    // specific iterator selected in the plan.
    bool _needs_root_nested_group_merge(const PathInData& relative_path) const;
    Status _validate_access_paths_debug(const TabletColumn& target_col,
                                        const StorageReadOptions* opt, int32_t col_uid,
                                        const PathInData& relative_path) const;
    bool _try_fill_nested_group_plan(ReadPlan* plan, const TabletColumn& target_col,
                                     const StorageReadOptions* opt, int32_t col_uid,
                                     const PathInData& relative_path) const;
    bool _try_build_nested_group_plan(ReadPlan* plan, const TabletColumn& target_col,
                                      const StorageReadOptions* opt, int32_t col_uid,
                                      const PathInData& relative_path) const;
    Status _try_build_leaf_plan(ReadPlan* plan, int32_t col_uid, const PathInData& relative_path,
                                const SubcolumnColumnMetaInfo::Node* node,
                                ColumnReaderCache* column_reader_cache, OlapReaderStatistics* stats,
                                const io::IOContext* io_ctx);
    Status _try_build_external_leaf_plan(ReadPlan* plan, int32_t col_uid,
                                         const PathInData& relative_path,
                                         ColumnReaderCache* column_reader_cache,
                                         OlapReaderStatistics* stats, const io::IOContext* io_ctx);

    // Materialize a concrete ColumnIterator according to the previously built plan.
    Status _create_iterator_from_plan(ColumnIteratorUPtr* iterator, const ReadPlan& plan,
                                      const TabletColumn& target_col, const StorageReadOptions* opt,
                                      ColumnReaderCache* column_reader_cache,
                                      PathToBinaryColumnCache* binary_column_cache_ptr);
    // Keep the merge wrapper centralized so each read-kind branch only decides where data comes
    // from, not how root NestedGroup readers are stitched together.
    Status _maybe_wrap_root_merge_iterator(ColumnIteratorUPtr* iterator, const ReadPlan& plan,
                                           const StorageReadOptions* opt);
    // init for compaction read
    Status _new_default_iter_with_same_nested(ColumnIteratorUPtr* iterator, const TabletColumn& col,
                                              const StorageReadOptions* opt,
                                              ColumnReaderCache* column_reader_cache);

    Status _create_hierarchical_reader(ColumnIteratorUPtr* reader, int32_t col_uid, PathInData path,
                                       const SubcolumnColumnMetaInfo::Node* node,
                                       const SubcolumnColumnMetaInfo::Node* root,
                                       ColumnReaderCache* column_reader_cache,
                                       OlapReaderStatistics* stats,
                                       HierarchicalDataIterator::ReadType read_type,
                                       bool use_variant_v2, const io::IOContext* io_ctx);
    // Create a reader that merges subcolumns into the destination sparse column.
    // If bucket_index is set, only subcolumns whose path belongs to this bucket will be merged.
    Status _create_sparse_merge_reader(ColumnIteratorUPtr* iterator, const StorageReadOptions* opts,
                                       const TabletColumn& target_col,
                                       BinaryColumnCacheSPtr sparse_column_cache,
                                       ColumnReaderCache* column_reader_cache,
                                       std::optional<uint32_t> bucket_index = std::nullopt);

    static Result<BinaryColumnCacheSPtr> _get_binary_column_cache(
            PathToBinaryColumnCache* binary_column_cache_ptr, const std::string& path,
            std::shared_ptr<ColumnReader> binary_column_reader);

    // Protect subcolumn metadata and statistics during external metadata loading.
    mutable std::shared_mutex _subcolumns_meta_mutex;
    std::atomic<bool> _external_meta_loaded {false};
    std::unique_ptr<SubcolumnColumnMetaInfo> _subcolumns_meta_info;
    // Sparse column readers (single or bucketized)
    std::shared_ptr<BinaryColumnReader> _binary_column_reader;
    uint32_t _path_encoding = 0;
    std::shared_ptr<ColumnReader> _root_column_reader;
    std::unique_ptr<VariantStatistics> _statistics;
    std::shared_ptr<TabletSchema> _tablet_schema;
    // variant_sparse_column_statistics_size
    size_t _variant_sparse_column_statistics_size =
            BeConsts::DEFAULT_VARIANT_MAX_SPARSE_COLUMN_STATS_SIZE;

    // Externalized meta reader (optional)
    std::unique_ptr<VariantExternalMetaReader> _ext_meta_reader;

    io::FileReaderSPtr _segment_file_reader;
    uint64_t _num_rows {0};
    uint32_t _root_unique_id {0};

    // NestedGroup readers for array<object> paths
    NestedGroupReaders _nested_group_readers;
    std::unique_ptr<NestedGroupReadProvider> _nested_group_read_provider;
};

class VariantRootColumnIterator : public ColumnIterator {
public:
    VariantRootColumnIterator() = delete;

    explicit VariantRootColumnIterator(FileColumnIteratorUPtr iter, DataTypePtr v2_type = nullptr)
            : _inner_iter(std::move(iter)), _v2_type(std::move(v2_type)) {}

    ~VariantRootColumnIterator() override = default;

    Status init(const ColumnIteratorOptions& opts) override { return _inner_iter->init(opts); }

    Status seek_to_ordinal(ordinal_t ord_idx) override {
        return _inner_iter->seek_to_ordinal(ord_idx);
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst) {
        bool has_null;
        return next_batch(n, dst, &has_null);
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override;

    Status read_by_rowids(const rowid_t* rowids, const size_t count,
                          MutableColumnPtr& dst) override;

    ordinal_t get_current_ordinal() const override { return _inner_iter->get_current_ordinal(); }

    Status init_prefetcher(const SegmentPrefetchParams& params) override;
    void collect_prefetchers(
            std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>>& prefetchers,
            PrefetcherInitMethod init_method) override;

private:
    Status _process_root_column(MutableColumnPtr& dst, MutableColumnPtr& root_column,
                                const DataTypePtr& most_common_type);
    std::unique_ptr<FileColumnIterator> _inner_iter;
    DataTypePtr _v2_type;
};

class DefaultNestedColumnIterator : public ColumnIterator {
public:
    DefaultNestedColumnIterator(ColumnIteratorUPtr sibling, DataTypePtr file_column_type)
            : _sibling_iter(std::move(sibling)), _file_column_type(std::move(file_column_type)) {}

    Status init(const ColumnIteratorOptions& opts) override {
        if (_sibling_iter) {
            return _sibling_iter->init(opts);
        }
        return Status::OK();
    }

    Status seek_to_ordinal(ordinal_t ord_idx) override {
        _current_rowid = ord_idx;
        if (_sibling_iter) {
            return _sibling_iter->seek_to_ordinal(ord_idx);
        }
        return Status::OK();
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst);

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override;

    Status read_by_rowids(const rowid_t* rowids, const size_t count,
                          MutableColumnPtr& dst) override;

    Status next_batch_of_zone_map(size_t* n, MutableColumnPtr& dst) override {
        return Status::NotSupported("Not supported next_batch_of_zone_map");
    }

    ordinal_t get_current_ordinal() const override {
        if (_sibling_iter) {
            return _sibling_iter->get_current_ordinal();
        }
        return _current_rowid;
    }

private:
    std::unique_ptr<ColumnIterator> _sibling_iter;
    std::shared_ptr<const IDataType> _file_column_type;
    // current rowid
    ordinal_t _current_rowid = 0;
};

#include "common/compile_check_end.h"

} // namespace segment_v2
} // namespace doris
