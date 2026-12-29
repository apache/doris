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
#include "storage/segment/column_reader.h"

#include <gen_cpp/Descriptors_constants.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/olap_file.pb.h>
#include <gen_cpp/segment_v2.pb.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iterator>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "cloud/config.h"
#include "common/cast_set.h"
#include "common/config.h"
#include "core/column/column_map.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_struct.h"
#include "cpp/sync_point.h"
#include "io/fs/file_range_read_scheduler.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_system.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "io/fs/read_ahead_io_resources.h"
#include "io/fs/read_ahead_metrics.h"
#include "runtime/thread_context.h"
#include "storage/cache/page_cache.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/comparison_predicate.h"
#include "storage/segment/column_read_ahead_controller.h"
#include "storage/segment/column_reader_cache.h"
#include "storage/segment/column_writer.h"
#include "storage/segment/mock/mock_segment.h"
#include "storage/segment/read_ahead_file_column_iterator.h"
#include "storage/segment/rle_page.h"
#include "storage/segment/segment.h"
#include "storage/segment/variant/variant_column_reader.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/types.h"
#include "testutil/scoped_storage_page_cache.h"
#include "testutil/test_config.h"
#include "util/coding.h"
#include "util/defer_op.h"
#include "util/faststring.h"
#include "util/json/path_in_data.h"
#include "util/threadpool.h"

namespace doris::segment_v2 {
namespace {
class TestColumnIterator final : public ColumnIterator {
public:
    Status seek_to_ordinal(ordinal_t /* ord */) override { return Status::OK(); }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override {
        dst->insert_many_defaults(*n);
        if (has_null != nullptr) {
            *has_null = false;
        }
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* /* rowids */, const size_t count,
                          MutableColumnPtr& dst) override {
        dst->insert_many_defaults(count);
        return Status::OK();
    }

    ordinal_t get_current_ordinal() const override { return 0; }

    void force_set_read_requirement(ReadRequirement requirement) {
        _read_requirement = requirement;
    }

    using ColumnIterator::AccessPathSplit;

    Result<AccessPathSplit> split_access_paths(const TColumnAccessPaths& access_paths,
                                               bool owns_offset_meta = true) const {
        return _split_access_paths(access_paths, owns_offset_meta);
    }

    Status check_and_set_meta_read_mode(ReadRequirement requirement_before_access_path,
                                        const TColumnAccessPaths& access_paths) {
        auto split = DORIS_TRY(_split_access_paths(access_paths, /*owns_offset_meta=*/true));
        return _check_and_set_meta_read_mode(requirement_before_access_path, split);
    }

    void convert_to_place_holder_column(MutableColumnPtr& dst, size_t count) {
        _convert_to_place_holder_column(dst, count);
    }
};

class CorruptNextReadFileReader final : public io::FileReader {
public:
    explicit CorruptNextReadFileReader(io::FileReaderSPtr inner) : _inner(std::move(inner)) {
        DORIS_CHECK(_inner != nullptr);
    }

    Status close() override { return _inner->close(); }
    const io::Path& path() const override { return _inner->path(); }
    size_t size() const override { return _inner->size(); }
    bool closed() const override { return _inner->closed(); }
    int64_t mtime() const override { return _inner->mtime(); }
    const std::string& get_data_dir_path() override { return _inner->get_data_dir_path(); }

    void corrupt_next_read() { _corrupt_next_read = true; }
    size_t read_calls() const { return _read_calls; }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* io_ctx) override {
        ++_read_calls;
        RETURN_IF_ERROR(_inner->read_at(offset, result, bytes_read, io_ctx));
        if (_corrupt_next_read.exchange(false)) {
            DORIS_CHECK(*bytes_read > 0);
            result.data[0] ^= 1;
        }
        return Status::OK();
    }

private:
    const io::FileReaderSPtr _inner;
    std::atomic<bool> _corrupt_next_read {false};
    std::atomic<size_t> _read_calls {0};
};

TColumnAccessPath create_data_access_path(std::vector<std::string> path) {
    TColumnAccessPath access_path;
    access_path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    access_path.__set_type(TAccessPathType::DATA);
    TDataAccessPath data_access_path;
    data_access_path.__set_path(std::move(path));
    access_path.__set_data_access_path(std::move(data_access_path));
    return access_path;
}

TColumnAccessPath create_legacy_data_access_path(std::vector<std::string> path) {
    TColumnAccessPath access_path;
    access_path.__set_type(TAccessPathType::DATA);
    TDataAccessPath data_access_path;
    data_access_path.__set_path(std::move(path));
    access_path.__set_data_access_path(std::move(data_access_path));
    return access_path;
}

TColumnAccessPath create_meta_access_path(std::vector<std::string> path) {
    TColumnAccessPath access_path;
    access_path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    access_path.__set_type(TAccessPathType::META);
    TMetaAccessPath meta_access_path;
    meta_access_path.__set_path(std::move(path));
    access_path.__set_meta_access_path(std::move(meta_access_path));
    return access_path;
}

std::shared_ptr<ColumnReader> create_test_reader(
        bool is_nullable = false, uint64_t num_rows = 0,
        FieldType field_type = FieldType::OLAP_FIELD_TYPE_INT) {
    auto reader = std::make_shared<ColumnReader>();
    reader->_meta_is_nullable = is_nullable;
    reader->_num_rows = num_rows;
    reader->_meta_type = field_type;
    return reader;
}

class TrackingColumnIterator final : public ColumnIterator {
public:
    Status seek_to_ordinal(ordinal_t ord) override {
        seek_ordinals.emplace_back(ord);
        _current_ordinal = ord;
        return Status::OK();
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override {
        next_batch_sizes.emplace_back(*n);
        if (!need_to_read()) {
            _convert_to_place_holder_column(dst, *n);
            if (has_null != nullptr) {
                *has_null = false;
            }
            return Status::OK();
        }

        _recovery_from_place_holder_column(dst);
        dst->insert_many_defaults(*n);
        _current_ordinal += *n;
        if (has_null != nullptr) {
            *has_null = false;
        }
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* rowids, const size_t count,
                          MutableColumnPtr& dst) override {
        read_by_rowids_batches.emplace_back(rowids, rowids + count);
        if (!need_to_read()) {
            _convert_to_place_holder_column(dst, count);
            return Status::OK();
        }

        _recovery_from_place_holder_column(dst);
        dst->insert_many_defaults(count);
        return Status::OK();
    }

    ordinal_t get_current_ordinal() const override { return _current_ordinal; }

    Status set_access_paths(const TColumnAccessPaths& all_access_paths,
                            const TColumnAccessPaths& predicate_access_paths) override {
        routed_all_access_paths = all_access_paths;
        routed_predicate_access_paths = predicate_access_paths;
        return ColumnIterator::set_access_paths(all_access_paths, predicate_access_paths);
    }

    Status prepare_read_ahead(const ColumnReadAheadHint& hint) override {
        if (const auto* scan = std::get_if<ScanReadAheadHint>(&hint.request)) {
            read_ahead_batches.emplace_back(scan->candidate_rows->begin(),
                                            scan->candidate_rows->end());
            read_ahead_roles.push_back(scan->role);
            read_ahead_reverse.push_back(scan->reverse);
        } else {
            auto rows = std::get<ExactRowReadAheadHint>(hint.request).rowids;
            read_ahead_batches.emplace_back(rows.begin(), rows.end());
            read_ahead_roles.push_back(ColumnReadAheadRole::EAGER);
            read_ahead_reverse.push_back(false);
        }
        return Status::OK();
    }

    void collect_prefetchers(
            std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>>& prefetchers,
            PrefetcherInitMethod init_method) override {
        record_collect_method(init_method);
        prefetchers[init_method].emplace_back(prefetcher());
    }

    SegmentPrefetcher* prefetcher() const {
        return reinterpret_cast<SegmentPrefetcher*>(const_cast<TrackingColumnIterator*>(this));
    }

    void clear_tracking() {
        seek_ordinals.clear();
        next_batch_sizes.clear();
        read_by_rowids_batches.clear();
        collect_methods.clear();
        routed_all_access_paths.clear();
        routed_predicate_access_paths.clear();
        read_ahead_batches.clear();
        read_ahead_roles.clear();
        read_ahead_reverse.clear();
    }

    void convert_to_place_holder_column(MutableColumnPtr& dst, size_t count) {
        _convert_to_place_holder_column(dst, count);
    }

    std::vector<ordinal_t> seek_ordinals;
    std::vector<size_t> next_batch_sizes;
    std::vector<std::vector<rowid_t>> read_by_rowids_batches;
    std::vector<PrefetcherInitMethod> collect_methods;
    TColumnAccessPaths routed_all_access_paths;
    TColumnAccessPaths routed_predicate_access_paths;
    std::vector<std::vector<rowid_t>> read_ahead_batches;
    std::vector<ColumnReadAheadRole> read_ahead_roles;
    std::vector<bool> read_ahead_reverse;

private:
    void record_collect_method(PrefetcherInitMethod init_method) {
        collect_methods.emplace_back(init_method);
    }

    ordinal_t _current_ordinal = 0;
};

class TrackingFileColumnIterator final : public FileColumnIterator {
public:
    explicit TrackingFileColumnIterator(std::shared_ptr<ColumnReader> reader)
            : FileColumnIterator(std::move(reader)) {}

    Status seek_to_ordinal(ordinal_t ord) override {
        seek_ordinals.emplace_back(ord);
        _current_ordinal = ord;
        return Status::OK();
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override {
        next_batch_sizes.emplace_back(*n);
        dst->insert_many_defaults(*n);
        _current_ordinal += *n;
        if (has_null != nullptr) {
            *has_null = false;
        }
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* rowids, const size_t count,
                          MutableColumnPtr& dst) override {
        read_by_rowids_batches.emplace_back(rowids, rowids + count);
        dst->insert_many_defaults(count);
        return Status::OK();
    }

    ordinal_t get_current_ordinal() const override { return _current_ordinal; }

    Status prepare_read_ahead(const ColumnReadAheadHint& hint) override {
        if (const auto* scan = std::get_if<ScanReadAheadHint>(&hint.request)) {
            read_ahead_batches.emplace_back(scan->candidate_rows->begin(),
                                            scan->candidate_rows->end());
            read_ahead_roles.push_back(scan->role);
        } else {
            auto rows = std::get<ExactRowReadAheadHint>(hint.request).rowids;
            read_ahead_batches.emplace_back(rows.begin(), rows.end());
            read_ahead_roles.push_back(ColumnReadAheadRole::EAGER);
        }
        return Status::OK();
    }

    void collect_prefetchers(
            std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>>& prefetchers,
            PrefetcherInitMethod init_method) override {
        record_collect_method(init_method);
        prefetchers[init_method].emplace_back(prefetcher());
    }

    SegmentPrefetcher* prefetcher() const {
        return reinterpret_cast<SegmentPrefetcher*>(const_cast<TrackingFileColumnIterator*>(this));
    }

    std::vector<ordinal_t> seek_ordinals;
    std::vector<size_t> next_batch_sizes;
    std::vector<std::vector<rowid_t>> read_by_rowids_batches;
    std::vector<PrefetcherInitMethod> collect_methods;
    std::vector<std::vector<rowid_t>> read_ahead_batches;
    std::vector<ColumnReadAheadRole> read_ahead_roles;

private:
    void record_collect_method(PrefetcherInitMethod init_method) {
        collect_methods.emplace_back(init_method);
    }

    ordinal_t _current_ordinal = 0;
};

class RowidOffsetFileColumnIterator final : public FileColumnIterator {
public:
    RowidOffsetFileColumnIterator()
            : RowidOffsetFileColumnIterator(
                      std::vector<ordinal_t> {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}) {}

    explicit RowidOffsetFileColumnIterator(std::vector<ordinal_t> offsets)
            : FileColumnIterator(create_test_reader(false, offsets.size() - 1)),
              _offsets(std::move(offsets)) {
        get_current_page()->next_array_item_ordinal = _offsets.back();
    }

    Status seek_to_ordinal(ordinal_t ord) override {
        seek_ordinals.emplace_back(ord);
        _current_ordinal = ord;
        return Status::OK();
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override {
        next_batch_sizes.emplace_back(*n);
        auto& offsets = assert_cast<ColumnOffset64&, TypeCheckOnRelease::DISABLE>(*dst);
        for (size_t i = 0; i < *n; ++i) {
            offsets.insert_value(_offsets[_current_ordinal + i]);
        }
        _current_ordinal += *n;
        if (has_null != nullptr) {
            *has_null = false;
        }
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* rowids, const size_t count,
                          MutableColumnPtr& dst) override {
        read_by_rowids_batches.emplace_back(rowids, rowids + count);
        auto& offsets = assert_cast<ColumnOffset64&, TypeCheckOnRelease::DISABLE>(*dst);
        for (size_t i = 0; i < count; ++i) {
            offsets.insert_value(_offsets[rowids[i]]);
        }
        return Status::OK();
    }

    Status prepare_read_ahead(const ColumnReadAheadHint& hint) override {
        if (const auto* scan = std::get_if<ScanReadAheadHint>(&hint.request)) {
            read_ahead_batches.emplace_back(scan->candidate_rows->begin(),
                                            scan->candidate_rows->end());
            read_ahead_roles.push_back(scan->role);
        } else {
            auto rows = std::get<ExactRowReadAheadHint>(hint.request).rowids;
            read_ahead_batches.emplace_back(rows.begin(), rows.end());
            read_ahead_roles.push_back(ColumnReadAheadRole::EAGER);
        }
        return Status::OK();
    }

    ordinal_t get_current_ordinal() const override { return _current_ordinal; }

    std::vector<ordinal_t> seek_ordinals;
    std::vector<size_t> next_batch_sizes;
    std::vector<std::vector<rowid_t>> read_by_rowids_batches;
    std::vector<std::vector<rowid_t>> read_ahead_batches;
    std::vector<ColumnReadAheadRole> read_ahead_roles;

private:
    std::vector<ordinal_t> _offsets;
    ordinal_t _current_ordinal = 0;
};

class SequentialOffsetFileColumnIterator final : public FileColumnIterator {
public:
    explicit SequentialOffsetFileColumnIterator(std::vector<ordinal_t> offsets)
            : FileColumnIterator(create_test_reader(false, offsets.size() - 1)),
              _offsets(std::move(offsets)) {
        DORIS_CHECK(_offsets.size() > 1);
        get_current_page()->next_array_item_ordinal = _offsets[0];
    }

    Status seek_to_ordinal(ordinal_t ord) override {
        DORIS_CHECK(ord < _offsets.size());
        _current_ordinal = ord;
        get_current_page()->next_array_item_ordinal = _offsets[_current_ordinal];
        return Status::OK();
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override {
        DORIS_CHECK(_current_ordinal + *n < _offsets.size());
        auto& offsets = assert_cast<ColumnOffset64&, TypeCheckOnRelease::DISABLE>(*dst);
        for (size_t i = 0; i < *n; ++i) {
            offsets.insert_value(_offsets[_current_ordinal + i]);
        }
        _current_ordinal += *n;
        get_current_page()->next_array_item_ordinal = _offsets[_current_ordinal];
        if (has_null != nullptr) {
            *has_null = false;
        }
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* rowids, const size_t count,
                          MutableColumnPtr& dst) override {
        auto& offsets = assert_cast<ColumnOffset64&, TypeCheckOnRelease::DISABLE>(*dst);
        for (size_t i = 0; i < count; ++i) {
            DORIS_CHECK(rowids[i] < _offsets.size());
            offsets.insert_value(_offsets[rowids[i]]);
        }
        return Status::OK();
    }

    Status prepare_read_ahead(const ColumnReadAheadHint& hint) override {
        if (const auto* scan = std::get_if<ScanReadAheadHint>(&hint.request)) {
            read_ahead_batches.emplace_back(scan->candidate_rows->begin(),
                                            scan->candidate_rows->end());
        } else {
            auto rows = std::get<ExactRowReadAheadHint>(hint.request).rowids;
            read_ahead_batches.emplace_back(rows.begin(), rows.end());
        }
        return Status::OK();
    }

    ordinal_t get_current_ordinal() const override { return _current_ordinal; }

    std::vector<std::vector<rowid_t>> read_ahead_batches;

private:
    std::vector<ordinal_t> _offsets;
    ordinal_t _current_ordinal = 0;
};

class NullMapOnlyFileColumnIterator final : public FileColumnIterator {
public:
    explicit NullMapOnlyFileColumnIterator(std::shared_ptr<ColumnReader> reader)
            : FileColumnIterator(std::move(reader)) {}

    void force_null_map_only() { _meta_read_mode = MetaReadMode::NULL_MAP_ONLY; }
};

MutableColumnPtr create_int_struct_column(size_t field_count) {
    Columns columns;
    for (size_t i = 0; i < field_count; ++i) {
        columns.emplace_back(ColumnInt32::create());
    }
    return ColumnStruct::create(std::move(columns));
}

MutableColumnPtr create_nullable_int_struct_column(size_t field_count) {
    return ColumnNullable::create(create_int_struct_column(field_count), ColumnUInt8::create());
}

MutableColumnPtr create_nullable_int_array_column() {
    return ColumnNullable::create(
            ColumnArray::create(ColumnInt32::create(), ColumnArray::ColumnOffsets::create()),
            ColumnUInt8::create());
}

MutableColumnPtr create_nullable_int_map_column() {
    return ColumnNullable::create(ColumnMap::create(ColumnInt32::create(), ColumnInt32::create(),
                                                    ColumnArray::ColumnOffsets::create()),
                                  ColumnUInt8::create());
}

struct TrackingOffsetIterator {
    OffsetFileColumnIteratorUPtr iterator;
    TrackingFileColumnIterator* tracker = nullptr;
};

// The rows of a test as columns: INT values, a column with a null map, and arrays of items,
// row i holding items [offsets[i], offsets[i + 1]).
ColumnPtr ints(const std::vector<int32_t>& values) {
    auto column = ColumnInt32::create();
    column->get_data().assign(values.begin(), values.end());
    return column;
}

ColumnPtr with_nulls(ColumnPtr column, const std::vector<uint8_t>& null_map) {
    auto nulls = ColumnUInt8::create();
    nulls->get_data().assign(null_map.begin(), null_map.end());
    return ColumnNullable::create(std::move(column), std::move(nulls));
}

ColumnPtr offsets_of(const std::vector<uint64_t>& offsets) {
    auto column = ColumnArray::ColumnOffsets::create();
    column->get_data().assign(offsets.begin() + 1, offsets.end());
    return column;
}

ColumnPtr array_column_of(ColumnPtr items, const std::vector<uint64_t>& offsets) {
    return ColumnArray::create(std::move(items), offsets_of(offsets));
}

void write_array_column(const std::string& file_name, ColumnMetaPB* meta,
                        const TabletColumn& tablet_column, size_t num_rows, const IColumn& column) {
    auto fs = io::global_local_filesystem();
    io::FileWriterPtr file_writer;
    auto st = fs->create_file(file_name, &file_writer);
    ASSERT_TRUE(st.ok()) << st.to_string();

    ColumnWriterOptions writer_options;
    writer_options.meta = meta;
    std::unique_ptr<ColumnWriter> writer;
    st = ColumnWriter::create(writer_options, &tablet_column, file_writer.get(), &writer);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(writer->init().ok());

    ASSERT_TRUE(writer->append(column, 0, num_rows).ok());
    ASSERT_TRUE(writer->finish().ok());
    ASSERT_TRUE(writer->write_data().ok());
    ASSERT_TRUE(writer->write_ordinal_index().ok());
    ASSERT_TRUE(file_writer->close().ok());
}

void read_array_baseline(const std::shared_ptr<ColumnReader>& reader,
                         const TabletColumn& tablet_column, const DataTypePtr& column_type,
                         io::FileReader* file_reader, MutableColumnPtr* baseline) {
    ColumnIteratorUPtr iterator;
    OlapReaderStatistics stats;
    ASSERT_TRUE(reader->new_iterator(&iterator, &tablet_column).ok());
    ColumnIteratorOptions options;
    options.stats = &stats;
    options.file_reader = file_reader;
    ASSERT_TRUE(iterator->init(options).ok());
    ASSERT_TRUE(iterator->seek_to_ordinal(0).ok());

    *baseline = column_type->create_column();
    size_t rows_to_read = reader->num_rows();
    bool has_null = false;
    ASSERT_TRUE(iterator->next_batch(&rows_to_read, *baseline, &has_null).ok());
    ASSERT_EQ(reader->num_rows(), rows_to_read);
}

void check_lazy_array_read_matches_baseline(const std::shared_ptr<ColumnReader>& reader,
                                            const TabletColumn& tablet_column,
                                            const DataTypePtr& column_type,
                                            const std::vector<rowid_t>& rowids,
                                            const IColumn& baseline, io::FileReader* file_reader) {
    ColumnIteratorUPtr iterator;
    OlapReaderStatistics stats;
    ASSERT_TRUE(reader->new_iterator(&iterator, &tablet_column).ok());
    ColumnIteratorOptions options;
    options.stats = &stats;
    options.file_reader = file_reader;
    ASSERT_TRUE(iterator->init(options).ok());

    iterator->set_column_name(tablet_column.name());
    TColumnAccessPaths all_paths {create_data_access_path({tablet_column.name()})};
    TColumnAccessPaths predicate_paths {
            create_meta_access_path({tablet_column.name(), ColumnIterator::ACCESS_OFFSET})};
    ASSERT_TRUE(iterator->set_access_paths(all_paths, predicate_paths).ok());

    iterator->set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
    auto lazy = column_type->create_column();
    ASSERT_TRUE(iterator->seek_to_ordinal(0).ok());
    size_t rows_to_read = baseline.size();
    bool has_null = false;
    ASSERT_TRUE(iterator->next_batch(&rows_to_read, lazy, &has_null).ok());
    ASSERT_EQ(baseline.size(), rows_to_read);

    IColumn::Filter filter;
    filter.resize_fill(baseline.size(), 0);
    for (rowid_t rowid : rowids) {
        filter[rowid] = 1;
    }
    lazy = IColumn::mutate(lazy->filter(filter, rowids.size()));

    iterator->set_read_phase(ColumnIterator::ReadPhase::LAZY);
    ASSERT_TRUE(iterator->need_to_read());
    ASSERT_FALSE(iterator->need_to_read_meta_columns());
    ASSERT_TRUE(iterator->read_by_rowids(rowids.data(), rowids.size(), lazy).ok());
    iterator->finalize_lazy_phase(lazy);

    ASSERT_EQ(rowids.size(), lazy->size());
    for (size_t i = 0; i < rowids.size(); ++i) {
        EXPECT_EQ(0, lazy->compare_at(i, rowids[i], baseline, 1));
    }
}

void check_array_read_by_rowids_matches_baseline(const std::shared_ptr<ColumnReader>& reader,
                                                 const TabletColumn& tablet_column,
                                                 const DataTypePtr& column_type,
                                                 const std::vector<rowid_t>& rowids,
                                                 const IColumn& baseline,
                                                 io::FileReader* file_reader) {
    ColumnIteratorUPtr iterator;
    OlapReaderStatistics stats;
    ASSERT_TRUE(reader->new_iterator(&iterator, &tablet_column).ok());
    ColumnIteratorOptions options;
    options.stats = &stats;
    options.file_reader = file_reader;
    ASSERT_TRUE(iterator->init(options).ok());

    auto actual = column_type->create_column();
    ASSERT_TRUE(iterator->read_by_rowids(rowids.data(), rowids.size(), actual).ok());
    ASSERT_EQ(rowids.size(), actual->size());
    for (size_t i = 0; i < rowids.size(); ++i) {
        EXPECT_EQ(0, actual->compare_at(i, rowids[i], baseline, 1));
    }

    check_lazy_array_read_matches_baseline(reader, tablet_column, column_type, rowids, baseline,
                                           file_reader);
}

TrackingOffsetIterator create_tracking_offset_iterator() {
    auto file_iterator = std::make_unique<TrackingFileColumnIterator>(create_test_reader());
    auto* tracker = file_iterator.get();
    return {std::make_unique<OffsetFileColumnIterator>(std::move(file_iterator)), tracker};
}

ThreadPool* read_ahead_test_executor() {
    static std::unique_ptr<ThreadPool> executor = []() {
        std::unique_ptr<ThreadPool> result;
        Status status = ThreadPoolBuilder("ColumnReadAheadTest")
                                .set_min_threads(2)
                                .set_max_threads(8)
                                .build(&result);
        DORIS_CHECK(status.ok());
        return result;
    }();
    return executor.get();
}
} // namespace

static const std::string COLUMN_READER_FILE_TEST_DIR = "./ut_dir/column_reader_test";

std::shared_ptr<const io::FileReadAheadResources> make_file_read_ahead_resources(
        io::FileReaderSPtr source, io::FileRangeReadScheduler* scheduler,
        io::FileRangePlanOptions range_plan = {}, io::FileReadAheadCallbacks callbacks = {},
        size_t eager_window_bytes = 1, size_t lazy_window_bytes = 1) {
    io::FileRangeReadIOContext snapshot;
    snapshot.io_context.query_read_ahead = std::make_shared<io::QueryReadAheadResources>(
            scheduler, nullptr, std::move(range_plan), eager_window_bytes, lazy_window_bytes);
    return std::make_shared<io::FileReadAheadResources>(std::move(source), std::move(snapshot),
                                                        std::move(callbacks));
}

Status new_read_ahead_iterator(const std::shared_ptr<ColumnReader>& reader,
                               ColumnIteratorUPtr* iterator,
                               std::shared_ptr<const io::FileReadAheadResources> resources) {
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    options.io_ctx.reader_type = ReaderType::READER_QUERY;
    options.file_read_ahead = std::move(resources);
    return reader->new_iterator(iterator, nullptr, &options);
}

class ColumnReaderTest : public ::testing::Test {
protected:
    void SetUp() override {
        auto st = io::global_local_filesystem()->delete_directory(COLUMN_READER_FILE_TEST_DIR);
        ASSERT_TRUE(st.ok()) << st.to_string();
        st = io::global_local_filesystem()->create_directory(COLUMN_READER_FILE_TEST_DIR);
        ASSERT_TRUE(st.ok()) << st.to_string();
    }

    void TearDown() override {
        EXPECT_TRUE(
                io::global_local_filesystem()->delete_directory(COLUMN_READER_FILE_TEST_DIR).ok());
    }

    Status create_int_column_file(const std::string& name, size_t num_rows, size_t page_size,
                                  ColumnMetaPB* meta, io::FileReaderSPtr* file_reader,
                                  bool need_zone_map = false, bool need_bloom_filter = false) {
        DORIS_CHECK(meta != nullptr);
        DORIS_CHECK(file_reader != nullptr);
        const std::string path = COLUMN_READER_FILE_TEST_DIR + "/" + name;
        auto fs = io::global_local_filesystem();
        io::FileWriterPtr file_writer;
        RETURN_IF_ERROR(fs->create_file(path, &file_writer));

        ColumnWriterOptions writer_options;
        writer_options.meta = meta;
        meta->set_column_id(0);
        meta->set_unique_id(0);
        meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
        meta->set_length(0);
        meta->set_encoding(PLAIN_ENCODING);
        meta->set_compression(segment_v2::CompressionTypePB::LZ4F);
        meta->set_is_nullable(false);
        writer_options.data_page_size = page_size;
        writer_options.need_zone_map = need_zone_map;
        writer_options.need_bloom_filter = need_bloom_filter;

        TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_INT);
        std::unique_ptr<ColumnWriter> writer;
        RETURN_IF_ERROR(ColumnWriter::create(writer_options, &column, file_writer.get(), &writer));
        RETURN_IF_ERROR(writer->init());
        auto values = ColumnInt32::create();
        for (size_t ordinal = 0; ordinal < num_rows; ++ordinal) {
            values->insert_value(cast_set<int32_t>(ordinal));
        }
        RETURN_IF_ERROR(writer->append(*values, 0, num_rows));
        RETURN_IF_ERROR(writer->finish());
        RETURN_IF_ERROR(writer->write_data());
        RETURN_IF_ERROR(writer->write_ordinal_index());
        if (need_zone_map) {
            RETURN_IF_ERROR(writer->write_zone_map());
        }
        if (need_bloom_filter) {
            RETURN_IF_ERROR(writer->write_bloom_filter_index());
        }
        RETURN_IF_ERROR(file_writer->close());
        return fs->open_file(path, file_reader);
    }

    Status create_dict_column_file(size_t num_rows, ColumnMetaPB* meta,
                                   io::FileReaderSPtr* file_reader,
                                   const std::string& name = "read_ahead_dict",
                                   bool partial_dict = false) {
        const std::string path = COLUMN_READER_FILE_TEST_DIR + "/" + name;
        auto fs = io::global_local_filesystem();
        io::FileWriterPtr file_writer;
        RETURN_IF_ERROR(fs->create_file(path, &file_writer));
        meta->set_column_id(0);
        meta->set_unique_id(0);
        meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_VARCHAR));
        meta->set_length(64);
        meta->set_encoding(DICT_ENCODING);
        meta->set_compression(segment_v2::CompressionTypePB::LZ4F);
        meta->set_is_nullable(false);
        ColumnWriterOptions options;
        options.meta = meta;
        options.data_page_size = 128;
        if (partial_dict) {
            options.dict_page_size = 64;
        }
        options.need_zone_map = false;
        TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_VARCHAR);
        column.set_length(64);
        std::unique_ptr<ColumnWriter> writer;
        RETURN_IF_ERROR(ColumnWriter::create(options, &column, file_writer.get(), &writer));
        RETURN_IF_ERROR(writer->init());
        auto values = ColumnString::create();
        for (size_t i = 0; i < num_rows; ++i) {
            std::string value =
                    partial_dict ? "dict_val_" + std::to_string(i) : std::string(i % 7 + 1, 'a');
            values->insert_data(value.data(), value.size());
        }
        RETURN_IF_ERROR(writer->append(*values, 0, num_rows));
        RETURN_IF_ERROR(writer->finish());
        RETURN_IF_ERROR(writer->write_data());
        RETURN_IF_ERROR(writer->write_ordinal_index());
        RETURN_IF_ERROR(file_writer->close());
        return fs->open_file(path, file_reader);
    }

    void check_page_driven_scan(bool reverse, bool cached, bool reject, bool cache_race = false) {
        constexpr size_t num_rows = 64;
        ColumnMetaPB meta;
        io::FileReaderSPtr source;
        auto status = create_int_column_file("page_driven_scan", num_rows, sizeof(int32_t) * 2,
                                             &meta, &source);
        ASSERT_TRUE(status.ok()) << status;
        ColumnReaderOptions reader_options;
        std::shared_ptr<ColumnReader> reader;
        status = ColumnReader::create(reader_options, meta, num_rows, source, &reader);
        ASSERT_TRUE(status.ok()) << status;
        if (cached) {
            // Populate real PageIO cache entries before installing read-ahead. Repeat for LRU-K
            // admission; subsequent reads must progress without going through the range buffer.
            for (int pass = 0; pass < 2; ++pass) {
                ColumnIteratorUPtr warmup;
                ASSERT_TRUE(reader->new_iterator(&warmup, nullptr).ok());
                OlapReaderStatistics warmup_stats;
                ASSERT_TRUE(warmup->init({
                                                 .use_page_cache = true,
                                                 .file_reader = source.get(),
                                                 .stats = &warmup_stats,
                                                 .io_ctx = {},
                                         })
                                    .ok());
                ASSERT_TRUE(warmup->seek_to_ordinal(0).ok());
                MutableColumnPtr column = ColumnInt32::create();
                size_t count = num_rows;
                ASSERT_TRUE(warmup->next_batch(&count, column).ok());
                ASSERT_EQ(count, num_rows);
            }
        }

        std::unique_ptr<io::FileRangeReadScheduler> scheduler;
        status = io::FileRangeReadScheduler::create(
                {.max_bytes_per_query = reject ? 1UL : 1024 * 1024UL,
                 .max_bytes_per_be = 2 * 1024 * 1024},
                read_ahead_test_executor(), &scheduler);
        ASSERT_TRUE(status.ok()) << status;
        auto resources = make_file_read_ahead_resources(
                source, scheduler.get(),
                {.coalesce_options = {.max_gap_bytes = 64 * 1024,
                                      .max_range_bytes = 1024 * 1024,
                                      .max_read_amplification_ratio = 2.0},
                 .cache_block_size = 1024 * 1024,
                 .block_fill_min_coverage = 1.0},
                io::FileReadAheadCallbacks {
                        .page_cache_probe = cached && !cache_race
                                                    ? make_storage_page_cache_probe(source)
                                                    : io::ReadAheadPageCacheProbe {},
                        .range_consumer_factory = {}});
        OlapReaderStatistics stats;
        stats.read_ahead_stats = resources->statistics;
        ColumnIteratorUPtr iterator;
        ASSERT_TRUE(new_read_ahead_iterator(reader, &iterator, resources).ok());
        ASSERT_TRUE(iterator->init({.use_page_cache = cached,
                                    .file_reader = source.get(),
                                    .stats = &stats,
                                    .io_ctx = {.reader_type = ReaderType::READER_QUERY},
                                    .file_read_ahead = resources})
                            .ok());
        roaring::Roaring rows;
        rows.addRange(0, num_rows);
        ScanReadAheadHint request {.candidate_rows = &rows, .reverse = reverse};
        ASSERT_TRUE(iterator->prepare_read_ahead(request).ok());
        EXPECT_EQ(stats.read_ahead_stats->candidate_pages.value(), 2);
        EXPECT_EQ(stats.read_ahead_stats->submitted_ranges.value() == 0,
                  (cached && !cache_race) || reject);
        const int64_t init_ns = stats.read_ahead_stats->column_init_time.value();
        EXPECT_GT(init_ns, 0);

        // A repeated initialization (e.g. another complex-column read phase) does no work.
        ASSERT_TRUE(iterator->prepare_read_ahead(request).ok());
        EXPECT_EQ(stats.read_ahead_stats->candidate_pages.value(), 2);
        // No later call can rely on the scanner's original row bitmap or current batch.
        rows = roaring::Roaring {};
        const std::vector<rowid_t> rowids =
                reverse ? std::vector<rowid_t> {60, 61, 62, 63, 40, 41, 42, 43, 0, 1, 2, 3}
                        : std::vector<rowid_t> {0, 1, 2, 3, 20, 21, 22, 23, 60, 61, 62, 63};
        MutableColumnPtr output = ColumnInt32::create();
        for (size_t begin = 0; begin < rowids.size(); begin += 4) {
            // Exercise both sequential page loading and exact-rowid page loading.
            if (begin == 0) {
                ASSERT_TRUE(iterator->seek_to_ordinal(rowids[begin]).ok());
                size_t count = 4;
                ASSERT_TRUE(iterator->next_batch(&count, output).ok());
                ASSERT_EQ(count, 4);
            } else {
                ASSERT_TRUE(iterator->read_by_rowids(rowids.data() + begin, 4, output).ok());
            }
        }
        ASSERT_EQ(output->size(), rowids.size());
        const auto& values = assert_cast<const ColumnInt32&>(*output).get_data();
        for (size_t index = 0; index < rowids.size(); ++index) {
            EXPECT_EQ(values[index], rowids[index]);
        }
        auto& metrics = *stats.read_ahead_stats;
        EXPECT_EQ(metrics.current_batch_plan_time.value(), 0);
        EXPECT_EQ(metrics.column_init_time.value(), init_ns);
        EXPECT_GT(metrics.page_advance_time.value(), 0);
        EXPECT_GT(metrics.candidate_pages.value(), 2);
        EXPECT_GE(metrics.column_plan_time.value(), init_ns + metrics.page_advance_time.value());
        if (cached) {
            EXPECT_GT(stats.cached_pages_num, 0);
            EXPECT_EQ(metrics.page_cache_hits.value(),
                      cache_race ? 0 : metrics.candidate_pages.value());
            if (cache_race) {
                EXPECT_GT(metrics.submitted_ranges.value(), 0);
            } else {
                EXPECT_EQ(metrics.submitted_ranges.value(), 0);
            }
            EXPECT_EQ(metrics.consumed_page_bytes.value(), 0);
            EXPECT_EQ(metrics.fallback_pages.value(), 0);
        } else if (reject) {
            EXPECT_GT(metrics.rejected_batches.value(), 0);
            EXPECT_GT(metrics.fallback_pages.value(), 0);
            EXPECT_EQ(metrics.consumed_page_bytes.value(), 0);
        } else {
            EXPECT_GT(metrics.consumed_page_bytes.value(), 0);
            EXPECT_EQ(metrics.fallback_pages.value(), 0);
        }
        iterator.reset();
        scheduler->shutdown();
        read_ahead_test_executor()->wait();
        EXPECT_EQ(resources->query_resources().context->resident_bytes(), 0);
    }

    void check_exact_row_read_ahead(bool corrupt) {
        constexpr size_t num_rows = 64;
        ColumnMetaPB meta;
        io::FileReaderSPtr file;
        ASSERT_TRUE(create_int_column_file("read_ahead_exact", num_rows, sizeof(int32_t) * 2, &meta,
                                           &file)
                            .ok());
        auto source = std::make_shared<CorruptNextReadFileReader>(std::move(file));
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
        OrdinalIndexReader* index = nullptr;
        OlapReaderStatistics stats;
        ASSERT_TRUE(reader->get_ordinal_index_reader(index, false, &stats).ok());
        const auto pointer = index->begin().page();
        const io::FileRange expected {.offset = pointer.offset, .size = pointer.size};
        std::unique_ptr<io::FileRangeReadScheduler> scheduler;
        ASSERT_TRUE(io::FileRangeReadScheduler::create({.max_bytes_per_query = 1024 * 1024,
                                                        .max_bytes_per_be = 2 * 1024 * 1024},
                                                       read_ahead_test_executor(), &scheduler)
                            .ok());
        std::vector<io::FileRange> consumed;
        auto resources = make_file_read_ahead_resources(
                source, scheduler.get(),
                {.coalesce_options = {.max_gap_bytes = 0,
                                      .max_range_bytes = 1024 * 1024,
                                      .max_read_amplification_ratio = 1.0},
                 .cache_block_size = 1024 * 1024,
                 .block_fill_min_coverage = 1.0},
                io::FileReadAheadCallbacks {.range_consumer_factory =
                                                    [&]() -> io::ReadAheadRangeConsumer {
                    return [&](const io::FileRangeRead& read) { consumed.push_back(read.range()); };
                }});
        ColumnIteratorUPtr iterator;
        ASSERT_TRUE(new_read_ahead_iterator(reader, &iterator, resources).ok());
        ASSERT_TRUE(iterator->init({.file_reader = source.get(),
                                    .stats = &stats,
                                    .io_ctx = {.reader_type = ReaderType::READER_QUERY},
                                    .file_read_ahead = resources})
                            .ok());
        if (corrupt) {
            source->corrupt_next_read();
        }
        const size_t before = source->read_calls();
        const rowid_t rowid = 0;
        ASSERT_TRUE(iterator->prepare_read_ahead(ExactRowReadAheadHint {{&rowid, 1}}).ok());
        MutableColumnPtr output = ColumnInt32::create();
        ASSERT_TRUE(iterator->read_by_rowids(&rowid, 1, output).ok());
        ASSERT_EQ(output->size(), 1);
        EXPECT_EQ(assert_cast<const ColumnInt32&>(*output).get_data()[0], 0);
        EXPECT_EQ(source->read_calls(), before + (corrupt ? 2 : 1));
        EXPECT_THAT(consumed, ::testing::ElementsAre(expected));
        EXPECT_EQ(resources->statistics->fallback_pages.value(), corrupt ? 1 : 0);
        EXPECT_EQ(resources->statistics->fallback_bytes.value(), corrupt ? expected.size : 0);
        auto* controller =
                static_cast<ReadAheadFileColumnIterator*>(iterator.get())->_read_ahead.get();
        EXPECT_FALSE(controller->_window->pending(0));
        const auto candidates = resources->statistics->candidate_pages.value();
        ASSERT_TRUE(iterator->prepare_read_ahead(ExactRowReadAheadHint {{&rowid, 1}}).ok());
        EXPECT_EQ(resources->statistics->candidate_pages.value(), candidates);
    }

private:
};

DORIS_TEST_SUITE_CONFIG(ColumnReaderTest) {
    config::disable_storage_page_cache = true;
}

DORIS_TEST_CONFIG(ColumnReaderTest, ReadAheadSubclassPreservesDictionaryInitAndOffsetAccessPaths) {
    config::enable_low_cardinality_optimize = true;
}

TEST_F(ColumnReaderTest, ReadAheadSubclassPreservesDictionaryInitAndOffsetAccessPaths) {
    constexpr size_t num_rows = 128;
    ColumnMetaPB meta;
    io::FileReaderSPtr file;
    ASSERT_TRUE(create_dict_column_file(num_rows, &meta, &file).ok());
    auto source = std::make_shared<CorruptNextReadFileReader>(std::move(file));
    std::unique_ptr<io::FileRangeReadScheduler> scheduler;
    ASSERT_TRUE(io::FileRangeReadScheduler::create(
                        {.max_bytes_per_query = 1024 * 1024, .max_bytes_per_be = 2 * 1024 * 1024},
                        read_ahead_test_executor(), &scheduler)
                        .ok());
    for (bool offsets_only : {false, true}) {
        SCOPED_TRACE(offsets_only);
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
        OlapReaderStatistics stats;
        OrdinalIndexReader* index = nullptr;
        ASSERT_TRUE(reader->get_ordinal_index_reader(index, false, &stats).ok());
        auto resources = make_file_read_ahead_resources(
                source, scheduler.get(),
                {.coalesce_options = {.max_gap_bytes = 0,
                                      .max_range_bytes = 1024 * 1024,
                                      .max_read_amplification_ratio = 1.0},
                 .cache_block_size = 1024 * 1024,
                 .block_fill_min_coverage = 1.0});
        ColumnIteratorUPtr iterator;
        ASSERT_TRUE(new_read_ahead_iterator(reader, &iterator, resources).ok());
        ASSERT_NE(dynamic_cast<ReadAheadStringColumnIterator*>(iterator.get()), nullptr);
        iterator->set_column_name("s");
        if (offsets_only) {
            const TColumnAccessPaths paths {
                    create_meta_access_path({"s", ColumnIterator::ACCESS_OFFSET})};
            ASSERT_TRUE(iterator->set_access_paths(paths, paths).ok());
        }
        EXPECT_EQ(iterator->column_name(), "s");
        EXPECT_EQ(iterator->read_offset_only(), offsets_only);
        EXPECT_FALSE(iterator->read_null_map_only());
        // Corrupt the init-time data-page probe, after loading the ordinal index normally.
        source->corrupt_next_read();
        auto status = iterator->init({.is_predicate_column = true,
                                      .file_reader = source.get(),
                                      .stats = &stats,
                                      .io_ctx = {.reader_type = ReaderType::READER_QUERY},
                                      .file_read_ahead = resources});
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_TRUE(iterator->is_all_dict_encoding());
        EXPECT_GT(stats.total_pages_num, 0);
        EXPECT_EQ(resources->statistics->candidate_pages.value(), 0);
        // Both the failed probe and its retry read from the original source before any hint.
        EXPECT_EQ(resources->statistics->fallback_pages.value(), 2);
        std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>> prefetchers;
        iterator->collect_prefetchers(prefetchers, PrefetcherInitMethod::FROM_ROWIDS);
        EXPECT_TRUE(prefetchers.empty());
        roaring::Roaring rows;
        rows.addRange(0, num_rows);
        ASSERT_TRUE(iterator->prepare_read_ahead(ScanReadAheadHint {.candidate_rows = &rows}).ok());
        ASSERT_TRUE(iterator->seek_to_ordinal(0).ok());
        MutableColumnPtr output = ColumnString::create();
        size_t count = num_rows;
        ASSERT_TRUE(iterator->next_batch(&count, output).ok());
        ASSERT_EQ(count, num_rows);
        ASSERT_EQ(output->size(), num_rows);
        const auto& strings = assert_cast<const ColumnString&>(*output);
        size_t previous_offset = 0;
        for (size_t i = 0; i < num_rows; ++i) {
            EXPECT_EQ(strings.get_offsets()[i] - previous_offset, i % 7 + 1);
            previous_offset = strings.get_offsets()[i];
            if (!offsets_only) {
                EXPECT_EQ(strings.get_data_at(i).to_string(), std::string(i % 7 + 1, 'a'));
            }
        }
    }
    read_ahead_test_executor()->wait();
}

TEST_F(ColumnReaderTest, ReadAheadSubclassMaterializesFilteredLazyRows) {
    constexpr size_t num_rows = 64;
    ColumnMetaPB meta;
    io::FileReaderSPtr source;
    ASSERT_TRUE(create_int_column_file("read_ahead_lazy", num_rows, 16, &meta, &source).ok());
    std::shared_ptr<ColumnReader> reader;
    ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
    std::unique_ptr<io::FileRangeReadScheduler> scheduler;
    ASSERT_TRUE(io::FileRangeReadScheduler::create(
                        {.max_bytes_per_query = 1024 * 1024, .max_bytes_per_be = 2 * 1024 * 1024},
                        read_ahead_test_executor(), &scheduler)
                        .ok());
    auto resources = make_file_read_ahead_resources(
            source, scheduler.get(),
            {.coalesce_options = {.max_gap_bytes = 0,
                                  .max_range_bytes = 1024 * 1024,
                                  .max_read_amplification_ratio = 1.0},
             .cache_block_size = 1024 * 1024,
             .block_fill_min_coverage = 1.0});
    ColumnIteratorUPtr iterator;
    ASSERT_TRUE(new_read_ahead_iterator(reader, &iterator, resources).ok());
    iterator->set_column_name("lazy_output");
    iterator->set_lazy_output_requirement();
    OlapReaderStatistics stats;
    ASSERT_TRUE(iterator->init({.file_reader = source.get(),
                                .stats = &stats,
                                .io_ctx = {.reader_type = ReaderType::READER_QUERY},
                                .file_read_ahead = resources})
                        .ok());
    iterator->set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
    roaring::Roaring rows;
    rows.addRange(0, num_rows);
    ASSERT_TRUE(iterator->prepare_read_ahead(ScanReadAheadHint {.candidate_rows = &rows}).ok());
    EXPECT_EQ(resources->statistics->candidate_pages.value(), 0);
    MutableColumnPtr output = ColumnInt32::create();
    size_t count = num_rows;
    ASSERT_TRUE(iterator->next_batch(&count, output).ok());
    ASSERT_EQ(output->size(), num_rows);
    const std::array<rowid_t, 2> rowids {3, 57};
    IColumn::Filter filter;
    filter.resize_fill(num_rows, 0);
    for (auto rowid : rowids) {
        filter[rowid] = 1;
    }
    output = IColumn::mutate(output->filter(filter, rowids.size()));
    iterator->set_read_phase(ColumnIterator::ReadPhase::LAZY);
    EXPECT_TRUE(iterator->need_to_read());
    EXPECT_TRUE(iterator->need_to_read_meta_columns());
    EXPECT_EQ(iterator->column_name(), "lazy_output");
    EXPECT_EQ(iterator->read_requirement(), ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    ASSERT_TRUE(iterator->prepare_read_ahead(ExactRowReadAheadHint {rowids}).ok());
    ASSERT_TRUE(iterator->read_by_rowids(rowids.data(), rowids.size(), output).ok());
    iterator->finalize_lazy_phase(output);
    ASSERT_EQ(output->size(), rowids.size());
    const auto& values = assert_cast<const ColumnInt32&>(*output).get_data();
    EXPECT_EQ(values[0], 3);
    EXPECT_EQ(values[1], 57);
    EXPECT_GT(resources->statistics->candidate_pages.value(), 0);
    read_ahead_test_executor()->wait();
}

TEST_F(ColumnReaderTest, ReadAheadSelectionDoesNotPropagateToNestedChildren) {
    ColumnMetaPB meta;
    io::FileReaderSPtr source;
    ASSERT_TRUE(create_int_column_file("nested_read_ahead_selection", 64, 32, &meta, &source).ok());
    std::unique_ptr<io::FileRangeReadScheduler> scheduler;
    ASSERT_TRUE(io::FileRangeReadScheduler::create(
                        {.max_bytes_per_query = 4096, .max_bytes_per_be = 8192},
                        read_ahead_test_executor(), &scheduler)
                        .ok());
    auto resources = make_file_read_ahead_resources(source, scheduler.get(), {});
    auto reader = create_test_reader(false, 64, FieldType::OLAP_FIELD_TYPE_ARRAY);
    reader->_sub_readers = {
            create_test_reader(false, 64),
            create_test_reader(false, 64, FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT)};
    ColumnIteratorUPtr iterator;
    ASSERT_TRUE(new_read_ahead_iterator(reader, &iterator, resources).ok());
    auto* array = dynamic_cast<ArrayFileColumnIterator*>(iterator.get());
    ASSERT_NE(array, nullptr);
    EXPECT_EQ(dynamic_cast<ReadAheadFileColumnIterator*>(array->_item_iterator.get()), nullptr);
    auto* offsets = array->_offset_iterator->_offset_iterator.get();
    EXPECT_EQ(dynamic_cast<ReadAheadFileColumnIterator*>(offsets), nullptr);
}

TEST_F(ColumnReaderTest, SegmentSelectsReadAheadScalarSubclasses) {
    ColumnMetaPB meta;
    io::FileReaderSPtr source;
    ASSERT_TRUE(create_int_column_file("wrapper_factory", 64, 32, &meta, &source).ok());
    auto schema = std::make_shared<TabletSchema>();
    TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                        FieldType::OLAP_FIELD_TYPE_INT);
    column.set_unique_id(0);
    column.set_name("i");
    schema->append_column(column);
    testing::NiceMock<MockSegment> segment(schema);
    segment.set_file_reader_for_test(source);
    segment._num_rows = 64;
    auto footer = std::make_shared<SegmentFooterPB>();
    footer->set_num_rows(64);
    *footer->add_columns() = meta;
    ON_CALL(segment, _get_segment_footer(testing::_, testing::_, testing::_))
            .WillByDefault([&](std::shared_ptr<SegmentFooterPB>& result, OlapReaderStatistics*,
                               const io::IOContext*) {
                result = footer;
                return Status::OK();
            });
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    options.io_ctx.reader_type = ReaderType::READER_QUERY;
    std::unique_ptr<io::FileRangeReadScheduler> scheduler;
    ASSERT_TRUE(io::FileRangeReadScheduler::create(
                        {.max_bytes_per_query = 4096, .max_bytes_per_be = 8192},
                        read_ahead_test_executor(), &scheduler)
                        .ok());
    auto resources = make_file_read_ahead_resources(source, scheduler.get(), {});
    options.file_read_ahead = resources;
    options.all_access_paths[0] = {create_data_access_path({"i"})};
    options.predicate_access_paths = options.all_access_paths;
    ColumnIteratorUPtr iterator;
    ASSERT_TRUE(segment.new_column_iterator(column, &iterator, &options).ok());
    EXPECT_NE(dynamic_cast<ReadAheadFileColumnIterator*>(iterator.get()), nullptr);
    EXPECT_EQ(iterator->column_name(), "i");
    EXPECT_EQ(iterator->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
    // A persisted extracted scalar path can also produce a FileColumnIterator.
    auto extracted = column;
    extracted.set_path_info(PathInData("v.i"));
    extracted.set_parent_unique_id(9);
    ASSERT_TRUE(segment.new_column_iterator(extracted, &iterator, &options).ok());
    EXPECT_NE(dynamic_cast<FileColumnIterator*>(iterator.get()), nullptr);
    EXPECT_EQ(dynamic_cast<ReadAheadFileColumnIterator*>(iterator.get()), nullptr);
    auto missing = column;
    missing.set_unique_id(1);
    missing.set_default_value("42");
    ASSERT_TRUE(segment.new_column_iterator(missing, &iterator, &options).ok());
    EXPECT_EQ(dynamic_cast<ReadAheadFileColumnIterator*>(iterator.get()), nullptr);
    EXPECT_NE(dynamic_cast<ConstantColumnIterator*>(iterator.get()), nullptr);
    for (bool has_scan_resources : {false, true}) {
        options.file_read_ahead = has_scan_resources ? resources : nullptr;
        options.io_ctx.reader_type =
                has_scan_resources ? ReaderType::READER_BASE_COMPACTION : ReaderType::READER_QUERY;
        ASSERT_TRUE(segment.new_column_iterator(column, &iterator, &options).ok());
        EXPECT_NE(dynamic_cast<FileColumnIterator*>(iterator.get()), nullptr);
        EXPECT_EQ(dynamic_cast<ReadAheadFileColumnIterator*>(iterator.get()), nullptr);
    }
}

TEST_F(ColumnReaderTest, FileColumnIteratorAdvancesReadAheadOnPageReads) {
    check_page_driven_scan(false, false, false);
}

TEST_F(ColumnReaderTest, FileColumnIteratorAdvancesReadAheadInReverseBatches) {
    check_page_driven_scan(true, false, false);
}

TEST_F(ColumnReaderTest, FileColumnIteratorAdvancesReadAheadThroughPageCacheHits) {
    check_page_driven_scan(false, true, false);
}

TEST_F(ColumnReaderTest, FileColumnIteratorAdvancesReadAheadAfterBudgetRejection) {
    check_page_driven_scan(false, false, true);
}

TEST_F(ColumnReaderTest, PageCacheHitAfterPlanningReleasesUnusedRange) {
    check_page_driven_scan(false, true, false, true);
}

DORIS_TEST_CONFIG(ColumnReaderTest, SharedColumnReaderUsesEachIteratorsIndexCachePolicy) {
    config::disable_storage_page_cache = false;
}

TEST_F(ColumnReaderTest, SharedColumnReaderUsesEachIteratorsIndexCachePolicy) {
    ScopedStoragePageCache scoped_cache(64 * 1024 * 1024, 20);
    static std::atomic<uint64_t> run_id {0};
    const std::string file_name = "shared_index_cache_policy_" +
                                  std::to_string(run_id.fetch_add(1, std::memory_order_relaxed));
    constexpr size_t num_rows = 128;
    ColumnMetaPB meta;
    io::FileReaderSPtr source;
    ASSERT_TRUE(create_int_column_file(file_name, num_rows, sizeof(int32_t) * 32, &meta, &source,
                                       /*need_zone_map=*/true, /*need_bloom_filter=*/true)
                        .ok());

    // First verify uncached index loads do not populate the page cache.
    {
        std::shared_ptr<ColumnReader> uncached_reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &uncached_reader).ok());
        OlapReaderStatistics uncached_stats;
        OrdinalIndexReader* index = nullptr;
        ASSERT_TRUE(uncached_reader->get_ordinal_index_reader(index, false, &uncached_stats).ok());
        ASSERT_GT(index->num_data_pages(), 1);
        EXPECT_EQ(uncached_stats.cached_pages_num, 0);

        const std::vector<ZoneMapPB>* zone_maps = nullptr;
        ASSERT_TRUE(uncached_reader
                            ->get_page_zone_maps({.use_page_cache = false,
                                                  .file_reader = source.get(),
                                                  .stats = &uncached_stats,
                                                  .io_ctx = {}},
                                                 &zone_maps)
                            .ok());
        ASSERT_NE(zone_maps, nullptr);
        EXPECT_EQ(uncached_stats.cached_pages_num, 0);
    }

    // Warm ordinal and zone-map index pages via separate readers so subsequent readers still
    // execute their own first _load_once call.
    for (int pass = 0; pass < 2; ++pass) {
        std::shared_ptr<ColumnReader> warmup_reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &warmup_reader).ok());
        OlapReaderStatistics ordinal_warmup_stats;
        OrdinalIndexReader* index = nullptr;
        ASSERT_TRUE(
                warmup_reader->get_ordinal_index_reader(index, true, &ordinal_warmup_stats).ok());
        ASSERT_GT(index->num_data_pages(), 1);
        if (pass == 0) {
            EXPECT_EQ(ordinal_warmup_stats.cached_pages_num, 0);
        } else {
            EXPECT_EQ(ordinal_warmup_stats.cached_pages_num, 1);
        }

        OlapReaderStatistics zm_warmup_stats;
        const std::vector<ZoneMapPB>* zone_maps = nullptr;
        ASSERT_TRUE(warmup_reader
                            ->get_page_zone_maps({.use_page_cache = true,
                                                  .file_reader = source.get(),
                                                  .stats = &zm_warmup_stats,
                                                  .io_ctx = {}},
                                                 &zone_maps)
                            .ok());
        ASSERT_NE(zone_maps, nullptr);
        if (pass == 0) {
            EXPECT_EQ(zm_warmup_stats.cached_pages_num, 0);
        } else {
            EXPECT_GT(zm_warmup_stats.cached_pages_num, 0);
        }
    }

    // 1. Ordinal index load via seek_to_ordinal after an uncached iterator init on shared reader.
    {
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
        ColumnIteratorUPtr uncached;
        ColumnIteratorUPtr cached;
        ASSERT_TRUE(reader->new_iterator(&uncached, nullptr).ok());
        ASSERT_TRUE(reader->new_iterator(&cached, nullptr).ok());
        OlapReaderStatistics uncached_stats;
        OlapReaderStatistics cached_stats;
        ASSERT_TRUE(uncached->init({.use_page_cache = false,
                                    .file_reader = source.get(),
                                    .stats = &uncached_stats,
                                    .io_ctx = {}})
                            .ok());
        ASSERT_TRUE(cached->init({.use_page_cache = true,
                                  .file_reader = source.get(),
                                  .stats = &cached_stats,
                                  .io_ctx = {}})
                            .ok());

        // Initializing the uncached iterator must not suppress the cached iterator's index hit.
        ASSERT_TRUE(cached->seek_to_ordinal(0).ok());
        EXPECT_EQ(cached_stats.cached_pages_num, 1);
    }

    // 2. Zone-map index load after an uncached iterator init on shared reader.
    {
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
        ColumnIteratorUPtr uncached;
        ASSERT_TRUE(reader->new_iterator(&uncached, nullptr).ok());
        OlapReaderStatistics uncached_stats;
        ASSERT_TRUE(uncached->init({.use_page_cache = false,
                                    .file_reader = source.get(),
                                    .stats = &uncached_stats,
                                    .io_ctx = {}})
                            .ok());

        OlapReaderStatistics zm_stats;
        const std::vector<ZoneMapPB>* zone_maps = nullptr;
        ASSERT_TRUE(reader->get_page_zone_maps({.use_page_cache = true,
                                                .file_reader = source.get(),
                                                .stats = &zm_stats,
                                                .io_ctx = {}},
                                               &zone_maps)
                            .ok());
        ASSERT_NE(zone_maps, nullptr);
        EXPECT_GT(zm_stats.cached_pages_num, 0);
    }

    // 3. Read-ahead window initialization (get_ordinal_index_reader) after uncached iterator init.
    {
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
        ColumnIteratorUPtr uncached;
        ASSERT_TRUE(reader->new_iterator(&uncached, nullptr).ok());
        OlapReaderStatistics uncached_stats;
        ASSERT_TRUE(uncached->init({.use_page_cache = false,
                                    .file_reader = source.get(),
                                    .stats = &uncached_stats,
                                    .io_ctx = {}})
                            .ok());

        std::unique_ptr<io::FileRangeReadScheduler> scheduler;
        ASSERT_TRUE(io::FileRangeReadScheduler::create({.max_bytes_per_query = 1024 * 1024,
                                                        .max_bytes_per_be = 2 * 1024 * 1024},
                                                       read_ahead_test_executor(), &scheduler)
                            .ok());
        auto resources = make_file_read_ahead_resources(
                source, scheduler.get(),
                {.coalesce_options = {.max_gap_bytes = 0,
                                      .max_range_bytes = 1024 * 1024,
                                      .max_read_amplification_ratio = 1.0},
                 .cache_block_size = 1024 * 1024,
                 .block_fill_min_coverage = 1.0});
        OlapReaderStatistics ra_stats;
        ColumnIteratorUPtr ra_iter;
        ASSERT_TRUE(new_read_ahead_iterator(reader, &ra_iter, resources).ok());
        ASSERT_TRUE(ra_iter->init({.use_page_cache = true,
                                   .file_reader = source.get(),
                                   .stats = &ra_stats,
                                   .io_ctx = {.reader_type = ReaderType::READER_QUERY},
                                   .file_read_ahead = resources})
                            .ok());
        roaring::Roaring rows;
        rows.addRange(0, num_rows);
        ASSERT_TRUE(ra_iter->prepare_read_ahead(
                                   ScanReadAheadHint {.candidate_rows = &rows, .reverse = false})
                            .ok());
        EXPECT_EQ(ra_stats.cached_pages_num, 1);
        ra_iter.reset();
        scheduler->shutdown();
        read_ahead_test_executor()->wait();
    }

    // 4. Uncached seek and uncached read-ahead on fresh readers bypass the warm ordinal cache.
    {
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
        ColumnIteratorUPtr uncached;
        ASSERT_TRUE(reader->new_iterator(&uncached, nullptr).ok());
        OlapReaderStatistics uncached_stats;
        ASSERT_TRUE(uncached->init({.use_page_cache = false,
                                    .file_reader = source.get(),
                                    .stats = &uncached_stats,
                                    .io_ctx = {}})
                            .ok());
        ASSERT_TRUE(uncached->seek_to_ordinal(0).ok());
        EXPECT_EQ(uncached_stats.cached_pages_num, 0);
    }
    {
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
        std::unique_ptr<io::FileRangeReadScheduler> scheduler;
        ASSERT_TRUE(io::FileRangeReadScheduler::create({.max_bytes_per_query = 1024 * 1024,
                                                        .max_bytes_per_be = 2 * 1024 * 1024},
                                                       read_ahead_test_executor(), &scheduler)
                            .ok());
        auto resources = make_file_read_ahead_resources(
                source, scheduler.get(),
                {.coalesce_options = {.max_gap_bytes = 0,
                                      .max_range_bytes = 1024 * 1024,
                                      .max_read_amplification_ratio = 1.0},
                 .cache_block_size = 1024 * 1024,
                 .block_fill_min_coverage = 1.0});
        OlapReaderStatistics ra_stats;
        ColumnIteratorUPtr ra_iter;
        ASSERT_TRUE(new_read_ahead_iterator(reader, &ra_iter, resources).ok());
        ASSERT_TRUE(ra_iter->init({.use_page_cache = false,
                                   .file_reader = source.get(),
                                   .stats = &ra_stats,
                                   .io_ctx = {.reader_type = ReaderType::READER_QUERY},
                                   .file_read_ahead = resources})
                            .ok());
        roaring::Roaring rows;
        rows.addRange(0, num_rows);
        ASSERT_TRUE(ra_iter->prepare_read_ahead(
                                   ScanReadAheadHint {.candidate_rows = &rows, .reverse = false})
                            .ok());
        EXPECT_EQ(ra_stats.cached_pages_num, 0);
        ra_iter.reset();
        scheduler->shutdown();
        read_ahead_test_executor()->wait();
    }

    // 5. Scalar zone-map pruning and Bloom pruning through FileColumnIterator honor each
    // iterator's cache policy and return identical row ranges.
    AndBlockColumnPredicate eq_pred;
    std::shared_ptr<ColumnPredicate> eq_col_pred(
            new ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>(
                    0, "", Field::create_field<TYPE_INT>(17)));
    eq_pred.add_column_predicate(SingleColumnBlockPredicate::create_unique(eq_col_pred));
    {
        std::string cached_zm_ranges;
        std::string uncached_zm_ranges;
        for (bool use_cache : {true, false}) {
            std::shared_ptr<ColumnReader> reader;
            ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
            ColumnIteratorUPtr iter;
            ASSERT_TRUE(reader->new_iterator(&iter, nullptr).ok());
            OlapReaderStatistics stats;
            ASSERT_TRUE(iter->init({.use_page_cache = use_cache,
                                    .file_reader = source.get(),
                                    .stats = &stats,
                                    .io_ctx = {}})
                                .ok());
            RowRanges ranges = RowRanges::create_single(num_rows);
            ASSERT_TRUE(iter->get_row_ranges_by_zone_map(&eq_pred, nullptr, &ranges).ok());
            EXPECT_GT(ranges.count(), 0);
            EXPECT_LT(ranges.count(), num_rows);
            if (use_cache) {
                cached_zm_ranges = ranges.to_string();
                EXPECT_GT(stats.cached_pages_num, 0);
            } else {
                uncached_zm_ranges = ranges.to_string();
                EXPECT_EQ(stats.cached_pages_num, 0);
            }
        }
        EXPECT_EQ(cached_zm_ranges, uncached_zm_ranges);
    }
    {
        std::shared_ptr<ColumnReader> shared_reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &shared_reader).ok());
        // Warm Bloom filter pages via a cached iterator.
        {
            ColumnIteratorUPtr warm_iter;
            ASSERT_TRUE(shared_reader->new_iterator(&warm_iter, nullptr).ok());
            OlapReaderStatistics warm_stats;
            ASSERT_TRUE(warm_iter
                                ->init({.use_page_cache = true,
                                        .file_reader = source.get(),
                                        .stats = &warm_stats,
                                        .io_ctx = {}})
                                .ok());
            RowRanges warm_ranges = RowRanges::create_single(num_rows);
            ASSERT_TRUE(warm_iter->get_row_ranges_by_bloom_filter(&eq_pred, &warm_ranges).ok());
        }
        std::string cached_bf_ranges;
        std::string uncached_bf_ranges;
        for (bool use_cache : {true, false}) {
            ColumnIteratorUPtr iter;
            ASSERT_TRUE(shared_reader->new_iterator(&iter, nullptr).ok());
            OlapReaderStatistics stats;
            ASSERT_TRUE(iter->init({.use_page_cache = use_cache,
                                    .file_reader = source.get(),
                                    .stats = &stats,
                                    .io_ctx = {}})
                                .ok());
            RowRanges ranges = RowRanges::create_single(num_rows);
            ASSERT_TRUE(iter->get_row_ranges_by_bloom_filter(&eq_pred, &ranges).ok());
            EXPECT_GT(ranges.count(), 0);
            EXPECT_LT(ranges.count(), num_rows);
            if (use_cache) {
                cached_bf_ranges = ranges.to_string();
                EXPECT_GT(stats.cached_pages_num, 0);
            } else {
                uncached_bf_ranges = ranges.to_string();
                EXPECT_EQ(stats.cached_pages_num, 0);
            }
        }
        EXPECT_EQ(cached_bf_ranges, uncached_bf_ranges);
    }
}

DORIS_TEST_CONFIG(ColumnReaderTest, SharedColumnReaderConcurrentIteratorInitAndSeek) {
    config::disable_storage_page_cache = false;
}

TEST_F(ColumnReaderTest, SharedColumnReaderConcurrentIteratorInitAndSeek) {
    ScopedStoragePageCache scoped_cache(64 * 1024 * 1024, 20);
    static std::atomic<uint64_t> run_id {0};
    const std::string file_name = "shared_concurrent_init_seek_" +
                                  std::to_string(run_id.fetch_add(1, std::memory_order_relaxed));
    constexpr size_t num_rows = 64;
    ColumnMetaPB meta;
    io::FileReaderSPtr source;
    ASSERT_TRUE(create_int_column_file(file_name, num_rows, sizeof(int32_t) * 2, &meta, &source,
                                       /*need_zone_map=*/true)
                        .ok());

    for (int round = 0; round < 8; ++round) {
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());

        constexpr size_t num_threads = 8;
        std::mutex start_mutex;
        std::condition_variable start_cv;
        size_t ready_threads = 0;
        bool start = false;
        bool abort = false;
        std::vector<std::thread> workers;
        workers.reserve(num_threads);
        Defer join_workers([&] {
            {
                std::unique_lock lock(start_mutex);
                abort = true;
                start = true;
            }
            start_cv.notify_all();
            for (auto& worker : workers) {
                if (worker.joinable()) {
                    worker.join();
                }
            }
        });

        for (size_t tid = 0; tid < num_threads; ++tid) {
            workers.emplace_back([&, tid] {
                SCOPED_INIT_THREAD_CONTEXT();
                const bool use_cache = (tid % 2 == 1);
                {
                    std::unique_lock lock(start_mutex);
                    ++ready_threads;
                    start_cv.notify_all();
                    start_cv.wait(lock, [&] { return start; });
                    if (abort) {
                        return;
                    }
                }
                ColumnIteratorUPtr iter;
                ASSERT_TRUE(reader->new_iterator(&iter, nullptr).ok());
                OlapReaderStatistics stats;
                ASSERT_TRUE(iter->init({.use_page_cache = use_cache,
                                        .file_reader = source.get(),
                                        .stats = &stats,
                                        .io_ctx = {}})
                                    .ok());
                const std::array<rowid_t, 4> rowids {0, 17, 33, 63};
                MutableColumnPtr dst = ColumnInt32::create();
                ASSERT_TRUE(iter->read_by_rowids(rowids.data(), rowids.size(), dst).ok());
                const auto& data = assert_cast<const ColumnInt32&>(*dst).get_data();
                ASSERT_EQ(data.size(), rowids.size());
                for (size_t i = 0; i < rowids.size(); ++i) {
                    EXPECT_EQ(data[i], static_cast<int32_t>(rowids[i]));
                }
            });
        }
        {
            std::unique_lock lock(start_mutex);
            start_cv.wait(lock, [&] { return ready_threads == num_threads; });
            start = true;
        }
        start_cv.notify_all();
        for (auto& worker : workers) {
            worker.join();
        }
    }
}

DORIS_TEST_CONFIG(ColumnReaderTest, SharedColumnReaderConcurrentDictEncodingInit) {
    config::disable_storage_page_cache = false;
    config::enable_low_cardinality_optimize = true;
}

TEST_F(ColumnReaderTest, SharedColumnReaderConcurrentDictEncodingInit) {
    ScopedStoragePageCache scoped_cache(64 * 1024 * 1024, 20);
    static std::atomic<uint64_t> run_id {0};
    const uint64_t invocation_id = run_id.fetch_add(1, std::memory_order_relaxed);
    constexpr size_t num_rows = 128;
    for (bool partial_dict : {false, true}) {
        SCOPED_TRACE(partial_dict);
        ColumnMetaPB meta;
        io::FileReaderSPtr source;
        const std::string file_name =
                std::string(partial_dict ? "concurrent_partial_dict_" : "concurrent_all_dict_") +
                std::to_string(invocation_id);
        ASSERT_TRUE(
                create_dict_column_file(num_rows, &meta, &source, file_name, partial_dict).ok());
        const auto expected_type = partial_dict
                                           ? ColumnReader::DictEncodingType::PARTIAL_DICT_ENCODING
                                           : ColumnReader::DictEncodingType::ALL_DICT_ENCODING;

        for (bool all_predicate_threads : {false, true}) {
            SCOPED_TRACE(all_predicate_threads);
            for (int round = 0; round < 6; ++round) {
                std::shared_ptr<ColumnReader> reader;
                ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
                EXPECT_EQ(reader->get_dict_encoding_type(),
                          ColumnReader::DictEncodingType::UNKNOWN_DICT_ENCODING);

                constexpr size_t num_threads = 8;
                std::mutex start_mutex;
                std::condition_variable start_cv;
                size_t ready_threads = 0;
                bool start = false;
                bool abort = false;
                std::vector<std::thread> workers;
                workers.reserve(num_threads);
                Defer join_workers([&] {
                    {
                        std::unique_lock lock(start_mutex);
                        abort = true;
                        start = true;
                    }
                    start_cv.notify_all();
                    for (auto& worker : workers) {
                        if (worker.joinable()) {
                            worker.join();
                        }
                    }
                });

                for (size_t tid = 0; tid < num_threads; ++tid) {
                    workers.emplace_back([&, tid] {
                        SCOPED_INIT_THREAD_CONTEXT();
                        const bool is_pred = all_predicate_threads || (tid % 2 == 0);
                        {
                            std::unique_lock lock(start_mutex);
                            ++ready_threads;
                            start_cv.notify_all();
                            start_cv.wait(lock, [&] { return start; });
                            if (abort) {
                                return;
                            }
                        }
                        ColumnIteratorUPtr iter;
                        ASSERT_TRUE(reader->new_iterator(&iter, nullptr).ok());
                        OlapReaderStatistics stats;
                        ASSERT_TRUE(
                                iter->init({.use_page_cache = true,
                                            .is_predicate_column = is_pred,
                                            .file_reader = source.get(),
                                            .stats = &stats,
                                            .io_ctx = {.reader_type = ReaderType::READER_QUERY}})
                                        .ok());
                        if (is_pred) {
                            EXPECT_EQ(iter->is_all_dict_encoding(), !partial_dict);
                        }
                        ASSERT_TRUE(iter->seek_to_ordinal(0).ok());
                        MutableColumnPtr dst = ColumnString::create();
                        size_t count = num_rows;
                        ASSERT_TRUE(iter->next_batch(&count, dst).ok());
                        ASSERT_EQ(count, num_rows);
                        for (size_t row = 0; row < num_rows; ++row) {
                            const std::string expected = partial_dict
                                                                 ? "dict_val_" + std::to_string(row)
                                                                 : std::string(row % 7 + 1, 'a');
                            EXPECT_EQ(dst->get_data_at(row).to_string(), expected);
                        }
                    });
                }
                {
                    std::unique_lock lock(start_mutex);
                    start_cv.wait(lock, [&] { return ready_threads == num_threads; });
                    start = true;
                }
                start_cv.notify_all();
                for (auto& worker : workers) {
                    worker.join();
                }

                EXPECT_EQ(reader->get_dict_encoding_type(), expected_type);
            }
        }
    }
}

TEST_F(ColumnReaderTest, IndependentIteratorsShareBudgetAndOutliveDestroyedController) {
    constexpr size_t num_rows = 64;
    ColumnMetaPB meta;
    io::FileReaderSPtr source;
    ASSERT_TRUE(create_int_column_file("read_ahead_lifetime", num_rows, sizeof(int32_t) * 2, &meta,
                                       &source)
                        .ok());
    std::shared_ptr<ColumnReader> reader;
    ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
    OlapReaderStatistics stats;
    OrdinalIndexReader* index = nullptr;
    ASSERT_TRUE(reader->get_ordinal_index_reader(index, false, &stats).ok());
    const auto first_page = index->begin().page();
    std::unique_ptr<io::FileRangeReadScheduler> scheduler;
    ASSERT_TRUE(io::FileRangeReadScheduler::create(
                        {.max_bytes_per_query = first_page.size, .max_bytes_per_be = 1024 * 1024},
                        read_ahead_test_executor(), &scheduler)
                        .ok());
    auto range_plan =
            io::FileRangePlanOptions {.coalesce_options = {.max_gap_bytes = 0,
                                                           .max_range_bytes = 1024 * 1024,
                                                           .max_read_amplification_ratio = 1.0},
                                      .cache_block_size = 1024 * 1024,
                                      .block_fill_min_coverage = 1.0};
    auto resources = make_file_read_ahead_resources(source, scheduler.get(), range_plan);
    ColumnIteratorUPtr first, second;
    ASSERT_TRUE(new_read_ahead_iterator(reader, &first, resources).ok());
    ASSERT_TRUE(new_read_ahead_iterator(reader, &second, resources).ok());
    for (auto* iterator : {first.get(), second.get()}) {
        ASSERT_TRUE(iterator->init({.file_reader = source.get(),
                                    .stats = &stats,
                                    .io_ctx = {.reader_type = ReaderType::READER_QUERY},
                                    .file_read_ahead = resources})
                            .ok());
    }
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false;
    bool released = false;
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "FileRangeReadScheduler::_run_task:before_publish_ready",
            [&](auto&&) {
                std::unique_lock lock(mutex);
                entered = true;
                cv.notify_all();
                cv.wait(lock, [&] { return released; });
            },
            &guard);
    sync->enable_processing();
    Defer cleanup {[&] {
        {
            std::lock_guard lock(mutex);
            released = true;
        }
        cv.notify_all();
        scheduler->shutdown();
        read_ahead_test_executor()->wait();
        sync->disable_processing();
        sync->clear_all_call_backs();
    }};
    const rowid_t first_row = 0;
    const rowid_t last_row = num_rows - 1;
    ASSERT_TRUE(first->prepare_read_ahead(ExactRowReadAheadHint {{&first_row, 1}}).ok());
    {
        std::unique_lock lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&] { return entered; }));
    }
    // The first range still owns the entire shared query budget. The second iterator must fall
    // back independently, and destroying the first controller must not cancel their query.
    ASSERT_TRUE(second->prepare_read_ahead(ExactRowReadAheadHint {{&last_row, 1}}).ok());
    EXPECT_GT(resources->statistics->rejected_batches.value(), 0);
    first.reset();
    EXPECT_FALSE(resources->query_resources().context->cancelled());
    EXPECT_EQ(resources->query_resources().context->resident_bytes(), first_page.size);
    {
        std::lock_guard lock(mutex);
        released = true;
    }
    cv.notify_all();
    scheduler->shutdown();
    read_ahead_test_executor()->wait();
    EXPECT_EQ(resources->query_resources().context->resident_bytes(), 0);
    MutableColumnPtr output = ColumnInt32::create();
    ASSERT_TRUE(second->read_by_rowids(&last_row, 1, output).ok());
    EXPECT_EQ(assert_cast<const ColumnInt32&>(*output).get_data()[0], last_row);
    EXPECT_EQ(resources->statistics->fallback_pages.value(), 1);
}

TEST_F(ColumnReaderTest, FileColumnIteratorPreparesCompressedPageByteWindow) {
    constexpr size_t num_rows = 64;
    ColumnMetaPB meta;
    io::FileReaderSPtr source;
    ASSERT_TRUE(create_int_column_file("read_ahead_window", num_rows, sizeof(int32_t) * 2, &meta,
                                       &source)
                        .ok());
    std::shared_ptr<ColumnReader> reader;
    ASSERT_TRUE(ColumnReader::create({}, meta, num_rows, source, &reader).ok());
    std::unique_ptr<io::FileRangeReadScheduler> scheduler;
    ASSERT_TRUE(io::FileRangeReadScheduler::create(
                        {.max_bytes_per_query = 1024 * 1024, .max_bytes_per_be = 2 * 1024 * 1024},
                        read_ahead_test_executor(), &scheduler)
                        .ok());
    auto resources = make_file_read_ahead_resources(
            source, scheduler.get(),
            {.coalesce_options = {.max_gap_bytes = 64 * 1024,
                                  .max_range_bytes = 1024 * 1024,
                                  .max_read_amplification_ratio = 2.0},
             .cache_block_size = 1024 * 1024,
             .block_fill_min_coverage = 1.0},
            {}, static_cast<size_t>(1024 * 1024));
    ColumnIteratorUPtr iterator;
    ASSERT_TRUE(new_read_ahead_iterator(reader, &iterator, resources).ok());
    OlapReaderStatistics stats;
    ASSERT_TRUE(iterator->init({.file_reader = source.get(),
                                .stats = &stats,
                                .io_ctx = {.reader_type = ReaderType::READER_QUERY},
                                .file_read_ahead = resources})
                        .ok());
    roaring::Roaring rows;
    rows.addRange(0, num_rows);
    ASSERT_TRUE(iterator->prepare_read_ahead(ScanReadAheadHint {.candidate_rows = &rows}).ok());
    EXPECT_GT(resources->statistics->candidate_pages.value(), 1);
    auto* controller = static_cast<ReadAheadFileColumnIterator*>(iterator.get())->_read_ahead.get();
    EXPECT_EQ(controller->_window->pending_bytes(),
              static_cast<size_t>(resources->statistics->candidate_bytes.value()));
}

TEST_F(ColumnReaderTest, FileColumnIteratorConsumesSubmittedReadAheadPage) {
    check_exact_row_read_ahead(false);
}

TEST_F(ColumnReaderTest, FileColumnIteratorFallsBackAfterReadAheadChecksumFailure) {
    check_exact_row_read_ahead(true);
}

TEST_F(ColumnReaderTest, FileColumnIteratorRereadsMalformedPageCacheEntry) {
    constexpr size_t num_rows = 64;
    ColumnMetaPB meta;
    io::FileReaderSPtr source;
    auto status = create_int_column_file("malformed_page_cache_entry", num_rows,
                                         sizeof(int32_t) * 16, &meta, &source);
    ASSERT_TRUE(status.ok()) << status;
    std::shared_ptr<ColumnReader> reader;
    status = ColumnReader::create({}, meta, num_rows, source, &reader);
    ASSERT_TRUE(status.ok()) << status;
    auto* cache = StoragePageCache::instance();
    ASSERT_NE(cache, nullptr);

    // A plain iterator: retry_on_error is not armed by read-ahead.
    auto read_all = [&](OlapReaderStatistics* stats, MutableColumnPtr* column) -> Status {
        ColumnIteratorUPtr iterator;
        RETURN_IF_ERROR(reader->new_iterator(&iterator, nullptr));
        RETURN_IF_ERROR(iterator->init({.use_page_cache = true,
                                        .file_reader = source.get(),
                                        .stats = stats,
                                        .io_ctx = {}}));
        RETURN_IF_ERROR(iterator->seek_to_ordinal(0));
        *column = ColumnInt32::create();
        size_t count = num_rows;
        RETURN_IF_ERROR(iterator->next_batch(&count, *column));
        EXPECT_EQ(count, num_rows);
        return Status::OK();
    };
    {
        OlapReaderStatistics stats;
        MutableColumnPtr column;
        status = read_all(&stats, &column);
        ASSERT_TRUE(status.ok()) << status;
    }

    OlapReaderStatistics index_stats;
    OrdinalIndexReader* index = nullptr;
    ASSERT_TRUE(reader->get_ordinal_index_reader(index, &index_stats).ok());
    const auto first_page = index->begin().page();
    StoragePageCache::CacheKey key(source->path().native(), source->size(), first_page.offset);

    // Replace the cached first page with a copy whose body has 18 trailing bytes (#71131).
    // The footer stays intact, so the entry parses in PageIO and fails only in the decoder.
    constexpr size_t extra = 18;
    size_t malformed_size = 0;
    {
        PageCacheHandle valid;
        ASSERT_TRUE(cache->lookup(key, &valid, DATA_PAGE));
        const Slice page = valid.data();
        const uint32_t footer_size =
                decode_fixed32_le(reinterpret_cast<const uint8_t*>(page.data) + page.size - 4);
        const size_t body_size = page.size - 4 - footer_size;
        malformed_size = page.size + extra;
        auto* malformed = new DataPage(malformed_size, true, DATA_PAGE);
        memcpy(malformed->data(), page.data, body_size);
        memset(malformed->data() + body_size, 0, extra);
        memcpy(malformed->data() + body_size + extra, page.data + body_size, footer_size + 4);
        malformed->reset_size(malformed_size);
        PageCacheHandle inserted;
        cache->insert(key, malformed, &inserted, DATA_PAGE, false);
    }
    {
        PageCacheHandle cached;
        ASSERT_TRUE(cache->lookup(key, &cached, DATA_PAGE));
        ASSERT_EQ(cached.data().size, malformed_size);
    }

    OlapReaderStatistics stats;
    MutableColumnPtr column;
    status = read_all(&stats, &column);
    ASSERT_TRUE(status.ok()) << status;
    const auto& values = assert_cast<const ColumnInt32&>(*column).get_data();
    for (size_t row = 0; row < num_rows; ++row) {
        EXPECT_EQ(values[row], static_cast<int32_t>(row));
    }
    // The malformed entry was evicted; the retry read the page without re-caching it.
    PageCacheHandle after;
    EXPECT_FALSE(cache->lookup(key, &after, DATA_PAGE));
}

TEST_F(ColumnReaderTest, StructReadAheadKeepsChildrenOnOriginalPath) {
    auto null_iterator = std::make_unique<TrackingColumnIterator>();
    auto* null_tracker = null_iterator.get();
    auto eager_iterator = std::make_unique<TrackingColumnIterator>();
    auto* eager_tracker = eager_iterator.get();
    eager_iterator->set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);
    auto lazy_iterator = std::make_unique<TrackingColumnIterator>();
    auto* lazy_tracker = lazy_iterator.get();
    lazy_iterator->set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);

    std::vector<ColumnIteratorUPtr> children;
    children.emplace_back(std::move(eager_iterator));
    children.emplace_back(std::move(lazy_iterator));
    StructFileColumnIterator iterator(create_test_reader(true), std::move(null_iterator),
                                      std::move(children));
    iterator.set_read_requirement_self(ColumnIterator::ReadRequirement::PREDICATE);

    roaring::Roaring scan_rowids;
    scan_rowids.addRange(0, 16);
    const rowid_t current_rowids[] = {2, 5};

    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
    auto status = iterator.prepare_read_ahead(ExactRowReadAheadHint {current_rowids});
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(eager_tracker->read_ahead_batches.empty());
    EXPECT_TRUE(lazy_tracker->read_ahead_batches.empty());
    EXPECT_TRUE(null_tracker->read_ahead_batches.empty());

    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    status = iterator.prepare_read_ahead(ExactRowReadAheadHint {current_rowids});
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(eager_tracker->read_ahead_batches.empty());
    EXPECT_TRUE(lazy_tracker->read_ahead_batches.empty());
    EXPECT_TRUE(null_tracker->read_ahead_batches.empty());
}

TEST_F(ColumnReaderTest, MapReadAheadKeepsOffsetsOnOriginalPath) {
    auto offsets_file_iterator = std::make_unique<RowidOffsetFileColumnIterator>();
    auto* offsets_tracker = offsets_file_iterator.get();
    auto offsets_iterator =
            std::make_unique<OffsetFileColumnIterator>(std::move(offsets_file_iterator));
    auto key_iterator = std::make_unique<TrackingColumnIterator>();
    key_iterator->set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    auto value_iterator = std::make_unique<TrackingColumnIterator>();
    value_iterator->set_read_requirement(ColumnIterator::ReadRequirement::SKIP);
    MapFileColumnIterator iterator(create_test_reader(false, 10), nullptr,
                                   std::move(offsets_iterator), std::move(key_iterator),
                                   std::move(value_iterator));
    iterator.set_read_requirement_self(ColumnIterator::ReadRequirement::PREDICATE);

    roaring::Roaring scan_rowids;
    scan_rowids.addRange(0, 10);
    const rowid_t current_rowids[] = {1, 3};

    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
    ASSERT_TRUE(iterator.prepare_read_ahead(ExactRowReadAheadHint {current_rowids}).ok());
    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    ASSERT_TRUE(iterator.prepare_read_ahead(ExactRowReadAheadHint {current_rowids}).ok());

    EXPECT_TRUE(offsets_tracker->read_ahead_batches.empty());
}

TEST_F(ColumnReaderTest, ArrayReadAheadKeepsOffsetsOnOriginalPath) {
    auto offsets_file_iterator = std::make_unique<RowidOffsetFileColumnIterator>();
    auto* offsets_tracker = offsets_file_iterator.get();
    auto offsets_iterator =
            std::make_unique<OffsetFileColumnIterator>(std::move(offsets_file_iterator));
    auto item_iterator = std::make_unique<TrackingColumnIterator>();
    item_iterator->set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    ArrayFileColumnIterator iterator(create_test_reader(false, 10), std::move(offsets_iterator),
                                     std::move(item_iterator), nullptr);
    iterator.set_read_requirement_self(ColumnIterator::ReadRequirement::PREDICATE);

    roaring::Roaring scan_rowids;
    scan_rowids.addRange(0, 10);
    const rowid_t current_rowids[] = {1, 3};

    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
    ASSERT_TRUE(iterator.prepare_read_ahead(ExactRowReadAheadHint {current_rowids}).ok());
    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    ASSERT_TRUE(iterator.prepare_read_ahead(ExactRowReadAheadHint {current_rowids}).ok());

    EXPECT_TRUE(offsets_tracker->read_ahead_batches.empty());
}

TEST_F(ColumnReaderTest, MapRowidReadKeepsChildrenOnOriginalPath) {
    auto offsets_file_iterator = std::make_unique<RowidOffsetFileColumnIterator>();
    auto* offsets_tracker = offsets_file_iterator.get();
    auto offsets_iterator =
            std::make_unique<OffsetFileColumnIterator>(std::move(offsets_file_iterator));
    auto key_iterator = std::make_unique<TrackingColumnIterator>();
    auto* key_tracker = key_iterator.get();
    auto value_iterator = std::make_unique<TrackingColumnIterator>();
    auto* value_tracker = value_iterator.get();
    MapFileColumnIterator iterator(create_test_reader(false, 10), nullptr,
                                   std::move(offsets_iterator), std::move(key_iterator),
                                   std::move(value_iterator));

    roaring::Roaring scan_rowids;
    scan_rowids.addRange(0, 10);
    const rowid_t current_rowids[] = {1, 3};
    auto status = iterator.prepare_read_ahead(
            ScanReadAheadHint {.candidate_rows = &scan_rowids, .reverse = true});
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(offsets_tracker->read_ahead_batches.empty());
    EXPECT_TRUE(key_tracker->read_ahead_batches.empty());
    EXPECT_TRUE(value_tracker->read_ahead_batches.empty());

    MutableColumnPtr output = ColumnMap::create(ColumnInt32::create(), ColumnInt32::create(),
                                                ColumnMap::COffsets::create());
    status = iterator.read_by_rowids(current_rowids, std::size(current_rowids), output);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(key_tracker->read_ahead_batches.empty());
    EXPECT_TRUE(value_tracker->read_ahead_batches.empty());
    EXPECT_THAT(key_tracker->seek_ordinals, ::testing::ElementsAre(1, 3));
    EXPECT_THAT(value_tracker->seek_ordinals, ::testing::ElementsAre(1, 3));
}

TEST_F(ColumnReaderTest, ArraySequentialReadKeepsItemsOnOriginalPath) {
    auto offsets_file_iterator = std::make_unique<SequentialOffsetFileColumnIterator>(
            std::vector<ordinal_t> {0, 2, 3, 6});
    auto* offsets_tracker = offsets_file_iterator.get();
    auto offsets_iterator =
            std::make_unique<OffsetFileColumnIterator>(std::move(offsets_file_iterator));
    auto item_iterator = std::make_unique<TrackingColumnIterator>();
    auto* item_tracker = item_iterator.get();
    ArrayFileColumnIterator iterator(create_test_reader(false, 3), std::move(offsets_iterator),
                                     std::move(item_iterator), nullptr);

    roaring::Roaring scan_rowids;
    scan_rowids.addRange(0, 3);
    auto status = iterator.prepare_read_ahead(
            ScanReadAheadHint {.candidate_rows = &scan_rowids, .reverse = false});
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(offsets_tracker->read_ahead_batches.empty());
    EXPECT_TRUE(item_tracker->read_ahead_batches.empty());

    status = iterator.seek_to_ordinal(0);
    ASSERT_TRUE(status.ok()) << status;
    MutableColumnPtr output =
            ColumnArray::create(ColumnInt32::create(), ColumnArray::ColumnOffsets::create());
    size_t rows = 2;
    status = iterator.next_batch(&rows, output);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(item_tracker->read_ahead_batches.empty());
    EXPECT_THAT(item_tracker->next_batch_sizes, ::testing::ElementsAre(3));
}

TEST_F(ColumnReaderTest, StructLazyMapReadAllowsDifferentChildOrdinals) {
    for (bool skip_keys : {false, true}) {
        SCOPED_TRACE(skip_keys);
        auto skipped = std::make_unique<FileColumnIterator>(create_test_reader());
        auto* skipped_ptr = skipped.get();
        skipped->set_read_requirement(ColumnIterator::ReadRequirement::SKIP);
        auto active = std::make_unique<TrackingColumnIterator>();
        auto* active_ptr = active.get();
        active->set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        ColumnIteratorUPtr keys = skip_keys ? ColumnIteratorUPtr(std::move(skipped))
                                            : ColumnIteratorUPtr(std::move(active));
        ColumnIteratorUPtr values = skip_keys ? ColumnIteratorUPtr(std::move(active))
                                              : ColumnIteratorUPtr(std::move(skipped));
        auto offsets = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<SequentialOffsetFileColumnIterator>(
                        std::vector<ordinal_t> {0, 2, 3, 6}));
        auto map = std::make_unique<MapFileColumnIterator>(
                create_test_reader(false, 3, FieldType::OLAP_FIELD_TYPE_MAP), nullptr,
                std::move(offsets), std::move(keys), std::move(values));
        map->set_read_requirement_self(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        std::vector<ColumnIteratorUPtr> children;
        children.push_back(std::move(map));
        StructFileColumnIterator iterator(
                create_test_reader(false, 3, FieldType::OLAP_FIELD_TYPE_STRUCT), nullptr,
                std::move(children));
        iterator.set_read_requirement_self(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);

        // Real skipped scalar iterators do not seek. The lazy sibling starts at item 2,
        // while the skipped child stays at 0, including when read-ahead is disabled.
        ASSERT_TRUE(iterator.seek_to_ordinal(1).ok());
        EXPECT_EQ(skipped_ptr->get_current_ordinal(), 0);
        EXPECT_EQ(active_ptr->get_current_ordinal(), 2);
        MutableColumnPtr output = ColumnStruct::create(Columns {ColumnMap::create(
                ColumnInt32::create(), ColumnInt32::create(), ColumnMap::COffsets::create())});
        const rowid_t rowids[] = {1, 2};
        auto status = iterator.read_by_rowids(rowids, std::size(rowids), output);
        ASSERT_TRUE(status.ok()) << status;
        const auto& result = assert_cast<const ColumnMap&>(
                assert_cast<const ColumnStruct&>(*output).get_column(0));
        EXPECT_EQ(output->size(), 2);
        EXPECT_THAT(result.get_offsets(), ::testing::ElementsAre(1, 4));
        EXPECT_EQ(result.get_keys().size(), 4);
        EXPECT_EQ(result.get_values().size(), 4);
        EXPECT_EQ(skipped_ptr->get_current_ordinal(), 0);
        EXPECT_EQ(active_ptr->get_current_ordinal(), 6);
        EXPECT_TRUE(active_ptr->read_ahead_batches.empty());
    }
}

TEST_F(ColumnReaderTest, NullableBooleanRowIdsKeepCapacityAcrossRuns) {
    constexpr size_t num_rows = 2048;
    constexpr auto type = FieldType::OLAP_FIELD_TYPE_BOOL;
    // The first one-value append should already leave room for the remaining runs.
    class CheckingDecoder final : public RlePageDecoder<type> {
    public:
        using RlePageDecoder::RlePageDecoder;

        Status read_by_rowids(const rowid_t* ids, ordinal_t first, size_t* n,
                              MutableColumnPtr& dst) override {
            EXPECT_EQ(1U, *n);
            RETURN_IF_ERROR(RlePageDecoder::read_by_rowids(ids, first, n, dst));
            const auto& data = assert_cast<const ColumnUInt8&>(*dst).get_data();
            EXPECT_GE(data.capacity(), size_t {num_rows});
            return Status::OK();
        }
    };

    faststring bitmap;
    RleEncoder<bool> encoder(&bitmap, 1);
    std::vector<rowid_t> rowids(num_rows);
    for (rowid_t i = 0; i < num_rows; ++i) {
        rowids[i] = i;
        encoder.Put(i % 2 != 0);
    }
    encoder.Flush();
    // 1024 non-NULL values, all true, in a single repeated run.
    const uint8_t bytes[] = {0, 4, 0, 0, 0x80, 0x10, 1};
    TrackingFileColumnIterator iterator(create_test_reader(true, num_rows, type));
    auto* page = iterator.get_current_page();
    page->num_rows = num_rows;
    page->has_null = true;
    page->null_decoder = RleDecoder<bool>(bitmap.data(), encoder.len(), 1);
    page->data_decoder =
            std::make_unique<CheckingDecoder>(Slice(bytes, sizeof(bytes)), PageDecoderOptions {});
    ASSERT_TRUE(page->data_decoder->init().ok());
    MutableColumnPtr dst = ColumnNullable::create(ColumnUInt8::create(), ColumnUInt8::create());
    ASSERT_TRUE(iterator.FileColumnIterator::read_by_rowids(rowids.data(), num_rows, dst).ok());
    const auto& result = assert_cast<const ColumnNullable&>(*dst);
    const auto& values = assert_cast<const ColumnUInt8&>(result.get_nested_column()).get_data();
    ASSERT_EQ(num_rows, result.size());
    ASSERT_EQ(num_rows, values.size());
    for (size_t i = 0; i < num_rows; ++i) {
        EXPECT_EQ(i % 2, result.get_null_map_data()[i]);
        EXPECT_EQ(1 - i % 2, values[i]);
    }
}

TEST_F(ColumnReaderTest, BooleanRowIdsAcrossSegments) {
    constexpr auto type = FieldType::OLAP_FIELD_TYPE_BOOL;
    constexpr size_t rows_per_segment = 32;
    constexpr size_t num_segments = 64;
    std::array<rowid_t, rows_per_segment> rowids {};
    for (rowid_t i = 0; i < rows_per_segment; ++i) {
        rowids[i] = i;
    }

    // A partial update opens a new iterator per segment and appends into the same value column.
    for (bool nullable : {false, true}) {
        SCOPED_TRACE(nullable);
        MutableColumnPtr dst = ColumnUInt8::create();
        if (nullable) {
            dst = ColumnNullable::create(std::move(dst), ColumnUInt8::create());
        }
        const auto& column =
                nullable ? assert_cast<const ColumnNullable&>(*dst).get_nested_column() : *dst;
        const auto& values = assert_cast<const ColumnUInt8&>(column).get_data();
        // The nullable page alternates TRUE and NULL, starting with TRUE.
        const uint8_t bitmap[] = {9, 0xAA, 0xAA, 0xAA, 0xAA};
        const uint8_t count = nullable ? 16 : 32;
        const uint8_t bytes[] = {count, 0, 0, 0, static_cast<uint8_t>(count * 2), 1};
        size_t growths = 0;
        for (size_t segment = 0; segment < num_segments; ++segment) {
            TrackingFileColumnIterator iterator(
                    create_test_reader(nullable, rows_per_segment, type));
            auto* page = iterator.get_current_page();
            page->num_rows = rows_per_segment;
            page->has_null = nullable;
            if (nullable) {
                page->null_decoder = RleDecoder<bool>(bitmap, sizeof(bitmap), 1);
            }
            page->data_decoder = std::make_unique<RlePageDecoder<type>>(Slice(bytes, sizeof(bytes)),
                                                                        PageDecoderOptions {});
            ASSERT_TRUE(page->data_decoder->init().ok());
            const auto capacity = values.capacity();
            ASSERT_TRUE(
                    iterator.FileColumnIterator::read_by_rowids(rowids.data(), rowids.size(), dst)
                            .ok());
            growths += values.capacity() != capacity;
        }
        EXPECT_EQ(1U, growths);
        ASSERT_EQ(num_segments * rows_per_segment, dst->size());
        ASSERT_EQ(dst->size(), values.size());
        for (size_t i = 0; i < values.size(); ++i) {
            const bool is_null = nullable && i % 2 != 0;
            EXPECT_EQ(is_null, dst->is_null_at(i));
            EXPECT_EQ(!is_null, values[i]);
        }
    }
}

TEST_F(ColumnReaderTest, FailedBooleanSeekPreservesNullBitmapPosition) {
    // Only row 0 is NULL. The data run has eight of the fifteen declared values.
    const uint8_t bitmap[] = {5, 1, 0};
    const uint8_t data[] = {15, 0, 0, 0, 5, 0x55};
    constexpr auto type = FieldType::OLAP_FIELD_TYPE_BOOL;
    for (int bitmap_size : {2, 3}) {
        FileColumnIterator iterator(create_test_reader(true, 16, type));
        auto* page = iterator.get_current_page();
        page->has_null = true;
        page->null_decoder = RleDecoder<bool>(bitmap, bitmap_size, 1);
        page->data_decoder = std::make_unique<RlePageDecoder<type>>(Slice(data, sizeof(data)),
                                                                    PageDecoderOptions {});
        ASSERT_TRUE(page->data_decoder->init().ok());

        // The shorter bitmap fails first. With the full bitmap the data seek fails.
        EXPECT_TRUE(iterator._seek_to_pos_in_page(page, 10).is<ErrorCode::CORRUPTION>());
        EXPECT_EQ(0, page->offset_in_page);
        ASSERT_TRUE(iterator._seek_to_pos_in_page(page, 1).ok());
        EXPECT_EQ(0, page->data_decoder->current_index());
    }
}

TEST_F(ColumnReaderTest, NullMapOnlyReadBySparseRowidsAcrossPages) {
    ColumnMetaPB meta;
    std::string fname = COLUMN_READER_FILE_TEST_DIR + "/null_map_only_sparse_rowids";
    auto fs = io::global_local_filesystem();

    {
        io::FileWriterPtr file_writer;
        Status st = fs->create_file(fname, &file_writer);
        ASSERT_TRUE(st.ok()) << st.to_string();

        ColumnWriterOptions writer_opts;
        writer_opts.meta = &meta;
        writer_opts.meta->set_column_id(0);
        writer_opts.meta->set_unique_id(0);
        writer_opts.meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
        writer_opts.meta->set_length(0);
        writer_opts.meta->set_encoding(PLAIN_ENCODING);
        writer_opts.meta->set_compression(segment_v2::CompressionTypePB::LZ4F);
        writer_opts.meta->set_is_nullable(true);
        writer_opts.data_page_size = sizeof(int32_t) * 2;
        writer_opts.need_zone_map = false;

        TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_INT);
        std::unique_ptr<ColumnWriter> writer;
        st = ColumnWriter::create(writer_opts, &column, file_writer.get(), &writer);
        ASSERT_TRUE(st.ok()) << st.to_string();
        st = writer->init();
        ASSERT_TRUE(st.ok()) << st.to_string();

        auto values = ColumnInt32::create();
        auto nulls = ColumnUInt8::create();
        for (int32_t i = 0; i < 6; ++i) {
            values->insert_value(i);
            nulls->insert_value((i == 2) ? 1 : 0);
        }
        auto src = ColumnNullable::create(std::move(values), std::move(nulls));
        st = writer->append(*src, 0, 6);
        ASSERT_TRUE(st.ok()) << st.to_string();

        st = writer->finish();
        ASSERT_TRUE(st.ok()) << st.to_string();
        st = writer->write_data();
        ASSERT_TRUE(st.ok()) << st.to_string();
        st = writer->write_ordinal_index();
        ASSERT_TRUE(st.ok()) << st.to_string();
        st = file_writer->close();
        ASSERT_TRUE(st.ok()) << st.to_string();
    }

    io::FileReaderSPtr file_reader;
    auto st = fs->open_file(fname, &file_reader);
    ASSERT_TRUE(st.ok()) << st.to_string();

    ColumnReaderOptions reader_opts;
    std::shared_ptr<ColumnReader> reader;
    st = ColumnReader::create(reader_opts, meta, 6, file_reader, &reader);
    ASSERT_TRUE(st.ok()) << st.to_string();

    NullMapOnlyFileColumnIterator iter(reader);
    ColumnIteratorOptions iter_opts;
    OlapReaderStatistics stats;
    iter_opts.stats = &stats;
    iter_opts.file_reader = file_reader.get();
    st = iter.init(iter_opts);
    ASSERT_TRUE(st.ok()) << st.to_string();
    iter.force_null_map_only();

    MutableColumnPtr dst = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
    const rowid_t rowids[] = {0, 2};
    st = iter.read_by_rowids(rowids, std::size(rowids), dst);
    ASSERT_TRUE(st.ok()) << st.to_string();

    ASSERT_EQ(2, dst->size());
    const auto& nullable_col = assert_cast<const ColumnNullable&>(*dst);
    const auto& null_map = nullable_col.get_null_map_data();
    ASSERT_EQ(2, null_map.size());
    EXPECT_EQ(0, null_map[0]);
    EXPECT_EQ(1, null_map[1]);
    EXPECT_EQ(2, nullable_col.get_nested_column().size());
}

TEST_F(ColumnReaderTest, ArrayReadByRowidsMatchesSequentialReadAcrossPages) {
    // The generated offsets and non-null INT items both exceed the default 64 KiB data-page
    // size, so the selected rowids exercise page transitions in both child streams.
    constexpr size_t num_rows = 12000;
    constexpr size_t max_items_per_row = 3;
    ColumnMetaPB meta;
    TabletColumn array_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                              FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn item_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                             FieldType::OLAP_FIELD_TYPE_INT, true);
    array_column.add_sub_column(item_column);

    std::vector<int32_t> item_values;
    std::vector<uint8_t> item_null_map;
    std::vector<uint64_t> array_offsets(num_rows + 1, 0);
    std::vector<uint8_t> array_null_map(num_rows, 0);
    item_values.reserve(num_rows * max_items_per_row);
    item_null_map.reserve(num_rows * max_items_per_row);
    for (size_t row = 0; row < num_rows; ++row) {
        const bool is_null = row % 7 == 1;
        array_null_map[row] = is_null;
        const size_t item_count = row % 11 == 0 ? 0 : (is_null ? 3 : row % 3 + 1);
        for (size_t item = 0; item < item_count; ++item) {
            item_values.push_back(static_cast<int32_t>(row * 10 + item));
            item_null_map.push_back((row + item) % 5 == 0);
        }
        array_offsets[row + 1] = item_values.size();
    }

    const std::string file_name = COLUMN_READER_FILE_TEST_DIR + "/array_read_by_rowids";
    auto fs = io::global_local_filesystem();
    {
        io::FileWriterPtr file_writer;
        auto st = fs->create_file(file_name, &file_writer);
        ASSERT_TRUE(st.ok()) << st.to_string();

        ColumnWriterOptions writer_options;
        writer_options.meta = &meta;
        writer_options.meta->set_column_id(0);
        writer_options.meta->set_unique_id(0);
        writer_options.meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_ARRAY));
        writer_options.meta->set_length(0);
        writer_options.meta->set_encoding(DEFAULT_ENCODING);
        writer_options.meta->set_compression(CompressionTypePB::LZ4F);
        writer_options.meta->set_is_nullable(true);

        auto* child_meta = meta.add_children_columns();
        child_meta->set_column_id(1);
        child_meta->set_unique_id(1);
        child_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
        child_meta->set_length(0);
        child_meta->set_encoding(BIT_SHUFFLE);
        child_meta->set_compression(CompressionTypePB::LZ4F);
        child_meta->set_is_nullable(true);

        std::unique_ptr<ColumnWriter> writer;
        st = ColumnWriter::create(writer_options, &array_column, file_writer.get(), &writer);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_TRUE(writer->init().ok());
        // Null parent rows keep their physical item span.
        const auto column = with_nulls(
                array_column_of(with_nulls(ints(item_values), item_null_map), array_offsets),
                array_null_map);
        ASSERT_TRUE(writer->append(*column, 0, num_rows).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(file_writer->close().ok());
    }

    io::FileReaderSPtr file_reader;
    auto st = fs->open_file(file_name, &file_reader);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ColumnReaderOptions reader_options;
    std::shared_ptr<ColumnReader> reader;
    st = ColumnReader::create(reader_options, meta, num_rows, file_reader, &reader);
    ASSERT_TRUE(st.ok()) << st.to_string();

    DataTypePtr array_type = std::make_shared<DataTypeArray>(
            std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>()));
    DataTypePtr column_type = std::make_shared<DataTypeNullable>(array_type);
    auto create_iterator = [&](OlapReaderStatistics* stats,
                               ColumnIteratorUPtr* iterator) -> Status {
        RETURN_IF_ERROR(reader->new_iterator(iterator, &array_column));
        ColumnIteratorOptions options;
        options.stats = stats;
        options.file_reader = file_reader.get();
        return (*iterator)->init(options);
    };

    MutableColumnPtr baseline = column_type->create_column();
    {
        ColumnIteratorUPtr iterator;
        OlapReaderStatistics stats;
        st = create_iterator(&stats, &iterator);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_TRUE(iterator->seek_to_ordinal(0).ok());
        size_t rows_to_read = num_rows;
        bool has_null = false;
        st = iterator->next_batch(&rows_to_read, baseline, &has_null);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(num_rows, rows_to_read);
    }

    std::vector<rowid_t> rowids {0, 1, 2, 7, 8, 11, 4095, 4096, 8191, 8192};
    for (rowid_t rowid = 10000; rowid <= 11000; ++rowid) {
        rowids.push_back(rowid);
    }
    rowids.push_back(11998);
    rowids.push_back(11999);
    MutableColumnPtr actual = column_type->create_column();
    {
        ColumnIteratorUPtr iterator;
        OlapReaderStatistics stats;
        st = create_iterator(&stats, &iterator);
        ASSERT_TRUE(st.ok()) << st.to_string();
        st = iterator->read_by_rowids(rowids.data(), rowids.size(), actual);
        ASSERT_TRUE(st.ok()) << st.to_string();
    }

    ASSERT_EQ(1, array_null_map[1]);
    ASSERT_GT(array_offsets[2] - array_offsets[1], 0);
    const auto& baseline_nullable = assert_cast<const ColumnNullable&>(*baseline);
    const auto& baseline_array = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(
            baseline_nullable.get_nested_column());
    ASSERT_EQ(1, baseline_nullable.get_null_map_data()[1]);
    ASSERT_GT(baseline_array.size_at(1), 0);

    // Compare physical item spans as well as logical rows, including payload under NULL parents.
    auto check_selected_rows = [&](const std::vector<rowid_t>& selected_rowids,
                                   const IColumn& result) {
        ASSERT_EQ(selected_rowids.size(), result.size());
        const auto& actual_nullable = assert_cast<const ColumnNullable&>(result);
        const auto& actual_array = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(
                actual_nullable.get_nested_column());
        size_t expected_item_count = 0;
        size_t actual_item_index = 0;
        for (size_t i = 0; i < selected_rowids.size(); ++i) {
            const auto rowid = selected_rowids[i];
            EXPECT_EQ(baseline_nullable.get_null_map_data()[rowid],
                      actual_nullable.get_null_map_data()[i]);

            const size_t row_item_count = baseline_array.size_at(rowid);
            expected_item_count += row_item_count;
            EXPECT_EQ(expected_item_count, actual_array.get_offsets()[i]);
            for (size_t item = 0; item < row_item_count; ++item) {
                EXPECT_EQ(0, actual_array.get_data().compare_at(
                                     actual_item_index, baseline_array.offset_at(rowid) + item,
                                     baseline_array.get_data(), 1));
                ++actual_item_index;
            }
        }
        EXPECT_EQ(expected_item_count, actual_array.get_data().size());
    };
    check_selected_rows(rowids, *actual);

    {
        SCOPED_TRACE("predicate metadata -> filter -> lazy items");
        ColumnIteratorUPtr iterator;
        OlapReaderStatistics stats;
        ASSERT_TRUE(create_iterator(&stats, &iterator).ok());
        iterator->set_column_name("a");
        // The predicate needs the parent lengths, while the output needs complete arrays.
        // Let the same access-path API as production assign parent/child read requirements.
        TColumnAccessPaths all_paths {create_data_access_path({"a"})};
        TColumnAccessPaths predicate_paths {
                create_meta_access_path({"a", ColumnIterator::ACCESS_OFFSET})};
        ASSERT_TRUE(iterator->set_access_paths(all_paths, predicate_paths).ok());
        iterator->set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
        auto lazy = column_type->create_column();
        ASSERT_TRUE(iterator->seek_to_ordinal(0).ok());
        size_t rows_to_read = num_rows;
        bool has_null = false;
        ASSERT_TRUE(iterator->next_batch(&rows_to_read, lazy, &has_null).ok());
        ASSERT_EQ(num_rows, rows_to_read);
        {
            const auto& array = assert_cast<const ColumnArray&>(
                    assert_cast<const ColumnNullable&>(*lazy).get_nested_column());
            ASSERT_EQ(item_values.size(), array.get_data().size());
            // Nullable item defaults are NULL: the predicate phase must not read real items.
            EXPECT_TRUE(array.get_data().only_null());
        }

        IColumn::Filter filter;
        filter.resize_fill(num_rows, 0);
        for (rowid_t rowid : rowids) {
            filter[rowid] = 1;
        }
        lazy = IColumn::mutate(lazy->filter(filter, rowids.size()));
        iterator->set_read_phase(ColumnIterator::ReadPhase::LAZY);
        ASSERT_TRUE(iterator->need_to_read());
        ASSERT_FALSE(iterator->need_to_read_meta_columns());
        ASSERT_TRUE(iterator->read_by_rowids(rowids.data(), rowids.size(), lazy).ok());
        iterator->finalize_lazy_phase(lazy);
        check_selected_rows(rowids, *lazy);
    }
}

TEST_F(ColumnReaderTest, ArrayReadByRowidsNestedArrayMatchesSequentialRead) {
    constexpr size_t num_rows = 12000;
    ColumnMetaPB meta;
    TabletColumn array_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                              FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn nested_array_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                     FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn int_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_INT, true);
    nested_array_column.add_sub_column(int_column);
    array_column.add_sub_column(nested_array_column);
    array_column.set_is_nullable(true);
    nested_array_column.set_is_nullable(true);
    array_column.set_name("a");
    nested_array_column.set_name("item");
    int_column.set_name("item");

    meta.set_column_id(0);
    meta.set_unique_id(0);
    meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_ARRAY));
    meta.set_length(0);
    meta.set_encoding(DEFAULT_ENCODING);
    meta.set_compression(CompressionTypePB::LZ4F);
    meta.set_is_nullable(true);
    auto* nested_meta = meta.add_children_columns();
    nested_meta->set_column_id(1);
    nested_meta->set_unique_id(1);
    nested_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_ARRAY));
    nested_meta->set_length(0);
    nested_meta->set_encoding(DEFAULT_ENCODING);
    nested_meta->set_compression(CompressionTypePB::LZ4F);
    nested_meta->set_is_nullable(true);
    auto* int_meta = nested_meta->add_children_columns();
    int_meta->set_column_id(2);
    int_meta->set_unique_id(2);
    int_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
    int_meta->set_length(0);
    int_meta->set_encoding(BIT_SHUFFLE);
    int_meta->set_compression(CompressionTypePB::LZ4F);
    int_meta->set_is_nullable(true);

    std::vector<int32_t> int_values;
    std::vector<uint8_t> int_null_map;
    std::vector<uint64_t> nested_offsets {0};
    std::vector<uint8_t> nested_item_null_map;
    std::vector<uint64_t> outer_offsets(num_rows + 1, 0);
    std::vector<uint8_t> outer_null_map(num_rows, 0);
    for (size_t row = 0; row < num_rows; ++row) {
        const bool outer_is_null = row % 7 == 1;
        outer_null_map[row] = outer_is_null;
        const size_t item_count = row % 11 == 0 ? 0 : (outer_is_null ? 3 : row % 3 + 1);
        for (size_t item = 0; item < item_count; ++item) {
            const bool item_is_null = (row + item) % 5 == 0;
            nested_item_null_map.push_back(item_is_null);
            const size_t inner_count = item_is_null ? 2 : (row + item) % 3;
            for (size_t inner = 0; inner < inner_count; ++inner) {
                int_values.push_back(static_cast<int32_t>(row * 10 + item * 3 + inner));
                int_null_map.push_back((row + item + inner) % 4 == 0);
            }
            nested_offsets.push_back(int_values.size());
        }
        outer_offsets[row + 1] = nested_item_null_map.size();
    }

    const auto items =
            with_nulls(array_column_of(with_nulls(ints(int_values), int_null_map), nested_offsets),
                       nested_item_null_map);
    const std::string file_name =
            COLUMN_READER_FILE_TEST_DIR + "/array_read_by_rowids_nested_array";
    write_array_column(file_name, &meta, array_column, num_rows,
                       *with_nulls(array_column_of(items, outer_offsets), outer_null_map));

    io::FileReaderSPtr file_reader;
    auto st = io::global_local_filesystem()->open_file(file_name, &file_reader);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ColumnReaderOptions reader_options;
    std::shared_ptr<ColumnReader> reader;
    st = ColumnReader::create(reader_options, meta, num_rows, file_reader, &reader);
    ASSERT_TRUE(st.ok()) << st.to_string();

    DataTypePtr int_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    DataTypePtr nested_array_type = std::make_shared<DataTypeArray>(int_type);
    DataTypePtr outer_item_type = std::make_shared<DataTypeNullable>(nested_array_type);
    DataTypePtr outer_array_type = std::make_shared<DataTypeArray>(outer_item_type);
    DataTypePtr column_type = std::make_shared<DataTypeNullable>(outer_array_type);
    MutableColumnPtr baseline;
    read_array_baseline(reader, array_column, column_type, file_reader.get(), &baseline);
    const std::vector<rowid_t> rowids {0, 1, 2, 7, 11, 4095, 4096, 8191, 11998, 11999};
    check_array_read_by_rowids_matches_baseline(reader, array_column, column_type, rowids,
                                                *baseline, file_reader.get());
}

TEST_F(ColumnReaderTest, ArrayReadByRowidsNestedStructMatchesSequentialRead) {
    constexpr size_t num_rows = 12000;
    ColumnMetaPB meta;
    TabletColumn array_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                              FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn struct_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                               FieldType::OLAP_FIELD_TYPE_STRUCT);
    TabletColumn int_a_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                              FieldType::OLAP_FIELD_TYPE_INT, true);
    TabletColumn int_b_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                              FieldType::OLAP_FIELD_TYPE_INT, true);
    struct_column.add_sub_column(int_a_column);
    struct_column.add_sub_column(int_b_column);
    array_column.add_sub_column(struct_column);
    array_column.set_is_nullable(true);
    struct_column.set_is_nullable(true);
    array_column.set_name("a");
    struct_column.set_name("item");
    int_a_column.set_name("a");
    int_b_column.set_name("b");

    meta.set_column_id(0);
    meta.set_unique_id(0);
    meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_ARRAY));
    meta.set_length(0);
    meta.set_encoding(DEFAULT_ENCODING);
    meta.set_compression(CompressionTypePB::LZ4F);
    meta.set_is_nullable(true);
    auto* struct_meta = meta.add_children_columns();
    struct_meta->set_column_id(1);
    struct_meta->set_unique_id(1);
    struct_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_STRUCT));
    struct_meta->set_length(0);
    struct_meta->set_encoding(DEFAULT_ENCODING);
    struct_meta->set_compression(CompressionTypePB::LZ4F);
    struct_meta->set_is_nullable(true);
    auto* a_meta = struct_meta->add_children_columns();
    a_meta->set_column_id(2);
    a_meta->set_unique_id(2);
    a_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
    a_meta->set_length(0);
    a_meta->set_encoding(BIT_SHUFFLE);
    a_meta->set_compression(CompressionTypePB::LZ4F);
    a_meta->set_is_nullable(true);
    auto* b_meta = struct_meta->add_children_columns();
    b_meta->set_column_id(3);
    b_meta->set_unique_id(3);
    b_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
    b_meta->set_length(0);
    b_meta->set_encoding(BIT_SHUFFLE);
    b_meta->set_compression(CompressionTypePB::LZ4F);
    b_meta->set_is_nullable(true);

    std::vector<int32_t> a_values;
    std::vector<int32_t> b_values;
    std::vector<uint8_t> a_null_map;
    std::vector<uint8_t> b_null_map;
    std::vector<uint8_t> struct_item_null_map;
    std::vector<uint64_t> outer_offsets(num_rows + 1, 0);
    std::vector<uint8_t> outer_null_map(num_rows, 0);
    for (size_t row = 0; row < num_rows; ++row) {
        const bool outer_is_null = row % 7 == 1;
        outer_null_map[row] = outer_is_null;
        const size_t item_count = row % 11 == 0 ? 0 : (outer_is_null ? 3 : row % 3 + 1);
        for (size_t item = 0; item < item_count; ++item) {
            struct_item_null_map.push_back((row + item) % 5 == 0);
            a_values.push_back(static_cast<int32_t>(row * 10 + item));
            b_values.push_back(static_cast<int32_t>(row * 100 + item));
            a_null_map.push_back((row + item) % 4 == 0);
            b_null_map.push_back((row + item * 2) % 5 == 0);
        }
        outer_offsets[row + 1] = struct_item_null_map.size();
    }

    const auto items =
            with_nulls(ColumnStruct::create(Columns {with_nulls(ints(a_values), a_null_map),
                                                     with_nulls(ints(b_values), b_null_map)}),
                       struct_item_null_map);
    const std::string file_name =
            COLUMN_READER_FILE_TEST_DIR + "/array_read_by_rowids_nested_struct";
    write_array_column(file_name, &meta, array_column, num_rows,
                       *with_nulls(array_column_of(items, outer_offsets), outer_null_map));

    io::FileReaderSPtr file_reader;
    auto st = io::global_local_filesystem()->open_file(file_name, &file_reader);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ColumnReaderOptions reader_options;
    std::shared_ptr<ColumnReader> reader;
    st = ColumnReader::create(reader_options, meta, num_rows, file_reader, &reader);
    ASSERT_TRUE(st.ok()) << st.to_string();

    DataTypePtr a_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    DataTypePtr b_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    DataTypePtr struct_type = std::make_shared<DataTypeStruct>(
            std::vector<DataTypePtr> {a_type, b_type}, std::vector<std::string> {"a", "b"});
    DataTypePtr outer_item_type = std::make_shared<DataTypeNullable>(struct_type);
    DataTypePtr outer_array_type = std::make_shared<DataTypeArray>(outer_item_type);
    DataTypePtr column_type = std::make_shared<DataTypeNullable>(outer_array_type);
    MutableColumnPtr baseline;
    read_array_baseline(reader, array_column, column_type, file_reader.get(), &baseline);
    const std::vector<rowid_t> rowids {0, 1, 2, 7, 11, 4095, 4096, 8191, 11998, 11999};
    check_array_read_by_rowids_matches_baseline(reader, array_column, column_type, rowids,
                                                *baseline, file_reader.get());
}

TEST_F(ColumnReaderTest, ArrayReadByRowidsNestedMapMatchesSequentialRead) {
    constexpr size_t num_rows = 12000;
    ColumnMetaPB meta;
    TabletColumn array_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                              FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn map_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_MAP);
    TabletColumn key_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_INT);
    TabletColumn value_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                              FieldType::OLAP_FIELD_TYPE_INT, true);
    map_column.add_sub_column(key_column);
    map_column.add_sub_column(value_column);
    array_column.add_sub_column(map_column);
    array_column.set_is_nullable(true);
    map_column.set_is_nullable(true);
    array_column.set_name("a");
    map_column.set_name("item");
    key_column.set_name("key");
    value_column.set_name("value");

    meta.set_column_id(0);
    meta.set_unique_id(0);
    meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_ARRAY));
    meta.set_length(0);
    meta.set_encoding(DEFAULT_ENCODING);
    meta.set_compression(CompressionTypePB::LZ4F);
    meta.set_is_nullable(true);
    auto* map_meta = meta.add_children_columns();
    map_meta->set_column_id(1);
    map_meta->set_unique_id(1);
    map_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_MAP));
    map_meta->set_length(0);
    map_meta->set_encoding(DEFAULT_ENCODING);
    map_meta->set_compression(CompressionTypePB::LZ4F);
    map_meta->set_is_nullable(true);
    auto* key_meta = map_meta->add_children_columns();
    key_meta->set_column_id(2);
    key_meta->set_unique_id(2);
    key_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
    key_meta->set_length(0);
    key_meta->set_encoding(BIT_SHUFFLE);
    key_meta->set_compression(CompressionTypePB::LZ4F);
    key_meta->set_is_nullable(false);
    auto* value_meta = map_meta->add_children_columns();
    value_meta->set_column_id(3);
    value_meta->set_unique_id(3);
    value_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
    value_meta->set_length(0);
    value_meta->set_encoding(BIT_SHUFFLE);
    value_meta->set_compression(CompressionTypePB::LZ4F);
    value_meta->set_is_nullable(true);

    std::vector<int32_t> key_values;
    std::vector<int32_t> value_values;
    std::vector<uint8_t> key_null_map;
    std::vector<uint8_t> value_null_map;
    std::vector<uint64_t> map_offsets {0};
    std::vector<uint8_t> map_item_null_map;
    std::vector<uint64_t> outer_offsets(num_rows + 1, 0);
    std::vector<uint8_t> outer_null_map(num_rows, 0);
    for (size_t row = 0; row < num_rows; ++row) {
        const bool outer_is_null = row % 7 == 1;
        outer_null_map[row] = outer_is_null;
        const size_t item_count = row % 11 == 0 ? 0 : (outer_is_null ? 3 : row % 3 + 1);
        for (size_t item = 0; item < item_count; ++item) {
            map_item_null_map.push_back((row + item) % 5 == 0);
            const size_t kv_count = (row + item) % 3;
            for (size_t kv = 0; kv < kv_count; ++kv) {
                key_values.push_back(static_cast<int32_t>(row * 10 + item * 3 + kv));
                value_values.push_back(static_cast<int32_t>(row * 100 + item * 7 + kv));
                key_null_map.push_back(0);
                value_null_map.push_back((row + item + kv) % 4 == 0);
            }
            map_offsets.push_back(key_values.size());
        }
        outer_offsets[row + 1] = map_item_null_map.size();
    }

    const auto items = with_nulls(ColumnMap::create(with_nulls(ints(key_values), key_null_map),
                                                    with_nulls(ints(value_values), value_null_map),
                                                    offsets_of(map_offsets)),
                                  map_item_null_map);
    const std::string file_name = COLUMN_READER_FILE_TEST_DIR + "/array_read_by_rowids_nested_map";
    write_array_column(file_name, &meta, array_column, num_rows,
                       *with_nulls(array_column_of(items, outer_offsets), outer_null_map));

    io::FileReaderSPtr file_reader;
    auto st = io::global_local_filesystem()->open_file(file_name, &file_reader);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ColumnReaderOptions reader_options;
    std::shared_ptr<ColumnReader> reader;
    st = ColumnReader::create(reader_options, meta, num_rows, file_reader, &reader);
    ASSERT_TRUE(st.ok()) << st.to_string();

    DataTypePtr key_type = std::make_shared<DataTypeInt32>();
    DataTypePtr value_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    DataTypePtr map_type = std::make_shared<DataTypeMap>(key_type, value_type);
    DataTypePtr outer_item_type = std::make_shared<DataTypeNullable>(map_type);
    DataTypePtr outer_array_type = std::make_shared<DataTypeArray>(outer_item_type);
    DataTypePtr column_type = std::make_shared<DataTypeNullable>(outer_array_type);
    MutableColumnPtr baseline;
    read_array_baseline(reader, array_column, column_type, file_reader.get(), &baseline);
    const std::vector<rowid_t> rowids {0, 1, 2, 7, 11, 4095, 4096, 8191, 11998, 11999};
    check_array_read_by_rowids_matches_baseline(reader, array_column, column_type, rowids,
                                                *baseline, file_reader.get());
}

TEST_F(ColumnReaderTest, ArrayReadByRowidsNestedArraySchemaEvolutionFromNonNullSource) {
    constexpr size_t num_rows = 8;
    const std::array<size_t, num_rows> item_counts {2, 0, 3, 1, 4, 0, 2, 3};
    ColumnMetaPB meta;
    TabletColumn array_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                              FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn nested_array_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                     FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn int_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_INT, true);
    nested_array_column.add_sub_column(int_column);
    array_column.add_sub_column(nested_array_column);
    array_column.set_name("a");
    nested_array_column.set_name("item");
    int_column.set_name("item");

    meta.set_column_id(0);
    meta.set_unique_id(0);
    meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_ARRAY));
    meta.set_length(0);
    meta.set_encoding(DEFAULT_ENCODING);
    meta.set_compression(CompressionTypePB::LZ4F);
    meta.set_is_nullable(false);
    auto* nested_meta = meta.add_children_columns();
    nested_meta->set_column_id(1);
    nested_meta->set_unique_id(1);
    nested_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_ARRAY));
    nested_meta->set_length(0);
    nested_meta->set_encoding(DEFAULT_ENCODING);
    nested_meta->set_compression(CompressionTypePB::LZ4F);
    nested_meta->set_is_nullable(true);
    auto* int_meta = nested_meta->add_children_columns();
    int_meta->set_column_id(2);
    int_meta->set_unique_id(2);
    int_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
    int_meta->set_length(0);
    int_meta->set_encoding(BIT_SHUFFLE);
    int_meta->set_compression(CompressionTypePB::LZ4F);
    int_meta->set_is_nullable(true);

    std::vector<int32_t> int_values;
    std::vector<uint8_t> int_null_map;
    std::vector<uint64_t> nested_offsets {0};
    std::vector<uint8_t> nested_item_null_map;
    std::vector<uint64_t> outer_offsets(num_rows + 1, 0);
    for (size_t row = 0; row < num_rows; ++row) {
        for (size_t item = 0; item < item_counts[row]; ++item) {
            nested_item_null_map.push_back((row + item) % 5 == 0);
            const size_t inner_count = (row + item) % 3;
            for (size_t inner = 0; inner < inner_count; ++inner) {
                int_values.push_back(static_cast<int32_t>(row * 10 + item * 3 + inner));
                int_null_map.push_back((row + item + inner) % 4 == 0);
            }
            nested_offsets.push_back(int_values.size());
        }
        outer_offsets[row + 1] = nested_item_null_map.size();
    }

    const auto items =
            with_nulls(array_column_of(with_nulls(ints(int_values), int_null_map), nested_offsets),
                       nested_item_null_map);
    const std::string file_name =
            COLUMN_READER_FILE_TEST_DIR + "/array_read_by_rowids_nested_array_schema_evolution";
    write_array_column(file_name, &meta, array_column, num_rows,
                       *array_column_of(items, outer_offsets));

    io::FileReaderSPtr file_reader;
    auto st = io::global_local_filesystem()->open_file(file_name, &file_reader);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ColumnReaderOptions reader_options;
    std::shared_ptr<ColumnReader> reader;
    st = ColumnReader::create(reader_options, meta, num_rows, file_reader, &reader);
    ASSERT_TRUE(st.ok()) << st.to_string();

    DataTypePtr int_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    DataTypePtr nested_array_type = std::make_shared<DataTypeArray>(int_type);
    DataTypePtr outer_item_type = std::make_shared<DataTypeNullable>(nested_array_type);
    DataTypePtr outer_array_type = std::make_shared<DataTypeArray>(outer_item_type);
    DataTypePtr column_type = std::make_shared<DataTypeNullable>(outer_array_type);
    MutableColumnPtr baseline;
    read_array_baseline(reader, array_column, column_type, file_reader.get(), &baseline);
    const std::vector<rowid_t> rowids {0, 2, 3, 6, 7};
    check_array_read_by_rowids_matches_baseline(reader, array_column, column_type, rowids,
                                                *baseline, file_reader.get());
}

TEST_F(ColumnReaderTest, ArrayReadByRowidsSchemaEvolutionFromNonNullSource) {
    constexpr size_t num_rows = 8;
    const std::array<size_t, num_rows> item_counts {2, 0, 3, 1, 4, 0, 2, 3};
    ColumnMetaPB meta;
    TabletColumn array_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                              FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn item_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                             FieldType::OLAP_FIELD_TYPE_INT, false);
    array_column.add_sub_column(item_column);
    array_column.set_name("a");

    std::vector<int32_t> item_values;
    std::vector<uint64_t> array_offsets(num_rows + 1, 0);
    for (size_t row = 0; row < num_rows; ++row) {
        for (size_t item = 0; item < item_counts[row]; ++item) {
            item_values.push_back(static_cast<int32_t>(row * 100 + item));
        }
        array_offsets[row + 1] = item_values.size();
    }

    const std::string file_name =
            COLUMN_READER_FILE_TEST_DIR + "/array_read_by_rowids_schema_evolution";
    auto fs = io::global_local_filesystem();
    {
        io::FileWriterPtr file_writer;
        auto st = fs->create_file(file_name, &file_writer);
        ASSERT_TRUE(st.ok()) << st.to_string();

        ColumnWriterOptions writer_options;
        writer_options.meta = &meta;
        writer_options.meta->set_column_id(0);
        writer_options.meta->set_unique_id(0);
        writer_options.meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_ARRAY));
        writer_options.meta->set_length(0);
        writer_options.meta->set_encoding(DEFAULT_ENCODING);
        writer_options.meta->set_compression(CompressionTypePB::LZ4F);
        writer_options.meta->set_is_nullable(false);

        auto* child_meta = meta.add_children_columns();
        child_meta->set_column_id(1);
        child_meta->set_unique_id(1);
        child_meta->set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
        child_meta->set_length(0);
        child_meta->set_encoding(BIT_SHUFFLE);
        child_meta->set_compression(CompressionTypePB::LZ4F);
        child_meta->set_is_nullable(false);

        std::unique_ptr<ColumnWriter> writer;
        st = ColumnWriter::create(writer_options, &array_column, file_writer.get(), &writer);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_TRUE(writer->init().ok());
        const auto column = array_column_of(ints(item_values), array_offsets);
        ASSERT_TRUE(writer->append(*column, 0, num_rows).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(file_writer->close().ok());
    }

    io::FileReaderSPtr file_reader;
    auto st = fs->open_file(file_name, &file_reader);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ColumnReaderOptions reader_options;
    std::shared_ptr<ColumnReader> reader;
    st = ColumnReader::create(reader_options, meta, num_rows, file_reader, &reader);
    ASSERT_TRUE(st.ok()) << st.to_string();

    DataTypePtr array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    DataTypePtr column_type = std::make_shared<DataTypeNullable>(array_type);
    auto create_iterator = [&](OlapReaderStatistics* stats,
                               ColumnIteratorUPtr* iterator) -> Status {
        RETURN_IF_ERROR(reader->new_iterator(iterator, &array_column));
        ColumnIteratorOptions options;
        options.stats = stats;
        options.file_reader = file_reader.get();
        return (*iterator)->init(options);
    };

    MutableColumnPtr baseline = column_type->create_column();
    {
        ColumnIteratorUPtr iterator;
        OlapReaderStatistics stats;
        ASSERT_TRUE(create_iterator(&stats, &iterator).ok());
        ASSERT_TRUE(iterator->seek_to_ordinal(0).ok());
        size_t rows_to_read = num_rows;
        bool has_null = false;
        ASSERT_TRUE(iterator->next_batch(&rows_to_read, baseline, &has_null).ok());
        ASSERT_EQ(num_rows, rows_to_read);
        EXPECT_FALSE(has_null);
    }

    const std::vector<rowid_t> rowids {0, 2, 3, 6, 7};
    MutableColumnPtr actual = column_type->create_column();
    {
        ColumnIteratorUPtr iterator;
        OlapReaderStatistics stats;
        ASSERT_TRUE(create_iterator(&stats, &iterator).ok());
        ASSERT_TRUE(iterator->read_by_rowids(rowids.data(), rowids.size(), actual).ok());
    }

    const auto& baseline_nullable = assert_cast<const ColumnNullable&>(*baseline);
    const auto& baseline_array = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(
            baseline_nullable.get_nested_column());
    const auto& actual_nullable = assert_cast<const ColumnNullable&>(*actual);
    const auto& actual_array = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(
            actual_nullable.get_nested_column());
    ASSERT_EQ(rowids.size(), actual->size());
    EXPECT_THAT(actual_nullable.get_null_map_data(), ::testing::Each(0));

    size_t expected_item_count = 0;
    size_t item_cursor = 0;
    for (size_t i = 0; i < rowids.size(); ++i) {
        const auto rowid = rowids[i];
        EXPECT_EQ(baseline_nullable.get_null_map_data()[rowid],
                  actual_nullable.get_null_map_data()[i]);
        const size_t item_count = baseline_array.size_at(rowid);
        expected_item_count += item_count;
        EXPECT_EQ(expected_item_count, actual_array.get_offsets()[i]);
        for (size_t item = 0; item < item_count; ++item) {
            EXPECT_EQ(0, actual_array.get_data().compare_at(item_cursor,
                                                            baseline_array.offset_at(rowid) + item,
                                                            baseline_array.get_data(), 1));
            ++item_cursor;
        }
    }
    EXPECT_EQ(item_cursor, actual_array.get_data().size());

    {
        ColumnIteratorUPtr iterator;
        OlapReaderStatistics stats;
        ASSERT_TRUE(create_iterator(&stats, &iterator).ok());
        iterator->set_column_name("a");
        TColumnAccessPaths null_path {create_meta_access_path({"a", ColumnIterator::ACCESS_NULL})};
        ASSERT_TRUE(iterator->set_access_paths(null_path, null_path).ok());
        EXPECT_TRUE(iterator->read_null_map_only());

        MutableColumnPtr null_only = column_type->create_column();
        ASSERT_TRUE(iterator->read_by_rowids(rowids.data(), rowids.size(), null_only).ok());
        const auto& null_only_nullable = assert_cast<const ColumnNullable&>(*null_only);
        const auto& null_only_array = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(
                null_only_nullable.get_nested_column());
        ASSERT_EQ(rowids.size(), null_only->size());
        EXPECT_THAT(null_only_nullable.get_null_map_data(), ::testing::Each(0));
        EXPECT_THAT(null_only_array.get_offsets(), ::testing::Each(0));
        EXPECT_TRUE(null_only_array.get_data().empty());
    }
}

TEST_F(ColumnReaderTest, StructAccessPaths) {
    auto create_struct_iterator = []() {
        auto null_reader = std::make_shared<ColumnReader>();
        auto null_iterator = std::make_unique<FileColumnIterator>(null_reader);

        std::vector<ColumnIteratorUPtr> sub_column_iterators;
        auto sub_reader1 = std::make_shared<ColumnReader>();
        auto sub_iterator1 = std::make_unique<FileColumnIterator>(sub_reader1);
        sub_iterator1->set_column_name("sub_col_1");
        auto sub_reader2 = std::make_shared<ColumnReader>();
        auto sub_iterator2 = std::make_unique<FileColumnIterator>(sub_reader2);
        sub_iterator2->set_column_name("sub_col_2");

        sub_column_iterators.emplace_back(std::move(sub_iterator1));
        sub_column_iterators.emplace_back(std::move(sub_iterator2));
        auto iterator = std::make_unique<StructFileColumnIterator>(std::make_shared<ColumnReader>(),
                                                                   std::move(null_iterator),
                                                                   std::move(sub_column_iterators));
        return iterator;
    };

    auto iterator = create_struct_iterator();
    auto st = iterator->set_access_paths(TColumnAccessPaths {}, TColumnAccessPaths {});

    ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    ASSERT_EQ(iterator->_read_requirement, ColumnIterator::ReadRequirement::NORMAL);

    TColumnAccessPaths all_access_paths;
    all_access_paths.emplace_back();

    TColumnAccessPaths predicate_access_paths;
    predicate_access_paths.emplace_back();

    st = iterator->set_access_paths(all_access_paths, predicate_access_paths);
    // empty paths leads to error
    ASSERT_FALSE(st.ok());

    // Only reading sub_col_1
    // sub_col_2 should be set to SKIP
    all_access_paths[0] = create_data_access_path({"self", "sub_col_1"});

    predicate_access_paths[0] = create_data_access_path({"self", "sub_col_1"});

    st = iterator->set_access_paths(all_access_paths, predicate_access_paths);
    // invalid name leads to error
    ASSERT_FALSE(st.ok());

    iterator->set_column_name("self");
    // now column name is "self", should be ok
    st = iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    ASSERT_EQ(iterator->_read_requirement, ColumnIterator::ReadRequirement::PREDICATE);

    ASSERT_EQ(iterator->_sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
    ASSERT_EQ(iterator->_sub_column_iterators[1]->_read_requirement,
              ColumnIterator::ReadRequirement::SKIP);

    // Reading all sub columns
    all_access_paths[0] = create_data_access_path({"self"});
    iterator = create_struct_iterator();
    iterator->set_column_name("self");
    st = iterator->set_access_paths(all_access_paths, predicate_access_paths);

    ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    ASSERT_EQ(iterator->_read_requirement, ColumnIterator::ReadRequirement::PREDICATE);

    ASSERT_EQ(iterator->_sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
    ASSERT_EQ(iterator->_sub_column_iterators[1]->_read_requirement,
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);
}

TEST_F(ColumnReaderTest, ReadPhaseMatrix) {
    TestColumnIterator iterator;

    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::SKIP);
    iterator.set_read_phase(ColumnIterator::ReadPhase::NORMAL);
    EXPECT_FALSE(iterator.need_to_read());
    EXPECT_FALSE(iterator.need_to_read_meta_columns());

    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    EXPECT_TRUE(iterator.need_to_read());
    EXPECT_TRUE(iterator.need_to_read_meta_columns());

    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::NORMAL);
    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
    EXPECT_FALSE(iterator.need_to_read());
    EXPECT_FALSE(iterator.need_to_read_meta_columns());

    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    EXPECT_FALSE(iterator.need_to_read());
    EXPECT_FALSE(iterator.need_to_read_meta_columns());

    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_TRUE(iterator.need_to_read());
    EXPECT_TRUE(iterator.need_to_read_meta_columns());

    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);
    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    EXPECT_FALSE(iterator.need_to_read());
    EXPECT_FALSE(iterator.need_to_read_meta_columns());

    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::NORMAL);
    EXPECT_FALSE(iterator.need_to_read());
    EXPECT_FALSE(iterator.need_to_read_meta_columns());

    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    EXPECT_TRUE(iterator.need_to_read());
    EXPECT_TRUE(iterator.need_to_read_meta_columns());
}

TEST_F(ColumnReaderTest, ReadRequirementPriorityAndLazyOutput) {
    TestColumnIterator iterator;

    iterator.set_read_requirement(ColumnIterator::ReadRequirement::SKIP);
    EXPECT_EQ(iterator.read_requirement(), ColumnIterator::ReadRequirement::SKIP);

    iterator.set_lazy_output_requirement();
    EXPECT_EQ(iterator.read_requirement(), ColumnIterator::ReadRequirement::LAZY_OUTPUT);

    iterator.set_read_requirement(ColumnIterator::ReadRequirement::SKIP);
    EXPECT_EQ(iterator.read_requirement(), ColumnIterator::ReadRequirement::LAZY_OUTPUT);

    iterator.set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(iterator.read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);

    iterator.set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    EXPECT_EQ(iterator.read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
}

TEST_F(ColumnReaderTest, MetaReadModePrefersOffsetOverNull) {
    auto assert_meta_read_mode = [](TColumnAccessPaths access_paths, bool offset_only,
                                    bool null_map_only) {
        TestColumnIterator iterator;
        iterator.set_column_name("self");
        auto st = iterator.check_and_set_meta_read_mode(ColumnIterator::ReadRequirement::NORMAL,
                                                        access_paths);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(iterator.read_offset_only(), offset_only);
        EXPECT_EQ(iterator.read_null_map_only(), null_map_only);
    };

    assert_meta_read_mode(TColumnAccessPaths {}, false, false);
    assert_meta_read_mode(
            TColumnAccessPaths {create_meta_access_path({"self", ColumnIterator::ACCESS_OFFSET})},
            true, false);
    assert_meta_read_mode(
            TColumnAccessPaths {create_meta_access_path({"self", ColumnIterator::ACCESS_NULL})},
            false, true);
    assert_meta_read_mode(
            TColumnAccessPaths {create_meta_access_path({"self", ColumnIterator::ACCESS_OFFSET}),
                                create_meta_access_path({"self", ColumnIterator::ACCESS_NULL})},
            true, false);
    assert_meta_read_mode(TColumnAccessPaths {create_data_access_path({"self", "child"})}, false,
                          false);
    assert_meta_read_mode(
            TColumnAccessPaths {create_data_access_path({"self", ColumnIterator::ACCESS_OFFSET})},
            false, false);
    assert_meta_read_mode(
            TColumnAccessPaths {create_data_access_path({"self", ColumnIterator::ACCESS_NULL})},
            false, false);
    assert_meta_read_mode(
            TColumnAccessPaths {create_meta_access_path({"self", ColumnIterator::ACCESS_OFFSET}),
                                create_data_access_path({"self", "child"})},
            false, false);

    {
        TestColumnIterator iterator;
        iterator.set_column_name("self");
        auto st = iterator.check_and_set_meta_read_mode(
                ColumnIterator::ReadRequirement::LAZY_OUTPUT,
                TColumnAccessPaths {
                        create_meta_access_path({"self", ColumnIterator::ACCESS_NULL})});
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_FALSE(iterator.read_null_map_only());
        EXPECT_FALSE(iterator.read_offset_only());
    }
}

TEST_F(ColumnReaderTest, TypedAccessPathRequiresMatchingPayload) {
    FileColumnIterator iterator(create_test_reader(true));
    iterator.set_column_name("c");

    TColumnAccessPath unknown_type_path;
    unknown_type_path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    TDataAccessPath data_access_path;
    data_access_path.__set_path({"c"});
    unknown_type_path.__set_data_access_path(data_access_path);
    auto st = iterator.set_access_paths({unknown_type_path}, {});
    EXPECT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), ::testing::HasSubstr("Invalid access path type"));

    TColumnAccessPath missing_meta_payload;
    missing_meta_payload.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    missing_meta_payload.__set_type(TAccessPathType::META);
    missing_meta_payload.__set_data_access_path(data_access_path);
    st = iterator.set_access_paths({missing_meta_payload}, {});
    EXPECT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), ::testing::HasSubstr("meta_access_path payload is not set"));

    TColumnAccessPath missing_data_payload;
    missing_data_payload.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    missing_data_payload.__set_type(TAccessPathType::DATA);
    TMetaAccessPath meta_access_path;
    meta_access_path.__set_path({"c", ColumnIterator::ACCESS_NULL});
    missing_data_payload.__set_meta_access_path(meta_access_path);
    st = iterator.set_access_paths({missing_data_payload}, {});
    EXPECT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), ::testing::HasSubstr("data_access_path payload is not set"));

    TColumnAccessPath missing_legacy_payload;
    missing_legacy_payload.__set_type(TAccessPathType::DATA);
    st = iterator.set_access_paths({missing_legacy_payload}, {});
    EXPECT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(),
                ::testing::HasSubstr(
                        "Invalid legacy access path: data_access_path payload is not set"));

    for (const bool explicit_legacy_version : {false, true}) {
        TColumnAccessPath invalid_legacy_type;
        invalid_legacy_type.__set_type(TAccessPathType::META);
        invalid_legacy_type.__set_data_access_path(data_access_path);
        invalid_legacy_type.__set_meta_access_path(meta_access_path);
        if (explicit_legacy_version) {
            invalid_legacy_type.__set_version(
                    g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);
        }
        st = iterator.set_access_paths({invalid_legacy_type}, {});
        EXPECT_FALSE(st.ok());
        EXPECT_THAT(st.to_string(), ::testing::HasSubstr("Invalid legacy access path type"));
    }

    FileColumnIterator data_precedence_iterator(create_test_reader(true));
    data_precedence_iterator.set_column_name("c");
    auto compatible_data_path = create_data_access_path({"c"});
    compatible_data_path.__set_meta_access_path(meta_access_path);
    st = data_precedence_iterator.set_access_paths({compatible_data_path}, {});
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_FALSE(data_precedence_iterator.read_null_map_only());
    EXPECT_FALSE(data_precedence_iterator.read_offset_only());

    auto compatible_meta_path = create_meta_access_path({"c", ColumnIterator::ACCESS_NULL});
    compatible_meta_path.__set_data_access_path(data_access_path);
    st = iterator.set_access_paths({compatible_meta_path}, {compatible_meta_path});
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(iterator.read_null_map_only());

    FileColumnIterator wrong_root_iterator(create_test_reader(true));
    wrong_root_iterator.set_column_name("c");
    auto wrong_root_path = create_meta_access_path({"other", ColumnIterator::ACCESS_NULL});
    st = wrong_root_iterator.set_access_paths({}, {wrong_root_path});
    EXPECT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), ::testing::HasSubstr("expected name \"c\", got \"other\""));

    auto unsupported_version_path = create_data_access_path({"c"});
    unsupported_version_path.__set_version(
            g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED + 1);
    st = iterator.set_access_paths({unsupported_version_path}, {});
    EXPECT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), ::testing::HasSubstr("Unsupported access path version"));
}

TEST_F(ColumnReaderTest, AccessPathVersionControlsLegacyMetaEncoding) {
    for (const bool explicit_legacy_version : {false, true}) {
        SCOPED_TRACE(explicit_legacy_version ? "explicit-version-0" : "missing-version");
        FileColumnIterator iterator(create_test_reader(true));
        iterator.set_column_name("c");
        auto legacy_null_path = create_legacy_data_access_path({"c", ColumnIterator::ACCESS_NULL});
        if (explicit_legacy_version) {
            legacy_null_path.__set_version(
                    g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);
        }
        auto st = iterator.set_access_paths({legacy_null_path}, {legacy_null_path});
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(iterator.read_null_map_only());
    }

    {
        FileColumnIterator iterator(create_test_reader(true));
        iterator.set_column_name("c");
        auto typed_data_path = create_data_access_path({"c", ColumnIterator::ACCESS_NULL});
        auto st = iterator.set_access_paths({typed_data_path}, {typed_data_path});
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_FALSE(iterator.read_null_map_only());
        EXPECT_FALSE(iterator.read_offset_only());
    }
}

TEST_F(ColumnReaderTest, LegacyDataSpecialComponentsRemainDataSelectors) {
    auto make_map_iterator = []() {
        auto offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(create_test_reader()));
        auto key_iterator = std::make_unique<StringFileColumnIterator>(create_test_reader());
        auto value_iterator = std::make_unique<StringFileColumnIterator>(create_test_reader());
        auto map_iterator = std::make_unique<MapFileColumnIterator>(
                create_test_reader(), nullptr, std::move(offsets_iterator), std::move(key_iterator),
                std::move(value_iterator));
        map_iterator->set_column_name("m");
        return map_iterator;
    };

    struct SelectorCase {
        const char* component;
        bool explicit_legacy_version;
        ColumnIterator::ReadRequirement key_requirement;
        ColumnIterator::ReadRequirement value_requirement;
    };
    for (const auto& test_case : {SelectorCase {ColumnIterator::ACCESS_MAP_KEYS, false,
                                                ColumnIterator::ReadRequirement::LAZY_OUTPUT,
                                                ColumnIterator::ReadRequirement::SKIP},
                                  SelectorCase {ColumnIterator::ACCESS_MAP_VALUES, true,
                                                ColumnIterator::ReadRequirement::SKIP,
                                                ColumnIterator::ReadRequirement::LAZY_OUTPUT}}) {
        SCOPED_TRACE(test_case.component);
        auto map_iterator = make_map_iterator();
        auto path = create_legacy_data_access_path({"m", test_case.component});
        if (test_case.explicit_legacy_version) {
            path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);
        }

        auto st = map_iterator->set_access_paths({path}, {});
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_FALSE(map_iterator->read_null_map_only());
        EXPECT_FALSE(map_iterator->read_offset_only());
        EXPECT_EQ(map_iterator->_key_iterator->read_requirement(), test_case.key_requirement);
        EXPECT_EQ(map_iterator->_val_iterator->read_requirement(), test_case.value_requirement);
    }

    // `*` is also a legacy DATA selector. It keeps keys readable while OFFSET is promoted only
    // after the remaining path reaches the value iterator.
    auto map_iterator = make_map_iterator();
    auto offset_path = create_legacy_data_access_path(
            {"m", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_OFFSET});
    offset_path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);
    auto st = map_iterator->set_access_paths({offset_path}, {});
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(map_iterator->_key_iterator->read_requirement(),
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    EXPECT_TRUE(map_iterator->_val_iterator->read_offset_only());
}

TEST_F(ColumnReaderTest, TypedMetaPathsRouteThroughScalarAndComplexIterators) {
    {
        FileColumnIterator scalar_iterator(create_test_reader(true));
        scalar_iterator.set_column_name("i");
        TColumnAccessPaths null_path {create_meta_access_path({"i", ColumnIterator::ACCESS_NULL})};
        auto st = scalar_iterator.set_access_paths(null_path, null_path);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(scalar_iterator.read_null_map_only());
    }

    {
        auto item_iterator = std::make_unique<StringFileColumnIterator>(create_test_reader());
        item_iterator->set_column_name("item");
        auto offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(create_test_reader()));
        ArrayFileColumnIterator array_iterator(create_test_reader(), std::move(offsets_iterator),
                                               std::move(item_iterator), nullptr);
        array_iterator.set_column_name("a");

        TColumnAccessPaths offset_path {
                create_meta_access_path({"a", ColumnIterator::ACCESS_OFFSET})};
        auto st = array_iterator.set_access_paths(offset_path, {});
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(array_iterator.read_offset_only());
        EXPECT_EQ(array_iterator._item_iterator->read_requirement(),
                  ColumnIterator::ReadRequirement::SKIP);
    }

    {
        auto offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(create_test_reader()));
        auto key_iterator = std::make_unique<StringFileColumnIterator>(create_test_reader());
        auto value_iterator = std::make_unique<StringFileColumnIterator>(create_test_reader());
        MapFileColumnIterator map_iterator(create_test_reader(), nullptr,
                                           std::move(offsets_iterator), std::move(key_iterator),
                                           std::move(value_iterator));
        map_iterator.set_column_name("m");

        TColumnAccessPaths offset_path {
                create_meta_access_path({"m", ColumnIterator::ACCESS_OFFSET})};
        auto st = map_iterator.set_access_paths(offset_path, {});
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(map_iterator.read_offset_only());
        EXPECT_EQ(map_iterator._key_iterator->read_requirement(),
                  ColumnIterator::ReadRequirement::SKIP);
        EXPECT_EQ(map_iterator._val_iterator->read_requirement(),
                  ColumnIterator::ReadRequirement::SKIP);
    }

    {
        std::vector<ColumnIteratorUPtr> sub_iterators;
        auto string_iterator = std::make_unique<StringFileColumnIterator>(create_test_reader());
        string_iterator->set_column_name("text");
        sub_iterators.emplace_back(std::move(string_iterator));
        StructFileColumnIterator struct_iterator(create_test_reader(), nullptr,
                                                 std::move(sub_iterators));
        struct_iterator.set_column_name("s");

        TColumnAccessPaths offset_path {
                create_meta_access_path({"s", "text", ColumnIterator::ACCESS_OFFSET})};
        auto st = struct_iterator.set_access_paths(offset_path, {});
        ASSERT_TRUE(st.ok()) << st.to_string();
        auto* text_iterator = static_cast<StringFileColumnIterator*>(
                struct_iterator._sub_column_iterators[0].get());
        EXPECT_TRUE(text_iterator->read_offset_only());
    }

    {
        auto item_iterator = std::make_unique<StringFileColumnIterator>(create_test_reader());
        item_iterator->set_column_name("item");
        auto offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(create_test_reader()));
        ArrayFileColumnIterator array_iterator(create_test_reader(), std::move(offsets_iterator),
                                               std::move(item_iterator), nullptr);
        array_iterator.set_column_name("a");

        TColumnAccessPaths offset_path {create_meta_access_path(
                {"a", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_OFFSET})};
        auto st = array_iterator.set_access_paths(offset_path, {});
        ASSERT_TRUE(st.ok()) << st.to_string();
        auto* typed_item_iterator =
                static_cast<StringFileColumnIterator*>(array_iterator._item_iterator.get());
        EXPECT_TRUE(typed_item_iterator->read_offset_only());
    }

    {
        auto offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(create_test_reader()));
        auto key_iterator = std::make_unique<StringFileColumnIterator>(create_test_reader());
        auto value_iterator = std::make_unique<StringFileColumnIterator>(create_test_reader());
        MapFileColumnIterator map_iterator(create_test_reader(), nullptr,
                                           std::move(offsets_iterator), std::move(key_iterator),
                                           std::move(value_iterator));
        map_iterator.set_column_name("m");

        TColumnAccessPaths offset_path {create_meta_access_path(
                {"m", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_OFFSET})};
        auto st = map_iterator.set_access_paths(offset_path, {});
        ASSERT_TRUE(st.ok()) << st.to_string();
        auto* typed_key_iterator =
                static_cast<StringFileColumnIterator*>(map_iterator._key_iterator.get());
        auto* typed_value_iterator =
                static_cast<StringFileColumnIterator*>(map_iterator._val_iterator.get());
        EXPECT_FALSE(typed_key_iterator->read_offset_only());
        EXPECT_EQ(typed_key_iterator->read_requirement(),
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_TRUE(typed_value_iterator->read_offset_only());
    }
}

TEST_F(ColumnReaderTest, TypedDataFieldsNamedMetaComponentsAreNotTreatedAsMetaPaths) {
    auto make_struct_iterator = [](const std::string& field_name) {
        std::vector<ColumnIteratorUPtr> sub_iterators;
        auto field_iterator = std::make_unique<FileColumnIterator>(create_test_reader());
        field_iterator->set_column_name(field_name);
        sub_iterators.emplace_back(std::move(field_iterator));
        auto struct_iterator = std::make_unique<StructFileColumnIterator>(
                create_test_reader(), nullptr, std::move(sub_iterators));
        struct_iterator->set_column_name("s");
        return struct_iterator;
    };

    for (const std::string field_name :
         {ColumnIterator::ACCESS_NULL, ColumnIterator::ACCESS_OFFSET}) {
        SCOPED_TRACE(field_name);
        auto struct_iterator = make_struct_iterator(field_name);
        TColumnAccessPaths data_path {create_data_access_path({"s", field_name})};
        auto st = struct_iterator->set_access_paths(data_path, data_path);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_FALSE(struct_iterator->read_null_map_only());
        EXPECT_FALSE(struct_iterator->read_offset_only());
        ASSERT_EQ(struct_iterator->_sub_column_iterators.size(), 1);
        EXPECT_EQ(struct_iterator->_sub_column_iterators[0]->read_requirement(),
                  ColumnIterator::ReadRequirement::PREDICATE);
    }

    auto struct_iterator = make_struct_iterator(ColumnIterator::ACCESS_NULL);
    TColumnAccessPaths meta_path {create_meta_access_path({"s", ColumnIterator::ACCESS_NULL})};
    auto st = struct_iterator->set_access_paths(meta_path, meta_path);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(struct_iterator->read_null_map_only());
    EXPECT_EQ(struct_iterator->_sub_column_iterators[0]->read_requirement(),
              ColumnIterator::ReadRequirement::SKIP);
}

TEST_F(ColumnReaderTest, LegacyStructMetaComponentsRemainSentinels) {
    auto null_iterator = std::make_unique<FileColumnIterator>(create_test_reader());
    std::vector<ColumnIteratorUPtr> sub_iterators;
    auto field_iterator = std::make_unique<FileColumnIterator>(create_test_reader());
    field_iterator->set_column_name(ColumnIterator::ACCESS_NULL);
    sub_iterators.emplace_back(std::move(field_iterator));
    StructFileColumnIterator struct_iterator(create_test_reader(), std::move(null_iterator),
                                             std::move(sub_iterators));
    struct_iterator.set_column_name("s");

    auto legacy_path = create_legacy_data_access_path({"s", ColumnIterator::ACCESS_NULL});
    legacy_path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);
    auto st = struct_iterator.set_access_paths({legacy_path}, {legacy_path});
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(struct_iterator.read_null_map_only());
    EXPECT_EQ(struct_iterator._sub_column_iterators[0]->read_requirement(),
              ColumnIterator::ReadRequirement::SKIP);
}

TEST_F(ColumnReaderTest, LegacyStructOffsetComponentRoutesToDataField) {
    // An old FE emits `element_at(s, 'OFFSET')` as the legacy DATA path [s, offset] (struct field
    // names are lowercased). Struct has no offsets, so the component must keep naming the field
    // instead of being consumed as OFFSET_ONLY metadata that skips every field.
    auto make_struct_iterator = [](TrackingColumnIterator** offset_field,
                                   TrackingColumnIterator** other_field) {
        std::vector<ColumnIteratorUPtr> sub_iterators;
        auto offset_field_iterator = std::make_unique<TrackingColumnIterator>();
        offset_field_iterator->set_column_name("offset");
        *offset_field = offset_field_iterator.get();
        sub_iterators.emplace_back(std::move(offset_field_iterator));
        auto other_field_iterator = std::make_unique<TrackingColumnIterator>();
        other_field_iterator->set_column_name("other");
        *other_field = other_field_iterator.get();
        sub_iterators.emplace_back(std::move(other_field_iterator));
        auto struct_iterator = std::make_unique<StructFileColumnIterator>(
                create_test_reader(), nullptr, std::move(sub_iterators));
        struct_iterator->set_column_name("s");
        return struct_iterator;
    };

    for (const bool explicit_legacy_version : {false, true}) {
        SCOPED_TRACE(explicit_legacy_version ? "explicit-version-0" : "missing-version");
        TrackingColumnIterator* offset_field = nullptr;
        TrackingColumnIterator* other_field = nullptr;
        auto struct_iterator = make_struct_iterator(&offset_field, &other_field);
        auto legacy_path = create_legacy_data_access_path({"s", "offset"});
        if (explicit_legacy_version) {
            legacy_path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);
        }

        auto st = struct_iterator->set_access_paths({legacy_path}, {});
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_FALSE(struct_iterator->read_offset_only());
        EXPECT_FALSE(struct_iterator->read_null_map_only());
        ASSERT_EQ(offset_field->routed_all_access_paths.size(), 1);
        EXPECT_TRUE(offset_field->routed_predicate_access_paths.empty());
        EXPECT_EQ(offset_field->read_requirement(), ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_EQ(other_field->read_requirement(), ColumnIterator::ReadRequirement::SKIP);
    }

    // The same legacy path used as a predicate keeps the field readable in the predicate phase.
    TrackingColumnIterator* offset_field = nullptr;
    TrackingColumnIterator* other_field = nullptr;
    auto struct_iterator = make_struct_iterator(&offset_field, &other_field);
    auto legacy_path = create_legacy_data_access_path({"s", ColumnIterator::ACCESS_OFFSET});
    auto st = struct_iterator->set_access_paths({legacy_path}, {legacy_path});
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_FALSE(struct_iterator->read_offset_only());
    ASSERT_EQ(offset_field->routed_all_access_paths.size(), 1);
    ASSERT_EQ(offset_field->routed_predicate_access_paths.size(), 1);
    EXPECT_EQ(offset_field->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(other_field->read_requirement(), ColumnIterator::ReadRequirement::SKIP);
}

TEST_F(ColumnReaderTest, TypedMetaOffsetPathOnStructIsRejected) {
    std::vector<ColumnIteratorUPtr> sub_iterators;
    auto field_iterator = std::make_unique<FileColumnIterator>(create_test_reader());
    field_iterator->set_column_name("offset");
    sub_iterators.emplace_back(std::move(field_iterator));
    StructFileColumnIterator struct_iterator(create_test_reader(), nullptr,
                                             std::move(sub_iterators));
    struct_iterator.set_column_name("s");

    TColumnAccessPaths meta_path {create_meta_access_path({"s", ColumnIterator::ACCESS_OFFSET})};
    auto st = struct_iterator.set_access_paths(meta_path, {});
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st.to_string();
    EXPECT_NE(st.to_string().find("OFFSET metadata is not supported"), std::string::npos)
            << st.to_string();
}

TEST_F(ColumnReaderTest, PlaceHolderLifecycleInLazyMode) {
    TestColumnIterator iterator;
    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

    MutableColumnPtr dst = ColumnInt32::create();
    iterator.convert_to_place_holder_column(dst, 3);

    EXPECT_EQ(3, dst->size());
    EXPECT_TRUE(iterator._has_place_holder_column);

    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    iterator.finalize_lazy_phase(dst);
    EXPECT_EQ(0, dst->size());
    EXPECT_FALSE(iterator._has_place_holder_column);

    MutableColumnPtr lazy_dst = ColumnInt32::create();
    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    iterator.convert_to_place_holder_column(lazy_dst, 4);
    EXPECT_EQ(0, lazy_dst->size());
}

TEST_F(ColumnReaderTest, PlaceHolderRecoveryAfterColumnReplacement) {
    TestColumnIterator iterator;
    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

    MutableColumnPtr dst = ColumnInt32::create();
    iterator.convert_to_place_holder_column(dst, 3);
    EXPECT_TRUE(iterator._has_place_holder_column);

    IColumn::Filter filter;
    filter.resize(3);
    filter[0] = 1;
    filter[1] = 0;
    filter[2] = 1;
    dst = IColumn::mutate(dst->filter(filter, 2));
    EXPECT_EQ(2, dst->size());

    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    iterator.finalize_lazy_phase(dst);
    EXPECT_EQ(0, dst->size());
    EXPECT_FALSE(iterator._has_place_holder_column);

    dst->insert_many_defaults(2);
    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    iterator.finalize_lazy_phase(dst);
    EXPECT_EQ(2, dst->size());
}

namespace {
void check_constant_value_lazy_output(bool read_by_rowids) {
    SCOPED_TRACE(read_by_rowids ? "read_by_rowids" : "next_batch");

    ConstantColumnIterator iterator(Field::create_field<TYPE_INT>(7));
    iterator.set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

    MutableColumnPtr dst = ColumnInt32::create();
    size_t rows = 3;
    bool has_null = false;
    ASSERT_TRUE(iterator.next_batch(&rows, dst, &has_null).ok());
    EXPECT_TRUE(iterator._has_place_holder_column);

    IColumn::Filter filter;
    filter.resize(3);
    filter[0] = 1;
    filter[1] = 0;
    filter[2] = 1;
    dst = IColumn::mutate(dst->filter(filter, 2));
    ASSERT_EQ(2, dst->size());

    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    if (read_by_rowids) {
        const rowid_t rowids[] = {2, 8};
        ASSERT_TRUE(iterator.read_by_rowids(rowids, std::size(rowids), dst).ok());
    } else {
        rows = 2;
        ASSERT_TRUE(iterator.next_batch(&rows, dst, &has_null).ok());
    }

    ASSERT_EQ(2, dst->size());
    EXPECT_FALSE(iterator._has_place_holder_column);
    const auto& result = assert_cast<const ColumnInt32&>(*dst);
    EXPECT_EQ(7, result.get_element(0));
    EXPECT_EQ(7, result.get_element(1));
}

void check_constant_value_predicate_not_read_again(bool read_by_rowids) {
    SCOPED_TRACE(read_by_rowids ? "read_by_rowids" : "next_batch");

    ConstantColumnIterator iterator(Field::create_field<TYPE_INT>(7));
    iterator.set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);
    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

    MutableColumnPtr dst = ColumnInt32::create();
    size_t rows = 3;
    bool has_null = true;
    ASSERT_TRUE(iterator.next_batch(&rows, dst, &has_null).ok());
    EXPECT_FALSE(has_null);
    EXPECT_FALSE(iterator._has_place_holder_column);

    IColumn::Filter filter;
    filter.resize(3);
    filter[0] = 1;
    filter[1] = 0;
    filter[2] = 1;
    dst = IColumn::mutate(dst->filter(filter, 2));
    ASSERT_EQ(2, dst->size());

    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    if (read_by_rowids) {
        const rowid_t rowids[] = {2, 8};
        ASSERT_TRUE(iterator.read_by_rowids(rowids, std::size(rowids), dst).ok());
    } else {
        rows = 2;
        ASSERT_TRUE(iterator.next_batch(&rows, dst, &has_null).ok());
    }

    ASSERT_EQ(2, dst->size());
    const auto& result = assert_cast<const ColumnInt32&>(*dst);
    EXPECT_EQ(7, result.get_element(0));
    EXPECT_EQ(7, result.get_element(1));
}
} // namespace

TEST_F(ColumnReaderTest, ConstantValueLazyOutputRecoversFilteredPlaceholder) {
    check_constant_value_lazy_output(false);
    check_constant_value_lazy_output(true);
}

TEST_F(ColumnReaderTest, ConstantValueLazyOutputFinalizesEmptySelection) {
    ConstantColumnIterator iterator(Field::create_field<TYPE_INT>(7));
    iterator.set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

    MutableColumnPtr dst = ColumnInt32::create();
    size_t rows = 3;
    bool has_null = false;
    ASSERT_TRUE(iterator.next_batch(&rows, dst, &has_null).ok());
    EXPECT_TRUE(iterator._has_place_holder_column);

    IColumn::Filter filter;
    filter.resize(3);
    filter[0] = 0;
    filter[1] = 0;
    filter[2] = 0;
    dst = IColumn::mutate(dst->filter(filter, 0));
    ASSERT_EQ(0, dst->size());

    iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    iterator.finalize_lazy_phase(dst);
    EXPECT_EQ(0, dst->size());
    EXPECT_FALSE(iterator._has_place_holder_column);
}

TEST_F(ColumnReaderTest, ConstantValuePredicateIsNotReadAgainInLazyPhase) {
    check_constant_value_predicate_not_read_again(false);
    check_constant_value_predicate_not_read_again(true);
}

TEST_F(ColumnReaderTest, SetReadRequirementPropagatesToNestedIterators) {
    auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> struct_sub_iters;

    auto sub_col = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    sub_col->set_column_name("sub_col");
    struct_sub_iters.emplace_back(std::move(sub_col));

    auto array_item = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    array_item->set_column_name("item");
    auto array_offsets = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto array_null = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto array_iter = std::make_unique<ArrayFileColumnIterator>(
            std::make_shared<ColumnReader>(), std::move(array_offsets), std::move(array_item),
            std::move(array_null));
    array_iter->set_column_name("arr");
    struct_sub_iters.emplace_back(std::move(array_iter));

    StructFileColumnIterator struct_iter(std::make_shared<ColumnReader>(), std::move(null_iter),
                                         std::move(struct_sub_iters));
    struct_iter.set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);

    EXPECT_EQ(struct_iter.read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(struct_iter._sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);

    auto* nested_array =
            static_cast<ArrayFileColumnIterator*>(struct_iter._sub_column_iterators[1].get());
    EXPECT_EQ(nested_array->_read_requirement, ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(nested_array->_item_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);

    auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_val_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    MapFileColumnIterator map_iter(std::make_shared<ColumnReader>(), std::move(map_null_iter),
                                   std::move(map_offsets_iter), std::move(map_key_iter),
                                   std::move(map_val_iter));
    map_iter.set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(map_iter._key_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(map_iter._val_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
}

TEST_F(ColumnReaderTest, SetReadRequirementSelfKeepsNestedIteratorRequirements) {
    auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> struct_sub_iters;
    auto sub_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    sub_iter->set_column_name("sub_col");
    struct_sub_iters.emplace_back(std::move(sub_iter));

    StructFileColumnIterator struct_iter(std::make_shared<ColumnReader>(), std::move(null_iter),
                                         std::move(struct_sub_iters));
    struct_iter.set_read_requirement_self(ColumnIterator::ReadRequirement::PREDICATE);

    EXPECT_EQ(struct_iter.read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(struct_iter._sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::NORMAL);
}

TEST_F(ColumnReaderTest, RemovePrunedSubIterators) {
    auto struct_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> struct_sub_iters;
    auto sub_keep = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    sub_keep->set_column_name("keep");
    auto sub_prune = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    sub_prune->set_column_name("prune");
    sub_prune->set_read_requirement(ColumnIterator::ReadRequirement::SKIP);
    struct_sub_iters.emplace_back(std::move(sub_keep));
    struct_sub_iters.emplace_back(std::move(sub_prune));

    auto array_item_null = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> item_struct_sub_iters;
    auto item_keep = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    item_keep->set_column_name("keep");
    auto item_prune = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    item_prune->set_column_name("prune");
    item_prune->set_read_requirement(ColumnIterator::ReadRequirement::SKIP);
    item_struct_sub_iters.emplace_back(std::move(item_keep));
    item_struct_sub_iters.emplace_back(std::move(item_prune));
    auto item_struct = std::make_unique<StructFileColumnIterator>(std::make_shared<ColumnReader>(),
                                                                  std::move(array_item_null),
                                                                  std::move(item_struct_sub_iters));

    auto array_offsets = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto array_null = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto array_iter = std::make_unique<ArrayFileColumnIterator>(
            std::make_shared<ColumnReader>(), std::move(array_offsets), std::move(item_struct),
            std::move(array_null));
    struct_sub_iters.emplace_back(std::move(array_iter));

    StructFileColumnIterator struct_iter(std::make_shared<ColumnReader>(),
                                         std::move(struct_null_iter), std::move(struct_sub_iters));
    ASSERT_EQ(3, struct_iter._sub_column_iterators.size());
    struct_iter.remove_pruned_sub_iterators();
    ASSERT_EQ(2, struct_iter._sub_column_iterators.size());

    auto* nested_array =
            static_cast<ArrayFileColumnIterator*>(struct_iter._sub_column_iterators[1].get());
    auto* nested_struct =
            static_cast<StructFileColumnIterator*>(nested_array->_item_iterator.get());
    ASSERT_EQ(1, nested_struct->_sub_column_iterators.size());
    EXPECT_EQ(nested_struct->_sub_column_iterators[0]->column_name(), "keep");
}

TEST_F(ColumnReaderTest, FinalizeLazyModeOnNestedStruct) {
    auto sub_iter = std::make_unique<TestColumnIterator>();
    auto* sub_iter_ptr = sub_iter.get();
    auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> sub_iters;
    sub_iters.emplace_back(std::move(sub_iter));

    StructFileColumnIterator struct_iter(std::make_shared<ColumnReader>(), std::move(null_iter),
                                         std::move(sub_iters));
    sub_iter_ptr->set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    struct_iter.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
    sub_iter_ptr->set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

    MutableColumnPtr nested_column = ColumnInt32::create();
    MutableColumnPtr nested_mut = IColumn::mutate(std::move(nested_column));
    sub_iter_ptr->convert_to_place_holder_column(nested_mut, 5);
    EXPECT_EQ(5, nested_mut->size());

    Columns struct_columns;
    struct_columns.emplace_back(std::move(nested_mut));
    auto struct_column = ColumnStruct::create(struct_columns);
    MutableColumnPtr struct_mut = std::move(struct_column);
    struct_iter.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    sub_iter_ptr->set_read_phase(ColumnIterator::ReadPhase::LAZY);
    struct_iter.finalize_lazy_phase(struct_mut);

    auto& column_struct = assert_cast<ColumnStruct&, TypeCheckOnRelease::DISABLE>(*struct_mut);
    auto nested_after = column_struct.get_column_ptr(0);
    EXPECT_EQ(0, nested_after->size());
}

TEST_F(ColumnReaderTest, SplitAccessPathsClassifiesCurrentAndDescendantPaths) {
    TestColumnIterator iterator;
    iterator.set_column_name("self");
    iterator.force_set_read_requirement(ColumnIterator::ReadRequirement::NORMAL);

    {
        auto split = TEST_TRY(iterator.split_access_paths(
                TColumnAccessPaths {create_data_access_path({"self"})}));
        EXPECT_TRUE(split.reads_current_data);
        EXPECT_EQ(split.current_meta_mode, ColumnIterator::MetaReadMode::DEFAULT);
        EXPECT_TRUE(split.descendant_paths.empty());
    }

    {
        auto split = TEST_TRY(iterator.split_access_paths(TColumnAccessPaths {
                create_meta_access_path({"self", ColumnIterator::ACCESS_NULL}),
                create_meta_access_path({"self", ColumnIterator::ACCESS_OFFSET})}));
        EXPECT_FALSE(split.reads_current_data);
        EXPECT_EQ(split.current_meta_mode, ColumnIterator::MetaReadMode::OFFSET_ONLY);
        EXPECT_TRUE(split.descendant_paths.empty());
    }

    {
        auto split = TEST_TRY(iterator.split_access_paths(TColumnAccessPaths {
                create_data_access_path({"self", "child"}),
                create_meta_access_path({"self", "child", ColumnIterator::ACCESS_NULL})}));
        EXPECT_FALSE(split.reads_current_data);
        EXPECT_EQ(split.current_meta_mode, ColumnIterator::MetaReadMode::DEFAULT);
        ASSERT_EQ(split.descendant_paths.size(), 2);
        EXPECT_EQ(split.descendant_paths[0].type, TAccessPathType::DATA);
        EXPECT_EQ(split.descendant_paths[0].data_access_path.path,
                  (std::vector<std::string> {"child"}));
        EXPECT_EQ(split.descendant_paths[1].type, TAccessPathType::META);
        EXPECT_EQ(split.descendant_paths[1].meta_access_path.path,
                  (std::vector<std::string> {"child", ColumnIterator::ACCESS_NULL}));
    }

    {
        auto legacy_null = create_legacy_data_access_path({"self", ColumnIterator::ACCESS_NULL});
        auto legacy_offset =
                create_legacy_data_access_path({"self", ColumnIterator::ACCESS_OFFSET});
        legacy_offset.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);
        auto split = TEST_TRY(iterator.split_access_paths(
                TColumnAccessPaths {std::move(legacy_null), std::move(legacy_offset)}));
        EXPECT_FALSE(split.reads_current_data);
        EXPECT_EQ(split.current_meta_mode, ColumnIterator::MetaReadMode::OFFSET_ONLY);
        EXPECT_TRUE(split.descendant_paths.empty());
    }

    {
        auto legacy_keys =
                create_legacy_data_access_path({"self", ColumnIterator::ACCESS_MAP_KEYS});
        auto split = TEST_TRY(iterator.split_access_paths(
                TColumnAccessPaths {create_data_access_path({"self", ColumnIterator::ACCESS_NULL}),
                                    std::move(legacy_keys)}));
        EXPECT_FALSE(split.reads_current_data);
        EXPECT_EQ(split.current_meta_mode, ColumnIterator::MetaReadMode::DEFAULT);
        ASSERT_EQ(split.descendant_paths.size(), 2);
        EXPECT_EQ(split.descendant_paths[0].data_access_path.path,
                  (std::vector<std::string> {ColumnIterator::ACCESS_NULL}));
        EXPECT_EQ(split.descendant_paths[1].data_access_path.path,
                  (std::vector<std::string> {ColumnIterator::ACCESS_MAP_KEYS}));
    }

    // Splitting is a pure classification step. Callers explicitly apply lazy/predicate state.
    EXPECT_EQ(iterator._read_requirement, ColumnIterator::ReadRequirement::NORMAL);
}

TEST_F(ColumnReaderTest, MapRejectsUnrecognizedDescendantSelectors) {
    auto make_map_iterator = []() {
        auto offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(create_test_reader()));
        auto map_iterator = std::make_unique<MapFileColumnIterator>(
                create_test_reader(), nullptr, std::move(offsets_iterator),
                std::make_unique<TrackingColumnIterator>(),
                std::make_unique<TrackingColumnIterator>());
        map_iterator->set_column_name("m");
        return map_iterator;
    };

    std::vector<TColumnAccessPath> invalid_paths;
    invalid_paths.emplace_back(create_data_access_path({"m", "UNKNOWN"}));
    invalid_paths.emplace_back(
            create_meta_access_path({"m", "UNKNOWN", ColumnIterator::ACCESS_NULL}));
    invalid_paths.emplace_back(create_legacy_data_access_path({"m", "UNKNOWN"}));

    for (const auto& path : invalid_paths) {
        auto map_iterator = make_map_iterator();
        auto st = map_iterator->set_access_paths({path}, {});
        EXPECT_FALSE(st.ok());
        EXPECT_THAT(st.to_string(), ::testing::HasSubstr("Invalid map access path selector"));
        EXPECT_THAT(st.to_string(), ::testing::HasSubstr("UNKNOWN"));
    }

    auto path = create_meta_access_path(
            {"m", ColumnIterator::ACCESS_MAP_VALUES, ColumnIterator::ACCESS_OFFSET});
    TDataAccessPath unselected_data_payload;
    unselected_data_payload.__set_path({"m", "UNKNOWN"});
    path.__set_data_access_path(std::move(unselected_data_payload));
    auto map_iterator = make_map_iterator();
    auto st = map_iterator->set_access_paths({path}, {});
    ASSERT_TRUE(st.ok()) << st.to_string();
}

TEST_F(ColumnReaderTest, MapChildPathRoutingUsesLogicalSelectorsAndPreservesVersion) {
    auto key_iterator = std::make_unique<TrackingColumnIterator>();
    key_iterator->set_column_name("physical_key");
    auto* key = key_iterator.get();
    auto value_iterator = std::make_unique<TrackingColumnIterator>();
    value_iterator->set_column_name("physical_value");
    auto* value = value_iterator.get();
    auto offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(create_test_reader()));
    MapFileColumnIterator map_iterator(create_test_reader(), nullptr, std::move(offsets_iterator),
                                       std::move(key_iterator), std::move(value_iterator));
    map_iterator.set_column_name("m");
    EXPECT_EQ(key->column_name(), ColumnIterator::ACCESS_MAP_KEYS);
    EXPECT_EQ(value->column_name(), ColumnIterator::ACCESS_MAP_VALUES);

    auto path = create_meta_access_path(
            {"m", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_OFFSET});
    TDataAccessPath unselected_data_payload;
    unselected_data_payload.__set_path(path.meta_access_path.path);
    path.__set_data_access_path(std::move(unselected_data_payload));
    auto legacy_path = create_data_access_path(
            {"m", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_OFFSET});
    legacy_path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);

    auto st = map_iterator.set_access_paths({path}, {legacy_path});
    ASSERT_TRUE(st.ok()) << st.to_string();

    ASSERT_EQ(key->routed_all_access_paths.size(), 1);
    const auto& key_path = key->routed_all_access_paths[0];
    EXPECT_EQ(key_path.type, TAccessPathType::DATA);
    ASSERT_TRUE(key_path.__isset.version);
    EXPECT_EQ(key_path.version, g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    EXPECT_EQ(key_path.data_access_path.path,
              (std::vector<std::string> {ColumnIterator::ACCESS_MAP_KEYS}));
    ASSERT_EQ(key->routed_predicate_access_paths.size(), 1);
    const auto& legacy_key_path = key->routed_predicate_access_paths[0];
    EXPECT_EQ(legacy_key_path.type, TAccessPathType::DATA);
    ASSERT_TRUE(legacy_key_path.__isset.version);
    EXPECT_EQ(legacy_key_path.version, g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);
    EXPECT_EQ(legacy_key_path.data_access_path.path,
              (std::vector<std::string> {ColumnIterator::ACCESS_MAP_KEYS}));

    ASSERT_EQ(value->routed_all_access_paths.size(), 1);
    const auto& value_path = value->routed_all_access_paths[0];
    EXPECT_EQ(value_path.type, TAccessPathType::META);
    ASSERT_TRUE(value_path.__isset.version);
    EXPECT_EQ(value_path.version, g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    EXPECT_EQ(value_path.meta_access_path.path,
              (std::vector<std::string> {ColumnIterator::ACCESS_MAP_VALUES,
                                         ColumnIterator::ACCESS_OFFSET}));
    EXPECT_EQ(value_path.data_access_path.path,
              (std::vector<std::string> {"m", ColumnIterator::ACCESS_ALL,
                                         ColumnIterator::ACCESS_OFFSET}));
    ASSERT_EQ(value->routed_predicate_access_paths.size(), 1);
    const auto& legacy_value_path = value->routed_predicate_access_paths[0];
    EXPECT_EQ(legacy_value_path.type, TAccessPathType::DATA);
    ASSERT_TRUE(legacy_value_path.__isset.version);
    EXPECT_EQ(legacy_value_path.version,
              g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_LEGACY);
    EXPECT_EQ(legacy_value_path.data_access_path.path,
              (std::vector<std::string> {ColumnIterator::ACCESS_MAP_VALUES,
                                         ColumnIterator::ACCESS_OFFSET}));
}

TEST_F(ColumnReaderTest, NestedMapWildcardRoutingUsesLogicalSelectorsWithoutPhysicalNames) {
    auto inner_key_iterator = std::make_unique<TrackingColumnIterator>();
    auto* inner_key = inner_key_iterator.get();
    auto inner_value_iterator = std::make_unique<TrackingColumnIterator>();
    auto* inner_value = inner_value_iterator.get();
    auto inner_offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(create_test_reader()));
    auto inner_map_iterator = std::make_unique<MapFileColumnIterator>(
            create_test_reader(), nullptr, std::move(inner_offsets_iterator),
            std::move(inner_key_iterator), std::move(inner_value_iterator));

    auto outer_key_iterator = std::make_unique<TrackingColumnIterator>();
    auto* outer_key = outer_key_iterator.get();
    auto outer_offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(create_test_reader()));
    MapFileColumnIterator outer_map_iterator(
            create_test_reader(), nullptr, std::move(outer_offsets_iterator),
            std::move(outer_key_iterator), std::move(inner_map_iterator));
    outer_map_iterator.set_column_name("m");

    auto path =
            create_meta_access_path({"m", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_ALL,
                                     ColumnIterator::ACCESS_OFFSET});
    auto st = outer_map_iterator.set_access_paths({path}, {});
    ASSERT_TRUE(st.ok()) << st.to_string();

    ASSERT_EQ(outer_key->routed_all_access_paths.size(), 1);
    EXPECT_EQ(outer_key->routed_all_access_paths[0].data_access_path.path,
              (std::vector<std::string> {ColumnIterator::ACCESS_MAP_KEYS}));
    ASSERT_EQ(inner_key->routed_all_access_paths.size(), 1);
    EXPECT_EQ(inner_key->routed_all_access_paths[0].data_access_path.path,
              (std::vector<std::string> {ColumnIterator::ACCESS_MAP_KEYS}));
    ASSERT_EQ(inner_value->routed_all_access_paths.size(), 1);
    EXPECT_EQ(inner_value->routed_all_access_paths[0].meta_access_path.path,
              (std::vector<std::string> {ColumnIterator::ACCESS_MAP_VALUES,
                                         ColumnIterator::ACCESS_OFFSET}));
}

TEST_F(ColumnReaderTest, ArrayItemPathRoutingRewritesOnlySelectedPayload) {
    auto item_iterator = std::make_unique<TrackingColumnIterator>();
    item_iterator->set_column_name("item");
    auto* item = item_iterator.get();
    auto offsets_iterator = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(create_test_reader()));
    ArrayFileColumnIterator array_iterator(create_test_reader(), std::move(offsets_iterator),
                                           std::move(item_iterator), nullptr);
    array_iterator.set_column_name("a");

    auto path = create_meta_access_path(
            {"a", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_OFFSET});
    TDataAccessPath unselected_data_payload;
    unselected_data_payload.__set_path(path.meta_access_path.path);
    path.__set_data_access_path(std::move(unselected_data_payload));

    auto st = array_iterator.set_access_paths({path}, {});
    ASSERT_TRUE(st.ok()) << st.to_string();

    ASSERT_EQ(item->routed_all_access_paths.size(), 1);
    const auto& item_path = item->routed_all_access_paths[0];
    EXPECT_EQ(item_path.type, TAccessPathType::META);
    ASSERT_TRUE(item_path.__isset.version);
    EXPECT_EQ(item_path.version, g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    EXPECT_EQ(item_path.meta_access_path.path,
              (std::vector<std::string> {"item", ColumnIterator::ACCESS_OFFSET}));
    EXPECT_EQ(item_path.data_access_path.path,
              (std::vector<std::string> {"a", ColumnIterator::ACCESS_ALL,
                                         ColumnIterator::ACCESS_OFFSET}));
}

TEST_F(ColumnReaderTest, StructCurrentMetaDoesNotRouteToDataFieldWithSameName) {
    std::vector<ColumnIteratorUPtr> sub_iterators;
    auto null_field_iterator = std::make_unique<TrackingColumnIterator>();
    null_field_iterator->set_column_name(ColumnIterator::ACCESS_NULL);
    auto* null_field = null_field_iterator.get();
    sub_iterators.emplace_back(std::move(null_field_iterator));
    auto data_field_iterator = std::make_unique<TrackingColumnIterator>();
    data_field_iterator->set_column_name("data");
    auto* data_field = data_field_iterator.get();
    sub_iterators.emplace_back(std::move(data_field_iterator));

    StructFileColumnIterator struct_iterator(create_test_reader(), nullptr,
                                             std::move(sub_iterators));
    struct_iterator.set_column_name("s");
    TColumnAccessPaths all_access_paths {
            create_meta_access_path({"s", ColumnIterator::ACCESS_NULL}),
            create_data_access_path({"s", "data"})};
    TColumnAccessPaths predicate_access_paths {create_data_access_path({"s", "data"})};

    auto st = struct_iterator.set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(null_field->routed_all_access_paths.empty());
    EXPECT_TRUE(null_field->routed_predicate_access_paths.empty());
    EXPECT_EQ(null_field->read_requirement(), ColumnIterator::ReadRequirement::SKIP);
    ASSERT_EQ(data_field->routed_all_access_paths.size(), 1);
    ASSERT_EQ(data_field->routed_predicate_access_paths.size(), 1);
    EXPECT_EQ(data_field->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
}

TEST_F(ColumnReaderTest, NestedIteratorsPropagateReadPhase) {
    auto struct_null_iterator =
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> struct_sub_iters;
    struct_sub_iters.emplace_back(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    struct_sub_iters.emplace_back(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto struct_iterator = std::make_unique<StructFileColumnIterator>(
            std::make_shared<ColumnReader>(), std::move(struct_null_iterator),
            std::move(struct_sub_iters));

    struct_iterator->set_read_phase(ColumnIterator::ReadPhase::LAZY);
    EXPECT_EQ(struct_iterator->_sub_column_iterators[0]->_read_phase,
              ColumnIterator::ReadPhase::LAZY);
    EXPECT_EQ(struct_iterator->_sub_column_iterators[1]->_read_phase,
              ColumnIterator::ReadPhase::LAZY);

    auto array_item_iterator =
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto array_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto array_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    ArrayFileColumnIterator array_iterator(
            std::make_shared<ColumnReader>(), std::move(array_offsets_iter),
            std::move(array_item_iterator), std::move(array_null_iter));
    array_iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
    EXPECT_EQ(array_iterator._item_iterator->_read_phase, ColumnIterator::ReadPhase::PREDICATE);

    auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_val_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    MapFileColumnIterator map_iterator(std::make_shared<ColumnReader>(), std::move(map_null_iter),
                                       std::move(map_offsets_iter), std::move(map_key_iter),
                                       std::move(map_val_iter));
    map_iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    EXPECT_EQ(map_iterator._key_iterator->_read_phase, ColumnIterator::ReadPhase::LAZY);
    EXPECT_EQ(map_iterator._val_iterator->_read_phase, ColumnIterator::ReadPhase::LAZY);
}

TEST_F(ColumnReaderTest, AccessPathsPropagatePredicateToChildren) {
    auto struct_null_iterator =
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> struct_sub_iters;
    struct_sub_iters.emplace_back(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    struct_sub_iters.emplace_back(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto struct_iterator = std::make_unique<StructFileColumnIterator>(
            std::make_shared<ColumnReader>(), std::move(struct_null_iterator),
            std::move(struct_sub_iters));
    struct_iterator->set_column_name("s");

    TColumnAccessPaths all_access_paths;
    all_access_paths.emplace_back();
    all_access_paths[0] = create_data_access_path({"s"});
    TColumnAccessPaths predicate_access_paths = all_access_paths;

    auto st = struct_iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set struct access paths: " << st.to_string();
    EXPECT_EQ(struct_iterator->_read_requirement, ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(struct_iterator->_sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(struct_iterator->_sub_column_iterators[1]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);

    auto array_item_iterator =
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto array_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto array_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    ArrayFileColumnIterator array_iterator(
            std::make_shared<ColumnReader>(), std::move(array_offsets_iter),
            std::move(array_item_iterator), std::move(array_null_iter));
    array_iterator.set_column_name("a");
    TColumnAccessPaths array_access_paths;
    array_access_paths.emplace_back();
    array_access_paths[0] = create_data_access_path({"a"});
    TColumnAccessPaths array_predicate_paths = array_access_paths;
    st = array_iterator.set_access_paths(array_access_paths, array_predicate_paths);
    ASSERT_TRUE(st.ok()) << "failed to set array access paths: " << st.to_string();
    EXPECT_EQ(array_iterator._read_requirement, ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(array_iterator._item_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);

    auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_val_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    MapFileColumnIterator map_iterator(std::make_shared<ColumnReader>(), std::move(map_null_iter),
                                       std::move(map_offsets_iter), std::move(map_key_iter),
                                       std::move(map_val_iter));
    map_iterator.set_column_name("m");
    TColumnAccessPaths map_access_paths;
    map_access_paths.emplace_back();
    map_access_paths[0] = create_data_access_path({"m"});
    TColumnAccessPaths map_predicate_paths = map_access_paths;
    st = map_iterator.set_access_paths(map_access_paths, map_predicate_paths);
    ASSERT_TRUE(st.ok()) << "failed to set map access paths: " << st.to_string();
    EXPECT_EQ(map_iterator._read_requirement, ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(map_iterator._key_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(map_iterator._val_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
}

TEST_F(ColumnReaderTest, StructPredicateOnlyChildPathStillRoutesToChild) {
    auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> sub_iters;
    auto sub_a = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    sub_a->set_column_name("a");
    auto sub_b = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    sub_b->set_column_name("b");
    sub_iters.emplace_back(std::move(sub_a));
    sub_iters.emplace_back(std::move(sub_b));

    StructFileColumnIterator struct_iterator(std::make_shared<ColumnReader>(), std::move(null_iter),
                                             std::move(sub_iters));
    struct_iterator.set_column_name("s");

    TColumnAccessPaths all_access_paths {create_data_access_path({"s", "a"})};
    TColumnAccessPaths predicate_access_paths {create_data_access_path({"s", "b"})};

    auto st = struct_iterator.set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set struct access paths: " << st.to_string();

    EXPECT_EQ(struct_iterator._read_requirement, ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(struct_iterator._sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    EXPECT_EQ(struct_iterator._sub_column_iterators[1]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);

    struct_iterator.remove_pruned_sub_iterators();
    ASSERT_EQ(struct_iterator._sub_column_iterators.size(), 2);
    EXPECT_EQ(struct_iterator._sub_column_iterators[0]->column_name(), "a");
    EXPECT_EQ(struct_iterator._sub_column_iterators[1]->column_name(), "b");
}

TEST_F(ColumnReaderTest, LegacyCurrentLevelPredicateNullPathUsesMetaOnlyMode) {
    auto make_struct_iterator = []() {
        auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        std::vector<ColumnIteratorUPtr> sub_iters;
        auto sub_a = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_a->set_column_name("a");
        auto sub_b = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_b->set_column_name("b");
        sub_iters.emplace_back(std::move(sub_a));
        sub_iters.emplace_back(std::move(sub_b));

        auto struct_iterator = std::make_unique<StructFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(null_iter), std::move(sub_iters));
        struct_iterator->set_column_name("s");
        return struct_iterator;
    };

    {
        auto struct_iterator = make_struct_iterator();
        TColumnAccessPaths all_access_paths {
                create_legacy_data_access_path({"s", ColumnIterator::ACCESS_NULL})};
        TColumnAccessPaths predicate_access_paths {
                create_legacy_data_access_path({"s", ColumnIterator::ACCESS_NULL})};

        auto st = struct_iterator->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set struct access paths: " << st.to_string();

        EXPECT_TRUE(struct_iterator->read_null_map_only());
        EXPECT_EQ(struct_iterator->_sub_column_iterators[0]->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
        EXPECT_EQ(struct_iterator->_sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);

        struct_iterator->remove_pruned_sub_iterators();
        EXPECT_TRUE(struct_iterator->_sub_column_iterators.empty());
    }

    {
        auto struct_iterator = make_struct_iterator();
        TColumnAccessPaths all_access_paths {
                create_legacy_data_access_path({"s"}),
                create_legacy_data_access_path({"s", ColumnIterator::ACCESS_NULL})};
        TColumnAccessPaths predicate_access_paths {
                create_legacy_data_access_path({"s", ColumnIterator::ACCESS_NULL})};

        auto st = struct_iterator->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set struct access paths: " << st.to_string();

        EXPECT_FALSE(struct_iterator->read_null_map_only());
        EXPECT_EQ(struct_iterator->_sub_column_iterators[0]->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_EQ(struct_iterator->_sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    }

    {
        auto array_item_iterator =
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto array_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto array_null_iter =
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        ArrayFileColumnIterator array_iterator(
                std::make_shared<ColumnReader>(), std::move(array_offsets_iter),
                std::move(array_item_iterator), std::move(array_null_iter));
        array_iterator.set_column_name("a");

        TColumnAccessPaths all_access_paths {
                create_legacy_data_access_path({"a", ColumnIterator::ACCESS_NULL})};
        TColumnAccessPaths predicate_access_paths {
                create_legacy_data_access_path({"a", ColumnIterator::ACCESS_NULL})};

        auto st = array_iterator.set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set array access paths: " << st.to_string();
        EXPECT_TRUE(array_iterator.read_null_map_only());
        EXPECT_EQ(array_iterator._item_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
    }

    {
        auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto map_val_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        MapFileColumnIterator map_iterator(std::make_shared<ColumnReader>(),
                                           std::move(map_null_iter), std::move(map_offsets_iter),
                                           std::move(map_key_iter), std::move(map_val_iter));
        map_iterator.set_column_name("m");

        TColumnAccessPaths all_access_paths {
                create_legacy_data_access_path({"m", ColumnIterator::ACCESS_NULL})};
        TColumnAccessPaths predicate_access_paths {
                create_legacy_data_access_path({"m", ColumnIterator::ACCESS_NULL})};

        auto st = map_iterator.set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set map access paths: " << st.to_string();
        EXPECT_TRUE(map_iterator.read_null_map_only());
        EXPECT_EQ(map_iterator._key_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
        EXPECT_EQ(map_iterator._val_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
    }
}

TEST_F(ColumnReaderTest, StructPredicateMetaPathDoesNotOverrideExistingDataNeed) {
    auto make_struct_iterator = []() {
        auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        std::vector<ColumnIteratorUPtr> sub_iters;
        auto city_iter =
                std::make_unique<StringFileColumnIterator>(std::make_shared<ColumnReader>());
        city_iter->set_column_name("city");
        auto data_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        data_iter->set_column_name("data");
        sub_iters.emplace_back(std::move(city_iter));
        sub_iters.emplace_back(std::move(data_iter));
        auto struct_iterator = std::make_unique<StructFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(null_iter), std::move(sub_iters));
        struct_iterator->set_column_name("s");
        return struct_iterator;
    };

    auto struct_iterator = make_struct_iterator();
    TColumnAccessPaths all_access_paths {
            create_data_access_path({"s"}),
            create_meta_access_path({"s", "city", ColumnIterator::ACCESS_NULL})};
    TColumnAccessPaths predicate_access_paths {
            create_meta_access_path({"s", "city", ColumnIterator::ACCESS_NULL})};

    auto st = struct_iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set struct access paths: " << st.to_string();

    auto* city_iter =
            static_cast<StringFileColumnIterator*>(struct_iterator->_sub_column_iterators[0].get());
    EXPECT_FALSE(city_iter->read_null_map_only());
    EXPECT_EQ(city_iter->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(struct_iterator->_sub_column_iterators[1]->read_requirement(),
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);

    struct_iterator = make_struct_iterator();
    all_access_paths = {create_meta_access_path({"s", "city", ColumnIterator::ACCESS_NULL})};
    predicate_access_paths = all_access_paths;
    st = struct_iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set predicate-only struct access paths: " << st.to_string();
    city_iter =
            static_cast<StringFileColumnIterator*>(struct_iterator->_sub_column_iterators[0].get());
    EXPECT_TRUE(city_iter->read_null_map_only());
    EXPECT_EQ(struct_iterator->_sub_column_iterators[1]->read_requirement(),
              ColumnIterator::ReadRequirement::SKIP);
}

TEST_F(ColumnReaderTest, StructSiblingDataPathDoesNotDisablePredicateMetaOnlyRead) {
    auto city_iterator = std::make_unique<StringFileColumnIterator>(
            create_test_reader(true, 0, FieldType::OLAP_FIELD_TYPE_STRING));
    city_iterator->set_column_name("city");
    auto* city_iterator_ptr = city_iterator.get();

    auto data_iterator = std::make_unique<FileColumnIterator>(create_test_reader());
    data_iterator->set_column_name("data");
    auto* data_iterator_ptr = data_iterator.get();

    std::vector<ColumnIteratorUPtr> sub_iterators;
    sub_iterators.emplace_back(std::move(city_iterator));
    sub_iterators.emplace_back(std::move(data_iterator));
    StructFileColumnIterator struct_iterator(
            create_test_reader(false, 0, FieldType::OLAP_FIELD_TYPE_STRUCT), nullptr,
            std::move(sub_iterators));
    struct_iterator.set_column_name("s");

    TColumnAccessPaths all_access_paths {
            create_data_access_path({"s", "data"}),
            create_meta_access_path({"s", "city", ColumnIterator::ACCESS_NULL})};
    TColumnAccessPaths predicate_access_paths {
            create_meta_access_path({"s", "city", ColumnIterator::ACCESS_NULL})};

    auto st = struct_iterator.set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << st.to_string();

    EXPECT_EQ(struct_iterator.read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(data_iterator_ptr->read_requirement(), ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    EXPECT_TRUE(city_iterator_ptr->read_null_map_only());
    EXPECT_EQ(city_iterator_ptr->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
}

TEST_F(ColumnReaderTest, ArrayPredicateMetaPathDoesNotOverrideExistingDataNeed) {
    auto make_array_iterator = []() {
        auto item_iter =
                std::make_unique<StringFileColumnIterator>(std::make_shared<ColumnReader>());
        item_iter->set_column_name("item");
        auto offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto array_iterator = std::make_unique<ArrayFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(offsets_iter), std::move(item_iter),
                std::move(null_iter));
        array_iterator->set_column_name("a");
        return array_iterator;
    };

    auto array_iterator = make_array_iterator();
    TColumnAccessPaths all_access_paths {create_data_access_path({"a"}),
                                         create_meta_access_path({"a", ColumnIterator::ACCESS_ALL,
                                                                  ColumnIterator::ACCESS_NULL})};
    TColumnAccessPaths predicate_access_paths {create_meta_access_path(
            {"a", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_NULL})};

    auto st = array_iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set array access paths: " << st.to_string();
    auto* item_iter = static_cast<StringFileColumnIterator*>(array_iterator->_item_iterator.get());
    EXPECT_FALSE(item_iter->read_null_map_only());
    EXPECT_EQ(item_iter->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);

    array_iterator = make_array_iterator();
    all_access_paths = {create_meta_access_path(
            {"a", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_NULL})};
    predicate_access_paths = all_access_paths;
    st = array_iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set predicate-only array access paths: " << st.to_string();
    item_iter = static_cast<StringFileColumnIterator*>(array_iterator->_item_iterator.get());
    EXPECT_TRUE(item_iter->read_null_map_only());
}

TEST_F(ColumnReaderTest, MapPredicateMetaPathDoesNotOverrideExistingDataNeed) {
    auto make_map_iterator = []() {
        auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto value_iter =
                std::make_unique<StringFileColumnIterator>(std::make_shared<ColumnReader>());
        auto map_iterator = std::make_unique<MapFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(null_iter), std::move(offsets_iter),
                std::move(key_iter), std::move(value_iter));
        map_iterator->set_column_name("m");
        return map_iterator;
    };

    auto map_iterator = make_map_iterator();
    TColumnAccessPaths all_access_paths {
            create_data_access_path({"m"}),
            create_meta_access_path(
                    {"m", ColumnIterator::ACCESS_MAP_VALUES, ColumnIterator::ACCESS_NULL})};
    TColumnAccessPaths predicate_access_paths {create_meta_access_path(
            {"m", ColumnIterator::ACCESS_MAP_VALUES, ColumnIterator::ACCESS_NULL})};

    auto st = map_iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set map access paths: " << st.to_string();
    auto* value_iter = static_cast<StringFileColumnIterator*>(map_iterator->_val_iterator.get());
    EXPECT_FALSE(value_iter->read_null_map_only());
    EXPECT_EQ(map_iterator->_key_iterator->read_requirement(),
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    EXPECT_EQ(value_iter->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);

    map_iterator = make_map_iterator();
    all_access_paths = {create_meta_access_path(
            {"m", ColumnIterator::ACCESS_MAP_VALUES, ColumnIterator::ACCESS_NULL})};
    predicate_access_paths = all_access_paths;
    st = map_iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set predicate-only map access paths: " << st.to_string();
    value_iter = static_cast<StringFileColumnIterator*>(map_iterator->_val_iterator.get());
    EXPECT_TRUE(value_iter->read_null_map_only());
    EXPECT_EQ(map_iterator->_key_iterator->read_requirement(),
              ColumnIterator::ReadRequirement::SKIP);
}

TEST_F(ColumnReaderTest, MapFullProjectionStillRoutesPredicateSubPaths) {
    auto make_value_struct = []() {
        auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        std::vector<ColumnIteratorUPtr> sub_iters;
        auto sub_a = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_a->set_column_name("a");
        auto sub_b = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_b->set_column_name("b");
        sub_iters.emplace_back(std::move(sub_a));
        sub_iters.emplace_back(std::move(sub_b));

        auto value_struct = std::make_unique<StructFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(null_iter), std::move(sub_iters));
        return value_struct;
    };

    auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_iterator = std::make_unique<MapFileColumnIterator>(
            std::make_shared<ColumnReader>(), std::move(map_null_iter), std::move(map_offsets_iter),
            std::move(map_key_iter), make_value_struct());
    map_iterator->set_column_name("m");

    TColumnAccessPaths all_access_paths;
    all_access_paths.emplace_back();
    all_access_paths[0] = create_data_access_path({"m"});

    TColumnAccessPaths predicate_access_paths;
    predicate_access_paths.emplace_back();
    predicate_access_paths[0] = create_data_access_path({"m", "KEYS"});
    predicate_access_paths.emplace_back();
    predicate_access_paths[1] = create_data_access_path({"m", "VALUES", "a"});

    auto st = map_iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set map access paths: " << st.to_string();

    EXPECT_EQ(map_iterator->_read_requirement, ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(map_iterator->_key_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(map_iterator->_val_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);

    auto* value_struct = static_cast<StructFileColumnIterator*>(map_iterator->_val_iterator.get());
    EXPECT_EQ(value_struct->_sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(value_struct->_sub_column_iterators[1]->_read_requirement,
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);
}

TEST_F(ColumnReaderTest, MetaOnlyAllPathsStillRoutePredicateSubPaths) {
    {
        auto struct_null_iter =
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        std::vector<ColumnIteratorUPtr> sub_iters;
        auto selected_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        selected_iter->set_column_name("selected");
        auto skipped_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        skipped_iter->set_column_name("skipped");
        sub_iters.emplace_back(std::move(selected_iter));
        sub_iters.emplace_back(std::move(skipped_iter));
        StructFileColumnIterator struct_iterator(std::make_shared<ColumnReader>(),
                                                 std::move(struct_null_iter), std::move(sub_iters));
        struct_iterator.set_column_name("s");

        TColumnAccessPaths all_access_paths {
                create_meta_access_path({"s", ColumnIterator::ACCESS_NULL})};
        TColumnAccessPaths predicate_access_paths {create_data_access_path({"s", "selected"})};

        auto st = struct_iterator.set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set struct access paths: " << st.to_string();
        EXPECT_FALSE(struct_iterator.read_null_map_only());
        EXPECT_EQ(struct_iterator._sub_column_iterators[0]->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);
        EXPECT_EQ(struct_iterator._sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
    }

    {
        auto array_item_iterator =
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto array_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto array_null_iter =
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        ArrayFileColumnIterator array_iterator(
                std::make_shared<ColumnReader>(), std::move(array_offsets_iter),
                std::move(array_item_iterator), std::move(array_null_iter));
        array_iterator.set_column_name("a");

        TColumnAccessPaths all_access_paths {
                create_meta_access_path({"a", ColumnIterator::ACCESS_OFFSET}),
                create_meta_access_path({"a", ColumnIterator::ACCESS_NULL})};
        TColumnAccessPaths predicate_access_paths {
                create_data_access_path({"a", ColumnIterator::ACCESS_ALL})};

        auto st = array_iterator.set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set array access paths: " << st.to_string();
        EXPECT_FALSE(array_iterator.read_offset_only());
        EXPECT_EQ(array_iterator._item_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);
    }

    {
        auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto map_val_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        MapFileColumnIterator map_iterator(std::make_shared<ColumnReader>(),
                                           std::move(map_null_iter), std::move(map_offsets_iter),
                                           std::move(map_key_iter), std::move(map_val_iter));
        map_iterator.set_column_name("m");

        TColumnAccessPaths all_access_paths {
                create_meta_access_path({"m", ColumnIterator::ACCESS_OFFSET}),
                create_meta_access_path({"m", ColumnIterator::ACCESS_NULL})};
        TColumnAccessPaths predicate_access_paths {
                create_data_access_path({"m", ColumnIterator::ACCESS_MAP_KEYS})};

        auto st = map_iterator.set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set map access paths: " << st.to_string();
        EXPECT_FALSE(map_iterator.read_offset_only());
        EXPECT_EQ(map_iterator._key_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);
        EXPECT_EQ(map_iterator._val_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
    }
}

TEST_F(ColumnReaderTest, NestedStructArrayMapStructAccessPaths) {
    auto make_value_struct = []() {
        auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        std::vector<ColumnIteratorUPtr> sub_iters;
        auto sub_a = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_a->set_column_name("a");
        auto sub_b = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_b->set_column_name("b");
        sub_iters.emplace_back(std::move(sub_a));
        sub_iters.emplace_back(std::move(sub_b));

        auto value_struct = std::make_unique<StructFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(null_iter), std::move(sub_iters));
        return value_struct;
    };

    auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_val_iter = make_value_struct();
    auto map_iterator = std::make_unique<MapFileColumnIterator>(
            std::make_shared<ColumnReader>(), std::move(map_null_iter), std::move(map_offsets_iter),
            std::move(map_key_iter), std::move(map_val_iter));
    map_iterator->set_column_name("item");

    auto array_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto array_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto array_iterator = std::make_unique<ArrayFileColumnIterator>(
            std::make_shared<ColumnReader>(), std::move(array_offsets_iter),
            std::move(map_iterator), std::move(array_null_iter));
    array_iterator->set_column_name("col2");

    auto struct_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> struct_sub_iters;
    auto sub_col1 = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    sub_col1->set_column_name("col1");
    struct_sub_iters.emplace_back(std::move(sub_col1));
    struct_sub_iters.emplace_back(std::move(array_iterator));
    auto top_struct = std::make_unique<StructFileColumnIterator>(std::make_shared<ColumnReader>(),
                                                                 std::move(struct_null_iter),
                                                                 std::move(struct_sub_iters));
    top_struct->set_column_name("root");

    TColumnAccessPaths access_paths;
    access_paths.emplace_back();
    access_paths[0] = create_data_access_path({"root", "col2", "*", "VALUES", "a"});
    TColumnAccessPaths predicate_access_paths = access_paths;

    auto st = top_struct->set_access_paths(access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set nested access paths: " << st.to_string();

    EXPECT_EQ(top_struct->_read_requirement, ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(top_struct->_sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::SKIP);
    EXPECT_EQ(top_struct->_sub_column_iterators[1]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);

    auto* array_iter =
            static_cast<ArrayFileColumnIterator*>(top_struct->_sub_column_iterators[1].get());
    auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
    EXPECT_EQ(map_iter->_key_iterator->_read_requirement, ColumnIterator::ReadRequirement::SKIP);
    EXPECT_EQ(map_iter->_val_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);

    auto* value_struct = static_cast<StructFileColumnIterator*>(map_iter->_val_iterator.get());
    EXPECT_EQ(value_struct->_sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_EQ(value_struct->_sub_column_iterators[1]->_read_requirement,
              ColumnIterator::ReadRequirement::SKIP);
}

TEST_F(ColumnReaderTest, NestedStructArrayMapStructAccessPathsVariants) {
    auto build_nested_iterator = []() {
        auto make_value_struct = []() {
            auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
            std::vector<ColumnIteratorUPtr> sub_iters;
            auto sub_a = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
            sub_a->set_column_name("a");
            auto sub_b = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
            sub_b->set_column_name("b");
            sub_iters.emplace_back(std::move(sub_a));
            sub_iters.emplace_back(std::move(sub_b));

            auto value_struct = std::make_unique<StructFileColumnIterator>(
                    std::make_shared<ColumnReader>(), std::move(null_iter), std::move(sub_iters));
            return value_struct;
        };

        auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto map_val_iter = make_value_struct();
        auto map_iterator = std::make_unique<MapFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(map_null_iter),
                std::move(map_offsets_iter), std::move(map_key_iter), std::move(map_val_iter));
        map_iterator->set_column_name("item");

        auto array_null_iter =
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto array_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto array_iterator = std::make_unique<ArrayFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(array_offsets_iter),
                std::move(map_iterator), std::move(array_null_iter));
        array_iterator->set_column_name("col2");

        auto struct_null_iter =
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        std::vector<ColumnIteratorUPtr> struct_sub_iters;
        auto sub_col1 = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_col1->set_column_name("col1");
        struct_sub_iters.emplace_back(std::move(sub_col1));
        struct_sub_iters.emplace_back(std::move(array_iterator));
        auto top_struct = std::make_unique<StructFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(struct_null_iter),
                std::move(struct_sub_iters));
        top_struct->set_column_name("root");
        return top_struct;
    };

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col1"});
        TColumnAccessPaths predicate_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();

        EXPECT_EQ(top_struct->_read_requirement, ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_EQ(top_struct->_sub_column_iterators[0]->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_EQ(top_struct->_sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*", "KEYS"});
        TColumnAccessPaths predicate_access_paths;
        predicate_access_paths.emplace_back();
        predicate_access_paths[0] = create_data_access_path({"root", "col2", "*", "VALUES", "b"});

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        EXPECT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2"});
        TColumnAccessPaths predicate_access_paths = all_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();

        EXPECT_EQ(top_struct->_read_requirement, ColumnIterator::ReadRequirement::PREDICATE);
        EXPECT_EQ(top_struct->_sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);

        auto* array_iter =
                static_cast<ArrayFileColumnIterator*>(top_struct->_sub_column_iterators[1].get());
        auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
        EXPECT_EQ(map_iter->_key_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);
        EXPECT_EQ(map_iter->_val_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);

        auto* value_struct = static_cast<StructFileColumnIterator*>(map_iter->_val_iterator.get());
        EXPECT_EQ(value_struct->_sub_column_iterators[0]->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);
        EXPECT_EQ(value_struct->_sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        TColumnAccessPaths predicate_access_paths;
        predicate_access_paths.emplace_back();
        predicate_access_paths[0] = create_data_access_path({"root", "col2", "*", "VALUES", "a"});

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        EXPECT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    }
    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*", "KEYS"});
        TColumnAccessPaths predicate_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();

        auto* array_iter =
                static_cast<ArrayFileColumnIterator*>(top_struct->_sub_column_iterators[1].get());
        auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
        EXPECT_EQ(map_iter->_key_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_EQ(map_iter->_val_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*", "VALUES"});
        TColumnAccessPaths predicate_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();

        auto* array_iter =
                static_cast<ArrayFileColumnIterator*>(top_struct->_sub_column_iterators[1].get());
        auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
        EXPECT_EQ(map_iter->_key_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
        EXPECT_EQ(map_iter->_val_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);

        auto* value_struct = static_cast<StructFileColumnIterator*>(map_iter->_val_iterator.get());
        EXPECT_EQ(value_struct->_sub_column_iterators[0]->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_EQ(value_struct->_sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*"});
        TColumnAccessPaths predicate_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();

        auto* array_iter =
                static_cast<ArrayFileColumnIterator*>(top_struct->_sub_column_iterators[1].get());
        auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
        EXPECT_EQ(map_iter->_key_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_EQ(map_iter->_val_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);

        auto* value_struct = static_cast<StructFileColumnIterator*>(map_iter->_val_iterator.get());
        EXPECT_EQ(value_struct->_sub_column_iterators[0]->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_EQ(value_struct->_sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*", "VALUES", "a"});
        TColumnAccessPaths predicate_access_paths = all_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();

        EXPECT_EQ(top_struct->_read_requirement, ColumnIterator::ReadRequirement::PREDICATE);
        EXPECT_EQ(top_struct->_sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);

        auto* array_iter =
                static_cast<ArrayFileColumnIterator*>(top_struct->_sub_column_iterators[1].get());
        auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
        EXPECT_EQ(map_iter->_key_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
        EXPECT_EQ(map_iter->_val_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);

        auto* value_struct = static_cast<StructFileColumnIterator*>(map_iter->_val_iterator.get());
        EXPECT_EQ(value_struct->_sub_column_iterators[0]->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);
        EXPECT_EQ(value_struct->_sub_column_iterators[1]->_read_requirement,
                  ColumnIterator::ReadRequirement::SKIP);
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*"});
        TColumnAccessPaths predicate_access_paths;
        predicate_access_paths.emplace_back();
        predicate_access_paths[0] = create_data_access_path({"root", "col2", "*", "VALUES"});

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();

        auto* array_iter =
                static_cast<ArrayFileColumnIterator*>(top_struct->_sub_column_iterators[1].get());
        auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
        EXPECT_EQ(map_iter->_key_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::LAZY_OUTPUT);
        EXPECT_EQ(map_iter->_val_iterator->_read_requirement,
                  ColumnIterator::ReadRequirement::PREDICATE);
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({});
        TColumnAccessPaths predicate_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        EXPECT_FALSE(st.ok());
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"wrong_root", "col2"});
        TColumnAccessPaths predicate_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        EXPECT_FALSE(st.ok());
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "wrong_item"});
        TColumnAccessPaths predicate_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        EXPECT_FALSE(st.ok());
    }
}

TEST_F(ColumnReaderTest, DeepNestedAccessPathsFiveLevels) {
    auto make_item_struct = []() {
        auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        std::vector<ColumnIteratorUPtr> sub_iters;
        auto sub_p = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_p->set_column_name("p");
        auto sub_q = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_q->set_column_name("q");
        sub_iters.emplace_back(std::move(sub_p));
        sub_iters.emplace_back(std::move(sub_q));

        auto item_struct = std::make_unique<StructFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(null_iter), std::move(sub_iters));
        item_struct->set_column_name("item");
        return item_struct;
    };

    auto make_value_struct = [make_item_struct]() {
        auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        std::vector<ColumnIteratorUPtr> sub_iters;
        auto array_offsets = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto array_null = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto array_iter = std::make_unique<ArrayFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(array_offsets), make_item_struct(),
                std::move(array_null));
        array_iter->set_column_name("arr");
        sub_iters.emplace_back(std::move(array_iter));

        auto sub_z = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_z->set_column_name("z");
        sub_iters.emplace_back(std::move(sub_z));

        auto value_struct = std::make_unique<StructFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(null_iter), std::move(sub_iters));
        return value_struct;
    };

    auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_val_iter = make_value_struct();
    auto map_iter = std::make_unique<MapFileColumnIterator>(
            std::make_shared<ColumnReader>(), std::move(map_null_iter), std::move(map_offsets_iter),
            std::move(map_key_iter), std::move(map_val_iter));
    map_iter->set_column_name("m");

    auto struct_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> struct_sub_iters;
    auto sub_x = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    sub_x->set_column_name("x");
    struct_sub_iters.emplace_back(std::move(sub_x));
    struct_sub_iters.emplace_back(std::move(map_iter));
    auto top_struct = std::make_unique<StructFileColumnIterator>(std::make_shared<ColumnReader>(),
                                                                 std::move(struct_null_iter),
                                                                 std::move(struct_sub_iters));
    top_struct->set_column_name("root");

    TColumnAccessPaths all_access_paths;
    all_access_paths.emplace_back();
    all_access_paths[0] = create_data_access_path({"root", "m", "VALUES", "arr", "*"});
    TColumnAccessPaths predicate_access_paths;
    predicate_access_paths.emplace_back();
    predicate_access_paths[0] = create_data_access_path({"root", "m", "VALUES", "arr", "*", "q"});

    auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set deep access paths: " << st.to_string();

    auto* map_ptr = static_cast<MapFileColumnIterator*>(top_struct->_sub_column_iterators[1].get());
    EXPECT_EQ(map_ptr->_key_iterator->_read_requirement, ColumnIterator::ReadRequirement::SKIP);
    EXPECT_EQ(map_ptr->_val_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);

    auto* value_struct = static_cast<StructFileColumnIterator*>(map_ptr->_val_iterator.get());
    auto* array_iter =
            static_cast<ArrayFileColumnIterator*>(value_struct->_sub_column_iterators[0].get());
    auto* item_struct = static_cast<StructFileColumnIterator*>(array_iter->_item_iterator.get());
    EXPECT_EQ(item_struct->_sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    EXPECT_EQ(item_struct->_sub_column_iterators[1]->_read_requirement,
              ColumnIterator::ReadRequirement::PREDICATE);
}

TEST_F(ColumnReaderTest, NestedLazyOutputInLazyPredicatePhase) {
    auto struct_null_iterator =
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    std::vector<ColumnIteratorUPtr> struct_sub_iters;
    struct_sub_iters.emplace_back(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    struct_sub_iters.emplace_back(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    StructFileColumnIterator struct_iterator(std::make_shared<ColumnReader>(),
                                             std::move(struct_null_iterator),
                                             std::move(struct_sub_iters));
    struct_iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    struct_iterator.set_read_requirement_self(ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_FALSE(struct_iterator.has_lazy_read_target());
    EXPECT_FALSE(struct_iterator.need_to_read());
    struct_iterator._sub_column_iterators[0]->set_lazy_output_requirement();
    EXPECT_TRUE(struct_iterator.has_lazy_read_target());
    EXPECT_TRUE(struct_iterator.need_to_read());

    auto array_item_iterator =
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto array_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto array_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    ArrayFileColumnIterator array_iterator(
            std::make_shared<ColumnReader>(), std::move(array_offsets_iter),
            std::move(array_item_iterator), std::move(array_null_iter));
    array_iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    array_iterator.set_read_requirement_self(ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_FALSE(array_iterator.has_lazy_read_target());
    EXPECT_FALSE(array_iterator.need_to_read());
    array_iterator._item_iterator->set_lazy_output_requirement();
    EXPECT_TRUE(array_iterator.has_lazy_read_target());
    EXPECT_TRUE(array_iterator.need_to_read());

    auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto map_val_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    MapFileColumnIterator map_iterator(std::make_shared<ColumnReader>(), std::move(map_null_iter),
                                       std::move(map_offsets_iter), std::move(map_key_iter),
                                       std::move(map_val_iter));
    map_iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    map_iterator.set_read_requirement_self(ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_FALSE(map_iterator.has_lazy_read_target());
    EXPECT_FALSE(map_iterator.need_to_read());
    map_iterator._val_iterator->set_lazy_output_requirement();
    EXPECT_TRUE(map_iterator.has_lazy_read_target());
    EXPECT_TRUE(map_iterator.need_to_read());
}

TEST_F(ColumnReaderTest, NestedReadPhaseLazyOutputMatrix) {
    auto build_nested_iterator = []() {
        auto make_value_struct = []() {
            auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
            std::vector<ColumnIteratorUPtr> sub_iters;
            auto sub_a = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
            sub_a->set_column_name("a");
            auto sub_b = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
            sub_b->set_column_name("b");
            sub_iters.emplace_back(std::move(sub_a));
            sub_iters.emplace_back(std::move(sub_b));

            auto value_struct = std::make_unique<StructFileColumnIterator>(
                    std::make_shared<ColumnReader>(), std::move(null_iter), std::move(sub_iters));
            return value_struct;
        };

        auto map_null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto map_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto map_key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto map_val_iter = make_value_struct();
        auto map_iterator = std::make_unique<MapFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(map_null_iter),
                std::move(map_offsets_iter), std::move(map_key_iter), std::move(map_val_iter));
        map_iterator->set_column_name("item");

        auto array_null_iter =
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        auto array_offsets_iter = std::make_unique<OffsetFileColumnIterator>(
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
        auto array_iterator = std::make_unique<ArrayFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(array_offsets_iter),
                std::move(map_iterator), std::move(array_null_iter));
        array_iterator->set_column_name("col2");

        auto struct_null_iter =
                std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        std::vector<ColumnIteratorUPtr> struct_sub_iters;
        auto sub_col1 = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
        sub_col1->set_column_name("col1");
        struct_sub_iters.emplace_back(std::move(sub_col1));
        struct_sub_iters.emplace_back(std::move(array_iterator));
        auto top_struct = std::make_unique<StructFileColumnIterator>(
                std::make_shared<ColumnReader>(), std::move(struct_null_iter),
                std::move(struct_sub_iters));
        top_struct->set_column_name("root");
        return top_struct;
    };

    auto assert_need_to_read = [](StructFileColumnIterator* top_struct) {
        auto* array_iter =
                static_cast<ArrayFileColumnIterator*>(top_struct->_sub_column_iterators[1].get());
        auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
        auto* value_struct = static_cast<StructFileColumnIterator*>(map_iter->_val_iterator.get());
        auto expect_scalar = [](ColumnIterator::ReadRequirement requirement,
                                ColumnIterator::ReadPhase mode) {
            switch (mode) {
            case ColumnIterator::ReadPhase::NORMAL:
                return requirement != ColumnIterator::ReadRequirement::SKIP;
            case ColumnIterator::ReadPhase::PREDICATE:
                return requirement == ColumnIterator::ReadRequirement::PREDICATE;
            case ColumnIterator::ReadPhase::LAZY:
                return requirement == ColumnIterator::ReadRequirement::LAZY_OUTPUT;
            default:
                return false;
            }
        };
        auto expect_nested = [](ColumnIterator::ReadRequirement requirement,
                                ColumnIterator::ReadPhase mode) {
            switch (mode) {
            case ColumnIterator::ReadPhase::NORMAL:
                return requirement != ColumnIterator::ReadRequirement::SKIP;
            case ColumnIterator::ReadPhase::PREDICATE:
                return requirement == ColumnIterator::ReadRequirement::PREDICATE;
            default:
                return false;
            }
        };

        top_struct->set_read_phase(ColumnIterator::ReadPhase::NORMAL);
        EXPECT_EQ(expect_nested(top_struct->read_requirement(), ColumnIterator::ReadPhase::NORMAL),
                  top_struct->need_to_read());
        EXPECT_EQ(expect_nested(array_iter->read_requirement(), ColumnIterator::ReadPhase::NORMAL),
                  array_iter->need_to_read());
        EXPECT_EQ(expect_nested(map_iter->read_requirement(), ColumnIterator::ReadPhase::NORMAL),
                  map_iter->need_to_read());
        EXPECT_EQ(
                expect_nested(value_struct->read_requirement(), ColumnIterator::ReadPhase::NORMAL),
                value_struct->need_to_read());
        EXPECT_EQ(expect_scalar(map_iter->_key_iterator->read_requirement(),
                                ColumnIterator::ReadPhase::NORMAL),
                  map_iter->_key_iterator->need_to_read());
        EXPECT_EQ(expect_nested(map_iter->_val_iterator->read_requirement(),
                                ColumnIterator::ReadPhase::NORMAL),
                  map_iter->_val_iterator->need_to_read());

        top_struct->set_read_phase(ColumnIterator::ReadPhase::PREDICATE);
        EXPECT_EQ(
                expect_nested(top_struct->read_requirement(), ColumnIterator::ReadPhase::PREDICATE),
                top_struct->need_to_read());
        EXPECT_EQ(
                expect_nested(array_iter->read_requirement(), ColumnIterator::ReadPhase::PREDICATE),
                array_iter->need_to_read());
        EXPECT_EQ(expect_nested(map_iter->read_requirement(), ColumnIterator::ReadPhase::PREDICATE),
                  map_iter->need_to_read());
        EXPECT_EQ(expect_nested(value_struct->read_requirement(),
                                ColumnIterator::ReadPhase::PREDICATE),
                  value_struct->need_to_read());
        EXPECT_EQ(expect_scalar(map_iter->_key_iterator->read_requirement(),
                                ColumnIterator::ReadPhase::PREDICATE),
                  map_iter->_key_iterator->need_to_read());
        EXPECT_EQ(expect_nested(map_iter->_val_iterator->read_requirement(),
                                ColumnIterator::ReadPhase::PREDICATE),
                  map_iter->_val_iterator->need_to_read());

        top_struct->set_read_phase(ColumnIterator::ReadPhase::LAZY);
        EXPECT_EQ(top_struct->has_lazy_read_target(), top_struct->need_to_read());
        EXPECT_EQ(array_iter->has_lazy_read_target(), array_iter->need_to_read());
        EXPECT_EQ(map_iter->has_lazy_read_target(), map_iter->need_to_read());
        EXPECT_EQ(value_struct->has_lazy_read_target(), value_struct->need_to_read());
        EXPECT_EQ(expect_scalar(map_iter->_key_iterator->read_requirement(),
                                ColumnIterator::ReadPhase::LAZY),
                  map_iter->_key_iterator->need_to_read());
        EXPECT_EQ(map_iter->_val_iterator->has_lazy_read_target(),
                  map_iter->_val_iterator->need_to_read());
    };

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*", "VALUES", "a"});
        TColumnAccessPaths predicate_access_paths = all_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
        assert_need_to_read(top_struct.get());
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*", "KEYS"});
        TColumnAccessPaths predicate_access_paths;

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
        assert_need_to_read(top_struct.get());
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*"});
        TColumnAccessPaths predicate_access_paths;
        predicate_access_paths.emplace_back();
        predicate_access_paths[0] = create_data_access_path({"root", "col2", "*", "VALUES"});

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
        assert_need_to_read(top_struct.get());
    }

    {
        auto top_struct = build_nested_iterator();
        TColumnAccessPaths all_access_paths;
        all_access_paths.emplace_back();
        all_access_paths[0] = create_data_access_path({"root", "col2", "*", "VALUES"});
        TColumnAccessPaths predicate_access_paths;
        predicate_access_paths.emplace_back();
        predicate_access_paths[0] = create_data_access_path({"root", "col2", "*", "KEYS"});

        auto st = top_struct->set_access_paths(all_access_paths, predicate_access_paths);
        EXPECT_TRUE(st.ok());
    }
}

TEST_F(ColumnReaderTest, MultiAccessPaths) {
    auto create_struct_iterator = []() {
        auto null_reader = std::make_shared<ColumnReader>();
        auto null_iterator = std::make_unique<FileColumnIterator>(null_reader);

        std::vector<ColumnIteratorUPtr> sub_column_iterators;
        auto sub_reader1 = std::make_shared<ColumnReader>();
        auto sub_iterator1 = std::make_unique<FileColumnIterator>(sub_reader1);
        sub_iterator1->set_column_name("sub_col_1");
        auto sub_reader2 = std::make_shared<ColumnReader>();
        auto sub_iterator2 = std::make_unique<FileColumnIterator>(sub_reader2);
        sub_iterator2->set_column_name("sub_col_2");

        sub_column_iterators.emplace_back(std::move(sub_iterator1));
        sub_column_iterators.emplace_back(std::move(sub_iterator2));
        auto iterator = std::make_unique<StructFileColumnIterator>(std::make_shared<ColumnReader>(),
                                                                   std::move(null_iterator),
                                                                   std::move(sub_column_iterators));
        return iterator;
    };

    auto create_struct_iterator2 = [](ColumnIteratorUPtr&& nested_iterator) {
        auto null_reader = std::make_shared<ColumnReader>();
        auto null_iterator = std::make_unique<FileColumnIterator>(null_reader);

        std::vector<ColumnIteratorUPtr> sub_column_iterators;
        auto sub_reader1 = std::make_shared<ColumnReader>();
        auto sub_iterator1 = std::make_unique<FileColumnIterator>(sub_reader1);
        sub_iterator1->set_column_name("sub_col_1");

        sub_column_iterators.emplace_back(std::move(sub_iterator1));
        sub_column_iterators.emplace_back(std::move(nested_iterator));
        auto iterator = std::make_unique<StructFileColumnIterator>(std::make_shared<ColumnReader>(),
                                                                   std::move(null_iterator),
                                                                   std::move(sub_column_iterators));
        return iterator;
    };

    auto struct_iterator = create_struct_iterator();
    struct_iterator->set_column_name("struct");

    auto map_iterator = std::make_unique<MapFileColumnIterator>(
            std::make_shared<ColumnReader>(),
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()), // null iterator
            std::make_unique<OffsetFileColumnIterator>(
                    std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>())),
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()),
            std::move(struct_iterator));

    auto array_iterator = std::make_unique<ArrayFileColumnIterator>(
            std::make_shared<ColumnReader>(),
            std::make_unique<OffsetFileColumnIterator>(
                    std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>())),
            std::move(map_iterator),
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));

    // here create:
    // struct<
    //      sub_col_1,
    //      sub_col_2: array<
    //          map<
    //              key,
    //              value: struct<
    //                  sub_col_1,
    //                  sub_col_2
    //              >
    //          >
    //      >
    //  >
    array_iterator->set_column_name("sub_col_2");
    auto iterator = create_struct_iterator2(std::move(array_iterator));
    TColumnAccessPaths all_access_paths;
    all_access_paths.emplace_back();

    // all access paths:
    // self.sub_col_2.*.KEYS
    // predicates paths empty
    all_access_paths[0] = create_data_access_path({"self", "sub_col_2", "*", "KEYS"});

    TColumnAccessPaths predicate_access_paths;

    iterator->set_column_name("self");
    auto st = iterator->set_access_paths(all_access_paths, predicate_access_paths);

    ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    ASSERT_EQ(iterator->_read_requirement, ColumnIterator::ReadRequirement::LAZY_OUTPUT);

    ASSERT_EQ(iterator->_sub_column_iterators[0]->_read_requirement,
              ColumnIterator::ReadRequirement::SKIP);
    ASSERT_EQ(iterator->_sub_column_iterators[1]->_read_requirement,
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);

    auto* array_iter =
            static_cast<ArrayFileColumnIterator*>(iterator->_sub_column_iterators[1].get());
    ASSERT_EQ(array_iter->_item_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);

    auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
    ASSERT_EQ(map_iter->_key_iterator->_read_requirement,
              ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    ASSERT_EQ(map_iter->_val_iterator->_read_requirement, ColumnIterator::ReadRequirement::SKIP);
}

TEST_F(ColumnReaderTest, StructNextBatchAndReadByRowidsUseSequentialChildReads) {
    std::vector<ColumnIteratorUPtr> sub_column_iterators;
    auto first_child = std::make_unique<TrackingColumnIterator>();
    auto* first_child_ptr = first_child.get();
    auto second_child = std::make_unique<TrackingColumnIterator>();
    auto* second_child_ptr = second_child.get();
    sub_column_iterators.emplace_back(std::move(first_child));
    sub_column_iterators.emplace_back(std::move(second_child));

    StructFileColumnIterator struct_iterator(create_test_reader(), nullptr,
                                             std::move(sub_column_iterators));

    MutableColumnPtr dst = create_int_struct_column(2);
    size_t rows = 3;
    bool has_null = false;
    auto st = struct_iterator.next_batch(&rows, dst, &has_null);
    ASSERT_TRUE(st.ok()) << "struct next_batch failed: " << st.to_string();
    EXPECT_EQ(3, rows);
    EXPECT_EQ(3, dst->size());
    EXPECT_THAT(first_child_ptr->next_batch_sizes, ::testing::ElementsAre(3));
    EXPECT_THAT(second_child_ptr->next_batch_sizes, ::testing::ElementsAre(3));

    first_child_ptr->clear_tracking();
    second_child_ptr->clear_tracking();

    const rowid_t rowids[] = {0, 1, 4, 5, 6};
    st = struct_iterator.read_by_rowids(rowids, std::size(rowids), dst);
    ASSERT_TRUE(st.ok()) << "struct read_by_rowids failed: " << st.to_string();
    EXPECT_EQ(8, dst->size());
    EXPECT_THAT(first_child_ptr->seek_ordinals, ::testing::ElementsAre(0, 4));
    EXPECT_THAT(second_child_ptr->seek_ordinals, ::testing::ElementsAre(0, 4));
    EXPECT_THAT(first_child_ptr->next_batch_sizes, ::testing::ElementsAre(2, 3));
    EXPECT_THAT(second_child_ptr->next_batch_sizes, ::testing::ElementsAre(2, 3));
    EXPECT_TRUE(first_child_ptr->read_by_rowids_batches.empty());
    EXPECT_TRUE(second_child_ptr->read_by_rowids_batches.empty());
}

TEST_F(ColumnReaderTest, StructNullMapOnlyNextBatchSkipsSubColumns) {
    auto null_iterator = std::make_unique<TrackingColumnIterator>();
    auto* null_iterator_ptr = null_iterator.get();
    std::vector<ColumnIteratorUPtr> sub_column_iterators;
    auto child_iterator = std::make_unique<TrackingColumnIterator>();
    auto* child_iterator_ptr = child_iterator.get();
    child_iterator->set_column_name("field");
    sub_column_iterators.emplace_back(std::move(child_iterator));

    StructFileColumnIterator struct_iterator(create_test_reader(true), std::move(null_iterator),
                                             std::move(sub_column_iterators));
    struct_iterator.set_column_name("s");

    TColumnAccessPaths null_path {create_meta_access_path({"s", ColumnIterator::ACCESS_NULL})};
    auto st = struct_iterator.set_access_paths(null_path, null_path);
    ASSERT_TRUE(st.ok()) << "set_access_paths failed: " << st.to_string();
    EXPECT_TRUE(struct_iterator.read_null_map_only());
    EXPECT_EQ(child_iterator_ptr->read_requirement(), ColumnIterator::ReadRequirement::SKIP);

    MutableColumnPtr dst = create_nullable_int_struct_column(1);
    size_t rows = 2;
    bool has_null = false;
    st = struct_iterator.next_batch(&rows, dst, &has_null);
    ASSERT_TRUE(st.ok()) << "struct null-map-only next_batch failed: " << st.to_string();
    EXPECT_TRUE(has_null);
    EXPECT_EQ(2, dst->size());
    EXPECT_THAT(null_iterator_ptr->next_batch_sizes, ::testing::ElementsAre(2));
    EXPECT_TRUE(child_iterator_ptr->next_batch_sizes.empty());

    const auto& nullable_column = assert_cast<const ColumnNullable&>(*dst);
    EXPECT_EQ(2, nullable_column.get_null_map_column().size());
    const auto& nested_struct = assert_cast<const ColumnStruct&, TypeCheckOnRelease::DISABLE>(
            nullable_column.get_nested_column());
    EXPECT_EQ(2, nested_struct.get_column(0).size());
}

TEST_F(ColumnReaderTest, ArrayReadByRowidsBatchesOffsetsAndMergesItemRanges) {
    auto offset_file_iterator = std::make_unique<RowidOffsetFileColumnIterator>(
            std::vector<ordinal_t> {0, 2, 5, 5, 7, 10, 12, 12, 15, 18, 20});
    auto* offset_tracker = offset_file_iterator.get();
    auto offset_iterator =
            std::make_unique<OffsetFileColumnIterator>(std::move(offset_file_iterator));
    auto item_iterator = std::make_unique<TrackingColumnIterator>();
    auto* item_tracker = item_iterator.get();

    ArrayFileColumnIterator array_iterator(
            create_test_reader(false, 10, FieldType::OLAP_FIELD_TYPE_ARRAY),
            std::move(offset_iterator), std::move(item_iterator), nullptr);
    MutableColumnPtr dst =
            ColumnArray::create(ColumnInt32::create(), ColumnArray::ColumnOffsets::create());

    // Row 2 is a selected empty array. Unselected row 6 is also empty, so rows 5 and 7
    // must share an item read even though their parent rowids are not adjacent. Unselected
    // rows 3 and 8 contain items and must still separate the three physical item ranges.
    const rowid_t rowids[] = {0, 1, 2, 4, 5, 7, 9};
    auto st = array_iterator.read_by_rowids(rowids, std::size(rowids), dst);
    ASSERT_TRUE(st.ok()) << "array read_by_rowids failed: " << st.to_string();

    ASSERT_EQ(1, offset_tracker->read_by_rowids_batches.size());
    EXPECT_THAT(offset_tracker->read_by_rowids_batches[0],
                ::testing::ElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
    EXPECT_THAT(offset_tracker->seek_ordinals, ::testing::ElementsAre(9));
    EXPECT_THAT(offset_tracker->next_batch_sizes, ::testing::ElementsAre(1));
    EXPECT_THAT(item_tracker->seek_ordinals, ::testing::ElementsAre(0, 7, 18));
    EXPECT_THAT(item_tracker->next_batch_sizes, ::testing::ElementsAre(5, 8, 2));

    const auto& array = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(*dst);
    EXPECT_EQ(7, array.size());
    EXPECT_EQ(15, array.get_data().size());
    EXPECT_EQ(2, array.get_offsets()[0]);
    EXPECT_EQ(5, array.get_offsets()[1]);
    EXPECT_EQ(5, array.get_offsets()[2]);
    EXPECT_EQ(8, array.get_offsets()[3]);
    EXPECT_EQ(10, array.get_offsets()[4]);
    EXPECT_EQ(13, array.get_offsets()[5]);
    EXPECT_EQ(15, array.get_offsets()[6]);
}

TEST_F(ColumnReaderTest, ArrayReadByRowidsSingleLastRowAppendsToExistingData) {
    auto offset_file_iterator = std::make_unique<RowidOffsetFileColumnIterator>(
            std::vector<ordinal_t> {0, 2, 5, 5, 7, 10, 12, 12, 15, 18, 20});
    auto* offset_tracker = offset_file_iterator.get();
    auto offset_iterator =
            std::make_unique<OffsetFileColumnIterator>(std::move(offset_file_iterator));
    auto item_iterator = std::make_unique<TrackingColumnIterator>();
    auto* item_tracker = item_iterator.get();
    ArrayFileColumnIterator array_iterator(
            create_test_reader(false, 10, FieldType::OLAP_FIELD_TYPE_ARRAY),
            std::move(offset_iterator), std::move(item_iterator), nullptr);

    auto values = ColumnInt32::create();
    values->insert_value(42);
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(1);
    MutableColumnPtr dst = ColumnArray::create(std::move(values), std::move(offsets));
    const rowid_t rowid = 9;
    ASSERT_TRUE(array_iterator.read_by_rowids(&rowid, 1, dst).ok());

    ASSERT_EQ(1, offset_tracker->read_by_rowids_batches.size());
    EXPECT_THAT(offset_tracker->read_by_rowids_batches[0], ::testing::ElementsAre(9));
    EXPECT_THAT(offset_tracker->seek_ordinals, ::testing::ElementsAre(9));
    EXPECT_THAT(offset_tracker->next_batch_sizes, ::testing::ElementsAre(1));
    EXPECT_THAT(item_tracker->seek_ordinals, ::testing::ElementsAre(18));
    EXPECT_THAT(item_tracker->next_batch_sizes, ::testing::ElementsAre(2));
    const auto& array = assert_cast<const ColumnArray&>(*dst);
    EXPECT_EQ(2, array.size());
    EXPECT_THAT(array.get_offsets(), ::testing::ElementsAre(1, 3));
    EXPECT_THAT(assert_cast<const ColumnInt32&>(array.get_data()).get_data(),
                ::testing::ElementsAre(42, 0, 0));

    ASSERT_TRUE(array_iterator.read_by_rowids(nullptr, 0, dst).ok());
    EXPECT_EQ(2, dst->size());
    EXPECT_EQ(1, offset_tracker->read_by_rowids_batches.size());
    EXPECT_EQ(1, item_tracker->seek_ordinals.size());
}

TEST_F(ColumnReaderTest, ArrayOffsetOnlyReadByRowidsFillsItemsWithoutReadingThem) {
    auto offset_file_iterator = std::make_unique<RowidOffsetFileColumnIterator>(
            std::vector<ordinal_t> {0, 2, 5, 5, 7, 10, 12, 12, 15, 18, 20});
    auto* offset_tracker = offset_file_iterator.get();
    auto offset_iterator =
            std::make_unique<OffsetFileColumnIterator>(std::move(offset_file_iterator));
    auto item_iterator = std::make_unique<TrackingColumnIterator>();
    auto* item_tracker = item_iterator.get();

    ArrayFileColumnIterator array_iterator(
            create_test_reader(false, 10, FieldType::OLAP_FIELD_TYPE_ARRAY),
            std::move(offset_iterator), std::move(item_iterator), nullptr);
    array_iterator.set_column_name("a");
    TColumnAccessPaths offset_path {create_meta_access_path({"a", ColumnIterator::ACCESS_OFFSET})};
    auto st = array_iterator.set_access_paths(offset_path, {});
    ASSERT_TRUE(st.ok()) << "set_access_paths failed: " << st.to_string();
    ASSERT_TRUE(array_iterator.read_offset_only());

    MutableColumnPtr dst =
            ColumnArray::create(ColumnInt32::create(), ColumnArray::ColumnOffsets::create());
    const rowid_t rowids[] = {0, 1, 4};
    st = array_iterator.read_by_rowids(rowids, std::size(rowids), dst);
    ASSERT_TRUE(st.ok()) << "array offset-only read_by_rowids failed: " << st.to_string();

    const auto& array = assert_cast<const ColumnArray&, TypeCheckOnRelease::DISABLE>(*dst);
    EXPECT_EQ(3, array.size());
    EXPECT_EQ(8, array.get_data().size());
    EXPECT_EQ(2, array.get_offsets()[0]);
    EXPECT_EQ(5, array.get_offsets()[1]);
    EXPECT_EQ(8, array.get_offsets()[2]);
    EXPECT_TRUE(item_tracker->seek_ordinals.empty());
    EXPECT_TRUE(item_tracker->next_batch_sizes.empty());
    ASSERT_EQ(1, offset_tracker->read_by_rowids_batches.size());
    EXPECT_THAT(offset_tracker->read_by_rowids_batches[0], ::testing::ElementsAre(0, 1, 2, 4, 5));
}

TEST_F(ColumnReaderTest, ArrayLazyReadByRowidsPreservesMaterializedOffsets) {
    auto offset_file_iterator = std::make_unique<RowidOffsetFileColumnIterator>(
            std::vector<ordinal_t> {0, 2, 5, 5, 7, 10, 12, 12, 15, 18, 20});
    auto offset_iterator =
            std::make_unique<OffsetFileColumnIterator>(std::move(offset_file_iterator));
    auto item_iterator = std::make_unique<TrackingColumnIterator>();
    auto* item_tracker = item_iterator.get();

    ArrayFileColumnIterator array_iterator(
            create_test_reader(false, 10, FieldType::OLAP_FIELD_TYPE_ARRAY),
            std::move(offset_iterator), std::move(item_iterator), nullptr);
    array_iterator.set_read_requirement_self(ColumnIterator::ReadRequirement::PREDICATE);
    item_tracker->set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    array_iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

    MutableColumnPtr dst =
            ColumnArray::create(ColumnInt32::create(), ColumnArray::ColumnOffsets::create());
    auto& array = assert_cast<ColumnArray&, TypeCheckOnRelease::DISABLE>(*dst);
    array.get_offsets().push_back(2);
    array.get_offsets().push_back(5);
    auto items = IColumn::mutate(std::move(array.get_data_ptr()));
    item_tracker->convert_to_place_holder_column(items, 5);
    array.get_data_ptr() = std::move(items);

    array_iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    ASSERT_TRUE(array_iterator.need_to_read());
    ASSERT_FALSE(array_iterator.need_to_read_meta_columns());

    const rowid_t rowids[] = {0, 4};
    auto st = array_iterator.read_by_rowids(rowids, std::size(rowids), dst);
    ASSERT_TRUE(st.ok()) << "lazy array read_by_rowids failed: " << st.to_string();

    EXPECT_EQ(2, array.size());
    EXPECT_EQ(5, array.get_data().size());
    EXPECT_EQ(2, array.get_offsets()[0]);
    EXPECT_EQ(5, array.get_offsets()[1]);
    EXPECT_THAT(item_tracker->seek_ordinals, ::testing::ElementsAre(0, 7));
    EXPECT_THAT(item_tracker->next_batch_sizes, ::testing::ElementsAre(2, 3));
}

TEST_F(ColumnReaderTest, ArrayNullMapOnlyNextBatchAndReadByRowidsSkipItems) {
    auto null_iterator = std::make_unique<TrackingColumnIterator>();
    auto* null_iterator_ptr = null_iterator.get();
    auto item_iterator = std::make_unique<TrackingColumnIterator>();
    auto* item_iterator_ptr = item_iterator.get();
    auto offset_iterator = create_tracking_offset_iterator();

    ArrayFileColumnIterator array_iterator(create_test_reader(true),
                                           std::move(offset_iterator.iterator),
                                           std::move(item_iterator), std::move(null_iterator));
    array_iterator.set_column_name("a");

    TColumnAccessPaths null_path {create_meta_access_path({"a", ColumnIterator::ACCESS_NULL})};
    auto st = array_iterator.set_access_paths(null_path, null_path);
    ASSERT_TRUE(st.ok()) << "set_access_paths failed: " << st.to_string();
    EXPECT_TRUE(array_iterator.read_null_map_only());
    EXPECT_EQ(item_iterator_ptr->read_requirement(), ColumnIterator::ReadRequirement::SKIP);

    MutableColumnPtr dst = create_nullable_int_array_column();
    size_t rows = 3;
    bool has_null = false;
    st = array_iterator.next_batch(&rows, dst, &has_null);
    ASSERT_TRUE(st.ok()) << "array null-map-only next_batch failed: " << st.to_string();
    EXPECT_TRUE(has_null);
    EXPECT_EQ(3, dst->size());
    EXPECT_THAT(null_iterator_ptr->next_batch_sizes, ::testing::ElementsAre(3));
    EXPECT_TRUE(item_iterator_ptr->next_batch_sizes.empty());
    EXPECT_TRUE(offset_iterator.tracker->next_batch_sizes.empty());

    null_iterator_ptr->clear_tracking();
    item_iterator_ptr->clear_tracking();

    const rowid_t rowids[] = {1, 3};
    st = array_iterator.read_by_rowids(rowids, std::size(rowids), dst);
    ASSERT_TRUE(st.ok()) << "array null-map-only read_by_rowids failed: " << st.to_string();
    EXPECT_EQ(5, dst->size());
    EXPECT_TRUE(null_iterator_ptr->seek_ordinals.empty());
    EXPECT_TRUE(null_iterator_ptr->next_batch_sizes.empty());
    ASSERT_EQ(1, null_iterator_ptr->read_by_rowids_batches.size());
    EXPECT_THAT(null_iterator_ptr->read_by_rowids_batches[0], ::testing::ElementsAre(1, 3));
    EXPECT_TRUE(item_iterator_ptr->next_batch_sizes.empty());
    EXPECT_TRUE(offset_iterator.tracker->next_batch_sizes.empty());
}

TEST_F(ColumnReaderTest, MapNullMapOnlyNextBatchAndReadByRowidsSkipKeysAndValues) {
    auto null_iterator = std::make_unique<TrackingColumnIterator>();
    auto* null_iterator_ptr = null_iterator.get();
    auto key_iterator = std::make_unique<TrackingColumnIterator>();
    auto* key_iterator_ptr = key_iterator.get();
    auto value_iterator = std::make_unique<TrackingColumnIterator>();
    auto* value_iterator_ptr = value_iterator.get();
    auto offset_iterator = create_tracking_offset_iterator();

    MapFileColumnIterator map_iterator(create_test_reader(true, 4), std::move(null_iterator),
                                       std::move(offset_iterator.iterator), std::move(key_iterator),
                                       std::move(value_iterator));
    map_iterator.set_column_name("m");

    TColumnAccessPaths null_path {create_meta_access_path({"m", ColumnIterator::ACCESS_NULL})};
    auto st = map_iterator.set_access_paths(null_path, null_path);
    ASSERT_TRUE(st.ok()) << "set_access_paths failed: " << st.to_string();
    EXPECT_TRUE(map_iterator.read_null_map_only());
    EXPECT_EQ(key_iterator_ptr->read_requirement(), ColumnIterator::ReadRequirement::SKIP);
    EXPECT_EQ(value_iterator_ptr->read_requirement(), ColumnIterator::ReadRequirement::SKIP);

    MutableColumnPtr dst = create_nullable_int_map_column();
    size_t rows = 3;
    bool has_null = false;
    st = map_iterator.next_batch(&rows, dst, &has_null);
    ASSERT_TRUE(st.ok()) << "map null-map-only next_batch failed: " << st.to_string();
    EXPECT_TRUE(has_null);
    EXPECT_EQ(3, dst->size());
    EXPECT_THAT(null_iterator_ptr->next_batch_sizes, ::testing::ElementsAre(3));
    EXPECT_TRUE(key_iterator_ptr->next_batch_sizes.empty());
    EXPECT_TRUE(value_iterator_ptr->next_batch_sizes.empty());
    EXPECT_TRUE(offset_iterator.tracker->next_batch_sizes.empty());

    null_iterator_ptr->clear_tracking();
    key_iterator_ptr->clear_tracking();
    value_iterator_ptr->clear_tracking();

    const rowid_t rowids[] = {1, 3};
    st = map_iterator.read_by_rowids(rowids, std::size(rowids), dst);
    ASSERT_TRUE(st.ok()) << "map null-map-only read_by_rowids failed: " << st.to_string();
    EXPECT_EQ(5, dst->size());
    ASSERT_EQ(1, null_iterator_ptr->read_by_rowids_batches.size());
    EXPECT_THAT(null_iterator_ptr->read_by_rowids_batches[0], ::testing::ElementsAre(1, 3));
    EXPECT_TRUE(key_iterator_ptr->next_batch_sizes.empty());
    EXPECT_TRUE(value_iterator_ptr->next_batch_sizes.empty());
    EXPECT_TRUE(offset_iterator.tracker->next_batch_sizes.empty());
}

TEST_F(ColumnReaderTest, CollectPrefetchersHonorsNestedReadRequirements) {
    auto null_iterator = std::make_unique<TrackingColumnIterator>();
    auto* null_iterator_ptr = null_iterator.get();
    std::vector<ColumnIteratorUPtr> sub_column_iterators;
    auto predicate_child = std::make_unique<TrackingColumnIterator>();
    auto* predicate_child_ptr = predicate_child.get();
    auto lazy_child = std::make_unique<TrackingColumnIterator>();
    auto* lazy_child_ptr = lazy_child.get();
    sub_column_iterators.emplace_back(std::move(predicate_child));
    sub_column_iterators.emplace_back(std::move(lazy_child));

    StructFileColumnIterator struct_iterator(create_test_reader(true), std::move(null_iterator),
                                             std::move(sub_column_iterators));
    struct_iterator.set_read_requirement_self(ColumnIterator::ReadRequirement::PREDICATE);
    predicate_child_ptr->set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);
    lazy_child_ptr->set_read_requirement(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    struct_iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

    std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>> prefetchers;
    struct_iterator.collect_prefetchers(prefetchers, PrefetcherInitMethod::FROM_ROWIDS);

    EXPECT_THAT(null_iterator_ptr->collect_methods,
                ::testing::ElementsAre(PrefetcherInitMethod::FROM_ROWIDS));
    EXPECT_THAT(predicate_child_ptr->collect_methods,
                ::testing::ElementsAre(PrefetcherInitMethod::FROM_ROWIDS));
    EXPECT_TRUE(lazy_child_ptr->collect_methods.empty());
    EXPECT_THAT(prefetchers[PrefetcherInitMethod::FROM_ROWIDS],
                ::testing::ElementsAre(null_iterator_ptr->prefetcher(),
                                       predicate_child_ptr->prefetcher()));

    null_iterator_ptr->clear_tracking();
    predicate_child_ptr->clear_tracking();
    lazy_child_ptr->clear_tracking();
    prefetchers.clear();

    struct_iterator.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    struct_iterator.collect_prefetchers(prefetchers, PrefetcherInitMethod::FROM_ROWIDS);

    EXPECT_THAT(null_iterator_ptr->collect_methods,
                ::testing::ElementsAre(PrefetcherInitMethod::FROM_ROWIDS));
    EXPECT_TRUE(predicate_child_ptr->collect_methods.empty());
    EXPECT_THAT(lazy_child_ptr->collect_methods,
                ::testing::ElementsAre(PrefetcherInitMethod::FROM_ROWIDS));
}

TEST_F(ColumnReaderTest, ArrayAndMapCollectPrefetchersUseAllDataBlocksForNestedData) {
    {
        auto null_iterator = std::make_unique<TrackingColumnIterator>();
        auto* null_iterator_ptr = null_iterator.get();
        auto item_iterator = std::make_unique<TrackingColumnIterator>();
        auto* item_iterator_ptr = item_iterator.get();
        auto offset_iterator = create_tracking_offset_iterator();
        auto* offset_iterator_ptr = offset_iterator.tracker;

        ArrayFileColumnIterator array_iterator(create_test_reader(true),
                                               std::move(offset_iterator.iterator),
                                               std::move(item_iterator), std::move(null_iterator));
        array_iterator.set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);
        array_iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

        std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>> prefetchers;
        array_iterator.collect_prefetchers(prefetchers, PrefetcherInitMethod::FROM_ROWIDS);

        EXPECT_THAT(offset_iterator_ptr->collect_methods,
                    ::testing::ElementsAre(PrefetcherInitMethod::FROM_ROWIDS));
        EXPECT_THAT(null_iterator_ptr->collect_methods,
                    ::testing::ElementsAre(PrefetcherInitMethod::FROM_ROWIDS));
        EXPECT_THAT(item_iterator_ptr->collect_methods,
                    ::testing::ElementsAre(PrefetcherInitMethod::ALL_DATA_BLOCKS));
        EXPECT_THAT(prefetchers[PrefetcherInitMethod::ALL_DATA_BLOCKS],
                    ::testing::ElementsAre(item_iterator_ptr->prefetcher()));
    }

    {
        auto null_iterator = std::make_unique<TrackingColumnIterator>();
        auto* null_iterator_ptr = null_iterator.get();
        auto key_iterator = std::make_unique<TrackingColumnIterator>();
        auto* key_iterator_ptr = key_iterator.get();
        auto value_iterator = std::make_unique<TrackingColumnIterator>();
        auto* value_iterator_ptr = value_iterator.get();
        auto offset_iterator = create_tracking_offset_iterator();
        auto* offset_iterator_ptr = offset_iterator.tracker;

        MapFileColumnIterator map_iterator(create_test_reader(true), std::move(null_iterator),
                                           std::move(offset_iterator.iterator),
                                           std::move(key_iterator), std::move(value_iterator));
        map_iterator.set_read_requirement(ColumnIterator::ReadRequirement::PREDICATE);
        map_iterator.set_read_phase(ColumnIterator::ReadPhase::PREDICATE);

        std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>> prefetchers;
        map_iterator.collect_prefetchers(prefetchers, PrefetcherInitMethod::FROM_ROWIDS);

        EXPECT_THAT(offset_iterator_ptr->collect_methods,
                    ::testing::ElementsAre(PrefetcherInitMethod::FROM_ROWIDS));
        EXPECT_THAT(null_iterator_ptr->collect_methods,
                    ::testing::ElementsAre(PrefetcherInitMethod::FROM_ROWIDS));
        EXPECT_THAT(key_iterator_ptr->collect_methods,
                    ::testing::ElementsAre(PrefetcherInitMethod::ALL_DATA_BLOCKS));
        EXPECT_THAT(value_iterator_ptr->collect_methods,
                    ::testing::ElementsAre(PrefetcherInitMethod::ALL_DATA_BLOCKS));
        EXPECT_THAT(prefetchers[PrefetcherInitMethod::ALL_DATA_BLOCKS],
                    ::testing::ElementsAre(key_iterator_ptr->prefetcher(),
                                           value_iterator_ptr->prefetcher()));
    }
}

TEST_F(ColumnReaderTest, MapPredicateAccessAllWithOffsetKeepsKeysReadable) {
    auto map_reader = create_test_reader(false, 0, FieldType::OLAP_FIELD_TYPE_MAP);
    auto key_iter = std::make_unique<StringFileColumnIterator>(
            create_test_reader(false, 0, FieldType::OLAP_FIELD_TYPE_STRING));
    auto* key_ptr = key_iter.get();
    auto val_iter = std::make_unique<StringFileColumnIterator>(
            create_test_reader(false, 0, FieldType::OLAP_FIELD_TYPE_STRING));
    auto* val_ptr = val_iter.get();
    auto offset_iterator = create_tracking_offset_iterator();

    MapFileColumnIterator map_iter(map_reader, nullptr, std::move(offset_iterator.iterator),
                                   std::move(key_iter), std::move(val_iter));
    map_iter.set_column_name("map_col");

    TColumnAccessPaths access_paths {create_meta_access_path(
            {"map_col", ColumnIterator::ACCESS_ALL, ColumnIterator::ACCESS_OFFSET})};
    auto st = map_iter.set_access_paths(access_paths, access_paths);
    ASSERT_TRUE(st.ok()) << "set_access_paths failed: " << st.to_string();

    EXPECT_EQ(key_ptr->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_FALSE(key_ptr->read_offset_only());
    EXPECT_EQ(val_ptr->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
    EXPECT_TRUE(val_ptr->read_offset_only());
}

TEST_F(ColumnReaderTest, OffsetPeekUsesPageSentinelWhenNoRemaining) {
    // create a bare FileColumnIterator with a dummy ColumnReader
    auto reader = std::make_shared<ColumnReader>();
    auto file_iter = std::make_unique<FileColumnIterator>(reader);
    auto* page = file_iter->get_current_page();

    // simulate a page that has no remaining offsets in decoder but has a valid
    // next_array_item_ordinal recorded in footer
    page->num_rows = 0;
    page->offset_in_page = 0;
    page->next_array_item_ordinal = 12345;

    OffsetFileColumnIterator offset_iter(std::move(file_iter));
    ordinal_t offset = 0;
    auto st = offset_iter._peek_one_offset(&offset);

    ASSERT_TRUE(st.ok()) << "peek one offset failed: " << st.to_string();
    ASSERT_EQ(static_cast<ordinal_t>(12345), offset);
}

TEST_F(ColumnReaderTest, OffsetCalculateOffsetsUsesPageSentinelForLastOffset) {
    // create offset iterator with a page whose sentinel offset is set in footer
    auto reader = std::make_shared<ColumnReader>();
    auto file_iter = std::make_unique<FileColumnIterator>(reader);
    auto* page = file_iter->get_current_page();

    // simulate page with no remaining values, but a valid next_array_item_ordinal
    page->num_rows = 0;
    page->offset_in_page = 0;
    page->next_array_item_ordinal = 15;

    OffsetFileColumnIterator offset_iter(std::move(file_iter));

    // prepare in-memory column offsets:
    // offsets_data = [first_column_offset, first_storage_offset, next_storage_offset_placeholder]
    // first_column_offset = 100
    // first_storage_offset = 10
    // placeholder real next_storage_offset will be fetched from page sentinel (15)
    ColumnArray::ColumnOffsets column_offsets;
    auto& data = column_offsets.get_data();
    data.push_back(100); // index 0: first_column_offset
    data.push_back(10);  // index 1: first_storage_offset
    data.push_back(12);  // index 2: placeholder storage offset for middle element

    auto st = offset_iter._calculate_offsets(1, column_offsets);
    ASSERT_TRUE(st.ok()) << "calculate offsets failed: " << st.to_string();

    // after calculation:
    // data[1] = 100 + (12 - 10) = 102
    // data[2] = 100 + (15 - 10) = 105 (using page sentinel as next_storage_offset)
    ASSERT_EQ(static_cast<ordinal_t>(100), data[0]);
    ASSERT_EQ(static_cast<ordinal_t>(102), data[1]);
    ASSERT_EQ(static_cast<ordinal_t>(105), data[2]);
}

TEST_F(ColumnReaderTest, MapReadByRowidsSkipReadingResizesDestination) {
    // create a basic map iterator with dummy readers/iterators
    auto map_reader = std::make_shared<ColumnReader>();
    auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto val_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());

    MapFileColumnIterator map_iter(map_reader, std::move(null_iter), std::move(offsets_iter),
                                   std::move(key_iter), std::move(val_iter));
    map_iter.set_column_name("map_col");
    map_iter.set_read_requirement(ColumnIterator::ReadRequirement::SKIP);

    // prepare an empty ColumnMap as destination
    auto keys = ColumnInt32::create();
    auto values = ColumnInt32::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    auto column_map = ColumnMap::create(std::move(keys), std::move(values), std::move(offsets));
    MutableColumnPtr dst = std::move(column_map);

    const rowid_t rowids[] = {1, 5, 7};
    size_t count = sizeof(rowids) / sizeof(rowids[0]);
    auto st = map_iter.read_by_rowids(rowids, count, dst);

    ASSERT_TRUE(st.ok()) << "read_by_rowids failed: " << st.to_string();
    ASSERT_EQ(count, dst->size());
}

TEST_F(ColumnReaderTest, MapLazyReadByRowidsFillsSkippedKeysForValuesOnlyPath) {
    auto map_reader = create_test_reader(false, 10);
    auto offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<RowidOffsetFileColumnIterator>());
    auto key_iter = std::make_unique<TrackingColumnIterator>();
    auto* key_ptr = key_iter.get();
    auto val_iter = std::make_unique<TrackingColumnIterator>();
    auto* val_ptr = val_iter.get();

    MapFileColumnIterator map_iter(map_reader, nullptr, std::move(offsets_iter),
                                   std::move(key_iter), std::move(val_iter));
    map_iter.set_column_name("map_col");

    TColumnAccessPaths all_access_paths {
            create_data_access_path({"map_col", ColumnIterator::ACCESS_MAP_VALUES})};
    auto st = map_iter.set_access_paths(all_access_paths, {});
    ASSERT_TRUE(st.ok()) << "set_access_paths failed: " << st.to_string();
    ASSERT_EQ(key_ptr->read_requirement(), ColumnIterator::ReadRequirement::SKIP);
    ASSERT_EQ(val_ptr->read_requirement(), ColumnIterator::ReadRequirement::LAZY_OUTPUT);

    // Simulate the top-level struct reader marking this map as a lazy output branch.
    map_iter.set_read_requirement_self(ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    map_iter.set_read_phase(ColumnIterator::ReadPhase::LAZY);

    MutableColumnPtr dst = ColumnMap::create(ColumnInt32::create(), ColumnInt32::create(),
                                             ColumnArray::ColumnOffsets::create());
    const rowid_t rowids[] = {1};
    st = map_iter.read_by_rowids(rowids, std::size(rowids), dst);
    ASSERT_TRUE(st.ok()) << "lazy map read_by_rowids failed: " << st.to_string();

    const auto& column_map = assert_cast<const ColumnMap&, TypeCheckOnRelease::DISABLE>(*dst);
    EXPECT_EQ(1, dst->size());
    EXPECT_EQ(1, column_map.get_keys().size());
    EXPECT_EQ(1, column_map.get_values().size());
    EXPECT_TRUE(key_ptr->next_batch_sizes.empty());
    EXPECT_THAT(val_ptr->seek_ordinals, ::testing::ElementsAre(1));
    EXPECT_THAT(val_ptr->next_batch_sizes, ::testing::ElementsAre(1));
}

TEST_F(ColumnReaderTest, MapLazyReadByRowidsPreservesPredicateKeysForValuesOnlyPath) {
    auto map_reader = create_test_reader(false, 10);
    auto offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<RowidOffsetFileColumnIterator>());
    auto key_iter = std::make_unique<TrackingColumnIterator>();
    auto* key_ptr = key_iter.get();
    auto val_iter = std::make_unique<TrackingColumnIterator>();
    auto* val_ptr = val_iter.get();

    MapFileColumnIterator map_iter(map_reader, nullptr, std::move(offsets_iter),
                                   std::move(key_iter), std::move(val_iter));
    map_iter.set_column_name("map_col");

    TColumnAccessPaths all_access_paths {
            create_data_access_path({"map_col", ColumnIterator::ACCESS_MAP_VALUES})};
    TColumnAccessPaths predicate_access_paths {
            create_data_access_path({"map_col", ColumnIterator::ACCESS_MAP_KEYS})};
    auto st = map_iter.set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "set_access_paths failed: " << st.to_string();
    ASSERT_EQ(key_ptr->read_requirement(), ColumnIterator::ReadRequirement::PREDICATE);
    ASSERT_EQ(val_ptr->read_requirement(), ColumnIterator::ReadRequirement::LAZY_OUTPUT);

    map_iter.set_read_phase(ColumnIterator::ReadPhase::LAZY);
    ASSERT_TRUE(map_iter.need_to_read());
    ASSERT_FALSE(map_iter.need_to_read_meta_columns());

    MutableColumnPtr dst = ColumnMap::create(ColumnInt32::create(), ColumnInt32::create(),
                                             ColumnArray::ColumnOffsets::create());
    auto& column_map = assert_cast<ColumnMap&, TypeCheckOnRelease::DISABLE>(*dst);
    auto keys_ptr = IColumn::mutate(std::move(column_map.get_keys_ptr()));
    keys_ptr->insert_many_defaults(1);
    column_map.get_keys_ptr() = std::move(keys_ptr);
    column_map.get_offsets().push_back(1);

    const rowid_t rowids[] = {1};
    st = map_iter.read_by_rowids(rowids, std::size(rowids), dst);
    ASSERT_TRUE(st.ok()) << "lazy map read_by_rowids failed: " << st.to_string();

    EXPECT_EQ(1, dst->size());
    EXPECT_EQ(1, column_map.get_keys().size());
    EXPECT_EQ(1, column_map.get_values().size());
    EXPECT_TRUE(key_ptr->seek_ordinals.empty());
    EXPECT_TRUE(key_ptr->next_batch_sizes.empty());
    EXPECT_THAT(val_ptr->seek_ordinals, ::testing::ElementsAre(1));
    EXPECT_THAT(val_ptr->next_batch_sizes, ::testing::ElementsAre(1));
}
TEST_F(ColumnReaderTest, MapAccessAllWithOffsetDoesNotPropagateOffsetToKey) {
    // Regression test: when the access path is [map_col, *, OFFSET]
    // (e.g. length(map_col['some_key'])), the key column must be fully read
    // so that element_at() can match the key. Only the value column should
    // enter OFFSET_ONLY mode.
    auto map_reader = std::make_shared<ColumnReader>();
    auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto key_iter = std::make_unique<StringFileColumnIterator>(std::make_shared<ColumnReader>());
    auto val_iter = std::make_unique<StringFileColumnIterator>(std::make_shared<ColumnReader>());

    MapFileColumnIterator map_iter(map_reader, std::move(null_iter), std::move(offsets_iter),
                                   std::move(key_iter), std::move(val_iter));
    map_iter.set_column_name("map_col");

    // path: [map_col, *, OFFSET]  — simulates length(map_col['c_phone'])
    TColumnAccessPaths all_access_paths;
    all_access_paths.emplace_back();
    all_access_paths[0] = create_meta_access_path({"map_col", "*", "OFFSET"});
    TColumnAccessPaths predicate_access_paths;

    auto st = map_iter.set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "set_access_paths failed: " << st.to_string();

    // Key must be fully readable (LAZY_OUTPUT), NOT in OFFSET_ONLY mode.
    auto* key_ptr = static_cast<StringFileColumnIterator*>(map_iter._key_iterator.get());
    ASSERT_EQ(key_ptr->_read_requirement, ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    ASSERT_FALSE(key_ptr->read_offset_only());

    // Value should be in OFFSET_ONLY mode since we only need string lengths.
    auto* val_ptr = static_cast<StringFileColumnIterator*>(map_iter._val_iterator.get());
    ASSERT_EQ(val_ptr->_read_requirement, ColumnIterator::ReadRequirement::LAZY_OUTPUT);
    ASSERT_TRUE(val_ptr->read_offset_only());
}

TEST_F(ColumnReaderTest, RleReadByRowidsCursorSyncAndPageTailRepeat) {
    constexpr size_t kNumRows = 192;
    std::vector<uint8_t> expected(kNumRows);
    auto data_col = ColumnUInt8::create();
    for (size_t i = 0; i < kNumRows; ++i) {
        expected[i] = static_cast<uint8_t>(((i * 7 + 3) % 11) < 5 ? 1 : 0);
        data_col->insert_value(expected[i]);
    }

    auto fs = io::global_local_filesystem();
    for (EncodingTypePB encoding : {RLE, PLAIN_ENCODING, BIT_SHUFFLE}) {
        const std::string file_name = COLUMN_READER_FILE_TEST_DIR + "/bool_col_" +
                                      std::to_string(static_cast<int>(encoding));
        io::FileWriterPtr file_writer;
        ASSERT_TRUE(fs->create_file(file_name, &file_writer).ok());

        ColumnMetaPB meta;
        meta.set_column_id(0);
        meta.set_unique_id(0);
        meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_BOOL));
        meta.set_length(1);
        meta.set_encoding(encoding);
        meta.set_compression(segment_v2::CompressionTypePB::NO_COMPRESSION);
        meta.set_is_nullable(false);

        ColumnWriterOptions writer_options;
        writer_options.meta = &meta;
        writer_options.data_page_size = 12;
        writer_options.need_zone_map = false;

        TabletColumn tablet_col(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                FieldType::OLAP_FIELD_TYPE_BOOL);
        tablet_col.set_is_nullable(false);

        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(
                ColumnWriter::create(writer_options, &tablet_col, file_writer.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        for (size_t off = 0; off < kNumRows; off += 64) {
            ASSERT_TRUE(writer->append(*data_col, off, std::min<size_t>(64, kNumRows - off)).ok());
        }
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(file_writer->close().ok());

        io::FileReaderSPtr file_reader;
        ASSERT_TRUE(fs->open_file(file_name, &file_reader).ok());
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(
                ColumnReader::create(ColumnReaderOptions {}, meta, kNumRows, file_reader, &reader)
                        .ok());

        ColumnIteratorUPtr it;
        ASSERT_TRUE(reader->new_iterator(&it, &tablet_col).ok());
        OlapReaderStatistics stats;
        ColumnIteratorOptions opts;
        opts.file_reader = file_reader.get();
        opts.stats = &stats;
        ASSERT_TRUE(it->init(opts).ok());
        ASSERT_TRUE(it->seek_to_ordinal(0).ok());

        auto* file_it = static_cast<FileColumnIterator*>(it.get());
        const ordinal_t page0_rows = file_it->get_current_page()->num_rows;
        ASSERT_GT(page0_rows, 8u);
        ASSERT_LT(page0_rows, kNumRows);
        const rowid_t page0_tail = cast_set<rowid_t>(page0_rows - 1);

        // 1. Sparse read inside page 0 must keep offset_in_page synchronized with the decoder
        //    so seeking back to r0 followed by next_batch returns all remaining rows.
        const rowid_t r0 = 2;
        const rowid_t r1 = cast_set<rowid_t>(page0_rows - 2);
        const std::vector<rowid_t> in_page0 = {r0, r1};
        MutableColumnPtr sparse_out = ColumnUInt8::create();
        ASSERT_TRUE(it->read_by_rowids(in_page0.data(), in_page0.size(), sparse_out).ok());
        ASSERT_EQ(2u, sparse_out->size());
        const auto& sparse_vals = assert_cast<const ColumnUInt8&>(*sparse_out).get_data();
        EXPECT_EQ(expected[r0], sparse_vals[0]);
        EXPECT_EQ(expected[r1], sparse_vals[1]);

        const ordinal_t expected_cursor = (encoding == RLE) ? (r1 + 1) : r0;
        EXPECT_EQ(expected_cursor, file_it->get_current_page()->data_decoder->current_index());
        EXPECT_EQ(expected_cursor, file_it->get_current_page()->offset_in_page);

        ASSERT_TRUE(it->seek_to_ordinal(r0).ok());
        MutableColumnPtr seq_out = ColumnUInt8::create();
        size_t seq_n = kNumRows - r0;
        bool has_null = false;
        ASSERT_TRUE(it->next_batch(&seq_n, seq_out, &has_null).ok());
        ASSERT_EQ(kNumRows - r0, seq_n);
        ASSERT_EQ(seq_n, seq_out->size());
        const auto& seq_vals = assert_cast<const ColumnUInt8&>(*seq_out).get_data();
        for (size_t i = 0; i < seq_n; ++i) {
            EXPECT_EQ(expected[r0 + i], seq_vals[i]) << "encoding=" << encoding << " i=" << i;
        }

        // 2. Repeated page-tail reads, backward batch starts in the same page, and cross-page reads.
        const std::vector<std::vector<rowid_t>> batches = {
                {page0_tail, page0_tail},
                {page0_tail},
                {2, page0_tail},
                {2, 5},
                {3, cast_set<rowid_t>(page0_rows + 1), 190},
        };
        for (size_t b = 0; b < batches.size(); ++b) {
            MutableColumnPtr out = ColumnUInt8::create();
            ASSERT_TRUE(it->read_by_rowids(batches[b].data(), batches[b].size(), out).ok())
                    << "encoding=" << encoding << " b=" << b;
            ASSERT_EQ(batches[b].size(), out->size());
            const auto& vals = assert_cast<const ColumnUInt8&>(*out).get_data();
            for (size_t i = 0; i < batches[b].size(); ++i) {
                EXPECT_EQ(expected[batches[b][i]], vals[i])
                        << "encoding=" << encoding << " b=" << b << " i=" << i;
            }
        }
    }
}

TEST_F(ColumnReaderTest, DefaultAndTypedConstructorsInitializeMembers) {
    ColumnReader default_reader;
    EXPECT_EQ(0, default_reader._meta_length);
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_NONE, default_reader._meta_type);
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_NONE, default_reader._meta_children_column_type);
    EXPECT_FALSE(default_reader.is_nullable());
    EXPECT_EQ(NO_COMPRESSION, default_reader.get_compression());
    EXPECT_EQ(0, default_reader._num_rows);
    EXPECT_EQ(ColumnReader::DictEncodingType::UNKNOWN_DICT_ENCODING,
              default_reader.get_dict_encoding_type());

    ColumnReader typed_reader(FieldType::OLAP_FIELD_TYPE_ARRAY, FieldType::OLAP_FIELD_TYPE_INT);
    EXPECT_EQ(0, typed_reader._meta_length);
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_ARRAY, typed_reader._meta_type);
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_INT, typed_reader._meta_children_column_type);
    EXPECT_FALSE(typed_reader.is_nullable());
    EXPECT_EQ(NO_COMPRESSION, typed_reader.get_compression());
    EXPECT_EQ(0, typed_reader._num_rows);
    EXPECT_EQ(ColumnReader::DictEncodingType::UNKNOWN_DICT_ENCODING,
              typed_reader.get_dict_encoding_type());
}

// A writer before the carry fix raised a cut max p + "\xff" (p being 511 bytes) to p + "\x00",
// below the rows it covers. A segment zone map with such a max must not prove a predicate always
// true, or those rows come back unfiltered. Exact bounds still prove it.
TEST_F(ColumnReaderTest, ZoneMapProvesNothingWithAWrappedCutMax) {
    auto prune = [](const std::string& min, const std::string& max,
                    std::shared_ptr<ColumnPredicate> predicate, bool* pruned) {
        ColumnMetaPB meta;
        meta.set_column_id(0);
        meta.set_unique_id(0);
        meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_STRING));
        meta.set_encoding(DICT_ENCODING);
        meta.set_compression(segment_v2::CompressionTypePB::LZ4F);
        meta.set_is_nullable(false);
        auto* index = meta.add_indexes();
        index->set_type(ZONE_MAP_INDEX);
        auto* zone_map = index->mutable_zone_map_index()->mutable_segment_zone_map();
        zone_map->set_min(min);
        zone_map->set_max(max);
        zone_map->set_has_null(false);
        zone_map->set_has_not_null(true);
        zone_map->set_pass_all(false);

        // Pruning reads only the column metadata, so the reader needs no file.
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(ColumnReader::create({}, meta, 0, nullptr, &reader).ok());
        std::vector<std::shared_ptr<ColumnPredicate>> predicates {std::move(predicate)};
        ASSERT_TRUE(reader->prune_predicates_by_zone_map(predicates, 0, pruned).ok());
        EXPECT_EQ(*pruned, predicates.empty());
    };
    auto equals = [](const std::string& value) {
        return std::make_shared<ComparisonPredicateBase<TYPE_STRING, PredicateType::EQ>>(
                0, "s", Field::create_field<TYPE_STRING>(value));
    };
    auto less_than = [](const std::string& value) {
        return std::make_shared<ComparisonPredicateBase<TYPE_STRING, PredicateType::LT>>(
                0, "s", Field::create_field<TYPE_STRING>(value));
    };

    bool pruned = false;
    ASSERT_NO_FATAL_FAILURE(prune("abc", "abc", equals("abc"), &pruned));
    EXPECT_TRUE(pruned);
    ASSERT_NO_FATAL_FAILURE(prune("a", "abc", less_than("b"), &pruned));
    EXPECT_TRUE(pruned);

    const std::string p(MAX_ZONE_MAP_INDEX_SIZE - 1, 'b');
    const std::string wrapped = p + '\0';

    // Rows p + "\x00" and p + "\xff" stored min = max = p + "\x00".
    ASSERT_NO_FATAL_FAILURE(prune(wrapped, wrapped, equals(wrapped), &pruned));
    EXPECT_FALSE(pruned);

    // Rows "a" and p + "\xff" stored max p + "\x00", and p + "\xff" is not below p + "\x01".
    ASSERT_NO_FATAL_FAILURE(prune("a", wrapped, less_than(p + "\x01"), &pruned));
    EXPECT_FALSE(pruned);
}

} // namespace doris::segment_v2
