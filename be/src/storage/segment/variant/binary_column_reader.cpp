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

#include "storage/segment/variant/binary_column_reader.h"

#include <algorithm>
#include <numeric>

#include "core/assert_cast.h"
#include "core/column/column_map.h"
#include "core/column/variant_column_utils.h"
#include "core/string_ref.h"
#include "core/value/variant/variant_assembler.h"
#include "exec/common/variant_util.h"
#include "storage/segment/segment.h"

namespace doris::segment_v2 {

Status SingleSparseColumnReader::healthy_status() const {
    return _single_reader->healthy_status();
}

Status MultipleBinaryColumnReader::healthy_status() const {
    for (const auto& [index, reader] : _multiple_column_readers) {
        RETURN_IF_ERROR(reader->healthy_status());
    }
    return Status::OK();
}

Status DummyBinaryColumnReader::new_binary_column_iterator(ColumnIteratorUPtr* iter) const {
    static const TabletColumn binary_column = []() {
        TabletColumn binary_column;
        binary_column.set_name("binary_column");
        binary_column.set_type(FieldType::OLAP_FIELD_TYPE_MAP);
        binary_column.set_default_value("{}");
        TabletColumn child_tcolumn;
        child_tcolumn.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
        binary_column.add_sub_column(child_tcolumn);
        binary_column.add_sub_column(child_tcolumn);
        binary_column.set_is_nullable(false);
        return binary_column;
    }();
    RETURN_IF_ERROR(Segment::new_constant_iterator(binary_column, iter));
    return Status::OK();
}

Status DummyBinaryColumnReader::add_binary_column_reader(std::shared_ptr<ColumnReader> reader,
                                                         uint32_t index) {
    throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                           "DummyBinaryColumnReader does not support add_binary_column_reader");
}

std::pair<std::shared_ptr<ColumnReader>, std::string>
DummyBinaryColumnReader::select_reader_and_cache_key(const std::string& relative_path) const {
    throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                           "DummyBinaryColumnReader does not support select_reader_and_cache_key");
}

std::shared_ptr<ColumnReader> DummyBinaryColumnReader::select_reader(uint32_t index) const {
    throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                           "DummyBinaryColumnReader does not support select_reader");
}

uint32_t DummyBinaryColumnReader::num_buckets() const {
    throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                           "DummyBinaryColumnReader does not support num_buckets");
}

BinaryColumnType DummyBinaryColumnReader::get_type() const {
    return BinaryColumnType::DUMMY;
}

Status SingleSparseColumnReader::add_binary_column_reader(std::shared_ptr<ColumnReader> reader,
                                                          uint32_t /*index*/) {
    if (_single_reader) {
        return Status::AlreadyExist("Single sparse column reader already exists");
    }
    _single_reader = std::move(reader);
    return Status::OK();
}

std::pair<std::shared_ptr<ColumnReader>, std::string>
SingleSparseColumnReader::select_reader_and_cache_key(const std::string& /*relative_path*/) const {
    return {_single_reader, std::string(SPARSE_COLUMN_PATH)};
}

Status SingleSparseColumnReader::new_binary_column_iterator(ColumnIteratorUPtr* iter) const {
    return _single_reader->new_iterator(iter, nullptr);
}

std::shared_ptr<ColumnReader> SingleSparseColumnReader::select_reader(uint32_t /*index*/) const {
    return _single_reader;
}

uint32_t SingleSparseColumnReader::num_buckets() const {
    return 1;
}

BinaryColumnType SingleSparseColumnReader::get_type() const {
    return BinaryColumnType::SINGLE_SPARSE;
}

Status MultipleBinaryColumnReader::new_binary_column_iterator(ColumnIteratorUPtr* iter) const {
    return new_binary_column_iterator(iter, {});
}

Status MultipleBinaryColumnReader::new_binary_column_iterator(
        ColumnIteratorUPtr* iter, std::span<const uint8_t> selected_buckets) const {
    DCHECK(selected_buckets.empty() || selected_buckets.size() == _multiple_column_readers.size());
    // Single bucket can be read directly without cross-bucket merge/sort.
    if (_multiple_column_readers.size() == 1) {
        DCHECK(!_multiple_column_readers.empty());
        auto it = _multiple_column_readers.begin();
        ColumnIteratorUPtr single_iter;
        RETURN_IF_ERROR(it->second->new_iterator(&single_iter, nullptr));
        *iter = std::move(single_iter);
        return Status::OK();
    }

    std::vector<std::unique_ptr<ColumnIterator>> iters;
    iters.reserve(_multiple_column_readers.size());
    for (const auto& [index, reader] : _multiple_column_readers) {
        DCHECK(selected_buckets.empty() || index < selected_buckets.size());
        if (!selected_buckets.empty() && !selected_buckets[index]) {
            continue;
        }
        if (!reader) {
            return Status::NotFound("No column reader available, binary column index is: ", index);
        }
        ColumnIteratorUPtr it;
        RETURN_IF_ERROR(reader->new_iterator(&it, nullptr));
        iters.emplace_back(std::move(it));
    }
    DCHECK(!iters.empty());
    if (iters.size() == 1) {
        *iter = std::move(iters.front());
    } else {
        *iter = std::make_unique<CombineMultipleBinaryColumnIterator>(std::move(iters));
    }
    return Status::OK();
}

Status MultipleBinaryColumnReader::add_binary_column_reader(std::shared_ptr<ColumnReader> reader,
                                                            uint32_t index) {
    if (_multiple_column_readers.find(index) != _multiple_column_readers.end()) {
        return Status::AlreadyExist(
                "Multiple sparse column reader already exists, binary column index is: ", index);
    }
    _multiple_column_readers.emplace(index, std::move(reader));
    return Status::OK();
}

uint32_t MultipleBinaryColumnReader::num_buckets() const {
    return static_cast<uint32_t>(_multiple_column_readers.size());
}

std::shared_ptr<ColumnReader> MultipleBinaryColumnReader::select_reader(uint32_t index) const {
    auto it = _multiple_column_readers.find(index);
    if (it == _multiple_column_readers.end()) {
        return nullptr;
    }
    std::shared_ptr<ColumnReader> reader = it->second;
    return reader;
}

uint32_t MultipleBinaryColumnReader::pick_index(const std::string& relative_path) const {
    uint32_t N = static_cast<uint32_t>(_multiple_column_readers.size());
    uint32_t bucket_index = variant_util::variant_binary_shard_of(
            StringRef {relative_path.data(), relative_path.size()}, N);
    DCHECK(bucket_index < N);
    return bucket_index;
}

std::pair<std::shared_ptr<ColumnReader>, std::string>
MultipleSparseColumnReader::select_reader_and_cache_key(const std::string& relative_path) const {
    uint32_t bucket_index = pick_index(relative_path);
    std::string key = std::string(SPARSE_COLUMN_PATH) + ".b" + std::to_string(bucket_index);
    std::shared_ptr<ColumnReader> reader = select_reader(bucket_index);
    return {std::move(reader), key};
}

BinaryColumnType MultipleSparseColumnReader::get_type() const {
    return BinaryColumnType::MULTIPLE_SPARSE;
}

std::pair<std::shared_ptr<ColumnReader>, std::string>
MultipleDocColumnReader::select_reader_and_cache_key(const std::string& relative_path) const {
    uint32_t bucket_index = pick_index(relative_path);
    std::string key = std::string(DOC_VALUE_COLUMN_PATH) + ".b" + std::to_string(bucket_index);
    std::shared_ptr<ColumnReader> reader = select_reader(bucket_index);
    return {std::move(reader), key};
}

BinaryColumnType MultipleDocColumnReader::get_type() const {
    return BinaryColumnType::MULTIPLE_DOC_VALUE;
}

Status CombineMultipleBinaryColumnIterator::init(const ColumnIteratorOptions& opts) {
    for (auto& it : _iters) {
        RETURN_IF_ERROR(it->init(opts));
    }
    return Status::OK();
}

Status CombineMultipleBinaryColumnIterator::seek_to_ordinal(ordinal_t ord_idx) {
    for (auto& it : _iters) {
        RETURN_IF_ERROR(it->seek_to_ordinal(ord_idx));
    }
    return Status::OK();
}

Status CombineMultipleBinaryColumnIterator::init_prefetcher(const SegmentPrefetchParams& params) {
    for (auto& it : _iters) {
        RETURN_IF_ERROR(it->init_prefetcher(params));
    }
    return Status::OK();
}

void CombineMultipleBinaryColumnIterator::collect_prefetchers(
        std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>>& prefetchers,
        PrefetcherInitMethod init_method) {
    for (auto& it : _iters) {
        it->collect_prefetchers(prefetchers, init_method);
    }
}

// Before #70001 sparse rows could be in path-component order (a.c before a-d).
// A multi-bucket merge already sorts by full path. For one legacy bucket, only
// allocate a permutation if an appended row is actually out of order.
static void restore_sparse_order(ColumnMap& map, size_t first_row) {
    const auto& paths = assert_cast<const ColumnString&>(map.get_keys());
    IColumn::Permutation order;
    for (size_t row = first_row; row < map.size(); ++row) {
        const size_t begin = map.offset_at(row);
        const size_t end = map.offset_at(row + 1);
        if (is_variant_sparse_row_sorted(paths, begin, end)) {
            continue;
        }
        if (order.empty()) {
            order.resize(paths.size());
            std::iota(order.begin(), order.end(), size_t {0});
        }
        std::sort(order.begin() + begin, order.begin() + end,
                  [&](size_t a, size_t b) { return paths.get_data_at(a) < paths.get_data_at(b); });
    }
    if (!order.empty()) {
        map.get_keys_ptr() = paths.permute(order, 0);
        map.get_values_ptr() = map.get_values().permute(order, 0);
    }
}

Status CombineMultipleBinaryColumnIterator::next_batch(size_t* n, MutableColumnPtr& dst,
                                                       bool* has_null) {
    if (_iters.size() == 1) {
        const size_t first_row = dst->size();
        RETURN_IF_ERROR(_iters.front()->next_batch(n, dst, has_null));
        restore_sparse_order(assert_cast<ColumnMap&>(*dst), first_row);
        return Status::OK();
    }
    // Read each bucket into temp maps.
    _binary_column_data.clear();
    _binary_column_data.reserve(_iters.size());
    for (auto& it : _iters) {
        MutableColumnPtr m = variant_util::create_variant_binary_column();
        RETURN_IF_ERROR(it->next_batch(n, m, has_null));
        _binary_column_data.emplace_back(std::move(m));
    }
    _collect_sparse_data_from_buckets(*dst);
    return Status::OK();
}

Status CombineMultipleBinaryColumnIterator::read_by_rowids(const rowid_t* rowids,
                                                           const size_t count,
                                                           MutableColumnPtr& dst) {
    if (_iters.size() == 1) {
        const size_t first_row = dst->size();
        RETURN_IF_ERROR(_iters.front()->read_by_rowids(rowids, count, dst));
        restore_sparse_order(assert_cast<ColumnMap&>(*dst), first_row);
        return Status::OK();
    }
    _binary_column_data.clear();
    _binary_column_data.reserve(_iters.size());
    for (auto& it : _iters) {
        MutableColumnPtr m = variant_util::create_variant_binary_column();
        RETURN_IF_ERROR(it->read_by_rowids(rowids, count, m));
        _binary_column_data.emplace_back(std::move(m));
    }
    _collect_sparse_data_from_buckets(*dst);
    return Status::OK();
}

ordinal_t CombineMultipleBinaryColumnIterator::get_current_ordinal() const {
    return _iters.empty() ? 0 : _iters.front()->get_current_ordinal();
}

void CombineMultipleBinaryColumnIterator::_collect_sparse_data_from_buckets(
        IColumn& binary_data_column) {
    std::vector<const ColumnMap*> buckets;
    buckets.reserve(_binary_column_data.size());
    for (const auto& column : _binary_column_data) {
        buckets.push_back(assert_cast<const ColumnMap*>(column.get()));
    }
    variant_v2::append_variant_binary_bucket_range(buckets, 0, buckets.front()->size(),
                                                   assert_cast<ColumnMap&>(binary_data_column));
}

} // namespace doris::segment_v2
