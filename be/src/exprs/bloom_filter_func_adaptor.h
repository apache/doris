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

#include <atomic>
#include <cstdint>
#include <memory>
#include <utility>

#include "common/status.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/primitive_type.h"
#include "core/string_ref.h"
#include "exprs/block_bloom_filter.hpp"
#include "exprs/filter_base.h"
#include "exprs/hybrid_set.h"

namespace doris {

class BloomFilterAdaptor : public FilterBase {
public:
    using DataVersion = std::pair<std::shared_ptr<const std::atomic<uint64_t>>, uint64_t>;

    BloomFilterAdaptor(bool null_aware) : FilterBase(null_aware) {
        _bloom_filter = std::make_shared<doris::BlockBloomFilter>();
    }

    static BloomFilterAdaptor* create(bool null_aware) {
        return new BloomFilterAdaptor(null_aware);
    }

    Status merge(BloomFilterAdaptor* other) {
        auto status = _bloom_filter->merge(*other->_bloom_filter);
        invalidate_digest();
        return status;
    }

    Status init(int64_t len) {
        int log_space = (int)log2(len);
        auto status = _bloom_filter->init(log_space, /*hash_seed*/ 0);
        invalidate_digest();
        return status;
    }

    Status init(butil::IOBufAsZeroCopyInputStream* data, const size_t data_size) {
        int log_space = (int)log2(data_size);
        auto status = _bloom_filter->init_from_directory(log_space, data, data_size, false, 0);
        invalidate_digest();
        return status;
    }

    DataVersion data_version() const {
        return {_data_version, _data_version->load(std::memory_order_acquire)};
    }

    // Invalidate after a completed payload mutation, once per batch rather than per row.
    // This token does not make concurrent payload mutation/probing safe.
    void invalidate_digest() { _data_version->fetch_add(1, std::memory_order_release); }

    char* data() { return _bloom_filter->directory().data; }

    size_t size() { return _bloom_filter->directory().size; }

    bool test(uint32_t data) const { return _bloom_filter->find(data); }

    void test_uint32_batch(const uint8_t* values, size_t rows, uint8_t* matches) const {
        _bloom_filter->find_uint32_batch(values, rows, matches);
    }

    template <typename fixed_len_to_uint32_method, typename T>
    bool test_element(T element) const {
        if constexpr (std::is_same_v<T, StringRef>) {
            return _bloom_filter->find(element);
        } else {
            return _bloom_filter->find(fixed_len_to_uint32_method()(element));
        }
    }

    // OpV2's enclosing batch/set operation invalidates the digest once after these inserts.
    template <typename fixed_len_to_uint32_method, typename T>
    void add_element(T element) {
        if constexpr (std::is_same_v<T, StringRef>) {
            _bloom_filter->insert(element);
        } else {
            _bloom_filter->insert(fixed_len_to_uint32_method()(element));
        }
    }

private:
    std::shared_ptr<doris::BlockBloomFilter> _bloom_filter;
    // Copies share both the payload and its token. Keeping a token alive does not retain the
    // large Bloom directory, and a newly allocated adaptor cannot reuse an old token identity.
    std::shared_ptr<std::atomic<uint64_t>> _data_version =
            std::make_shared<std::atomic<uint64_t>>(0);
};

template <typename fixed_len_to_uint32_method, class T>
struct CommonFindOp {
    static uint16_t find_batch_olap_engine(const BloomFilterAdaptor& bloom_filter,
                                           const doris::IColumn& column, const uint8_t* nullmap,
                                           uint16_t* offsets, int number,
                                           const bool is_parse_column) {
        // This path reinterpret-casts the column's raw data as a contiguous T[], which is only
        // valid for fixed-length types. String types (StringRef/String) are not laid out this way
        // and must go through StringFindOp instead.
        static_assert(!std::is_same_v<T, StringRef> && !std::is_same_v<T, String>,
                      "find_batch_olap_engine does not support string types; use StringFindOp");
        const T* __restrict data = reinterpret_cast<const T*>(column.get_raw_data().data);
        return find_batch_olap_impl<fixed_len_to_uint32_method>(
                bloom_filter, [data](int i) { return data[i]; }, nullmap, offsets, number,
                is_parse_column);
    }

    template <typename Func>
    static void for_each_with_filter(size_t n, const uint8_t* __restrict filter, Func&& f) {
        if (filter != nullptr) {
            for (size_t i = 0; i < n; ++i) {
                if (filter[i]) {
                    std::forward<Func>(f)(i);
                }
            }
        } else {
            for (size_t i = 0; i < n; ++i) {
                std::forward<Func>(f)(i);
            }
        }
    }

    static void insert_batch(BloomFilterAdaptor& bloom_filter, const ColumnPtr& column,
                             size_t start) {
        const auto size = column->size();
        if (is_column_nullable(*column)) {
            const auto* nullable = assert_cast<const ColumnNullable*>(column.get());
            const auto& col = nullable->get_nested_column();
            const auto& nullmap = nullable->get_null_map_column().get_data();

            const T* data = (T*)col.get_raw_data().data;
            for (size_t i = start; i < size; i++) {
                if (!nullmap[i]) {
                    bloom_filter.add_element<fixed_len_to_uint32_method>(*(data + i));
                } else {
                    bloom_filter.set_contain_null(true);
                }
            }
        } else {
            const T* data = (T*)column->get_raw_data().data;
            for (size_t i = start; i < size; i++) {
                bloom_filter.add_element<fixed_len_to_uint32_method>(*(data + i));
            }
        }
    }

    static void insert_set(BloomFilterAdaptor& bloom_filter, std::shared_ptr<HybridSetBase> set) {
        auto* it = set->begin();
        while (it->has_next()) {
            bloom_filter.add_element<fixed_len_to_uint32_method>(*(T*)it->get_value());
            it->next();
        }
    }

    static void find_batch(const BloomFilterAdaptor& bloom_filter, const ColumnPtr& column,
                           uint8_t* results, const uint8_t* __restrict filter) {
        const T* __restrict data = nullptr;
        const uint8_t* __restrict nullmap = nullptr;
        if (is_column_nullable(*column)) {
            const auto* nullable = assert_cast<const ColumnNullable*>(column.get());
            if (nullable->has_null()) {
                nullmap = nullable->get_null_map_column().get_data().data();
            }
            data = (T*)nullable->get_nested_column().get_raw_data().data;
        } else {
            data = (T*)column->get_raw_data().data;
        }

        const auto size = column->size();
        if (nullmap) {
            auto update = [&](size_t i) {
                if (!nullmap[i]) {
                    results[i] = bloom_filter.test_element<fixed_len_to_uint32_method>(data[i]);
                } else {
                    results[i] = bloom_filter.contain_null();
                }
            };
            for_each_with_filter(size, filter, update);
        } else {
            auto update = [&](size_t i) {
                results[i] = bloom_filter.test_element<fixed_len_to_uint32_method>(data[i]);
            };
            for_each_with_filter(size, filter, update);
        }
    }
};

template <typename fixed_len_to_uint32_method>
struct StringFindOp : CommonFindOp<fixed_len_to_uint32_method, StringRef> {
    using CommonFindOp<fixed_len_to_uint32_method, StringRef>::for_each_with_filter;

    static uint16_t find_batch_olap_engine(const BloomFilterAdaptor& bloom_filter,
                                           const doris::IColumn& column, const uint8_t* nullmap,
                                           uint16_t* offsets, int number,
                                           const bool is_parse_column) {
        const auto& col = assert_cast<const ColumnString&>(column);
        return find_batch_olap_impl<fixed_len_to_uint32_method>(
                bloom_filter, [&col](int i) { return col.get_data_at(i); }, nullmap, offsets,
                number, is_parse_column);
    }

    static void insert_batch(BloomFilterAdaptor& bloom_filter, const ColumnPtr& column,
                             size_t start) {
        auto _insert_batch_col_str = [&](const auto& col, const uint8_t* __restrict nullmap,
                                         size_t start, size_t size) {
            for (size_t i = start; i < size; i++) {
                if (nullmap == nullptr || !nullmap[i]) {
                    bloom_filter.add_element<fixed_len_to_uint32_method>(col.get_data_at(i));
                } else {
                    bloom_filter.set_contain_null(true);
                }
            }
        };

        if (is_column_nullable(*column)) {
            const auto* nullable = assert_cast<const ColumnNullable*>(column.get());
            const auto& nullmap = nullable->get_null_map_column().get_data();
            if (nullable->get_nested_column().is_column_string64()) {
                _insert_batch_col_str(
                        assert_cast<const ColumnString64&>(nullable->get_nested_column()),
                        nullmap.data(), start, nullmap.size());
            } else {
                _insert_batch_col_str(
                        assert_cast<const ColumnString&>(nullable->get_nested_column()),
                        nullmap.data(), start, nullmap.size());
            }
        } else {
            if (column->is_column_string64()) {
                _insert_batch_col_str(assert_cast<const ColumnString64&>(*column), nullptr, start,
                                      column->size());
            } else {
                _insert_batch_col_str(assert_cast<const ColumnString&>(*column), nullptr, start,
                                      column->size());
            }
        }
    }

    static void find_batch(const BloomFilterAdaptor& bloom_filter, const ColumnPtr& column,
                           uint8_t* results, const uint8_t* __restrict filter) {
        if (is_column_nullable(*column)) {
            const auto* nullable = assert_cast<const ColumnNullable*>(column.get());
            const auto& col = assert_cast<const ColumnString&>(nullable->get_nested_column());
            const auto& nullmap = nullable->get_null_map_column().get_data();
            if (nullable->has_null()) {
                auto update = [&](size_t i) {
                    if (!nullmap[i]) {
                        results[i] = bloom_filter.test_element<fixed_len_to_uint32_method>(
                                col.get_data_at(i));
                    } else {
                        results[i] = bloom_filter.contain_null();
                    }
                };
                for_each_with_filter(column->size(), filter, update);
            } else {
                auto update = [&](size_t i) {
                    results[i] = bloom_filter.test_element<fixed_len_to_uint32_method>(
                            col.get_data_at(i));
                };
                for_each_with_filter(column->size(), filter, update);
            }
        } else {
            const auto& col = assert_cast<const ColumnString*>(column.get());

            auto update = [&](size_t i) {
                results[i] =
                        bloom_filter.test_element<fixed_len_to_uint32_method>(col->get_data_at(i));
            };

            for_each_with_filter(column->size(), filter, update);
        }
    }
};

template <typename fixed_len_to_uint32_method, PrimitiveType type>
struct BloomFilterTypeTraits {
    using T = typename PrimitiveTypeTraits<type>::CppType;
    using FindOp = CommonFindOp<fixed_len_to_uint32_method, T>;
};

template <typename fixed_len_to_uint32_method>
struct BloomFilterTypeTraits<fixed_len_to_uint32_method, TYPE_CHAR> {
    using FindOp = StringFindOp<fixed_len_to_uint32_method>;
};

template <typename fixed_len_to_uint32_method>
struct BloomFilterTypeTraits<fixed_len_to_uint32_method, TYPE_VARCHAR> {
    using FindOp = StringFindOp<fixed_len_to_uint32_method>;
};

template <typename fixed_len_to_uint32_method>
struct BloomFilterTypeTraits<fixed_len_to_uint32_method, TYPE_STRING> {
    using FindOp = StringFindOp<fixed_len_to_uint32_method>;
};

} // namespace doris
