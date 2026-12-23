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

#include <utility>
#include <variant>
#include <vector>

#include "core/arena.h"
#include "exec/common/grouping_context.h"
#include "exec/common/hash_table/ph_hash_map.h"
#include "exec/common/hash_table/string_hash_map.h"

namespace doris {

template <typename PostCreate, typename Rollback>
void commit_aggregate_state(AggregateDataPtr& mapped, AggregateDataPtr new_state,
                            PostCreate&& post_create, Rollback&& rollback) {
    try {
        std::forward<PostCreate>(post_create)();
    } catch (...) {
        std::forward<Rollback>(rollback)(new_state);
        throw;
    }
    mapped = new_state;
}

template <typename T, typename Hash = HashCRC32<T>>
using AggData = PHHashMap<T, AggregateDataPtr, Hash>;
template <typename T>
using AggDataNullable = DataWithNullKey<AggData<T>>;

using AggregatedDataWithoutKey = AggregateDataPtr;
using AggregatedDataWithStringKey = PHHashMap<StringRef, AggregateDataPtr>;
using AggregatedDataWithShortStringKey = StringHashMap<AggregateDataPtr>;

using AggregatedDataWithNullableShortStringKey = DataWithNullKey<AggregatedDataWithShortStringKey>;

struct AggregatedDataVariants : GroupingDataVariants<AggData, AggregatedDataWithStringKey,
                                                     AggregatedDataWithShortStringKey> {
    AggregatedDataWithoutKey without_key = nullptr;

    bool is_fixed_key = true;

    void init(const std::vector<DataTypePtr>& data_types, HashKeyType type, GroupingHash hash) {
        is_fixed_key = !(type == HashKeyType::without_key || type == HashKeyType::EMPTY ||
                         type == HashKeyType::serialized || type == HashKeyType::string_key);
        if (type != HashKeyType::without_key) {
            GroupingDataVariants::init(data_types, type, hash);
        }
    }
};

using AggregatedDataVariantsUPtr = std::unique_ptr<AggregatedDataVariants>;
using ArenaUPtr = std::unique_ptr<Arena>;

// Bucketed aggregation uses one PHHashMap per bucket, including for short strings.
struct BucketedAggDataVariants
        : GroupingDataVariants<AggData, AggregatedDataWithStringKey, AggregatedDataWithStringKey> {
};

using BucketedAggDataVariantsUPtr = std::unique_ptr<BucketedAggDataVariants>;

struct AggregateDataContainer {
public:
    AggregateDataContainer(size_t size_of_key, size_t size_of_aggregate_states)
            : _size_of_key(size_of_key), _size_of_aggregate_states(size_of_aggregate_states) {}

    int64_t memory_usage() const { return _arena_pool.size(); }

    template <typename KeyType>
    AggregateDataPtr append_data(const KeyType& key) {
        DCHECK_EQ(sizeof(KeyType), _size_of_key);
        // SUB_CONTAINER_CAPACITY should add a new sub container, and also expand when it is zero
        if (UNLIKELY(_index_in_sub_container % SUB_CONTAINER_CAPACITY == 0)) {
            _expand();
        }

        *reinterpret_cast<KeyType*>(_current_keys) = key;
        auto* aggregate_data = _current_agg_data;
        ++_total_count;
        ++_index_in_sub_container;
        _current_agg_data += _size_of_aggregate_states;
        _current_keys += _size_of_key;
        return aggregate_data;
    }

    template <typename Derived, bool IsConst>
    class IteratorBase {
        using Container =
                std::conditional_t<IsConst, const AggregateDataContainer, AggregateDataContainer>;

        Container* container = nullptr;
        uint32_t index;
        uint32_t sub_container_index;
        uint32_t index_in_sub_container;

        friend class HashTable;

    public:
        IteratorBase() = default;
        IteratorBase(Container* container_, uint32_t index_)
                : container(container_), index(index_) {
            sub_container_index = index / SUB_CONTAINER_CAPACITY;
            index_in_sub_container = index - sub_container_index * SUB_CONTAINER_CAPACITY;
        }

        bool operator==(const IteratorBase& rhs) const { return index == rhs.index; }
        bool operator!=(const IteratorBase& rhs) const { return index != rhs.index; }

        Derived& operator++() {
            index++;
            index_in_sub_container++;
            if (index_in_sub_container == SUB_CONTAINER_CAPACITY) {
                index_in_sub_container = 0;
                sub_container_index++;
            }
            return static_cast<Derived&>(*this);
        }

        template <typename KeyType>
        KeyType get_key() {
            DCHECK_EQ(sizeof(KeyType), container->_size_of_key);
            return ((KeyType*)(container->_key_containers[sub_container_index]))
                    [index_in_sub_container];
        }

        AggregateDataPtr get_aggregate_data() {
            return &(container->_value_containers[sub_container_index]
                                                 [container->_size_of_aggregate_states *
                                                  index_in_sub_container]);
        }
    };

    class Iterator : public IteratorBase<Iterator, false> {
    public:
        using IteratorBase<Iterator, false>::IteratorBase;
    };

    class ConstIterator : public IteratorBase<ConstIterator, true> {
    public:
        using IteratorBase<ConstIterator, true>::IteratorBase;
    };

    ConstIterator begin() const { return {this, 0}; }

    ConstIterator cbegin() const { return begin(); }

    Iterator begin() { return {this, 0}; }

    ConstIterator end() const { return {this, _total_count}; }
    ConstIterator cend() const { return end(); }
    Iterator end() { return {this, _total_count}; }

    [[nodiscard]] uint32_t total_count() const { return _total_count; }

    size_t estimate_memory(size_t rows) const {
        bool need_to_expand = false;
        if (_total_count == 0) {
            need_to_expand = true;
        } else if ((_index_in_sub_container + rows) > SUB_CONTAINER_CAPACITY) {
            need_to_expand = true;
            rows -= (SUB_CONTAINER_CAPACITY - _index_in_sub_container);
        }

        if (!need_to_expand) {
            return 0;
        }

        size_t count = (rows + SUB_CONTAINER_CAPACITY - 1) / SUB_CONTAINER_CAPACITY;
        size_t size = _size_of_key * SUB_CONTAINER_CAPACITY;
        size += _size_of_aggregate_states * SUB_CONTAINER_CAPACITY;
        size *= count;
        return size;
    }

    void init_once() {
        if (_inited) {
            return;
        }
        _inited = true;
        iterator = begin();
    }
    Iterator iterator;

private:
    void _expand() {
        const auto old_key_size = _key_containers.size();
        const auto old_value_size = _value_containers.size();
        char* new_keys = nullptr;
        AggregateDataPtr new_agg_data = nullptr;
        try {
            new_keys = _arena_pool.alloc(_size_of_key * SUB_CONTAINER_CAPACITY);
#ifdef BE_TEST
            if (_before_key_registration) {
                _before_key_registration();
            }
#endif
            _key_containers.emplace_back(new_keys);

            new_agg_data = (AggregateDataPtr)_arena_pool.alloc(_size_of_aggregate_states *
                                                               SUB_CONTAINER_CAPACITY);
#ifdef BE_TEST
            if (_before_value_registration) {
                _before_value_registration();
            }
#endif
            _value_containers.emplace_back(new_agg_data);
        } catch (...) {
            // Arena owns both buffers even when registration fails. Roll back only
            // entries actually appended; a non-null allocation is not an entry.
            _key_containers.resize(old_key_size);
            _value_containers.resize(old_value_size);
            throw;
        }
        _current_keys = new_keys;
        _current_agg_data = new_agg_data;
        _index_in_sub_container = 0;
    }

    static constexpr uint32_t SUB_CONTAINER_CAPACITY = 8192;
#ifdef BE_TEST
    inline static thread_local void (*_before_key_registration)() = nullptr;
    inline static thread_local void (*_before_value_registration)() = nullptr;
#endif
    Arena _arena_pool;
    std::vector<char*> _key_containers;
    std::vector<AggregateDataPtr> _value_containers;
    AggregateDataPtr _current_agg_data = nullptr;
    char* _current_keys = nullptr;
    size_t _size_of_key {};
    size_t _size_of_aggregate_states {};
    uint32_t _index_in_sub_container {};
    uint32_t _total_count {};
    bool _inited = false;
};
} // namespace doris
