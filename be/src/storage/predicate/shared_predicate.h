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

#include "common/factory_creator.h"
#include "core/column/column_dictionary.h"
#include "storage/index/bloom_filter/bloom_filter.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/predicate/column_predicate.h"

namespace doris {

// SharedPredicate only used on topn runtime predicate.
// Runtime predicate globally share one predicate, to ensure that updates can be real-time.
// At the beginning nested predicate may be nullptr, in which case predicate always returns true.
class SharedPredicate final : public ColumnPredicate {
    ENABLE_FACTORY_CREATOR(SharedPredicate);

public:
    SharedPredicate(uint32_t column_id, std::string col_name)
            : ColumnPredicate(column_id, col_name, PrimitiveType::INVALID_TYPE),
              _mtx(std::make_shared<std::shared_mutex>()) {}
    SharedPredicate(const ColumnPredicate& other) = delete;
    ~SharedPredicate() override = default;
    std::string debug_string() const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        fmt::memory_buffer debug_string_buffer;
        fmt::format_to(debug_string_buffer, "SharedPredicate({}, nested={})",
                       ColumnPredicate::debug_string(), _nested ? _nested->debug_string() : "null");
        return fmt::to_string(debug_string_buffer);
    }
    std::shared_ptr<ColumnPredicate> clone(uint32_t column_id) const override {
        // All scanner thread should share the same SharedPredicate object.
        return std::const_pointer_cast<ColumnPredicate>(shared_from_this());
    }

    bool is_runtime_filter() const override { return true; }

    PredicateType type() const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            // topn filter is le or ge
            return PredicateType::LE;
        }
        return _nested->type();
    }
    PrimitiveType primitive_type() const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            return PrimitiveType::INVALID_TYPE;
        }
        return _nested->primitive_type();
    }

    void set_nested(const std::shared_ptr<ColumnPredicate>& nested) {
        std::unique_lock<std::shared_mutex> lock(*_mtx);
        _nested = nested;
        _version.fetch_add(1, std::memory_order_release);
    }

    uint64_t version() const { return _version.load(std::memory_order_acquire); }

    struct Snapshot {
        uint64_t version;
        std::shared_ptr<const ColumnPredicate> predicate;
    };

    // Keep the immutable comparison alive after releasing the lock. A concurrent update must
    // not pair version 2 with version 1's bound, or hold the producer lock during index I/O.
    Snapshot snapshot() const {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        return {.version = _version.load(std::memory_order_relaxed), .predicate = _nested};
    }

    // Only reset between executions, after the old scanners have finished.
    void reset_for_new_execution() {
        std::unique_lock<std::shared_mutex> lock(*_mtx);
        _nested.reset();
    }

    Status evaluate(const IndexFieldNameAndTypePair& name_with_type, IndexIterator* iterator,
                    uint32_t num_rows, roaring::Roaring* bitmap) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            return Status::OK();
        }
        return _nested->evaluate(name_with_type, iterator, num_rows, bitmap);
    }

    void evaluate_and(const IColumn& column, const uint16_t* sel, uint16_t size,
                      bool* flags) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            return;
        }
        return _nested->evaluate_and(column, sel, size, flags);
    }

    void evaluate_or(const IColumn& column, const uint16_t* sel, uint16_t size,
                     bool* flags) const override {
        DCHECK(false) << "should not reach here";
    }

    bool support_zonemap() const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            return ColumnPredicate::support_zonemap();
        }
        return _nested->support_zonemap();
    }

    ZoneMapFilterResult evaluate_zonemap_filter_impl(
            const segment_v2::ZoneMap& zone_map) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            return ColumnPredicate::evaluate_zonemap_filter_impl(zone_map);
        }
        const auto result = _nested->evaluate_zonemap_filter(zone_map);
        // The nested predicate keeps tightening while the scan runs (top-N filter), so what
        // matches every row now may not later. Say the top-N heap gives `c <= 1000` and this
        // zone holds c in [1, 500]. Every row matches, but reporting kAllMatch drops the
        // predicate from this segment for good, so the later `c <= 100` never gets to prune
        // the zone. Report kMayMatch instead and let the tighter version have its chance.
        return result == ZoneMapFilterResult::kAllMatch ? ZoneMapFilterResult::kMayMatch : result;
    }

    bool evaluate_and(const BloomFilter* bf) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            return ColumnPredicate::evaluate_and(bf);
        }
        return _nested->evaluate_and(bf);
    }

    bool can_do_bloom_filter(bool ngram) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            return ColumnPredicate::can_do_bloom_filter(ngram);
        }
        return _nested->can_do_bloom_filter(ngram);
    }

    void evaluate_vec(const IColumn& column, uint16_t size, bool* flags) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            for (uint16_t i = 0; i < size; ++i) {
                flags[i] = true;
            }
            return;
        }
        _nested->evaluate_vec(column, size, flags);
    }

    void evaluate_and_vec(const IColumn& column, uint16_t size, bool* flags) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            return;
        }
        _nested->evaluate_and_vec(column, size, flags);
    }

    std::string get_search_str() const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            DCHECK(false) << "should not reach here";
        }
        return _nested->get_search_str();
    }

    bool evaluate_and(ParquetPredicate::ColumnStat* statistic) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            // at the begining _nested will be null, so return true.
            return true;
        }
        return _nested->evaluate_and(statistic);
    }

    bool evaluate_and(ParquetPredicate::CachedPageIndexStat* statistic,
                      RowRanges* row_ranges) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);

        if (!_nested) {
            // at the begining _nested will be null, so return true.
            row_ranges->add(statistic->row_group_range);
            return true;
        }
        return _nested->evaluate_and(statistic, row_ranges);
    }

private:
    uint16_t _evaluate_inner(const IColumn& column, uint16_t* sel, uint16_t size) const override {
        std::shared_lock<std::shared_mutex> lock(*_mtx);
        if (!_nested) {
            return size;
        }
        return _nested->evaluate(column, sel, size);
    }

    mutable std::shared_ptr<std::shared_mutex> _mtx;
    std::shared_ptr<ColumnPredicate> _nested;
    std::atomic<uint64_t> _version {0};
};

} //namespace doris
