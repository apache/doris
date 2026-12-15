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

#include <cstddef>
#include <map>
#include <memory>
#include <vector>

#include "common/status.h"
#include "core/data_type/data_type.h"
#include "storage/segment/column_reader.h"

namespace doris::segment_v2 {

class CastColumnReader;

// A decorating ColumnIterator that reads data in the on-disk (storage) type through the
// wrapped inner iterator, then casts every batch to the type requested from Segment. It is used
// whenever the materialized storage type (inferred from the segment footer, see
// Segment::get_data_type_of) differs from the requested TabletColumn type.
//
// Row data materialization (next_batch / read_by_rowids) is cast. ZoneMap pruning is available
// only when a CastColumnReader can build a conservative target-typed ZoneMap. Other physical
// indexes remain disabled for a type mismatch.
class CastColumnIterator final : public ColumnIterator {
public:
    CastColumnIterator(ColumnIteratorUPtr inner, DataTypePtr storage_type, DataTypePtr target_type,
                       std::shared_ptr<CastColumnReader> zone_map_reader = nullptr);

    Status init(const ColumnIteratorOptions& opts) override;

    Status seek_to_ordinal(ordinal_t ord) override { return _inner->seek_to_ordinal(ord); }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override;

    Status next_batch_of_zone_map(size_t* n, MutableColumnPtr& dst) override;

    Status read_by_rowids(const rowid_t* rowids, size_t count, MutableColumnPtr& dst) override;

    ordinal_t get_current_ordinal() const override { return _inner->get_current_ordinal(); }

    Status get_page_zone_map_count(size_t* count) override;

    Status get_page_zone_map(size_t page_index, RowRange* rows, ZoneMap* zone_map) override;

    Status get_row_ranges_by_bloom_filter(const AndBlockColumnPredicate* /*col_predicates*/,
                                          RowRanges* /*row_ranges*/) override {
        return Status::OK();
    }

    Status get_row_ranges_by_dict(const AndBlockColumnPredicate* /*col_predicates*/,
                                  RowRanges* /*row_ranges*/) override {
        return Status::OK();
    }

    // The cast output is always a freshly materialized column, never dictionary-encoded,
    // regardless of how the inner (storage) column is encoded. Reporting dict encoding here
    // would make the predicate layer treat the materialized target-type column as dict codes.
    bool is_all_dict_encoding() const override { return false; }

    Status set_access_paths(const TColumnAccessPaths& all_access_paths,
                            const TColumnAccessPaths& predicate_access_paths) override;

    void set_read_requirement(ReadRequirement requirement) override {
        _inner->set_read_requirement(requirement);
        ColumnIterator::set_read_requirement_self(_inner->read_requirement());
    }

    void set_read_requirement_self(ReadRequirement requirement) override {
        _inner->set_read_requirement_self(requirement);
        ColumnIterator::set_read_requirement_self(_inner->read_requirement());
    }

    void set_lazy_output_requirement() override {}

    void set_read_phase(ReadPhase mode) override {
        ColumnIterator::set_read_phase(mode);
        _inner->set_read_phase(mode);
    }

    void finalize_lazy_phase(MutableColumnPtr& dst) override;

    // A type-changing iterator reads a complete source column and does not participate in nested
    // PREDICATE/LAZY recovery. Keeping it out of that split prevents passing a target-typed
    // placeholder column to the storage-typed inner iterator.
    bool has_lazy_read_target() const override { return false; }

    bool need_to_read() const override { return _inner->need_to_read(); }

    void remove_pruned_sub_iterators() override {}

    Status init_prefetcher(const SegmentPrefetchParams& params) override {
        return _inner->init_prefetcher(params);
    }

    void collect_prefetchers(
            std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>>& prefetchers,
            PrefetcherInitMethod init_method) override {
        _inner->collect_prefetchers(prefetchers, init_method);
    }

private:
    // Cast the storage-typed batch produced by the inner iterator and append the resulting
    // rows into the caller-provided target-typed column `dst`.
    Status _cast_and_append(const MutableColumnPtr& storage_column, MutableColumnPtr& dst,
                            bool* has_null = nullptr);

    ColumnIteratorUPtr _inner;
    DataTypePtr _storage_type;
    DataTypePtr _target_type;
    MutableColumnPtr _storage_column;
    std::shared_ptr<CastColumnReader> _zone_map_reader;
};

} // namespace doris::segment_v2
