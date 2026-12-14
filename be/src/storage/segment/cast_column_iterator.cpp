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

#include "storage/segment/cast_column_iterator.h"

#include "common/exception.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "exec/common/variant_util.h"
#include "storage/segment/cast_column_reader.h"

namespace doris::segment_v2 {

CastColumnIterator::CastColumnIterator(ColumnIteratorUPtr inner, DataTypePtr storage_type,
                                       DataTypePtr target_type,
                                       std::shared_ptr<CastColumnReader> zone_map_reader)
        : _inner(std::move(inner)),
          _storage_type(std::move(storage_type)),
          _target_type(std::move(target_type)),
          _zone_map_reader(std::move(zone_map_reader)) {
    DORIS_CHECK(_inner != nullptr);
    DORIS_CHECK(_storage_type != nullptr);
    DORIS_CHECK(_target_type != nullptr);
    // Only the widening nullability direction exists (schema change and planner both only add
    // nullability): a stored NULL has no representation in a non-nullable destination.
    // _cast_and_append still hard-checks this per batch.
    DCHECK(_target_type->is_nullable() || !_storage_type->is_nullable());
    _storage_column = _storage_type->create_column();
    // The cast is only meaningful when the two types actually differ; callers are expected
    // to skip wrapping otherwise, but guard here so a redundant wrap is still correct.
    set_column_name(_inner->column_name());
    set_read_requirement(_inner->read_requirement());
}

Status CastColumnIterator::init(const ColumnIteratorOptions& opts) {
    RETURN_IF_ERROR(ColumnIterator::init(opts));
    return _inner->init(opts);
}

Status CastColumnIterator::next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) {
    _storage_column->clear();
    RETURN_IF_ERROR(_inner->next_batch(n, _storage_column, has_null));
    return _cast_and_append(_storage_column, dst, has_null);
}

Status CastColumnIterator::next_batch_of_zone_map(size_t* n, MutableColumnPtr& dst) {
    // Zone-map endpoint values are wrapper-independent, so a wrapper-only cast can delegate to
    // the physical reader; the endpoints insert cleanly into the nullable destination.
    // use_statistics_iterator refuses any value-level difference before choosing this path.
    if (remove_nullable(_storage_type)->equals(*remove_nullable(_target_type))) {
        return _inner->next_batch_of_zone_map(n, dst);
    }
    return Status::NotSupported(
            "CastColumnIterator cannot materialize zone-map endpoints for a value-level cast");
}

Status CastColumnIterator::read_by_rowids(const rowid_t* rowids, const size_t count,
                                          MutableColumnPtr& dst) {
    _storage_column->clear();
    RETURN_IF_ERROR(_inner->read_by_rowids(rowids, count, _storage_column));
    return _cast_and_append(_storage_column, dst);
}

Status CastColumnIterator::get_page_zone_map_count(size_t* count) {
    if (_zone_map_reader == nullptr || !_zone_map_reader->has_zone_map()) {
        *count = 0;
        return Status::OK();
    }
    return _zone_map_reader->get_page_zone_map_count(_opts, count);
}

Status CastColumnIterator::get_page_zone_map(size_t page_index, RowRange* rows, ZoneMap* zone_map) {
    if (_zone_map_reader == nullptr || !_zone_map_reader->has_zone_map()) {
        return Status::NotSupported("CastColumnIterator has no castable page zone map");
    }
    return _zone_map_reader->get_page_zone_map(page_index, rows, zone_map);
}

Status CastColumnIterator::set_access_paths(const TColumnAccessPaths&, const TColumnAccessPaths&) {
    // Split-phase nested pruning would require retaining a storage-typed partial column until the
    // lazy phase and only then casting it. Reading the complete source column is conservative and
    // keeps the cast boundary type-safe.
    return Status::OK();
}

void CastColumnIterator::finalize_lazy_phase(MutableColumnPtr& /*dst*/) {
    DORIS_CHECK(false) << "CastColumnIterator does not support split-phase lazy materialization";
}

Status CastColumnIterator::_cast_and_append(const MutableColumnPtr& storage_column,
                                            MutableColumnPtr& dst, bool* has_null) {
    ColumnPtr casted;
    RETURN_IF_ERROR(variant_util::cast_column({storage_column->get_ptr(), _storage_type, ""},
                                              _target_type, &casted));
    // Scan output can be forced nullable independently of TabletColumn (for example by an outer
    // join). Preserve that caller-owned wrapper even when the logical cast target is non-nullable.
    if (dst->is_nullable() && !casted->is_nullable()) {
        casted = make_nullable(casted);
    } else if (!dst->is_nullable() && casted->is_nullable()) {
        // Narrowing casts may use a nullable implementation to report overflow even when the
        // declared target is non-nullable. A legitimate non-null target must not lose such NULLs.
        DORIS_CHECK(!casted->has_null())
                << "cast from " << _storage_type->get_name() << " to " << _target_type->get_name()
                << " produced NULL for a non-nullable destination";
        casted = remove_nullable(casted);
    }
    if (has_null != nullptr) {
        *has_null = casted->has_null();
    }
    RETURN_IF_CATCH_EXCEPTION(dst->insert_range_from(*casted, 0, casted->size()));
    return Status::OK();
}

} // namespace doris::segment_v2
