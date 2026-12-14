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
#include <memory>

#include "core/data_type/data_type.h"
#include "storage/segment/column_reader.h"

namespace doris::segment_v2 {

// Query-local decorator for a physical leaf reader whose type is a widening step away from the
// ReadSchema type. The physical reader remains in ColumnReaderCache. Segment and page ZoneMap
// accessors decode the physical ZoneMap and convert it into a target-typed envelope: a
// wrapper-only difference keeps the endpoints as they are, while a scalar numeric widening
// promotes them (order-preserving, never overflowing, never turning a value into NULL).
// can_cast_zone_map() refuses everything else.
class CastColumnReader final : public ColumnReader {
public:
    CastColumnReader(std::shared_ptr<ColumnReader> inner, DataTypePtr storage_type,
                     DataTypePtr target_type);

    static bool can_cast_zone_map(const DataTypePtr& storage_type, const DataTypePtr& target_type);

    bool has_zone_map() const override { return _inner->has_zone_map(); }

    Status get_segment_zone_map(ZoneMap* zone_map) const override;

    Status get_page_zone_map_count(const ColumnIteratorOptions& iter_opts, size_t* count) override;

    Status get_page_zone_map(size_t page_index, RowRange* rows, ZoneMap* zone_map) override;

#ifdef BE_TEST
    size_t zone_map_cast_count_for_test() const { return _zone_map_cast_count; }
#endif

private:
    Status _cast_zone_map(const ZoneMap& storage_zone_map, ZoneMap* target_zone_map) const;

    std::shared_ptr<ColumnReader> _inner;
    DataTypePtr _storage_type;
    DataTypePtr _target_type;
    // True when only nullable wrappers differ; the endpoint values then need no conversion.
    bool _wrapper_only = false;

#ifdef BE_TEST
    mutable size_t _zone_map_cast_count = 0;
#endif
};

} // namespace doris::segment_v2
