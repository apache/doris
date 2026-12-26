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

#include "storage/iterator/changelog_iterator_utils.h"

#include <cstring>
#include <utility>

#include "core/assert_cast.h"
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/define_primitive_type.h"
#include "core/typeid_cast.h"

namespace doris::changelog {

ChangelogOpColumnView::ChangelogOpColumnView(const IColumn& col) {
    const IColumn* nested = &col;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(*nested)) {
        _null_map = nullable->get_null_map_data().data();
        nested = &nullable->get_nested_column();
    }
    if (const auto* int_col = check_and_get_column<ColumnInt64>(*nested)) {
        _data = int_col->get_data().data();
    }
}

ChangelogOp read_changelog_op(const IColumn& col, size_t row) {
    return ChangelogOpColumnView(col).op_at(row);
}

Status write_changelog_op(IColumn* col, StreamChangeOp op) {
    const StreamChangeOp single[1] = {op};
    return write_changelog_ops(col, single);
}

Status write_changelog_ops(IColumn* col, std::span<const StreamChangeOp> ops) {
    IColumn* nested = col;
    if (auto* nullable = typeid_cast<ColumnNullable*>(nested)) {
        auto& null_map = nullable->get_null_map_data();
        null_map.resize_fill(null_map.size() + ops.size(), 0);
        nested = &nullable->get_nested_column();
    }
    auto* int_col = typeid_cast<ColumnInt64*>(nested);
    if (int_col == nullptr) [[unlikely]] {
        return Status::InternalError("unexpected changelog op column type: {}", col->get_name());
    }
    auto& data = int_col->get_data();
    const size_t old_size = data.size();
    data.resize(old_size + ops.size());
    int64_t* __restrict dst = data.data() + old_size;
    for (size_t i = 0; i < ops.size(); ++i) {
        dst[i] = static_cast<int64_t>(ops[i]);
    }
    return Status::OK();
}

namespace {

// Returns true when a complex type contains FLOAT/DOUBLE/VARIANT anywhere in its element tree,
// where compare_at cannot distinguish signed zeros or exact representation. Complex types with
// only exact scalar elements (including JSONB, which compares bytewise via ColumnString::compare_at)
// return false so compare_at can suppress identical updates.
bool complex_type_needs_special_compare(const DataTypePtr& raw_type) {
    const DataTypePtr type = remove_nullable(raw_type);
    const PrimitiveType pt = type->get_primitive_type();
    if (pt == TYPE_FLOAT || pt == TYPE_DOUBLE || pt == TYPE_VARIANT) {
        return true;
    }
    if (const auto* arr = typeid_cast<const DataTypeArray*>(type.get())) {
        return complex_type_needs_special_compare(arr->get_nested_type());
    }
    if (const auto* map = typeid_cast<const DataTypeMap*>(type.get())) {
        return complex_type_needs_special_compare(map->get_key_type()) ||
               complex_type_needs_special_compare(map->get_value_type());
    }
    if (const auto* st = typeid_cast<const DataTypeStruct*>(type.get())) {
        for (const auto& elem : st->get_elements()) {
            if (complex_type_needs_special_compare(elem)) {
                return true;
            }
        }
        return false;
    }
    return false;
}

ProjectedMinDeltaCompareMode resolve_projected_min_delta_compare_mode(const DataTypePtr& raw_type) {
    const DataTypePtr nested_type = remove_nullable(raw_type);
    const PrimitiveType primitive_type = nested_type->get_primitive_type();
    if (primitive_type == TYPE_FLOAT) {
        return ProjectedMinDeltaCompareMode::BITWISE_FLOAT;
    }
    if (primitive_type == TYPE_DOUBLE) {
        return ProjectedMinDeltaCompareMode::BITWISE_DOUBLE;
    }
    if (primitive_type == TYPE_VARIANT) {
        return ProjectedMinDeltaCompareMode::CONSERVATIVE;
    }
    if (is_complex_type(primitive_type) && complex_type_needs_special_compare(nested_type)) {
        return ProjectedMinDeltaCompareMode::BITWISE_COMPLEX;
    }
    return ProjectedMinDeltaCompareMode::DEFAULT;
}

bool projected_min_delta_value_equal(const IColumn& before_col, size_t before_row,
                                     const IColumn& after_col, size_t after_row,
                                     const DataTypePtr& raw_type) {
    const IColumn* b_nested = &before_col;
    const IColumn* a_nested = &after_col;
    if (const auto* b_null = check_and_get_column<ColumnNullable>(before_col)) {
        const auto* a_null = assert_cast<const ColumnNullable*>(&after_col);
        const bool b_is_null = b_null->is_null_at(before_row);
        const bool a_is_null = a_null->is_null_at(after_row);
        if (b_is_null && a_is_null) {
            return true;
        }
        if (b_is_null || a_is_null) {
            return false;
        }
        b_nested = &b_null->get_nested_column();
        a_nested = &a_null->get_nested_column();
    }
    const DataTypePtr type = remove_nullable(raw_type);
    const PrimitiveType pt = type->get_primitive_type();
    if (pt == TYPE_FLOAT) {
        const float b = assert_cast<const ColumnFloat32*>(b_nested)->get_data()[before_row];
        const float a = assert_cast<const ColumnFloat32*>(a_nested)->get_data()[after_row];
        return std::memcmp(&b, &a, sizeof(float)) == 0;
    }
    if (pt == TYPE_DOUBLE) {
        const double b = assert_cast<const ColumnFloat64*>(b_nested)->get_data()[before_row];
        const double a = assert_cast<const ColumnFloat64*>(a_nested)->get_data()[after_row];
        return std::memcmp(&b, &a, sizeof(double)) == 0;
    }
    if (pt == TYPE_VARIANT) {
        return false;
    }
    if (const auto* arr_type = typeid_cast<const DataTypeArray*>(type.get())) {
        const auto* b_arr = assert_cast<const ColumnArray*>(b_nested);
        const auto* a_arr = assert_cast<const ColumnArray*>(a_nested);
        const size_t b_offset = b_arr->offset_at(static_cast<ssize_t>(before_row));
        const size_t a_offset = a_arr->offset_at(static_cast<ssize_t>(after_row));
        const size_t b_size = b_arr->size_at(static_cast<ssize_t>(before_row));
        const size_t a_size = a_arr->size_at(static_cast<ssize_t>(after_row));
        if (b_size != a_size) {
            return false;
        }
        const IColumn& b_data = b_arr->get_data();
        const IColumn& a_data = a_arr->get_data();
        const DataTypePtr& elem_type = arr_type->get_nested_type();
        for (size_t i = 0; i < b_size; ++i) {
            if (!projected_min_delta_value_equal(b_data, b_offset + i, a_data, a_offset + i,
                                                 elem_type)) {
                return false;
            }
        }
        return true;
    }
    if (const auto* map_type = typeid_cast<const DataTypeMap*>(type.get())) {
        const auto* b_map = assert_cast<const ColumnMap*>(b_nested);
        const auto* a_map = assert_cast<const ColumnMap*>(a_nested);
        const size_t b_offset = b_map->offset_at(static_cast<ssize_t>(before_row));
        const size_t a_offset = a_map->offset_at(static_cast<ssize_t>(after_row));
        const size_t b_size = b_map->size_at(static_cast<ssize_t>(before_row));
        const size_t a_size = a_map->size_at(static_cast<ssize_t>(after_row));
        if (b_size != a_size) {
            return false;
        }
        const IColumn& b_keys = b_map->get_keys();
        const IColumn& a_keys = a_map->get_keys();
        const IColumn& b_vals = b_map->get_values();
        const IColumn& a_vals = a_map->get_values();
        const DataTypePtr& key_type = map_type->get_key_type();
        const DataTypePtr& val_type = map_type->get_value_type();
        for (size_t i = 0; i < b_size; ++i) {
            if (!projected_min_delta_value_equal(b_keys, b_offset + i, a_keys, a_offset + i,
                                                 key_type) ||
                !projected_min_delta_value_equal(b_vals, b_offset + i, a_vals, a_offset + i,
                                                 val_type)) {
                return false;
            }
        }
        return true;
    }
    if (const auto* struct_type = typeid_cast<const DataTypeStruct*>(type.get())) {
        const auto* b_struct = assert_cast<const ColumnStruct*>(b_nested);
        const auto* a_struct = assert_cast<const ColumnStruct*>(a_nested);
        const auto& elem_types = struct_type->get_elements();
        for (size_t i = 0; i < elem_types.size(); ++i) {
            if (!projected_min_delta_value_equal(b_struct->get_column(i), before_row,
                                                 a_struct->get_column(i), after_row,
                                                 elem_types[i])) {
                return false;
            }
        }
        return true;
    }
    try {
        return b_nested->compare_at(before_row, after_row, *a_nested, -1) == 0;
    } catch (const Exception& e) {
        if (e.code() != ErrorCode::NOT_IMPLEMENTED_ERROR) {
            throw;
        }
        return false;
    }
}

} // namespace

std::vector<ProjectedMinDeltaCompareMode> resolve_projected_min_delta_compare_modes(
        const ReadSchema& read_schema) {
    const auto& value_column_pairs = read_schema.changelog_value_column_pairs();
    std::vector<ProjectedMinDeltaCompareMode> modes;
    modes.reserve(value_column_pairs.size());
    for (const auto& [after_idx, before_idx] : value_column_pairs) {
        modes.push_back(resolve_projected_min_delta_compare_mode(read_schema.data_type(after_idx)));
    }
    return modes;
}

bool projected_min_delta_special_equal(const IColumn& before_col, const IColumn& after_col,
                                       size_t after_row, ProjectedMinDeltaCompareMode mode,
                                       const DataTypePtr& data_type) {
    if (mode == ProjectedMinDeltaCompareMode::CONSERVATIVE) {
        return false;
    }
    if (mode == ProjectedMinDeltaCompareMode::BITWISE_COMPLEX) {
        return projected_min_delta_value_equal(before_col, 0, after_col, after_row, data_type);
    }
    const IColumn* b_nested = &before_col;
    const IColumn* a_nested = &after_col;
    if (const auto* b_null = check_and_get_column<ColumnNullable>(before_col)) {
        const auto* a_null = assert_cast<const ColumnNullable*>(&after_col);
        const bool b_is_null = b_null->is_null_at(0);
        const bool a_is_null = a_null->is_null_at(after_row);
        if (b_is_null && a_is_null) {
            return true;
        }
        if (b_is_null || a_is_null) {
            return false;
        }
        b_nested = &b_null->get_nested_column();
        a_nested = &a_null->get_nested_column();
    }
    if (mode == ProjectedMinDeltaCompareMode::BITWISE_FLOAT) {
        const float b = assert_cast<const ColumnFloat32*>(b_nested)->get_data()[0];
        const float a = assert_cast<const ColumnFloat32*>(a_nested)->get_data()[after_row];
        return std::memcmp(&b, &a, sizeof(float)) == 0;
    }
    if (mode == ProjectedMinDeltaCompareMode::BITWISE_DOUBLE) {
        const double b = assert_cast<const ColumnFloat64*>(b_nested)->get_data()[0];
        const double a = assert_cast<const ColumnFloat64*>(a_nested)->get_data()[after_row];
        return std::memcmp(&b, &a, sizeof(double)) == 0;
    }
    return false;
}

ChangelogInputCursor::ChangelogInputCursor(std::unique_ptr<BlockIterator> input,
                                           const ReadSchema& read_schema,
                                           BlockBatchLimit batch_limit)
        : _input(std::move(input)),
          _batch_limit(batch_limit),
          _block(read_schema.create_read_block()),
          _row_limit(_batch_limit.max_rows()) {}

Status ChangelogInputCursor::ensure_started() {
    if (_block.rows() > 0 || _eof) {
        return Status::OK();
    }
    return _refill();
}

Status ChangelogInputCursor::advance_to(size_t pos) {
    if (_eof) {
        return Status::OK();
    }
    if (pos < _block.rows()) {
        _pos = pos;
        return Status::OK();
    }
    return _refill();
}

Status ChangelogInputCursor::_refill() {
    while (true) {
        _block.clear_column_data();
        bool input_eof = false;
        RETURN_IF_ERROR(_input->next_block(&_block, &input_eof));
        if (input_eof) {
            _eof = true;
            _pos = 0;
            return Status::OK();
        }
        if (_block.rows() > 0) {
            _pos = 0;
            _row_limit = _batch_limit.row_limit(_block);
            return Status::OK();
        }
    }
}

} // namespace doris::changelog
