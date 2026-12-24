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

#include "common/check.h"
#include "core/column/column_execute_util.h"
#include "core/data_type/data_type_nullable.h"

namespace doris::column_execution {

// Write each row exactly once. Rewriting a position is undefined: value writes
// rely on the initial zero in the NULL map and never clear previous NULLs.
// NULL writes require a nullable result type.
// Index fixed-width values in any order and append strings in row order. Create the
// nested column through its DataType to preserve decimal scale and metadata.
template <PrimitiveType ResultPType>
class ColumnBuilder {
public:
    using ColumnType = typename ColumnElementView<ResultPType>::ColumnType;
    using ElementType = typename ColumnElementView<ResultPType>::ElementType;

    static ColumnBuilder create(const DataTypePtr& result_type, size_t rows) {
        return ColumnBuilder(result_type, rows);
    }

    void set_null(size_t row)
        requires(!is_string_type(ResultPType))
    {
        DCHECK(_is_nullable) << "Cannot write NULL to a non-nullable result";
        DCHECK_LT(row, _rows);
        _typed_column->get_data()[row] = ElementType {};
        _null_map->get_data()[row] = 1;
    }

    void set_value(size_t row, ElementType value)
        requires(!is_string_type(ResultPType))
    {
        DCHECK_LT(row, _rows);
        _typed_column->get_data()[row] = value;
    }

    void append_null()
        requires(is_string_type(ResultPType))
    {
        DCHECK(_is_nullable) << "Cannot append NULL to a non-nullable result";
        DCHECK_LT(_nested_column->size(), _rows);
        _null_map->get_data()[_typed_column->size()] = 1;
        _typed_column->insert_default();
    }

    void append_value(ElementType value)
        requires(is_string_type(ResultPType))
    {
        DCHECK_LT(_nested_column->size(), _rows);
        _typed_column->insert_data(value.data, value.size);
    }

    ColumnPtr finalize() {
        DORIS_CHECK(_nested_column->size() == _rows);
        if (_is_nullable) {
            return ColumnNullable::create(std::move(_nested_column), std::move(_null_map));
        }
        return std::move(_nested_column);
    }

private:
    ColumnBuilder(const DataTypePtr& result_type, size_t rows)
            : _nested_column(remove_nullable(result_type)->create_column()),
              _typed_column(assert_cast<ColumnType*>(_nested_column.get())),
              _rows(rows),
              _is_nullable(result_type->is_nullable()) {
        if constexpr (is_string_type(ResultPType)) {
            _typed_column->reserve(rows);
        } else {
            _typed_column->get_data().resize(rows);
        }
        if (_is_nullable) {
            _null_map = ColumnUInt8::create(rows, 0);
        }
    }

    MutableColumnPtr _nested_column;
    ColumnType* _typed_column;
    ColumnUInt8::MutablePtr _null_map;
    size_t _rows;
    bool _is_nullable;
};

} // namespace doris::column_execution
