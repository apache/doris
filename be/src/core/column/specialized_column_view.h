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

#include <type_traits>

#include "core/column/column_execute_util.h"

namespace doris {

enum class ColumnKind { Flat, Const, Nullable, ConstNull };

// Const(Nullable(T)) is either Const or ConstNull. Only a non-constant
// Nullable view needs to read a null map in the loop.
template <PrimitiveType PType, ColumnKind Kind>
class SpecializedColumnView {
public:
    static constexpr bool is_const = Kind == ColumnKind::Const || Kind == ColumnKind::ConstNull;
    static constexpr bool is_nullable =
            Kind == ColumnKind::Nullable || Kind == ColumnKind::ConstNull;

    explicit SpecializedColumnView(const ColumnView<PType>& input)
            : _data(data_of(input)),
              _null_map(Kind == ColumnKind::Nullable ? input.null_map->data() : nullptr),
              _size(input.size()) {}

    size_t size() const { return _size; }

    bool is_null_at(size_t row) const {
        if constexpr (Kind == ColumnKind::Nullable) {
            DCHECK_LT(row, _size);
            return _null_map[row] != 0;
        }
        return Kind == ColumnKind::ConstNull;
    }

    // Raw storage. Mask out the payload of NULL rows before using the result.
    auto value_at(size_t row) const {
        DCHECK_LT(row, _size);
        return _data[is_const ? 0 : row];
    }

private:
    struct StringData {
        const UInt8* chars;
        const UInt32* offsets;

        StringRef operator[](size_t row) const {
            // Like ColumnString::offset_at, use the padded zero before offset 0.
            const auto* end = offsets + row;
            return {chars + end[-1], *end - end[-1]};
        }
    };

    using Elements = ColumnElementView<PType>;
    using Data = std::conditional_t<is_string_type(PType), StringData,
                                    const typename Elements::ElementType*>;

    static Data data_of(const ColumnView<PType>& input) {
        if constexpr (is_string_type(PType)) {
            const auto& strings = input.data.string_column;
            return {strings.get_chars().data(), strings.get_offsets().data()};
        } else {
            return input.data.get_data();
        }
    }

    // The input buffers must stay alive and unmodified throughout dispatch.
    Data _data;
    const UInt8* _null_map;
    size_t _size;
};

} // namespace doris
