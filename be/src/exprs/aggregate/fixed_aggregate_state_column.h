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
#include <type_traits>

#include "agent/be_exec_version_manager.h"
#include "common/logging.h"
#include "core/assert_cast.h"
#include "core/column/column_fixed_length_object.h"
#include "exprs/aggregate/aggregate_function.h"

namespace doris {

// Only intermediate columns use packed slots. A MAX(LARGEINT) accumulator is still
// 32 bytes and aligned to 16, even when its serialized rows are 17 bytes apart.
template <typename Data>
struct FixedAggregateStateColumn {
    using Packed = typename Data::Packed;
    static_assert(alignof(Packed) == 1);

    static size_t slot_size(int version, bool is_agg_state) {
        return !is_agg_state && version >= USE_PACKED_AGGREGATE_STATES_VERSION ? sizeof(Packed)
                                                                               : sizeof(Data);
    }

    template <typename Write>
    static void write(IColumn& column, size_t start, size_t rows, size_t width, Write write_row) {
        auto& col = assert_cast<ColumnFixedLengthObject&>(column);
        col.set_item_size(width);
        col.resize(start + rows);
        auto fill = [&](auto* slots) {
            for (size_t i = 0; i < rows; ++i) {
                write_row(slots[start + i], i);
            }
        };
        if (width == sizeof(Packed)) {
            fill(reinterpret_cast<Packed*>(col.get_data().data()));
        } else {
            fill(reinterpret_cast<Data*>(col.get_data().data()));
        }
    }

    // Dispatch once per column. Old blocks carry their own width, independent of
    // the current query version. For equal widths the two layouts are identical.
    template <typename Read>
    static void read(const IColumn& column, Read consume) {
        const auto& col = assert_cast<const ColumnFixedLengthObject&>(column);
        const auto* bytes = col.get_data().data();
        if (col.item_size() == sizeof(Data)) {
            consume([&](size_t row) -> const Data& {
                return reinterpret_cast<const Data*>(bytes)[row];
            });
        } else {
            DORIS_CHECK_EQ(col.item_size(), sizeof(Packed));
            consume([&](size_t row) {
                Data state;
                state.unpack(reinterpret_cast<const Packed*>(bytes)[row]);
                return state;
            });
        }
    }

    template <bool selected, typename Function, typename MarkValid = std::nullptr_t>
    static void merge_vec(const Function& fn, const AggregateDataPtr* places, size_t offset,
                          const IColumn& column, Arena& arena, size_t rows,
                          const UInt8* null_map = nullptr, MarkValid mark_valid = nullptr) {
        read(column, [&](auto load) {
            for (size_t i = 0; i < rows; ++i) {
                if constexpr (selected) {
                    if (!places[i]) {
                        continue;
                    }
                }
                if constexpr (!std::is_same_v<MarkValid, std::nullptr_t>) {
                    // A NULL partial has no readable nested payload.
                    if (null_map[i]) {
                        continue;
                    }
                    mark_valid(i);
                }
                const auto& state = load(i);
                fn.merge(places[i] + offset, reinterpret_cast<ConstAggregateDataPtr>(&state),
                         arena);
            }
        });
    }
};

} // namespace doris
