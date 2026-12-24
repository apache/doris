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

#include "core/column/prepared_view.h"
#include "core/column/specialized_column_view.h"

namespace doris {

// Visit exactly once, including empty and all-NULL columns. The callback borrows
// the specialized view for the duration of the call and owns the NULL policy.
class ColumnDispatcher {
public:
    template <PrimitiveType PType, typename Callback>
    static decltype(auto) dispatch_column(const ColumnPtr& column, Callback&& callback) {
        const auto input = ColumnView<PType>::create(column);
        return dispatch_column(input, std::forward<Callback>(callback));
    }

    template <typename Input, typename Callback>
    static decltype(auto) dispatch_column(Input& input, Callback&& callback) {
        return visit<true>(input, std::forward<Callback>(callback));
    }

private:
    friend class ColumnExecutor;

    template <bool IncludeConstNull, PrimitiveType PType, typename Callback>
    static decltype(auto) visit(const ColumnView<PType>& view, Callback&& callback) {
        return visit_kind<IncludeConstNull>(view, [&]<ColumnKind Kind>() -> decltype(auto) {
            SpecializedColumnView<PType, Kind> specialized(view);
            return std::forward<Callback>(callback)(specialized);
        });
    }

    template <bool IncludeConstNull, PrimitiveType PType, typename Prepare, typename Callback>
    static decltype(auto) visit(PreparedView<PType, Prepare>& view, Callback&& callback) {
        return visit_kind<IncludeConstNull>(
                view.raw_view(), [&]<ColumnKind Kind>() -> decltype(auto) {
                    typename PreparedView<PType, Prepare>::template Specialized<Kind> specialized(
                            view);
                    return std::forward<Callback>(callback)(specialized);
                });
    }

    template <bool IncludeConstNull, PrimitiveType PType, typename Callback>
    static decltype(auto) visit_kind(const ColumnView<PType>& view, Callback&& callback) {
        if (view.is_const) {
            if constexpr (IncludeConstNull) {
                if (view.size() != 0 && view.is_null_at(0)) {
                    return callback.template operator()<ColumnKind::ConstNull>();
                }
            }
            return callback.template operator()<ColumnKind::Const>();
        }
        if (view.null_map) {
            return callback.template operator()<ColumnKind::Nullable>();
        }
        return callback.template operator()<ColumnKind::Flat>();
    }

    template <typename Input>
    static constexpr bool supports = requires(Input& view) { visit<false>(view, [](auto&) {}); };
};

} // namespace doris
