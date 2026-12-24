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

#include <functional>
#include <optional>
#include <type_traits>
#include <utility>

#include "core/column/specialized_column_view.h"

namespace doris {

// The input column must outlive this view. Preparation may throw, so even
// constants are prepared only on the first row where all arguments are valid.
template <PrimitiveType PType, typename Prepare>
class PreparedView {
public:
    using View = ColumnView<PType>;
    using ElementType = typename ColumnElementView<PType>::ElementType;
    using ValueType = std::remove_cvref_t<std::invoke_result_t<Prepare&, ElementType>>;

    PreparedView(View view, Prepare prepare)
            : _view(std::move(view)), _prepare(std::move(prepare)) {}

    const View& raw_view() const { return _view; }
    size_t size() const { return _view.size(); }
    bool only_null() const { return _view.only_null(); }
    bool is_null_at(size_t row) const { return _view.is_null_at(row); }

    // Standalone and runtime access borrow the result until the next access
    // to this view. A constant keeps the same object for the view's lifetime.
    const ValueType& value_at(size_t row) {
        DCHECK_LT(row, size());
        DCHECK(!is_null_at(row));
        if (_view.is_const) {
            return constant_value();
        }
        return _value.emplace(std::invoke(_prepare, _view.value_at(row)));
    }

    // Borrow both the callable and its cache. Dispatching the same view twice
    // must not parse a constant twice or require a copyable callable.
    template <ColumnKind Kind>
    class Specialized : public SpecializedColumnView<PType, Kind> {
    public:
        explicit Specialized(PreparedView& owner)
                : SpecializedColumnView<PType, Kind>(owner._view), _owner(owner) {}

        decltype(auto) value_at(size_t row) {
            if constexpr (SpecializedColumnView<PType, Kind>::is_const) {
                return _owner.constant_value();
            } else {
                // A forwarding prepare (e.g. std::identity) can return a reference
                // to the temporary element. Materialize it before that element expires.
                return ValueType(std::invoke(_owner._prepare,
                                             SpecializedColumnView<PType, Kind>::value_at(row)));
            }
        }

    private:
        PreparedView& _owner;
    };

private:
    const ValueType& constant_value() {
        if (!_value.has_value()) {
            _value.emplace(std::invoke(_prepare, _view.value_at(0)));
        }
        return *_value;
    }

    View _view;
    Prepare _prepare;
    std::optional<ValueType> _value;
};

template <PrimitiveType PType, typename Prepare>
auto make_prepared_view(ColumnView<PType> view, Prepare prepare) {
    return PreparedView<PType, Prepare>(std::move(view), std::move(prepare));
}

} // namespace doris
