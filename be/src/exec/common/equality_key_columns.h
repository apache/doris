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
#include <span>

#include "core/column/column.h"

namespace doris {

class Block;

// Keep the original columns for expressions and output. Only keys lose their
// logical types when a layout reads them as integers or serialized bytes.
class EqualityKeyColumns {
public:
    explicit EqualityKeyColumns(const ColumnRawPtrs& columns);
    // When NULLs share a join bucket, their hidden payload must also compare equal.
    static EqualityKeyColumns for_join(const ColumnRawPtrs& columns, const uint8_t* null_map);
    EqualityKeyColumns(const Block& block, std::span<const int> slots);

    size_t size() const { return _columns.size(); }
    const IColumn* operator[](size_t i) const { return _columns[i].get(); }
    const IColumn* front() const { return _columns.front().get(); }

    // A fixed-width JOIN borrows the input block until the last probe. Only a
    // replacement column needs a separate owner beyond the lifetime of this view.
    ColumnPtr owned_single_key() const;

    // Extra memory used by normalized copies, not by borrowed input columns.
    size_t copied_bytes() const { return _copied_bytes; }
    static size_t estimate_copy_bytes(const ColumnRawPtrs& columns, bool replace_nulls = false);

private:
    void _append(const IColumn& input);

    Columns _columns;
    size_t _copied_bytes = 0;
    bool _has_private_columns = false;
};

} // namespace doris
