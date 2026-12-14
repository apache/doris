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

#include <span>
#include <utility>

#include "format/table/deletion_vector.h"

namespace doris {

// Take ownership of the final bitmap. Merging or optimizing runs after measuring it could
// invalidate the cached size and make Roaring write past the caller's buffer.
class PortableDeletionVectorEncoder {
public:
    explicit PortableDeletionVectorEncoder(DeletionVector&& rows)
            : _rows(std::move(rows)), _bitmap_size(_rows.getSizeInBytes(true)) {}

    size_t bitmap_size() const { return _bitmap_size; }

    // The caller checks its format's size limit before allocating the frame. Neither the
    // outer Puffin container nor the Delta version byte is part of the frame.
    void encode(std::span<char> frame) const;

private:
    const DeletionVector _rows;
    const size_t _bitmap_size;
};

} // namespace doris
