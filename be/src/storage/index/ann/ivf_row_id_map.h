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
#include <cstdint>
#include <vector>

#include "storage/index/ann/ann_index_storage.h"

namespace faiss {
struct IndexIVF;
}

namespace roaring {
class Roaring;
}

namespace doris::segment_v2 {

// An optional logical file inside the segment index. Unlike faiss::DirectMap, it needs no
// posting offsets and covers physical row IDs even when empty arrays were skipped.
class IvfRowIdMap {
public:
    static Status write(AnnIndexSink* sink, const faiss::IndexIVF& ivf, size_t rows);

    // The writer and legacy readers use the same encoding of physical row IDs.
    // For sparse segments, both paths also collect the indexed physical row IDs.
    Status build(const faiss::IndexIVF& ivf, size_t rows, roaring::Roaring* indexed_rows = nullptr);
    Status load(AnnIndexInput& input, size_t rows, size_t nlist, const io::IOContext* io_ctx,
                roaring::Roaring* indexed_rows = nullptr);

    // One-based, with zero for an unindexed row. [[], v, []] with v in list 0 is [0, 1, 0].
    uint32_t entry(uint32_t row) const;

private:
    std::vector<uint8_t> _data;
    size_t _width = 0;
};

} // namespace doris::segment_v2
