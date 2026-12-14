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

#include "exec/sink/writer/deletion_vector_writer.h"

#include <zlib.h>

#include <cstring>

#include "common/check.h"
#include "exec/common/endian.h"

namespace doris {

void PortableDeletionVectorEncoder::encode(std::span<char> frame) const {
    DORIS_CHECK_EQ(frame.size(), _bitmap_size + ICEBERG_DELETION_VECTOR_BLOB_OVERHEAD_BYTES);
    DORIS_CHECK_LE(frame.size(), static_cast<size_t>(MAX_ICEBERG_DELETION_VECTOR_BYTES));
    const auto length = static_cast<uint32_t>(frame.size() - 8);
    BigEndian::Store32(frame.data(), length);
    constexpr char magic[] = {'\xD1', '\xD3', '\x39', '\x64'};
    memcpy(frame.data() + 4, magic, sizeof(magic));
    const auto written = _rows.write(frame.data() + 8, true);
    DORIS_CHECK_EQ(written, _bitmap_size);
    auto crc = ::crc32(0, reinterpret_cast<const Bytef*>(frame.data() + 4), length);
    BigEndian::Store32(frame.data() + 4 + length, static_cast<uint32_t>(crc));
}

} // namespace doris
