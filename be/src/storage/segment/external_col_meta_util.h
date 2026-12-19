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

#include <gen_cpp/segment_v2.pb.h>

#include <cstdint>
#include <functional>
#include <unordered_map>
#include <vector>

#include "common/status.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_writer.h"
#include "io/io_common.h"
#include "storage/olap_common.h"
#include "util/slice.h"

namespace doris::segment_v2 {
// -----------------------------------------------------------------------------
// External Column Meta layout and footer pointers
// -----------------------------------------------------------------------------
//
// Segment tail:
//
//   ┌──────────────────────────────────────────────────────────────────────┐
//   │ ... data pages ...                                                   │
//   │                                                                      │
//   │ Column Meta Region (variable-size, per top-level column, col_id asc) │
//   │   [Meta[col0]] [Meta[col1]] ... [Meta[colN-1]]                       │
//   │                                                                      │
//   │ Footer (SegmentFooterPB)                                             │
//   │   fields:                                                            │
//   │     - col_meta_region_start      : uint64                            │
//   │     - column_meta_entries        : repeated ColumnMetaEntryPB        │
//   │           - unique_id            : int32                             │
//   │           - length               : uint32                            │
//   │     - num_columns                : uint32                            │
//   └──────────────────────────────────────────────────────────────────────┘
//

// Wrapper class to expose static methods for external column meta utilities.
class ExternalColMetaUtil {
public:
    struct ExternalMetaPointers {
        // Location of one ColumnMetaPB inside the Column Meta Region.
        struct Entry {
            uint64_t pos = 0;  // absolute file offset
            uint32_t size = 0; // serialized byte length
        };
        uint64_t region_start = 0;
        // region_end is one-past-the-end file offset of the Column Meta Region.
        uint64_t region_end = 0;
        uint32_t num_columns = 0;
        // One entry per column_meta_entries element, so reading meta i is a table lookup.
        // entries.size() == num_columns; both are filled by parse_external_meta_pointers().
        std::vector<Entry> entries;

        // Resident heap bytes of the offset table (the allocated capacity, not just size).
        // This is the quantity billed into the segment cache weight; one shared copy per
        // segment is held by ColumnMetaAccessor and adopted by variant root readers.
        size_t bytes_used() const { return entries.capacity() * sizeof(Entry); }
    };

    // Parse three external meta pointers from Footer.
    // Returns Status::OK() on success, or Status::Corruption() with detailed error message.
    static Status parse_external_meta_pointers(const SegmentFooterPB& footer,
                                               ExternalMetaPointers* out);

    // Parse uid->col_id mapping from footer.column_meta_entries.
    // Returns Status::OK() on success, or Status::Corruption() with detailed error message.
    static Status parse_uid_to_colid_map(const SegmentFooterPB& footer,
                                         const ExternalMetaPointers& ptrs,
                                         std::unordered_map<int32_t, size_t>* out);

    static bool is_valid_meta_slice(uint64_t pos, uint64_t size, const ExternalMetaPointers& p);

    // Read one ColumnMetaPB from external Column Meta Region; use INDEX cache lane because
    // it's small metadata. The position and size come from p.entries[col_id], which
    // parse_external_meta_pointers() prepared once for the whole footer.
    static Status read_col_meta(const io::FileReaderSPtr& file_reader,
                                const ExternalMetaPointers& p, uint32_t col_id,
                                ColumnMetaPB* out_meta, OlapReaderStatistics* stats = nullptr,
                                const io::IOContext* source_io_ctx = nullptr);

    // Write external ColumnMetaPB contiguous region + footer pointers + column_meta_entries.
    // write_cb: a callback that appends slices to the underlying file (e.g., VerticalSegmentWriter::_write_raw_data).
    static Status write_external_column_meta(
            io::FileWriter* file_writer, SegmentFooterPB* footer,
            CompressionTypePB compression_type,
            const std::function<Status(const std::vector<Slice>&)>& write_cb);
};

} // namespace doris::segment_v2
