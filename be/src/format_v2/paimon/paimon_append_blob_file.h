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

#include <cstdint>
#include <optional>

#include "common/status.h"
#include "core/pod_array.h"
#include "io/fs/file_reader.h"

namespace doris::format::paimon {

// Physical Paimon managed-BLOB format, version 1. Row numbers are local to this file;
// table row ids, field ids, projection, and SQL FILE values belong to the caller.
class PaimonAppendBlobFileReader {
public:
    ~PaimonAppendBlobFileReader();

    struct PayloadRange {
        // Absolute byte offset of the payload in this .blob file, excluding record framing.
        int64_t offset;
        // Payload bytes only; zero is a valid non-NULL empty value.
        int64_t size;
    };

    // Read and decode the footer/index only. Data access requires a successful init().
    // Owns the supplied reader and flushes its I/O profile on destruction,
    // including when init() fails after performing I/O.
    Status init(io::FileReaderSPtr file_reader, int64_t expected_row_count,
                const io::IOContext* io_ctx);
    // file_row_index is zero-based within this .blob file. SQL NULL returns nullopt, while an empty
    // non-NULL value returns a PayloadRange with size 0. Descriptor reads need only this index.
    Status get_payload_range(int64_t file_row_index,
                             std::optional<PayloadRange>* payload_range) const;
    // Read only the indexed payload range, matching Paimon SDK BlobRef semantics. The caller
    // applies the query size limit; shared range I/O checks file bounds and representation size.
    // payload_range must come from get_payload_range() after this reader's most recent successful init().
    Status read_payload(const PayloadRange& payload_range, PODArray<char>* payload_buffer,
                        const io::IOContext* io_ctx) const;

private:
    Status _read_exact_at(int64_t offset, char* data, size_t size,
                          const io::IOContext* io_ctx) const;

    io::FileReaderSPtr _file_reader;
    // Decoded index retained for this file, using tracked memory like the temporary buffers.
    // Entries follow file row order; a negative offset represents SQL NULL.
    PODArray<PayloadRange> _payload_ranges;
};

} // namespace doris::format::paimon
