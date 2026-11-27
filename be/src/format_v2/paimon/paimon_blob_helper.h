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
#include <string>
#include <string_view>

namespace doris {
class RuntimeProfile;
class RuntimeState;
namespace io {
struct FileSystemProperties;
struct IOContext;
} // namespace io
} // namespace doris

namespace doris::format::paimon {

// Append consumes anchor row positions; PK consumes physical descriptor columns.
enum class PaimonBlobInputLayout { ROW_POSITION, DESCRIPTOR_COLUMN };

// CONTENT returns a bound reference for remote payloads and inline bytes for local payloads.
// Only fl_get_binary reads bound content; explicit DESCRIPTOR stays unbound and metadata-only.
enum class PaimonBlobOutputMode { CONTENT, DESCRIPTOR };

// PK descriptors locate raw payload ranges; Append records require framing and CRC validation.
enum class PaimonBlobReadMode { RAW_RANGE, APPEND_RECORD };

// A decoded payload location, obtained from either descriptor bytes or a .blob file index.
struct PaimonBlobLocation {
    // Borrows source descriptor bytes or split-owned metadata through append().
    // The output column and range-reader cache copy any URI they retain.
    std::string_view uri;
    int64_t offset = 0;
    int64_t length = 0;
};

// Borrowed by scan-column and content-read calls. Scanner-owned profile/statistics must outlive
// Split-owned readers, including their final profile collection.
struct PaimonBlobReadContext {
    const io::FileSystemProperties& system_properties;
    RuntimeState* runtime_state;
    const io::IOContext* io_ctx;
    RuntimeProfile* profile;
    const std::string& fs_name;
    bool file_cache_admission;
    int64_t blob_max_size;
    uint32_t read_source_id = 0;
};

} // namespace doris::format::paimon
