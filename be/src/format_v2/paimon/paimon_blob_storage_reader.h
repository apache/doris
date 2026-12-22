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

#include <map>
#include <string>

#include "core/pod_array.h"
#include "format_v2/paimon/paimon_blob_helper.h"
#include "io/fs/file_reader.h"

namespace doris::io {
struct FileDescription;
}

namespace doris::format::paimon {

// Shared storage I/O for scan columns and FILE content consumption. Owns handles until reset()
// or destruction. All producers describe raw payload bytes, excluding record framing.
class PaimonBlobStorageReader {
public:
    ~PaimonBlobStorageReader() { reset(); }

    static Result<io::FileReaderSPtr> open_file(const std::string& path, int64_t file_size,
                                                const PaimonBlobReadContext& read_context);
    Status read_payload_with_location(const PaimonBlobLocation& blob_location,
                                      const PaimonBlobReadContext& read_context,
                                      PODArray<char>* payload_buffer);
    // Also serves Native Append's already-open indexed file, avoiding a second open.
    static Status read_payload(const io::FileReaderSPtr& file_reader,
                               const PaimonBlobLocation& blob_location,
                               PODArray<char>* payload_buffer, const io::IOContext* io_ctx,
                               int64_t max_payload_size);
    void reset();

private:
    static void prepare_file_description(io::FileDescription* file,
                                         const PaimonBlobReadContext& read_context);
    static constexpr size_t MAX_OPEN_FILES = 64;
    std::map<std::string, io::FileReaderSPtr, std::less<>> _file_readers_by_uri;
};

} // namespace doris::format::paimon
