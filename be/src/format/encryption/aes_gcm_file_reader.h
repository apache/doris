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

#include <memory>

#include "io/fs/file_reader.h"

namespace doris {
class RuntimeState;
class RuntimeProfile;
class ShardedKVCache;
class TFileEncryptionInfo;
namespace io {
struct FileDescription;
struct FileSystemProperties;
} // namespace io

// References are borrowed only during create(). The opened reader owns its resolved key and AAD.
struct AesGcmReadOptions {
    const io::FileSystemProperties& properties;
    const io::FileDescription& file;
    const TFileEncryptionInfo& encryption;
    RuntimeState* state = nullptr;
    RuntimeProfile* profile = nullptr;
    ShardedKVCache* cache = nullptr;
    const char* blocks_read_counter = "EncryptedAvroBlocksRead";
};

// Iceberg AGS1 transport: logical offsets address plaintext, while disk File Cache holds ciphertext.
// Every complete containing block is authenticated before any of its plaintext reaches the caller.
class AesGcmFileReader final : public io::FileReader {
public:
    static Status create(io::FileReaderSPtr input, const AesGcmReadOptions& options,
                         const io::IOContext* io_ctx, io::FileReaderSPtr* output);
    ~AesGcmFileReader() override;
    Status close() override;
    const io::Path& path() const override;
    size_t size() const override;
    bool closed() const override;
    int64_t mtime() const override;

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* io_ctx) override;
    void _collect_profile_at_runtime() override;
    void _collect_profile_before_close() override;

private:
    AesGcmFileReader(io::FileReaderSPtr input, RuntimeState* state);
    Status _open(const AesGcmReadOptions& options, const io::IOContext* io_ctx);
    Status _check_stop(const io::IOContext* io_ctx) const;
    Status _read_physical(size_t offset, Slice result, const io::IOContext* io_ctx);
    Status _decrypt_block(size_t index, const io::IOContext* io_ctx);

    io::FileReaderSPtr _input;
    RuntimeState* _state;
    struct Impl;
    std::unique_ptr<Impl> _impl;
};
} // namespace doris
