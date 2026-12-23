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

#include <butil/iobuf.h>

#include <atomic>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "io/cache/file_block.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_system.h"
#include "io/fs/obj_storage_file_system.h"
#include "io/fs/path.h"

namespace doris {
class RuntimeProfile;

namespace io {
struct IOContext;

struct PeerFetchChunk {
    size_t block_index = 0;
    size_t block_offset = 0;
    butil::IOBuf payload;
};

struct PeerFetchResult {
    std::vector<PeerFetchChunk> chunks;
    size_t bytes_read = 0;

    void clear() {
        chunks.clear();
        bytes_read = 0;
    }
};

class PeerFileCacheReader final {
public:
    /**
     * Construct a peer file cache reader bound to a specific file and peer endpoint.
     *
     * Params:
     * - file_path: Path of the target file whose cache blocks will be fetched from a peer.
     * - is_doris_table: Whether the target file is a Doris table segment; only true is supported.
     * - host: Peer hostname or IP address to fetch from.
     * - port: Peer BRPC service port.
     */
    PeerFileCacheReader(const io::Path& file_path, bool is_doris_table, std::string host, int port);
    ~PeerFileCacheReader();
    /**
     * Fetch data blocks from a peer into a PeerFetchResult.
     *
     * Behavior:
     * - Supports only Doris table segment files (is_doris_table=true); otherwise returns NotSupported.
     * - Builds a BRPC request to invoke peer fetch_peer_data using the given blocks.
     * - Advertises attachment support and accepts either protobuf payload mode or attachment mode.
     * - Populates result with sparse PeerFetchChunk entries matching the requested block ranges.
     * - Succeeds only if the peer response exactly covers all requested block ranges.
     *
     * Params:
     * - blocks: List of file blocks to fetch (global file offsets, inclusive ranges).
     * - result: Output structure holding sparse chunks and total bytes_read.
     * - file_size: Size of the file to be read.
     * - ctx: IO context (kept for interface symmetry).
     *
     * Returns:
     * - OK: Successfully populated all requested block bytes into the result.
     * - NotSupported: The file is not a Doris table segment.
     */
    Status fetch_blocks(const std::vector<FileBlockSPtr>& blocks, PeerFetchResult* result,
                        size_t file_size, const IOContext* ctx, bool request_fill = false,
                        int64_t tablet_id = 0, std::string resource_id = {});

    // Evict cached sharded peer connection pools (and stale circuit-breaker entries) that have
    // been idle for at least `max_idle_ms` milliseconds. Evicted channels are destroyed outside
    // global locks while in-flight RPCs finish via their own shared_ptr references.
    static size_t evict_idle_connections(int64_t max_idle_ms);

    // Return the number of peer endpoints currently retained in the sharded connection pool map.
    static size_t cached_peer_pool_count();

private:
    io::Path _path;
    bool _is_doris_table {false};
    std::string _host = "127.0.0.1";
    int _port = 9060;
};

} // namespace io
} // namespace doris
