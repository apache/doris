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

#include <gen_cpp/Types_types.h>

#include <cstdint>
#include <memory>

#include "common/config.h"
#include "io/cache/file_cache_common.h"
#include "io/io_common.h"

namespace doris::io {

struct QueryFileCacheContext;

// Kept apart from file_cache_common.h: the query id is held by value, which needs the generated
// Types_types.h, and file_cache_common.h is included by most of the backend.
struct CacheContext {
    // Every reader-side context has to say which tablet the blocks belong to (0 for data outside
    // any Doris tablet). Taking it here rather than assigning it afterwards keeps a new call site
    // from silently caching blocks under tablet 0.
    CacheContext(const IOContext* io_context, int64_t tablet_id_) : tablet_id(tablet_id_) {
        // The class only; whether the blocks go to the TTL queue is the cache's decision, see
        // TabletCachePolicyRegistry.
        expiration_time = io_context->expiration_time;
        if (io_context->is_index_data) {
            cache_type = FileCacheType::INDEX;
        } else if (io_context->is_disposable) {
            cache_type = FileCacheType::DISPOSABLE;
        } else {
            cache_type = FileCacheType::NORMAL;
        }
        query_id = io_context->query_id ? *io_context->query_id : TUniqueId();
        is_warmup = io_context->is_warmup;
        remote_scan_cache_write_limiter = io_context->remote_scan_cache_write_limiter;
        admit_cache_write_by_remote_scan_limiter =
                remote_scan_cache_write_limiter != nullptr &&
                io_context->reader_type == ReaderType::READER_QUERY &&
                (!io_context->is_index_data || io_context->is_inverted_index ||
                 config::enable_file_cache_query_limit_segment_meta) &&
                !io_context->is_warmup;
    }
    CacheContext() = default;
    bool operator==(const CacheContext& rhs) const {
        return query_id == rhs.query_id && cache_type == rhs.cache_type &&
               expiration_time == rhs.expiration_time && is_cold_data == rhs.is_cold_data;
    }
    TUniqueId query_id {};
    FileCacheType cache_type {FileCacheType::NORMAL};
    int64_t expiration_time {0};
    bool is_cold_data {false};
    ReadStatistics* stats {nullptr};
    bool is_warmup {false};
    int64_t tablet_id {0};
    std::shared_ptr<RemoteScanCacheWriteLimiter> remote_scan_cache_write_limiter {};
    // Background writes retain the destination cache's policy after query unregistration.
    std::shared_ptr<QueryFileCacheContext> query_file_cache_context {};
    bool admit_cache_write_by_remote_scan_limiter {false};
};

} // namespace doris::io
