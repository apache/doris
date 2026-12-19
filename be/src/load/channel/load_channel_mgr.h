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

#include <gen_cpp/internal_service.pb.h>
#include <stdint.h>

#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "common/compiler_util.h" // IWYU pragma: keep
#include "common/status.h"
#include "load/channel/load_channel.h"
#include "load/memtable/memtable_memory_limiter.h"
#include "runtime/memory/lru_cache_policy.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "util/countdown_latch.h"
#include "util/lru_cache.h"
#include "util/uid_util.h"

namespace doris {

class PTabletWriterCancelRequest;
class EosCompletion;
class PTabletWriterOpenRequest;
class Thread;

// LoadChannelMgr -> LoadChannel -> TabletsChannel -> DeltaWriter
// All dispatched load data for this backend is routed from this class
class LoadChannelMgr {
public:
    LoadChannelMgr();

    Status init(int64_t process_mem_limit);

    // open a new load channel if not exist
    Status open(const PTabletWriterOpenRequest& request);

    // For hang_wait EOS, return a barrier handle to the service, which transfers
    // the RPC completion after finishing synchronous response writes.
    Status add_batch(const PTabletWriterAddBlockRequest& request,
                     PTabletWriterAddBlockResult* response,
                     std::shared_ptr<EosCompletion>* eos_completion);

    // cancel all tablet stream for 'load_id' load
    Status cancel(const PTabletWriterCancelRequest& request);

    std::shared_ptr<LoadChannel> get_load_channel(const UniqueId& load_id) {
        std::lock_guard<std::mutex> lock(_lock);
        auto it = _load_channels.find(load_id);
        return it != _load_channels.end() ? it->second : nullptr;
    }

    void stop();

    std::vector<std::string> get_all_load_channel_ids() {
        std::vector<std::string> result;
        std::lock_guard<std::mutex> lock(_lock);

        for (auto& [id, _] : _load_channels) {
            result.push_back(id.to_string());
        }
        return result;
    }

private:
    Status _get_load_channel(std::shared_ptr<LoadChannel>& channel, bool& is_eof,
                             const UniqueId& load_id, const PTabletWriterAddBlockRequest& request);

    Status _cancel_load_channel(const std::shared_ptr<LoadChannel>& channel, const Status& reason);
    void _finish_load_channel(const std::shared_ptr<LoadChannel>& channel);
    // Caller holds _lock.
    void _record_cancelled_load_channel(const UniqueId& load_id, const std::string& reason);

    Status _start_bg_worker();

    class LoadStateChannelCache : public LRUCachePolicy {
    public:
        class CacheValue : public LRUCacheValueBase {
        public:
            // Unformatted message, without a Status code prefix or stack trace.
            // A non-null cache value marks cancellation even when the message is empty.
            std::string _cancel_reason;
        };

        LoadStateChannelCache(size_t capacity)
                : LRUCachePolicy(CachePolicy::CacheType::LOAD_STATE_CHANNEL_CACHE, capacity,
                                 LRUCacheType::NUMBER, /*sweep time*/ -1, /*num shards*/ 32,
                                 /*element capacity*/ 0, /*enable prune */ false,
                                 /*is lru k*/ false) {}
    };

    using CacheValue = LoadStateChannelCache::CacheValue;

protected:
    // lock protect the load channel map
    std::mutex _lock;
    // load id -> load channel
    std::unordered_map<UniqueId, std::shared_ptr<LoadChannel>> _load_channels;
    // load id window, remember the recently initiated load id, regardless of whether they succeed or fail
    std::unique_ptr<LoadStateChannelCache> _load_state_channels;

    MemTableMemoryLimiter* _memtable_memory_limiter = nullptr;

    CountDownLatch _stop_background_threads_latch;
    // thread to clean timeout load channels
    std::shared_ptr<Thread> _load_channels_clean_thread;
    Status _start_load_channels_clean();
};

} // namespace doris
