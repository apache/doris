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

#include "format_v2/file_scan_context.h"

#include <thrift/protocol/TBinaryProtocol.h>

#include <algorithm>
#include <map>

#include "common/cast_set.h"
#include "common/status.h"
#include "format/format_common.h"
#include "format_v2/parquet/authenticated_footer_cache.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"

namespace doris {
namespace {
// The generated writer visits nested Thrift strings (partition JSON, delete descriptors,
// etc.) without copying them. The wire size estimates storage outside DorisAllocator.
class SplitSizeSink final : public apache::thrift::transport::TTransport {
public:
    void write_virt(const uint8_t*, uint32_t length) override { bytes += length; }
    int64_t bytes = 0;
};

size_t key_nodes(const TFileEncryptionInfo& info) {
    // Estimate each ordered-map node including its links and color/alignment.
    return info.column_keys.size() *
           (sizeof(decltype(info.column_keys)::value_type) + 4 * sizeof(void*));
}

int64_t key_storage_bytes(const TFileEncryptionInfo& info) {
    size_t bytes = info.key.size() + info.aad_prefix.size() + key_nodes(info);
    for (const auto& entry : info.column_keys) {
        // Each binary map entry also carries an ordinal and a string length.
        bytes += 2 * sizeof(int32_t) + entry.second.size();
    }
    return cast_set<int64_t>(bytes);
}

int64_t retained_range_bytes(const TFileRangeDesc& range) {
    auto sink = std::make_shared<SplitSizeSink>();
    apache::thrift::protocol::TBinaryProtocol protocol(sink);
    range.write(&protocol);
    // Wire bytes cover variable-length values but omit the native objects in repeated
    // fields. Short delete paths can otherwise hide most of a large descriptor vector.
    const auto& iceberg = range.table_format_params.iceberg_params;
    size_t storage =
            sizeof(TFileRangeDesc) +
            (range.columns_from_path.capacity() + range.columns_from_path_keys.capacity()) *
                    sizeof(std::string) +
            iceberg.delete_files.capacity() * sizeof(TIcebergDeleteFileDesc) +
            key_nodes(iceberg.encryption_info);
    for (const auto& file : iceberg.delete_files) {
        // Serialized field IDs already include one int32 per element.
        storage += (file.field_ids.capacity() - file.field_ids.size()) * sizeof(int32_t) +
                   key_nodes(file.encryption_info);
    }
    return sink->bytes + cast_set<int64_t>(storage);
}

// Scans of the same query share a limiter, never a footer lookup namespace.
// Keep only weak handles and take a snapshot before entering any cache lock.
struct FooterRegistry {
    using Tracker = std::weak_ptr<MemTrackerLimiter>;
    using Cache = std::weak_ptr<format::parquet::AuthenticatedFooterCache>;
    using Scans = std::multimap<Tracker, Cache, std::owner_less<Tracker>>;
    std::mutex mutex;
    Scans scans;

    std::vector<Cache> siblings(const Tracker& tracker) {
        std::vector<Cache> result;
        std::lock_guard lock(mutex);
        auto [it, end] = scans.equal_range(tracker);
        for (; it != end; ++it) {
            result.push_back(it->second);
        }
        return result;
    }
};

const std::shared_ptr<FooterRegistry>& footer_registry() {
    static const auto registry = std::make_shared<FooterRegistry>();
    return registry;
}
} // namespace

struct format::parquet::AuthenticatedFooterCache::Registration {
    std::shared_ptr<FooterRegistry> registry = footer_registry();
    FooterRegistry::Scans::iterator entry;

    Registration(const FooterRegistry::Tracker& tracker, const FooterRegistry::Cache& cache) {
        std::lock_guard lock(registry->mutex);
        entry = registry->scans.emplace(tracker, cache);
    }

    ~Registration() {
        std::lock_guard lock(registry->mutex);
        registry->scans.erase(entry);
    }
};

void format::parquet::AuthenticatedFooterCache::register_tracker(
        const std::shared_ptr<MemTrackerLimiter>& tracker) {
    std::call_once(_register_once, [&] {
        if (auto self = weak_from_this(); !self.expired()) {
            _registration = std::make_shared<Registration>(tracker, self);
        }
    });
}

std::shared_ptr<format::parquet::AuthenticatedFooterCache> scan_footer_cache(
        ShardedKVCache* cache) {
    using format::parquet::AuthenticatedFooterCache;
    return cache == nullptr
                   ? nullptr
                   : cache->get<AuthenticatedFooterCache>("parquet-authenticated-footers", [] {
                         return std::make_shared<AuthenticatedFooterCache>();
                     });
}

Status SplitPayloadCharge::acquire(const TFileRangeDesc& range,
                                   const std::shared_ptr<MemTrackerLimiter>& tracker,
                                   std::shared_ptr<SplitPayloadCharge>* charge,
                                   const FooterCache& cache) {
    return reserve(retained_range_bytes(range), tracker, charge, cache);
}

Status SplitPayloadCharge::reserve_keys(const TFileEncryptionInfo& info,
                                        const std::shared_ptr<SplitPayloadCharge>& source,
                                        std::shared_ptr<SplitPayloadCharge>* charge) {
    return reserve(key_storage_bytes(info), source->_tracker, charge, source->_footer_cache);
}

std::unique_ptr<SplitPayloadCharge> SplitPayloadCharge::detach_keys(
        const TFileEncryptionInfo& info) {
    // The private range already paid for these buffers. Split its reservation without
    // remeasuring unrelated partition strings or potentially large delete lists.
    auto keys = std::unique_ptr<SplitPayloadCharge>(new SplitPayloadCharge());
    keys->_bytes = key_storage_bytes(info);
    DORIS_CHECK_LE(keys->_bytes, _bytes);
    keys->_tracker = _tracker;
    _bytes -= keys->_bytes;
    return keys;
}

void SplitPayloadCharge::shrink_to(const TFileRangeDesc& range) {
    const auto bytes = retained_range_bytes(range);
    if (bytes < _bytes) {
        // Keep the surviving range charged continuously while returning the discarded payload.
        _tracker->release(_bytes - bytes);
        _bytes = bytes;
    }
}

Status SplitPayloadCharge::duplicate(const std::shared_ptr<SplitPayloadCharge>& source,
                                     std::shared_ptr<SplitPayloadCharge>* charge) {
    if (!source) {
        charge->reset();
        return Status::OK();
    }
    return reserve(source->_bytes, source->_tracker, charge, source->_footer_cache);
}

Status SplitPayloadCharge::reserve(int64_t bytes, const std::shared_ptr<MemTrackerLimiter>& tracker,
                                   std::shared_ptr<SplitPayloadCharge>* charge,
                                   const FooterCache& cache) {
    auto owner = std::shared_ptr<SplitPayloadCharge>(new SplitPayloadCharge());
    owner->_footer_cache = cache;
    owner->_tracker = tracker;
    RETURN_IF_ERROR(owner->grow(bytes));
    *charge = std::move(owner);
    return Status::OK();
}

bool SplitPayloadCharge::try_consume(const std::shared_ptr<MemTrackerLimiter>& tracker,
                                     int64_t bytes, const FooterCache& cache,
                                     format::parquet::AuthenticatedFooterCache* local) {
    if (tracker->try_consume(bytes)) {
        return true;
    }
    // A TopN RPC worker can release the last scan-cache handle. Free allocator-backed
    // crypto map nodes on the originating query, without moving result blocks there.
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    // Switching to the same query leaves small EOF frees buffered on this thread.
    // Publish them even if the scan cache is gone. Active batch reservations stay intact.
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    auto active = cache.lock();
    auto retry = [&] { return tracker->try_consume(bytes); };
    if (!local) {
        local = active.get();
    }
    if (local ? local->try_charge(retry) : retry()) {
        return true;
    }
    // Reclaim one scan at a time, even when a TopN mapping has lost its own cache.
    // Never hold two reclamation locks or pin all sibling caches during eviction.
    return std::ranges::any_of(footer_registry()->siblings(tracker), [&](const auto& weak) {
        auto peer = weak.lock();
        return peer && peer.get() != local && peer->try_charge(retry);
    });
}

Status SplitPayloadCharge::grow(int64_t bytes) {
    // A single large partition can exhaust the query limit even in a one-split batch.
    if (!try_consume(_tracker, bytes, _footer_cache)) {
        return Status::MemoryLimitExceeded("Cannot retain {} bytes of remote scan range", bytes);
    }
    _bytes += bytes;
    return Status::OK();
}

SplitPayloadCharge::~SplitPayloadCharge() {
    if (_tracker) {
        _tracker->release(_bytes);
    }
}

} // namespace doris
