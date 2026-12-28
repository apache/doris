// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

namespace doris::format::parquet {
class NativeParquetMetadata;

// One fixed scan-cache slot bounds both metadata and index overhead. A scan with many files
// must not leave one unbounded outer-cache entry per authenticated footer.
class AuthenticatedFooterCache {
public:
    static constexpr size_t MAX_BYTES = 64ULL << 20;
    static constexpr size_t MAX_ENTRIES = 8;
    struct Entry {
        std::string identity;
        std::shared_ptr<const NativeParquetMetadata> metadata;
        size_t bytes;
    };

    std::shared_ptr<const NativeParquetMetadata> get(const std::string& identity) {
        std::lock_guard<std::mutex> lock(_mutex);
        auto found = _entries.find(identity);
        // For example, a different column DEK must take the cold authentication path.
        if (found == _entries.end()) {
            return nullptr;
        }
        _lru.splice(_lru.begin(), _lru, found->second);
        return found->second->metadata;
    }

    std::shared_ptr<const NativeParquetMetadata> put(
            const std::string& identity, std::shared_ptr<const NativeParquetMetadata> metadata,
            size_t bytes) {
        // An oversized footer remains owned by its active reader, never by this retained cache.
        if (bytes > MAX_BYTES) {
            return metadata;
        }
        // The last owner may free a large schema and its key owners. Destroy victims only
        // after unlocking so unrelated opens do not wait for that teardown.
        std::list<Entry> evicted;
        std::lock_guard<std::mutex> lock(_mutex);
        auto found = _entries.find(identity);
        // Concurrent cold readers authenticate outside the mutex; keep one successful result.
        if (found != _entries.end()) {
            _lru.splice(_lru.begin(), _lru, found->second);
            return found->second->metadata;
        }
        // Both bounds include empty/small files, whose index overhead alone can accumulate.
        while (_entries.size() >= MAX_ENTRIES || bytes > MAX_BYTES - _bytes) {
            _bytes -= _lru.back().bytes;
            _entries.erase(_lru.back().identity);
            evicted.splice(evicted.end(), _lru, std::prev(_lru.end()));
        }
        _lru.push_front({identity, metadata, bytes});
        try {
            _entries.emplace(identity, _lru.begin());
        } catch (...) {
            // Index allocation can fail after the list insertion; no orphan may evade the caps.
            _lru.pop_front();
            throw;
        }
        _bytes += bytes;
        return metadata;
    }

private:
    std::mutex _mutex;
    std::list<Entry> _lru;
    std::unordered_map<std::string, std::list<Entry>::iterator> _entries;
    size_t _bytes = 0;
};

} // namespace doris::format::parquet
