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

#include <cstddef>
#include <cstdint>
#include <optional>

#include "common/config.h"
#include "runtime/exec_env.h"
#include "runtime/memory/cache_manager.h"
#include "storage/cache/page_cache.h"
#include "testutil/test_config.h"

namespace doris {

// Give a test a cold storage-page cache without deleting the cache owned by the test runner. Only
// for use within a test (from the fixture's construction to its destruction): it turns the storage
// page cache on through test::set_config() and puts the setting back when it goes away.
class ScopedStoragePageCache {
public:
    explicit ScopedStoragePageCache(size_t capacity = 64 * 1024 * 1024,
                                    int32_t index_cache_percentage = 0)
            : _previous(StoragePageCache::instance()),
              _previous_disabled(config::disable_storage_page_cache) {
        _cache.emplace(capacity, index_cache_percentage, 0, StoragePageCache::kDefaultNumShards);
        ExecEnv::GetInstance()->set_storage_page_cache(&*_cache);
        test::set_config(config::disable_storage_page_cache, false);
    }

    ~ScopedStoragePageCache() {
        ExecEnv::GetInstance()->set_storage_page_cache(_previous);
        test::set_config(config::disable_storage_page_cache, _previous_disabled);
        // Destroy the temporary cache before restoring registrations: ~ShardedLRUCache() removes
        // any same-named metrics hook on the shared MetricEntity, so restoring afterward keeps the
        // runner's cache hooks intact for subsequent tests.
        _cache.reset();
        // BE_TEST replaces registrations by cache type and skips unregistering on destruction.
        // Restore them too, so a later cache prune cannot visit this fixture's destroyed cache.
        if (_previous != nullptr) {
            for (auto type : {segment_v2::DATA_PAGE, segment_v2::INDEX_PAGE,
                              segment_v2::PRIMARY_KEY_INDEX_PAGE}) {
                auto* policy = _previous->_get_page_cache(type);
                CacheManager::instance()->register_cache(policy);
                if (auto* sharded = dynamic_cast<ShardedLRUCache*>(policy->_cache.get());
                    sharded != nullptr && sharded->_entity != nullptr) {
                    sharded->_entity->register_hook(sharded->_name,
                                                    [sharded] { sharded->update_cache_metrics(); });
                }
            }
        }
    }

    ScopedStoragePageCache(const ScopedStoragePageCache&) = delete;
    ScopedStoragePageCache& operator=(const ScopedStoragePageCache&) = delete;

private:
    StoragePageCache* _previous;
    bool _previous_disabled;
    std::optional<StoragePageCache> _cache;
};

} // namespace doris
