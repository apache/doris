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

#include "runtime/exec_env.h"
#include "runtime/memory/cache_manager.h"
#include "storage/segment/condition_cache.h"

namespace doris::segment_v2 {

class ScopedConditionCache {
public:
    ScopedConditionCache()
            : _previous_manager(CacheManager::instance()), _previous(ConditionCache::instance()) {
        // BE_TEST skips cache unregistration. Keep this test's registration local too.
        ExecEnv::GetInstance()->set_cache_manager(&_manager);
        _cache.reset(ConditionCache::create_global_cache(1024 * 1024, 4));
        ExecEnv::GetInstance()->_condition_cache = _cache.get();
    }

    ~ScopedConditionCache() {
        ExecEnv::GetInstance()->_condition_cache = _previous;
        _cache.reset();
        ExecEnv::GetInstance()->set_cache_manager(_previous_manager);
    }

    ConditionCache* get() const { return _cache.get(); }

private:
    CacheManager* _previous_manager;
    ConditionCache* _previous;
    CacheManager _manager;
    std::unique_ptr<ConditionCache> _cache;
};

} // namespace doris::segment_v2
