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

#include "format_v2/table/paimon_rust_mem_pool.h"

#include <limits>
#include <utility>

#include "runtime/memory/mem_tracker_limiter.h"

extern "C" {
#include "paimon_rust/paimon.h"
}

namespace doris::format::paimon {

PaimonRustMemPool::PaimonRustMemPool(std::shared_ptr<MemTrackerLimiter> tracker)
        : _tracker(std::move(tracker)) {}

Status PaimonRustMemPool::create_resource_context(std::shared_ptr<MemTrackerLimiter> tracker,
                                                  paimon_resource_context** context) {
    DORIS_CHECK(tracker != nullptr);
    DORIS_CHECK(context != nullptr);
    std::unique_ptr<PaimonRustMemPool> pool(new PaimonRustMemPool(std::move(tracker)));
    const paimon_memory_pool_callbacks_v1 callbacks {try_reserve, release, destroy};
    auto result = paimon_resource_context_create_with_pool(0, &callbacks, pool.get());
    if (result.error != nullptr) {
        std::string message(reinterpret_cast<const char*>(result.error->message.data),
                            result.error->message.len);
        paimon_error_free(result.error);
        return Status::InternalError("paimon-rust create memory pool failed: {}", message);
    }
    DORIS_CHECK(result.context != nullptr);
    pool.release();
    *context = result.context;
    return Status::OK();
}

int32_t PaimonRustMemPool::try_reserve(void* user_data, size_t bytes) noexcept {
    if (bytes > static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
        return 1;
    }
    auto* pool = static_cast<PaimonRustMemPool*>(user_data);
    return pool->_tracker->try_consume(static_cast<int64_t>(bytes)) ? 0 : 1;
}

void PaimonRustMemPool::release(void* user_data, size_t bytes) noexcept {
    auto* pool = static_cast<PaimonRustMemPool*>(user_data);
    pool->_tracker->release(static_cast<int64_t>(bytes));
}

void PaimonRustMemPool::destroy(void* user_data) noexcept {
    delete static_cast<PaimonRustMemPool*>(user_data);
}

} // namespace doris::format::paimon
