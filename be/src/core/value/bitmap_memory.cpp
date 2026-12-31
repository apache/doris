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

#include <roaring/memory.h>

#include <cstdlib>

#include "common/exception.h"
#include "core/allocator.h"
#include "core/allocator_fwd.h"
#include "core/value/bitmap_value.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"

namespace doris::detail {
namespace {

using Scope = RoaringMemory::Scope;

// Use the same libc allocation family as CRoaring. No allocation headers: a
// bitmap created outside a tracking scope (e.g. an index) is still compatible.
void* record_allocation(void* ptr) noexcept {
    if (Scope::active() && ptr != nullptr) {
        Scope::record(static_cast<int64_t>(GET_MALLOC_SIZE(ptr)));
    }
    return ptr;
}

void bitmap_free(void* ptr) noexcept {
    if (Scope::active() && ptr != nullptr) {
        Scope::record(-static_cast<int64_t>(GET_MALLOC_SIZE(ptr)));
    }
    std::free(ptr);
}

void* bitmap_realloc(void* ptr, size_t bytes) noexcept {
    if (!Scope::active()) {
        return std::realloc(ptr, bytes);
    }
    if (bytes == 0) {
        bitmap_free(ptr);
        return nullptr;
    }
    const int64_t previous = ptr != nullptr ? GET_MALLOC_SIZE(ptr) : 0;
    void* result = std::realloc(ptr, bytes);
    // Failed nonzero realloc leaves the old allocation intact.
    if (result != nullptr) {
        Scope::record(static_cast<int64_t>(GET_MALLOC_SIZE(result)) - previous);
    }
    return result;
}

// CRoaring has a single process-wide hook. Install once at startup, never
// replace it when entering a query or a worker thread.
const bool installed = [] {
    roaring_init_memory_hook({
            .malloc = [](size_t n) { return record_allocation(std::malloc(n)); },
            .realloc = bitmap_realloc,
            .calloc = [](size_t n, size_t size) { return record_allocation(std::calloc(n, size)); },
            .free = bitmap_free,
            .aligned_malloc = [](size_t alignment, size_t size) -> void* {
                void* ptr;
                if (::posix_memalign(&ptr, alignment, size) != 0) {
                    return nullptr;
                }
                return record_allocation(ptr);
            },
            .aligned_free = bitmap_free,
    });
    return true;
}();

ThreadMemTrackerMgr* current_mgr() {
    if (pthread_context_ptr_init) {
        return thread_context_ptr->thread_mem_tracker_mgr.get();
    }
    if (bthread_self() != 0) {
        auto* context = static_cast<ThreadContext*>(bthread_getspecific(btls_key));
        return context ? context->thread_mem_tracker_mgr.get() : nullptr;
    }
    return nullptr;
}

} // namespace

// An STL allocation inside a map operation can call into the memory manager.
// Keep that work (including any wait for GC) outside the CRoaring callback scope.
struct RoaringMemory::Scope::Pause {
    Scope* previous = std::exchange(_active, nullptr);
    ~Pause() { _active = previous; }
};

std::shared_ptr<MemTrackerLimiter> bitmap_tracker() {
    auto* mgr = current_mgr();
    return mgr ? mgr->limiter_mem_tracker_sptr() : nullptr;
}

// Sizing can free a bitset when converting it to a run, or copy shared storage.
// Publish once per batch so the next output allocation sees the updated query balance.
void flush_bitmap_sizing_memory() {
    if (auto* mgr = current_mgr()) {
        mgr->flush_untracked_mem();
    }
}

void* allocate_bitmap_bytes(size_t bytes, const std::shared_ptr<MemTrackerLimiter>& owner) {
    if (!owner) {
        return ::operator new(bytes);
    }
    Scope::Pause pause;
    auto* mgr = current_mgr();
    if (mgr && mgr->limiter_mem_tracker() == owner.get()) {
        return Allocator<false>().alloc(bytes, 0, MemoryLimitCheck::INCLUDE_THREAD_USAGE);
    }
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
    return Allocator<false>().alloc(bytes, 0, MemoryLimitCheck::INCLUDE_THREAD_USAGE);
}

void free_bitmap_bytes(void* p, size_t bytes, const std::shared_ptr<MemTrackerLimiter>& owner) {
    if (!owner) {
        ::operator delete(p);
        return;
    }
    Scope::Pause pause;
    auto* mgr = current_mgr();
    if (mgr && mgr->limiter_mem_tracker() == owner.get()) {
        Allocator<false>().free(p, bytes);
        return;
    }
    // A cache eviction can drop the last reference on an unrelated thread.
    // Do not allocate a tracker snapshot from a noexcept deallocator.
    Allocator<false>().free_with_owner(p, bytes, *owner);
}

void RoaringMemory::consume(int64_t bytes) {
    _bytes += bytes;
    auto* mgr = current_mgr();
    if (mgr && mgr->limiter_mem_tracker() == _owner.get()) {
        // Preserve thread-local reservations, consumer trackers and batching.
        mgr->consume(bytes);
    } else {
        // The last reference may disappear on another query's thread.
        _owner->consume(bytes);
    }
}

RoaringMemory::~RoaringMemory() {
    if (_bytes != 0) {
        consume(-_bytes);
    }
}

void RoaringMemory::Scope::settle() {
    // Check before consuming. If the limit is exceeded, the scope destructor
    // still charges retained allocations while unwinding the failed operation.
    Pause pause;
    if (_peak > 0 && enable_thread_catch_bad_alloc) {
        auto* mgr = current_mgr();
        if (mgr == nullptr || mgr->skip_memory_check == 0) {
            // A different task's reservation or pending release cannot fund this bitmap.
            auto& owner = *_memory._owner;
            auto status = mgr && mgr->limiter_mem_tracker() == &owner
                                  ? mgr->check_thread_limit(_peak)
                                  : owner.check_limit(_peak);
            if (!status.ok()) {
                throw Exception(ErrorCode::MEM_ALLOC_FAILED, status.to_string());
            }
        }
    }
    if (_peak > 0) {
        const auto peak = std::exchange(_peak, 0);
        _delta -= peak;
        _memory.consume(peak);
    }
    if (_delta != 0) {
        _memory.consume(std::exchange(_delta, 0));
    }
}

} // namespace doris::detail
