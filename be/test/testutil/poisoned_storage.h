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

#include <cstdint>
#include <cstring>
#include <new>
#include <utility>

namespace doris {

// Constructs T in aligned raw storage pre-filled with a non-zero byte pattern so uninitialized
// scalar or atomic members fail deterministically even without MemorySanitizer.
template <typename T>
class PoisonedStorage {
public:
    template <typename... Args>
    explicit PoisonedStorage(uint8_t pattern, Args&&... args) {
        std::memset(_storage, pattern, sizeof(_storage));
        _ptr = ::new (static_cast<void*>(_storage)) T(std::forward<Args>(args)...);
    }

    ~PoisonedStorage() { _ptr->~T(); }

    PoisonedStorage(const PoisonedStorage&) = delete;
    PoisonedStorage& operator=(const PoisonedStorage&) = delete;

    T* get() { return _ptr; }
    T& operator*() { return *_ptr; }
    T* operator->() { return _ptr; }

private:
    alignas(T) unsigned char _storage[sizeof(T)];
    T* _ptr = nullptr;
};

} // namespace doris
