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
#include <utility>

namespace doris {

class Arena;

// A group can own heap storage outside the arena (e.g. a percentile digest).
// Bind only for the synchronous batch update. Neither a scratch state nor a
// group may retain a pointer into an operator after the batch returns.
class ScopedAggregateStateMemory {
public:
    ScopedAggregateStateMemory(Arena& arena, size_t& bytes)
            : _arena(arena), _bytes(bytes), _previous(std::exchange(_current, this)) {}
    ~ScopedAggregateStateMemory() { _current = _previous; }

    ScopedAggregateStateMemory(const ScopedAggregateStateMemory&) = delete;
    ScopedAggregateStateMemory& operator=(const ScopedAggregateStateMemory&) = delete;

    static void update(Arena& arena, size_t before, size_t after) {
        // Nested expressions may be using their own arena in the same thread.
        if (before != after && _current && &_current->_arena == &arena) {
            _current->_bytes = _current->_bytes - before + after;
        }
    }

private:
    Arena& _arena;
    size_t& _bytes;
    ScopedAggregateStateMemory* _previous;
    static inline thread_local ScopedAggregateStateMemory* _current = nullptr;
};

} // namespace doris
