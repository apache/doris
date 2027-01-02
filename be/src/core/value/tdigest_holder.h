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

#include <stddef.h>

#include <functional>
#include <memory>
#include <shared_mutex>

#include "util/tdigest.h"

namespace doris {

class Block;
class MemTrackerLimiter;
class MutableBlock;

// A shared digest owns its buffers under one limiter. An immutable digest is
// always copied before mutation, even when the last reference is local.
struct TDigestHolder {
    using Ptr = std::shared_ptr<TDigestHolder>;

    explicit TDigestHolder(float compression);
    explicit TDigestHolder(const TDigest& source, bool immutable = false);
    ~TDigestHolder();

    bool uses_current_limiter() const;
    template <typename Read>
    auto read_processed(Read read);

    // Visit only native digests, including those in nested columns.
    static void visit(const Block& block, const std::function<void(const Ptr&)>& fn);
    static void visit(MutableBlock& block, size_t first_row, const std::function<void(Ptr&)>& fn);

    const std::shared_ptr<MemTrackerLimiter> owner;
    const bool immutable;
    TDigest digest;
    mutable std::shared_mutex mutex;
};

} // namespace doris
