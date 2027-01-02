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
#include <memory>

#include "common/status.h"

struct paimon_resource_context;

namespace doris {
class MemTrackerLimiter;
}

namespace doris::format::paimon {

class PaimonRustMemPool {
public:
    static Status create_resource_context(std::shared_ptr<MemTrackerLimiter> tracker,
                                          paimon_resource_context** context);

private:
    explicit PaimonRustMemPool(std::shared_ptr<MemTrackerLimiter> tracker);
    static int32_t try_reserve(void* user_data, size_t bytes) noexcept;
    static void release(void* user_data, size_t bytes) noexcept;
    static void destroy(void* user_data) noexcept;

    std::shared_ptr<MemTrackerLimiter> _tracker;
};

} // namespace doris::format::paimon
