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
#include <memory>

namespace re2 {
class RE2;
}

namespace doris {

class RegexpJitMatcher {
public:
    // A 32-bit result avoids target-specific extension rules for narrow integer returns.
    using Function = uint32_t (*)(const char*, uint64_t, uint64_t*);

    // Compile a supported anchored pattern with exactly one capture.
    static std::shared_ptr<RegexpJitMatcher> compile(const re2::RE2& regexp);
    ~RegexpJitMatcher();

    // The pointer is valid for the lifetime of this matcher.
    Function function() const;

    // The matcher assumes valid UTF-8 and sets the capture offsets on success.
    // JIT code has no compiler-emitted UBSan function type prefix.
#if defined(__clang__)
    __attribute__((always_inline, no_sanitize("function")))
#endif
    static bool
    match(Function function, const char* data, uint64_t size, uint64_t (&capture)[2]) {
        return function(data, size, capture) != 0;
    }

private:
    struct Code;
    explicit RegexpJitMatcher(std::unique_ptr<Code> code);
    std::unique_ptr<Code> _code;
};

} // namespace doris
