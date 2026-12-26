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
#include <string>
#include <vector>

namespace re2 {
class RE2;
}

namespace doris::regexp_jit {

enum class OpKind {
    LITERAL,
    OPTIONAL_LITERAL,
    OPTIONAL_LITERAL_THEN_ANY,
    CAPTURE_BEGIN,
    CAPTURE_END,
    UNTIL_DELIMITER,
    TAIL
};

struct MatcherOp {
    OpKind kind;
    std::string literal;
    uint8_t delimiter = 0;
};

std::vector<MatcherOp> lower_program(const re2::RE2& regexp);

} // namespace doris::regexp_jit
