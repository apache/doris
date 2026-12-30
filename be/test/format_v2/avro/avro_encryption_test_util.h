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

#include <string>

#include "gen_cpp/PlanNodes_types.h"

namespace doris::test {
inline constexpr const char* AVRO_ENCRYPTION_FIXTURES =
        "./be/test/format_v2/avro/test_data/encryption/";

inline TFileEncryptionInfo avro_encryption_key(int bytes, int seed, const std::string& aad) {
    TFileEncryptionInfo info;
    info.__set_version(2);
    // Public synthetic fixture keys; SDK-generated nonces remain random.
    std::string key(bytes, '\0');
    for (int index = 0; index < bytes; ++index) {
        key[index] = static_cast<char>(seed + index);
    }
    info.__set_key(key);
    info.__set_aad_prefix(aad);
    return info;
}
} // namespace doris::test
