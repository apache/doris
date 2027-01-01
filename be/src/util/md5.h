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

#include <openssl/evp.h>
#include <openssl/md5.h>
#include <stddef.h>

#include <memory>
#include <string>

namespace doris {

static constexpr size_t MD5_HEX_LENGTH = 2 * MD5_DIGEST_LENGTH;

class Md5Digest {
public:
    Md5Digest();

    // Start another message using the same context. Errors are reported by digest().
    void reset();
    void update(const void* data, size_t length);
    // Finalize once per message. On failure, returns false and leaves hex() empty.
    bool digest();

    const std::string& hex() const { return _hex; }

private:
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> _md5_ctx {nullptr, EVP_MD_CTX_free};
    std::string _hex;
};

// Returns false on failure. Discard the entire output in that case.
bool md5_hex_batch(const unsigned char* const inputs[], const size_t lengths[], char* outputs,
                   size_t count);

} // namespace doris
