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

#include <string>

namespace doris {

static constexpr size_t MD5_HEX_LENGTH = 2 * MD5_DIGEST_LENGTH;

class Md5Digest {
public:
    Md5Digest();
    ~Md5Digest();
    Md5Digest(const Md5Digest&) = delete;
    Md5Digest& operator=(const Md5Digest&) = delete;
    Md5Digest(Md5Digest&& other) noexcept;
    Md5Digest& operator=(Md5Digest&& other) noexcept;

    void update(const void* data, size_t length);
    void digest();

    const std::string& hex() const { return _hex; }

private:
    EVP_MD_CTX* _md5_ctx;
    std::string _hex;
};

void md5_hex_batch(const unsigned char* const inputs[], const size_t lengths[], char* outputs,
                   size_t count);

} // namespace doris
