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
#include <string_view>

namespace google::protobuf {
class MessageLite;
}

namespace doris {

// Cross-cluster execution requires an explicit whole-key allowlist, never a shared secret.
bool is_configured_rpc_public_key(std::string_view key, std::string_view trusted_keys);

// The key must first be matched against the master's heartbeat snapshot. A caller's
// self-supplied public key establishes no authority, even when its signature is valid.
bool verify_internal_rpc_request(const google::protobuf::MessageLite& request,
                                 std::string_view method, int64_t backend_id, int32_t cluster_id,
                                 std::string_view public_key, std::string_view timestamp,
                                 std::string_view signature, int64_t now_ms);

bool verify_internal_rpc_bytes(std::string_view bytes, std::string_view method, int64_t backend_id,
                               int32_t cluster_id, std::string_view public_key,
                               std::string_view timestamp, std::string_view signature,
                               int64_t now_ms);

} // namespace doris
