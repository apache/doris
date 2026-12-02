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
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

#include "common/status.h"

namespace doris {

class TMasterInfo;

// A heartbeat atomically installs both the verification tokens and the sending token.
// No caller may hold a reference into this object across an update.
class InternalTokenManager {
public:
    Status update(const TMasterInfo& master_info);
    std::string get_auth_token() const;
    bool check_auth_token(const std::string& token) const;
    std::optional<std::string> get_token(const std::string& token_id) const;

private:
    mutable std::mutex _mutex;
    std::unordered_map<std::string, std::string> _tokens;
    std::string _active_signing_token_id;
    std::string _curr_auth_token;
    std::string _last_auth_token;
    int64_t _epoch = -1;
    int64_t _journal_id = -1;
    bool _has_snapshot = false;
};

} // namespace doris
