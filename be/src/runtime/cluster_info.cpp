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

#include "runtime/cluster_info.h"

#include <gen_cpp/HeartbeatService_types.h>

namespace doris {

void ClusterInfo::update_auth_tokens(const TMasterInfo& master_info) {
    std::lock_guard lock(_auth_token_mutex);
    if (master_info.__isset.auth_token && _curr_auth_token != master_info.auth_token) {
        _last_auth_token = _curr_auth_token;
        _curr_auth_token = master_info.auth_token;
    }
    if (master_info.__isset.tokens) {
        _tokens.clear();
        for (const auto& entry : master_info.tokens) {
            _tokens[entry.token_id] = entry.token;
        }
    }
}

std::string ClusterInfo::get_auth_token() const {
    std::lock_guard lock(_auth_token_mutex);
    return _curr_auth_token;
}

bool ClusterInfo::check_auth_token(const std::string& auth_token) const {
    if (auth_token.empty()) {
        return false;
    }
    std::lock_guard lock(_auth_token_mutex);
    if (auth_token == _curr_auth_token || auth_token == _last_auth_token) {
        return true;
    }
    for (const auto& entry : _tokens) {
        if (entry.second == auth_token) {
            return true;
        }
    }
    return false;
}

std::optional<std::string> ClusterInfo::get_token(const std::string& token_id) const {
    std::lock_guard lock(_auth_token_mutex);
    auto it = _tokens.find(token_id);
    return it == _tokens.end() ? std::nullopt : std::optional<std::string>(it->second);
}

} // namespace doris
