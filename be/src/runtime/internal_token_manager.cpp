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

#include "runtime/internal_token_manager.h"

#include <gen_cpp/HeartbeatService_types.h>

#include <unordered_set>
#include <utility>

namespace doris {

Status InternalTokenManager::update(const TMasterInfo& master_info) {
    std::lock_guard lock(_mutex);
    if (master_info.epoch < _epoch) {
        return Status::InvalidArgument("Stale Master epoch for internal tokens");
    }
    const bool has_tokens = master_info.__isset.tokens;
    const bool has_active = master_info.__isset.active_signing_token_id;
    const bool has_journal = master_info.__isset.token_journal_id;
    if (!has_tokens && !has_active && !has_journal) {
        if (_has_snapshot) {
            return Status::InvalidArgument(
                    "Missing internal token snapshot after protocol upgrade");
        }
        if (master_info.__isset.auth_token) {
            if (master_info.auth_token.empty()) {
                return Status::InvalidArgument("Empty internal auth token");
            }
            if (_curr_auth_token != master_info.auth_token) {
                _last_auth_token = _curr_auth_token;
                _curr_auth_token = master_info.auth_token;
            }
        }
        _epoch = master_info.epoch;
        return Status::OK();
    }
    if (!has_tokens || !has_active || !has_journal || !master_info.__isset.auth_token ||
        master_info.tokens.empty() || master_info.token_journal_id < 0) {
        return Status::InvalidArgument("Incomplete internal token snapshot");
    }

    // A delayed heartbeat must not undo activation or reintroduce an evicted token.
    if (_has_snapshot && master_info.token_journal_id < _journal_id) {
        if (master_info.epoch > _epoch) {
            return Status::InvalidArgument("New Master has an older internal token snapshot");
        }
        return Status::OK();
    }

    std::unordered_map<std::string, std::string> tokens;
    std::unordered_set<std::string> values;
    int active_index = -1;
    for (size_t i = 0; i < master_info.tokens.size(); ++i) {
        const auto& entry = master_info.tokens[i];
        if (!entry.__isset.token_id || !entry.__isset.token || entry.token_id.empty() ||
            entry.token.empty() || !tokens.emplace(entry.token_id, entry.token).second ||
            !values.insert(entry.token).second) {
            return Status::InvalidArgument("Invalid internal token entry");
        }
        auto previous = _tokens.find(entry.token_id);
        if (previous != _tokens.end() && previous->second != entry.token) {
            return Status::InvalidArgument("Internal token ID was reused");
        }
        if (entry.token_id == master_info.active_signing_token_id) {
            active_index = static_cast<int>(i);
        }
    }
    auto active = tokens.find(master_info.active_signing_token_id);
    if (active_index < 0 || active_index < static_cast<int>(master_info.tokens.size()) - 2 ||
        active == tokens.end() || active->second != master_info.auth_token) {
        return Status::InvalidArgument("Invalid active internal token");
    }
    if (_has_snapshot && master_info.token_journal_id == _journal_id &&
        (tokens != _tokens || master_info.active_signing_token_id != _active_signing_token_id)) {
        return Status::InvalidArgument(
                "Conflicting internal token snapshots at the same journal position");
    }

    _tokens = std::move(tokens);
    _active_signing_token_id = master_info.active_signing_token_id;
    _curr_auth_token = master_info.auth_token;
    _last_auth_token.clear();
    _journal_id = master_info.token_journal_id;
    _epoch = master_info.epoch;
    _has_snapshot = true;
    return Status::OK();
}

std::string InternalTokenManager::get_auth_token() const {
    std::lock_guard lock(_mutex);
    return _curr_auth_token;
}

bool InternalTokenManager::check_auth_token(const std::string& token) const {
    if (token.empty()) {
        return false;
    }
    std::lock_guard lock(_mutex);
    if (!_has_snapshot) {
        return token == _curr_auth_token || token == _last_auth_token;
    }
    for (const auto& entry : _tokens) {
        if (entry.second == token) {
            return true;
        }
    }
    return false;
}

std::optional<std::string> InternalTokenManager::get_token(const std::string& token_id) const {
    std::lock_guard lock(_mutex);
    auto it = _tokens.find(token_id);
    return it == _tokens.end() ? std::nullopt : std::optional<std::string>(it->second);
}

} // namespace doris
