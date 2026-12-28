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

#include "service/http/http_token_manager.h"

#include <cstddef>

#include "common/config.h"
#include "common/logging.h"
#include "cpp/sync_point.h"
#include "util/time.h"

namespace doris {

HttpTokenManager& HttpTokenManager::instance() {
    static HttpTokenManager mgr;
    return mgr;
}

// Constant-time byte comparison to prevent timing side-channel leaks on equal-length tokens
// (avoids short-circuiting on the first mismatched byte like std::string::operator==).
bool HttpTokenManager::constant_time_equals(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) {
        return false;
    }
    unsigned char diff = 0;
    for (size_t i = 0; i < a.size(); ++i) {
        diff |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
    }
    return diff == 0;
}

void HttpTokenManager::init(const std::string& token) {
    std::unique_lock lock(_mtx);
    _current_token = token;
    _previous_token.clear();
    _previous_expire_at_ms = 0;
    _initialized = true;
}

void HttpTokenManager::reset_for_test(const std::string& token) {
    std::lock_guard rotate_lock(_rotate_mtx);
    std::unique_lock lock(_mtx);
    _current_token = token;
    _previous_token.clear();
    _previous_expire_at_ms = 0;
    _initialized = true;
}

bool HttpTokenManager::verify(std::string_view token) const {
    if (token.empty()) {
        return false;
    }

    std::shared_lock lock(_mtx);
    const std::string& current = _initialized ? _current_token : config::http_token;
    if (!current.empty() && constant_time_equals(token, current)) {
        return true;
    }
    if (_initialized && !_previous_token.empty()) {
        int64_t now = UnixMillis();
        TEST_SYNC_POINT_CALLBACK("HttpTokenManager::now_ms", &now);
        if (now < _previous_expire_at_ms && constant_time_equals(token, _previous_token)) {
            return true;
        }
    }
    return false;
}

Status HttpTokenManager::rotate(int64_t grace_period_seconds, int64_t* previous_expire_at_ms,
                                const std::string& base_conf_path,
                                const std::string& custom_conf_path) {
    std::lock_guard rotate_lock(_rotate_mtx);
    if (previous_expire_at_ms != nullptr) {
        *previous_expire_at_ms = 0;
    }

    int64_t grace_ms = 0;
    if (grace_period_seconds < 0 ||
        __builtin_mul_overflow(grace_period_seconds, int64_t {1000}, &grace_ms)) {
        return Status::InvalidArgument("invalid grace_period_seconds");
    }

    std::string new_token;
    bool found = false;
    Status read_st = config::read_effective_string_config("http_token", &new_token, &found,
                                                          base_conf_path, custom_conf_path);
    if (!read_st.ok()) {
        LOG(WARNING) << "failed to read configured http_token during rotation";
        return Status::InternalError("Failed to read configured http_token");
    }
    if (!found || new_token.empty()) {
        LOG(WARNING) << "configured http_token is empty during rotation";
        return Status::InvalidArgument("Configured http_token must not be empty");
    }

    int64_t out_expire_at_ms = 0;
    {
        std::unique_lock lock(_mtx);
        const std::string& current = _initialized ? _current_token : config::http_token;
        if (new_token == current) {
            if (!_initialized) {
                _current_token = current;
                _initialized = true;
            }
            out_expire_at_ms = _previous_expire_at_ms;
            if (previous_expire_at_ms != nullptr) {
                *previous_expire_at_ms = out_expire_at_ms;
            }
            LOG(INFO) << "rotate_http_token succeeded (idempotent, unchanged)";
            return Status::OK();
        }

        int64_t now = UnixMillis();
        TEST_SYNC_POINT_CALLBACK("HttpTokenManager::now_ms", &now);
        int64_t expire_at_ms = 0;
        if (__builtin_add_overflow(now, grace_ms, &expire_at_ms) || expire_at_ms <= 0) {
            return Status::InvalidArgument("invalid grace_period_seconds");
        }

        if (grace_period_seconds == 0) {
            _previous_token.clear();
        } else {
            _previous_token = current;
        }
        _current_token = new_token;
        _previous_expire_at_ms = expire_at_ms;
        _initialized = true;
        out_expire_at_ms = expire_at_ms;
    }

    if (config::full_conf_map != nullptr) {
        std::lock_guard<std::mutex> conf_lock(*config::get_mutable_string_config_lock());
        (*config::full_conf_map)["http_token"] = new_token;
    }
    if (previous_expire_at_ms != nullptr) {
        *previous_expire_at_ms = out_expire_at_ms;
    }
    LOG(INFO) << "rotate_http_token succeeded";
    return Status::OK();
}

} // namespace doris
