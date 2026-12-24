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

#include "service/http/action/rotate_http_token_action.h"

#include <rapidjson/document.h>
#include <rapidjson/prettywriter.h>
#include <rapidjson/stringbuffer.h>

#include <cstdint>
#include <string>

#include "common/status.h"
#include "service/http/action/action_constants.h"
#include "service/http/http_channel.h"
#include "service/http/http_headers.h"
#include "service/http/http_request.h"
#include "service/http/http_status.h"
#include "service/http/http_token_manager.h"

namespace doris {

namespace {

std::string build_ok_response_json(int64_t previous_expire_at_ms) {
    if (previous_expire_at_ms <= 0) {
        return Status::OK().to_json();
    }
    rapidjson::StringBuffer s;
    rapidjson::PrettyWriter<rapidjson::StringBuffer> writer(s);
    writer.StartObject();
    writer.Key("status");
    writer.String("OK");
    writer.Key("msg");
    writer.String("OK");
    writer.Key("previous_expire_at_ms");
    writer.String(std::to_string(previous_expire_at_ms).c_str());
    writer.EndObject();
    return s.GetString();
}

} // namespace

// Optional JSON body: {"grace_period_seconds": <non-negative int>}; empty body uses default 10800s.
void RotateHttpTokenAction::handle(HttpRequest* req) {
    req->add_output_header(HttpHeaders::CONTENT_TYPE, HEADER_JSON.c_str());

    int64_t grace_period_seconds = HttpTokenManager::kDefaultGracePeriodSeconds;
    std::string body = req->get_request_body();
    if (!body.empty()) {
        rapidjson::Document doc;
        doc.Parse(body.data(), body.size());
        if (body.find('\0') != std::string::npos || doc.HasParseError() || !doc.IsObject()) {
            HttpChannel::send_reply(req, HttpStatus::BAD_REQUEST,
                                    Status::InvalidArgument("invalid request JSON").to_json());
            return;
        }
        if (auto it = doc.FindMember("grace_period_seconds"); it != doc.MemberEnd()) {
            if (!it->value.IsInt64()) {
                HttpChannel::send_reply(
                        req, HttpStatus::BAD_REQUEST,
                        Status::InvalidArgument("grace_period_seconds must be an integer")
                                .to_json());
                return;
            }
            grace_period_seconds = it->value.GetInt64();
        }
    }

    int64_t previous_expire_at_ms = 0;
    Status st = HttpTokenManager::instance().rotate(grace_period_seconds, &previous_expire_at_ms);
    if (st.ok()) {
        HttpChannel::send_reply(req, HttpStatus::OK, build_ok_response_json(previous_expire_at_ms));
    } else if (st.is<ErrorCode::INVALID_ARGUMENT>()) {
        HttpChannel::send_reply(req, HttpStatus::BAD_REQUEST, st.to_json());
    } else {
        HttpChannel::send_reply(req, HttpStatus::INTERNAL_SERVER_ERROR, st.to_json());
    }
}

} // namespace doris
