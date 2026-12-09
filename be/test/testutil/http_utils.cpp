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

#include "testutil/http_utils.h"

#include <memory>

#include "common/exception.h"
#include "common/status.h"
#include "runtime/exec_env.h"
#include "service/http_service.h"

namespace doris {

const std::string& test_http_server_url() {
    static const auto service = [] {
        auto server = std::make_unique<HttpService>(ExecEnv::GetInstance(), 0, 1);
        THROW_IF_ERROR(server->start());
        return server;
    }();
    static const auto url = "http://127.0.0.1:" + std::to_string(service->get_real_port());
    return url;
}

} // namespace doris
