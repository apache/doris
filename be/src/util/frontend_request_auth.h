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
#include <string>
#include <string_view>

#include "common/status.h"

namespace doris {
class PFrontendRequestAuth;
class PExecPlanFragmentRequest;
class PExecPlanFragmentStartRequest;
class PJdbcTestConnectionRequest;

std::string frontend_fragment_metadata(const PExecPlanFragmentRequest& request);
std::string frontend_start_metadata(const PExecPlanFragmentStartRequest& request);
std::string frontend_jdbc_metadata(const PJdbcTestConnectionRequest& request);

// Keep metadata in sync with FE: every field that changes the executable payload's
// interpretation must be covered, in addition to the method and timestamp.
Status verify_frontend_request_auth(std::string_view method, std::string_view payload,
                                    std::string_view metadata, const PFrontendRequestAuth& auth,
                                    std::string_view cluster_token, int64_t now_ms);
} // namespace doris
