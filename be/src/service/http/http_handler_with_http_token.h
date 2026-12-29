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

#include "service/http/http_handler.h"

namespace doris {

class HttpRequest;

// Base handler for node-local operational HTTP endpoints authenticated exclusively via `?token=`
// against HttpTokenManager (independent of enable_all_http_auth, Basic Auth, and Master FE RPC).
class HttpHandlerWithHttpToken : public HttpHandler {
public:
    ~HttpHandlerWithHttpToken() override = default;

    // Verifies `?token=` in on_header before receiving the request body.
    // Returns 0 on success; sends 403 JSON reply and returns -1 on failure.
    int on_header(HttpRequest* req) override { return check_http_token(req); }

    static int check_http_token(HttpRequest* req);
};

} // namespace doris
