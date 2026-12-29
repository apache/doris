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
#include "service/http/http_handler_with_auth.h"

namespace doris {
class HttpRequest;
class HttpRequest;

enum ConfigActionType {
    UPDATE_CONFIG = 1,
    SHOW_CONFIG = 2,
};

// Update BE config.
class ConfigAction : public OpsHttpHandler {
public:
    ConfigAction(ConfigActionType config_type, ExecEnv* exec_env)
            : OpsHttpHandler(exec_env), _config_type(config_type) {}

    virtual ~ConfigAction() {}

    int on_header(HttpRequest* req) override {
        // External callers such as CCR read BE config without a node-local token.
        return _config_type == ConfigActionType::SHOW_CONFIG ? HttpHandlerWithAuth::on_header(req)
                                                             : OpsHttpHandler::on_header(req);
    }

    void handle(HttpRequest* req) override;
    bool accepts_fe_token() const override { return true; }

private:
    ConfigActionType _config_type;

    void handle_update_config(HttpRequest* req);

    void handle_show_config(HttpRequest* req);
};

} // namespace doris
