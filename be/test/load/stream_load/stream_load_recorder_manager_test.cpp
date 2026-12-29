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

#include "load/stream_load/stream_load_recorder_manager.h"

#include <gtest/gtest.h>

#include <string>

#include "common/config.h"
#include "service/backend_options.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {

TEST(StreamLoadRecorderManagerTest, AuditUrlUsesLocalCertificateIdentityOnlyForHttps) {
    const std::string old_host = BackendOptions::get_localhost();
    Defer restore_host([&] { BackendOptions::set_localhost(old_host); });
    BackendOptions::set_localhost("be.example.org");
    test::set_config(config::webserver_port, 8040);
    StreamLoadRecorderManager manager;
    EXPECT_EQ("http://127.0.0.1:8040/api/__internal_schema/audit_log/_stream_load",
              manager._generate_url());

    test::set_config(config::enable_tls, true);
    EXPECT_EQ("https://be.example.org:8040/api/__internal_schema/audit_log/_stream_load",
              manager._generate_url());
    BackendOptions::set_localhost("2001:db8::1");
    EXPECT_EQ("https://[2001:db8::1]:8040/api/__internal_schema/audit_log/_stream_load",
              manager._generate_url());

    test::set_config(config::tls_excluded_protocols, "http");
    EXPECT_EQ("http://127.0.0.1:8040/api/__internal_schema/audit_log/_stream_load",
              manager._generate_url());
}

} // namespace doris
