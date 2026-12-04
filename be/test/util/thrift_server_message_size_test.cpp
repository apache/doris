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

#include <gen_cpp/BackendService.h>
#include <gtest/gtest.h>
#include <thrift/server/TThreadedServer.h>
#include <thrift/transport/TServerSocket.h>
#include <thrift/transport/TSocket.h>

#include <memory>

#include "common/config.h"
#include "testutil/scanner_wire_budget.h"
#include "util/defer_op.h"
#include "util/thrift_server.h"

namespace doris {

TEST(ThriftServerMessageSizeTest, ScannerReserveAppliesOnFirstRepeatedAndNewConnections) {
    using namespace apache::thrift;
    constexpr int original_limit = 65536;
    const int saved = config::thrift_max_message_size;
    config::thrift_max_message_size = original_limit;
    Defer restore([&] { config::thrift_max_message_size = saved; });
    auto handler = std::make_shared<test::ScannerWireBudgetService>();
    auto processor = std::make_shared<BackendServiceProcessor>(handler);
    for (bool reserve : {false, true}) {
        auto listener = std::make_shared<transport::TServerSocket>("127.0.0.1", 0);
        ThriftServer server(reserve ? "scanner-budget" : "ordinary-budget", processor, 0);
        server.set_server_socket(listener);
        if (reserve) {
            server.set_max_message_size(original_limit + 4096);
        }
        ASSERT_TRUE(server.start().ok());
        auto* threaded =
                dynamic_cast<apache::thrift::server::TThreadedServer*>(server._server.get());
        ASSERT_NE(nullptr, threaded);
        // Detached worker joins are no-ops, allowing their client deleters to outlive the server.
        ASSERT_FALSE(threaded->threadFactory_->isDetached());
        Defer stop([&] {
            server.stop();
            server.join();
        });
        for (int connection = 0; connection < 2; ++connection) {
            auto socket = std::make_shared<transport::TSocket>("127.0.0.1", listener->getPort());
            test::check_scanner_wire_budget(socket, reserve, original_limit);
        }
    }
}

} // namespace doris
