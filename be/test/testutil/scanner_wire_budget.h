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

#include <gen_cpp/BackendService.h>
#include <gtest/gtest.h>
#include <thrift/protocol/TBinaryProtocol.h>
#include <thrift/transport/TBufferTransports.h>
#include <thrift/transport/TSocket.h>

#include <memory>
#include <string>

#include "util/defer_op.h"

namespace doris::test {

class ScannerWireBudgetService final : public BackendServiceNull {
public:
    void open_scanner(TScanOpenResult& result, const TScanOpenParams& params) override {
        result.status.__set_status_code(TStatusCode::OK);
        result.__set_context_id(std::to_string(params.opaqued_query_plan.size()));
    }
};

inline void expect_scanner_wire_response(BackendServiceClient& client,
                                         const TScanOpenParams& params, int expected_size) {
    TScanOpenResult result;
    ASSERT_NO_THROW(client.open_scanner(result, params));
    EXPECT_EQ(std::to_string(expected_size), result.context_id);
}

inline void expect_scanner_wire_rejection(BackendServiceClient& client,
                                          const TScanOpenParams& params) {
    TScanOpenResult result;
    EXPECT_ANY_THROW(client.open_scanner(result, params));
}

inline void check_scanner_wire_budget(
        const std::shared_ptr<apache::thrift::transport::TSocket>& socket, bool reserve,
        int original_limit) {
    using apache::thrift::protocol::TBinaryProtocol;
    using apache::thrift::transport::TBufferedTransport;
    socket->setConnTimeout(3000);
    socket->setRecvTimeout(3000);
    socket->setSendTimeout(3000);
    auto transport = std::make_shared<TBufferedTransport>(socket);
    BackendServiceClient client(std::make_shared<TBinaryProtocol>(transport));
    transport->open();
    Defer close([&] { transport->close(); });
    TScanOpenParams params;
    params.__set_cluster("default_cluster");
    params.__set_database("sample");
    params.__set_table("sample");
    params.__set_tablet_ids({});
    params.__set_opaqued_query_plan(std::string(original_limit + 1024, 'x'));
    if (!reserve) {
        expect_scanner_wire_rejection(client, params);
        return;
    }
    // Keep the connection alive across both accepted calls to exercise budget reset.
    expect_scanner_wire_response(client, params, original_limit + 1024);
    expect_scanner_wire_response(client, params, original_limit + 1024);
    params.__set_opaqued_query_plan(std::string(original_limit + 8192, 'x'));
    expect_scanner_wire_rejection(client, params);
}

} // namespace doris::test
