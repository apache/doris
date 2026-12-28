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
#include <thrift/TApplicationException.h>
#include <thrift/protocol/TBinaryProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include <cstdint>
#include <memory>
#include <string>

namespace doris {
namespace {

std::shared_ptr<apache::thrift::transport::TMemoryBuffer> process_request(const std::string& method,
                                                                          bool scanner_request) {
    using namespace apache::thrift::protocol;
    using apache::thrift::transport::TMemoryBuffer;
    auto input = std::make_shared<TMemoryBuffer>();
    auto output = std::make_shared<TMemoryBuffer>();
    auto request = std::make_shared<TBinaryProtocol>(input);
    request->writeMessageBegin(method, T_CALL, 1);
    request->writeStructBegin("args");
    if (scanner_request) {
        // Supply the retired open request's required fields so the baseline can dispatch it.
        request->writeFieldBegin("params", T_STRUCT, 1);
        request->writeStructBegin("params");
        for (int16_t field = 1; field <= 3; ++field) {
            request->writeFieldBegin("", T_STRING, field);
            request->writeString(std::string());
            request->writeFieldEnd();
        }
        request->writeFieldBegin("tablet_ids", T_LIST, 4);
        request->writeListBegin(T_I64, 0);
        request->writeListEnd();
        request->writeFieldEnd();
        request->writeFieldBegin("opaqued_query_plan", T_STRING, 5);
        request->writeString(std::string());
        request->writeFieldEnd();
        request->writeFieldStop();
        request->writeStructEnd();
        request->writeFieldEnd();
    }
    request->writeFieldStop();
    request->writeStructEnd();
    request->writeMessageEnd();
    BackendServiceProcessor processor(std::make_shared<BackendServiceNull>());
    processor.process(request, std::make_shared<TBinaryProtocol>(output), nullptr);
    return output;
}

} // namespace

TEST(BackendServiceProcessorTest, RemovedExternalScannerMethods) {
    using namespace apache::thrift;
    for (const auto* method : {"open_scanner", "get_next", "close_scanner"}) {
        SCOPED_TRACE(method);
        auto response = process_request(method, true);
        protocol::TBinaryProtocol protocol(response);
        std::string name;
        protocol::TMessageType type;
        int32_t sequence;
        protocol.readMessageBegin(name, type, sequence);
        ASSERT_EQ(protocol::T_EXCEPTION, type);
        TApplicationException exception;
        exception.read(&protocol);
        EXPECT_EQ(TApplicationException::UNKNOWN_METHOD, exception.getType());
        EXPECT_EQ(method, name);
        EXPECT_EQ(1, sequence);
    }
}

TEST(BackendServiceProcessorTest, TabletStatStillRegistered) {
    auto response = process_request("get_tablet_stat", false);
    apache::thrift::protocol::TBinaryProtocol protocol(response);
    std::string name;
    apache::thrift::protocol::TMessageType type;
    int32_t sequence;
    protocol.readMessageBegin(name, type, sequence);
    ASSERT_EQ(apache::thrift::protocol::T_REPLY, type);
    BackendService_get_tablet_stat_result result;
    result.read(&protocol);
    EXPECT_TRUE(result.__isset.success);
    EXPECT_EQ("get_tablet_stat", name);
    EXPECT_EQ(1, sequence);
}

} // namespace doris
