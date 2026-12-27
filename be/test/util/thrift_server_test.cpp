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

#include "util/thrift_server.h"

#include <gtest/gtest.h>
#include <thrift/processor/TMultiplexedProcessor.h>

#include <memory>

namespace doris {

TEST(ThriftServerTest, StopForTestingThenDestroy) {
    auto processor = std::make_shared<apache::thrift::TMultiplexedProcessor>();
    ThriftServer server("stop_for_testing", processor, 0);
    ASSERT_TRUE(server.start().ok());
    server.stop_for_testing();
}

} // namespace doris
