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

#include <gtest/gtest.h>

#include "exec/connector/jni_connector.h"
#include "exec/connector/vjdbc_connector.h"

namespace doris {

TEST(JniReaderTest, PartialOpenDoesNotRunJavaFinalization) {
    // Java open must clean its own partial acquisition: legacy close skips unopened scanners.
    JniConnector reader("unused", {}, {});
    // Leave JNI method IDs unresolved: Java cleanup must not be attempted.
    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.close().ok());
}

TEST(JniReaderTest, JdbcPartialOpenDoesNotRunJavaFinalization) {
    // Failed executor construction must clean itself: native close skips unopened JDBC readers.
    JdbcConnectorParam params {};
    JdbcConnector reader(params);
    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.close().ok());
}

} // namespace doris
