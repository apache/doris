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

#include "runtime/heartbeat_flags.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <memory>

#include "gtest/gtest_pred_impl.h"

namespace doris {

class HeartbeatFlagsTest : public testing::Test {
private:
    HeartbeatFlags _flags;
};

TEST_F(HeartbeatFlagsTest, normal) {
    EXPECT_FALSE(_flags.is_set_default_rowset_type_to_beta());
    _flags.update(1);
    EXPECT_TRUE(_flags.is_set_default_rowset_type_to_beta());
    _flags.update(2);
    EXPECT_FALSE(_flags.is_set_default_rowset_type_to_beta());
}

TEST_F(HeartbeatFlagsTest, TimestampTzPartitionsWaitForMasterUpgrade) {
    EXPECT_FALSE(_flags.use_utc_timestamptz_auto_partition());
    _flags.update(g_HeartbeatService_constants.IS_SET_DEFAULT_ROWSET_TO_BETA_BIT);
    EXPECT_FALSE(_flags.use_utc_timestamptz_auto_partition());
    _flags.update(g_HeartbeatService_constants.IS_SET_DEFAULT_ROWSET_TO_BETA_BIT |
                  g_HeartbeatService_constants.USE_UTC_TIMESTAMPTZ_AUTO_PARTITION_BIT);
    EXPECT_TRUE(_flags.use_utc_timestamptz_auto_partition());
    EXPECT_TRUE(_flags.is_set_default_rowset_type_to_beta());
}

} // namespace doris
