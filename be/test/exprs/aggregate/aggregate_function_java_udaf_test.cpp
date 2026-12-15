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

#include "exprs/aggregate/aggregate_function_java_udaf.h"

#include <gtest/gtest.h>

#include <any>
#include <string>
#include <utility>
#include <vector>

#include "core/data_type/data_type_number.h"
#include "cpp/sync_point.h"

namespace doris {

class AggregateJavaUdafInitializationTest : public testing::Test {
protected:
    void SetUp() override {
        _sync_point_was_enabled = SyncPoint::get_instance()->get_enable();
        SyncPoint::get_instance()->enable_processing();
    }

    void TearDown() override {
        if (!_sync_point_was_enabled) {
            SyncPoint::get_instance()->disable_processing();
        }
    }

    void check_rejected_initialization(const std::string& error) {
        int attempts = 0;
        SyncPoint::CallbackGuard callback;
        SyncPoint::get_instance()->set_call_back(
                "AggregateJavaUdaf::init_udaf",
                [&](std::vector<std::any>&& args) {
                    ++attempts;
                    auto* result = std::any_cast<std::pair<Status, bool>*>(args.back());
                    result->first = Status::JniError(error);
                    result->second = true;
                },
                &callback);
        TFunction fn;
        AggregateJavaUdaf function(fn, {}, std::make_shared<DataTypeInt64>());
        alignas(AggregateJavaUdafData) char storage[sizeof(AggregateJavaUdafData)];
        for (int attempt = 1; attempt <= 2; ++attempt) {
            try {
                function.create(storage);
                FAIL() << "Rejected initialization must report the original error";
            } catch (const Exception& e) {
                EXPECT_NE(std::string(e.what()).find(error), std::string::npos);
            }
            EXPECT_EQ(attempts, attempt);
            EXPECT_TRUE(function._first_created);
            EXPECT_EQ(function._exec_place, nullptr);
        }
    }

private:
    bool _sync_point_was_enabled = false;
};

TEST_F(AggregateJavaUdafInitializationTest, InvalidConfigurationPreservesErrorAndAllowsRetry) {
    check_rejected_initialization("Invalid Java UDF permission setting");
}

TEST_F(AggregateJavaUdafInitializationTest, RejectedConstructorPreservesErrorAndAllowsRetry) {
    check_rejected_initialization("Java UDAF constructor permission denied");
}

} // namespace doris
