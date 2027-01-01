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

#include <algorithm>

#include "common/config.h"
#include "common/status.h"
#include "util/cpu_info.h"

namespace doris {
using namespace config;

DEFINE_mInt16(cfg_validator_1, "15");
DEFINE_Validator(cfg_validator_1,
                 [](int16_t config) -> bool { return 0 <= config && config <= 10; });

DEFINE_mInt16(cfg_validator_2, "5");
DEFINE_Validator(cfg_validator_2,
                 [](int16_t config) -> bool { return 0 <= config && config <= 10; });

TEST(ConfigValidatorTest, Validator) {
    EXPECT_FALSE(config::init(nullptr, true));
    config::Register::_s_field_map->erase("cfg_validator_1");

    EXPECT_TRUE(config::init(nullptr, true));

    Status s = config::set_config("cfg_validator_2", "15");
    EXPECT_FALSE(s.ok());
    EXPECT_EQ(s.to_string(), "Invalid argument: validate cfg_validator_2=15 failed");
    EXPECT_EQ(cfg_validator_2, 5);

    s = config::set_config("cfg_validator_2", "8");
    EXPECT_TRUE(s.ok());
    EXPECT_EQ(cfg_validator_2, 8);
}

TEST(ConfigValidatorTest, GroupCommitPlanMode) {
    const auto old_value = config::group_commit_stream_load_plan_mode;
    const char* key = "group_commit_stream_load_plan_mode";
    EXPECT_TRUE(config::set_config(key, "master").ok());
    EXPECT_EQ(config::get_group_commit_stream_load_plan_mode(), GroupCommitPlanMode::MASTER);

    EXPECT_TRUE(config::set_config(key, "non_master_round_robin").ok());
    EXPECT_EQ(config::get_group_commit_stream_load_plan_mode(),
              GroupCommitPlanMode::NON_MASTER_ROUND_ROBIN);
    EXPECT_FALSE(config::set_config(key, "invalid").ok());
    EXPECT_EQ(config::get_group_commit_stream_load_plan_mode(),
              GroupCommitPlanMode::NON_MASTER_ROUND_ROBIN);
    EXPECT_TRUE(config::set_config(key, "round_robin").ok());
    EXPECT_EQ(config::get_group_commit_stream_load_plan_mode(), GroupCommitPlanMode::ROUND_ROBIN);
    EXPECT_TRUE(config::set_config(key, old_value).ok());
}

TEST(ConfigValidatorTest, LookupConnectionCacheBlockPoolSize) {
    const auto old_value = config::get_lookup_connection_cache_block_pool_size();

    EXPECT_TRUE(config::set_config("lookup_connection_cache_block_pool_size", "1").ok());
    EXPECT_EQ(config::get_lookup_connection_cache_block_pool_size(), 1);
    EXPECT_FALSE(config::set_config("lookup_connection_cache_block_pool_size", "0").ok());
    EXPECT_FALSE(config::set_config("lookup_connection_cache_block_pool_size", "-1").ok());
    EXPECT_EQ(config::get_lookup_connection_cache_block_pool_size(), 1);

    EXPECT_TRUE(config::set_config("lookup_connection_cache_block_pool_size", "32").ok());
    EXPECT_EQ(config::get_lookup_connection_cache_block_pool_size(), 32);
    EXPECT_FALSE(config::set_config("lookup_connection_cache_block_pool_size", "33").ok());
    EXPECT_EQ(config::get_lookup_connection_cache_block_pool_size(), 32);

    EXPECT_TRUE(
            config::set_config("lookup_connection_cache_block_pool_size", std::to_string(old_value))
                    .ok());
}

TEST(ConfigValidatorTest, LanceBackgroundThreadPoolSize) {
    const auto field = Register::_s_field_map->find("lance_background_thread_pool_size");
    ASSERT_NE(field, Register::_s_field_map->end());
    ASSERT_STREQ(field->second.type, "int32_t");
    EXPECT_STREQ(field->second.defval, "2");
    EXPECT_FALSE(field->second.valmutable);

    const auto validator =
            RegisterConfValidator::_s_field_validator->find("lance_background_thread_pool_size");
    ASSERT_NE(validator, RegisterConfValidator::_s_field_validator->end());
    auto& value = *static_cast<int32_t*>(field->second.storage);
    const auto old_value = value;
    for (const int32_t size : {-1, 0}) {
        value = size;
        EXPECT_FALSE(validator->second()) << size;
    }
    for (const int32_t size : {1, 2, 8}) {
        value = size;
        EXPECT_TRUE(validator->second()) << size;
    }
    value = old_value;
}

} // namespace doris
