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

#include "common/config.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <cstdint>
#include <fstream>
#include <map>
#include <ostream>
#include <string>
#include <utility>

#include "common/status.h"
#include "gtest/gtest_pred_impl.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {
using namespace config;

// DEFINE_FIELD for the body of a case. DEFINE_FIELD declares a function-local static Register,
// which registers the field only the first time the body runs, with the address of that run's
// local variable: when a case ran a second time in the process (GTEST_REPEAT=2), nothing was
// registered, config::init() set nothing, and the case read uninitialized locals. This Register is
// an ordinary local, so every run registers the field, into the registry SetUp installed. The
// type string is the one DEFINE_FIELD uses for the same type.
#define DEFINE_CASE_FIELD(FIELD_TYPE, FIELD_NAME, FIELD_DEFAULT, VALMUTABLE) \
    FIELD_TYPE FIELD_NAME;                                                   \
    Register reg_##FIELD_NAME(#FIELD_TYPE, #FIELD_NAME, &(FIELD_NAME), FIELD_DEFAULT, VALMUTABLE)

// The tests register fields of their own and dump them. Each starts from an empty registry and no
// dump, and puts the process's back: config::init(nullptr, true) adds to a dump that is already
// there, so DumpAllConfigs printed UpdateConfigs' cfg_bool and cfg_bool_immutable when it ran
// second (GTEST_SHUFFLE).
class ConfigTest : public testing::Test {
    void SetUp() override {
        _saved_fields.swap(*config::Register::_s_field_map);
        _saved_conf_map = std::exchange(config::full_conf_map, nullptr);
    }
    void TearDown() override {
        // config::init() allocates the dump with new.
        delete std::exchange(config::full_conf_map, _saved_conf_map);
        _saved_fields.swap(*config::Register::_s_field_map);
    }

    std::map<std::string, config::Register::Field> _saved_fields;
    std::map<std::string, std::string>* _saved_conf_map = nullptr;

protected:
    // Let init() load one production field without resetting unrelated configuration.
    void include_registered_field(const char* key) {
        config::Register::_s_field_map->emplace(key, _saved_fields.at(key));
    }
};

TEST_F(ConfigTest, DumpAllConfigs) {
    DEFINE_CASE_FIELD(bool, cfg_bool_false, "false", false);
    DEFINE_CASE_FIELD(bool, cfg_bool_true, "true", false);
    DEFINE_CASE_FIELD(double, cfg_double, "123.456", false);
    DEFINE_CASE_FIELD(int16_t, cfg_int16_t, "2561", false);
    DEFINE_CASE_FIELD(int32_t, cfg_int32_t, "65536123", false);
    DEFINE_CASE_FIELD(int64_t, cfg_int64_t, "4294967296123", false);
    DEFINE_CASE_FIELD(std::string, cfg_std_string, "doris_config_test_string", false);
    DEFINE_CASE_FIELD(std::vector<bool>, cfg_std_vector_bool, "true,false,true", false);
    DEFINE_CASE_FIELD(std::vector<double>, cfg_std_vector_double, "123.456,123.4567,123.45678",
                      false);
    DEFINE_CASE_FIELD(std::vector<int16_t>, cfg_std_vector_int16_t, "2561,2562,2563", false);
    DEFINE_CASE_FIELD(std::vector<int32_t>, cfg_std_vector_int32_t, "65536123,65536234,65536345",
                      false);
    DEFINE_CASE_FIELD(std::vector<int64_t>, cfg_std_vector_int64_t,
                      "4294967296123,4294967296234,4294967296345", false);
    DEFINE_CASE_FIELD(std::vector<std::string>, cfg_std_vector_std_string,
                      "doris,config,test,string", false);

    EXPECT_TRUE(config::init(nullptr, true));
    std::stringstream ss;
    for (const auto& it : *(config::full_conf_map)) {
        ss << it.first << "=" << it.second << std::endl;
    }
    EXPECT_EQ(
            "cfg_bool_false=0\ncfg_bool_true=1\ncfg_double=123.456\ncfg_int16_t=2561\ncfg_int32_t="
            "65536123\ncfg_int64_t=4294967296123\ncfg_std_string=doris_config_test_string\ncfg_std_"
            "vector_bool=1, 0, 1\ncfg_std_vector_double=123.456, 123.457, "
            "123.457\ncfg_std_vector_int16_t=2561, 2562, 2563\ncfg_std_vector_int32_t=65536123, "
            "65536234, 65536345\ncfg_std_vector_int64_t=4294967296123, 4294967296234, "
            "4294967296345\ncfg_std_vector_std_string=doris, config, test, string\n",
            ss.str());
}

TEST_F(ConfigTest, UpdateConfigs) {
    DEFINE_CASE_FIELD(bool, cfg_bool_immutable, "true", false);
    DEFINE_CASE_FIELD(bool, cfg_bool, "false", true);
    DEFINE_CASE_FIELD(double, cfg_double, "123.456", true);
    DEFINE_CASE_FIELD(int16_t, cfg_int16_t, "2561", true);
    DEFINE_CASE_FIELD(int32_t, cfg_int32_t, "65536123", true);
    DEFINE_CASE_FIELD(int64_t, cfg_int64_t, "4294967296123", true);
    DEFINE_CASE_FIELD(std::string, cfg_std_string, "doris_config_test_string", false);

    EXPECT_TRUE(config::init(nullptr, true));

    // bool
    EXPECT_FALSE(cfg_bool);
    EXPECT_TRUE(config::set_config("cfg_bool", "true").ok());
    EXPECT_TRUE(cfg_bool);

    // double
    EXPECT_EQ(cfg_double, 123.456);
    EXPECT_TRUE(config::set_config("cfg_double", "654.321").ok());
    EXPECT_EQ(cfg_double, 654.321);

    // int16
    EXPECT_EQ(cfg_int16_t, 2561);
    EXPECT_TRUE(config::set_config("cfg_int16_t", "2562").ok());
    EXPECT_EQ(cfg_int16_t, 2562);

    // int32
    EXPECT_EQ(cfg_int32_t, 65536123);
    EXPECT_TRUE(config::set_config("cfg_int32_t", "65536124").ok());
    EXPECT_EQ(cfg_int32_t, 65536124);

    // int64
    EXPECT_EQ(cfg_int64_t, 4294967296123);
    EXPECT_TRUE(config::set_config("cfg_int64_t", "4294967296124").ok());
    EXPECT_EQ(cfg_int64_t, 4294967296124);

    // not exist
    Status s = config::set_config("cfg_not_exist", "123");
    EXPECT_FALSE(s.ok());
    EXPECT_TRUE(s.to_string().find("[NOT_FOUND]") != std::string::npos);
    EXPECT_TRUE(s.to_string().find("'cfg_not_exist' is not found") != std::string::npos);

    // immutable
    EXPECT_TRUE(cfg_bool_immutable);
    s = config::set_config("cfg_bool_immutable", "false");
    EXPECT_FALSE(s.ok());
    EXPECT_TRUE(s.to_string().find("NOT_IMPLEMENTED_ERROR") != std::string::npos);
    EXPECT_TRUE(s.to_string().find("'cfg_bool_immutable' is not support to modify") !=
                std::string::npos);
    EXPECT_TRUE(cfg_bool_immutable);

    // convert error
    s = config::set_config("cfg_bool", "falseeee");
    EXPECT_FALSE(s.ok());
    EXPECT_TRUE(s.to_string().find("INVALID_ARGUMENT") != std::string::npos);
    EXPECT_TRUE(s.to_string().find("convert 'falseeee' as bool failed") != std::string::npos);
    EXPECT_TRUE(cfg_bool);

    s = config::set_config("cfg_double", "");
    EXPECT_FALSE(s.ok());
    EXPECT_TRUE(s.to_string().find("INVALID_ARGUMENT") != std::string::npos);
    EXPECT_TRUE(s.to_string().find("convert '' as double failed") != std::string::npos);
    EXPECT_EQ(cfg_double, 654.321);

    // convert error
    s = config::set_config("cfg_int32_t", "4294967296124");
    EXPECT_FALSE(s.ok());
    EXPECT_TRUE(s.to_string().find("INVALID_ARGUMENT") != std::string::npos);
    EXPECT_TRUE(s.to_string().find("convert '4294967296124' as int32_t failed") !=
                std::string::npos);
    EXPECT_EQ(cfg_int32_t, 65536124);

    // not support
    s = config::set_config("cfg_std_string", "test");
    EXPECT_FALSE(s.ok());
    EXPECT_TRUE(s.to_string().find("NOT_IMPLEMENTED_ERROR") != std::string::npos);
    EXPECT_TRUE(s.to_string().find("'cfg_std_string' is not support to modify") !=
                std::string::npos);
    EXPECT_EQ(cfg_std_string, "doris_config_test_string");
}

TEST_F(ConfigTest, ResidentReadSwitchPublishesStartupAndRuntimeValues) {
    const char* key = "enable_file_cache_io_adaptor_resident_read";
    include_registered_field(key);
    test::expect_config_change(config::enable_file_cache_io_adaptor_resident_read);
    const auto saved_path = config::get_custom_conf_path();
    Defer restore_path {[&] { config::set_custom_conf_path(saved_path); }};

    ASSERT_TRUE(config::set_config(key, "true", false).ok());
    EXPECT_TRUE(config::get_enable_file_cache_io_adaptor_resident_read());

    // Startup/custom configuration is published even though init() does not invoke the
    // ordinary runtime callback. Only this production field is in the test registry.
    test::ScopedTempDirectory temp("resident_read_switch");
    const auto path = temp.path() / "be_custom.conf";
    std::ofstream(path) << key << "=false\n";
    ASSERT_TRUE(config::init(path.c_str(), false, true, false));
    EXPECT_FALSE(config::get_enable_file_cache_io_adaptor_resident_read());

    EXPECT_FALSE(config::set_config(key, "invalid", false).ok());
    EXPECT_FALSE(config::get_enable_file_cache_io_adaptor_resident_read());
    ASSERT_TRUE(config::set_config(key, "true", false).ok());
    EXPECT_TRUE(config::get_enable_file_cache_io_adaptor_resident_read());
}

TEST_F(ConfigTest, FileReaderCacheCapacityPublishesStartupAndEffectiveLimit) {
    const char* key = "file_cache_max_file_reader_cache_size";
    include_registered_field(key);
    test::expect_config_change(config::file_cache_max_file_reader_cache_size);
    const auto saved_path = config::get_custom_conf_path();
    Defer restore_path {[&] { config::set_custom_conf_path(saved_path); }};
    test::ScopedTempDirectory temp("reader_cache_capacity");
    const auto path = temp.path() / "be_custom.conf";
    std::ofstream(path) << key << "=123\n";
    ASSERT_TRUE(config::init(path.c_str(), false, true, false));
    EXPECT_EQ(config::get_file_cache_max_file_reader_cache_size(), 123);
    // ExecEnv passes the RLIMIT_NOFILE-clamped capacity to this startup setter.
    config::set_file_cache_max_file_reader_cache_size_at_startup(17);
    EXPECT_EQ(config::file_cache_max_file_reader_cache_size, 17);
    EXPECT_EQ(config::get_file_cache_max_file_reader_cache_size(), 17);
    EXPECT_FALSE(config::set_config(key, "-1", false).ok());
    EXPECT_EQ(config::get_file_cache_max_file_reader_cache_size(), 17);
    ASSERT_TRUE(config::set_config(key, "0", false).ok());
    EXPECT_EQ(config::get_file_cache_max_file_reader_cache_size(), 0);
}

constexpr int64_t kMiB = 1024 * 1024;

DORIS_TEST_CONFIG(S3WriteBufferConfigTest, ValidateRuntimeUpdates) {
    config::enable_file_cache = true;
    config::file_cache_each_block_size = kMiB;
}

TEST(S3WriteBufferConfigTest, ValidateRuntimeUpdates) {
    test::expect_config_change(config::s3_write_buffer_size);
    ASSERT_TRUE(config::set_config("s3_write_buffer_size", "8388608").ok());
    EXPECT_EQ(config::s3_write_buffer_size, 8 * kMiB);

    const int64_t invalid_sizes[] = {-1, 0, kMiB / 2, 5 * kMiB + kMiB / 2};
    for (const auto size : invalid_sizes) {
        const auto status = config::set_config("s3_write_buffer_size", std::to_string(size));
        EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
        EXPECT_EQ(config::s3_write_buffer_size, 8 * kMiB);
    }

    // Reject upload buffers smaller than one cache block.
    test::set_config(config::file_cache_each_block_size, 8 * kMiB);
    EXPECT_TRUE(config::set_config("s3_write_buffer_size", "4194304")
                        .is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_EQ(config::s3_write_buffer_size, 8 * kMiB);
    ASSERT_TRUE(config::set_config("s3_write_buffer_size", "16777216").ok());
    EXPECT_EQ(config::s3_write_buffer_size, 16 * kMiB);

    // Reject an invalid block size before evaluating the modulo operation.
    test::set_config(config::file_cache_each_block_size, 0);
    EXPECT_TRUE(config::set_config("s3_write_buffer_size", "8388608")
                        .is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_EQ(config::s3_write_buffer_size, 16 * kMiB);

    // Preserve the existing behavior when File Cache is disabled.
    test::set_config(config::enable_file_cache, false);
    test::set_config(config::file_cache_each_block_size, kMiB);
    ASSERT_TRUE(config::set_config("s3_write_buffer_size", "5767168").ok());
    EXPECT_EQ(config::s3_write_buffer_size, 5 * kMiB + kMiB / 2);
}

} // namespace doris
