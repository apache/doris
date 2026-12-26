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
#include <unistd.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <ostream>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/status.h"
#include "gtest/gtest_pred_impl.h"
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
    ::doris::config::ConfigStorageTypeT<FIELD_TYPE, VALMUTABLE> FIELD_NAME;  \
    Register reg_##FIELD_NAME(#FIELD_TYPE, #FIELD_NAME, &(FIELD_NAME), FIELD_DEFAULT, VALMUTABLE)

// The tests register fields of their own and dump them. Each starts from an empty registry and no
// dump, and puts the process's back: config::init(nullptr, true) adds to a dump that is already
// there, so DumpAllConfigs printed UpdateConfigs' cfg_bool and cfg_bool_immutable when it ran
// second (GTEST_SHUFFLE).
class ConfigTest : public testing::Test {
    void SetUp() override {
        _saved_fields.swap(*config::Register::_s_field_map);
        if (config::RegisterConfValidator::_s_field_validator != nullptr) {
            _saved_validators.swap(*config::RegisterConfValidator::_s_field_validator);
        }
        if (config::RegisterConfUpdateCallback::_s_field_update_callback != nullptr) {
            _saved_update_callbacks.swap(
                    *config::RegisterConfUpdateCallback::_s_field_update_callback);
        }
        _saved_conf_map = std::exchange(config::full_conf_map, nullptr);
    }
    void TearDown() override {
        // config::init() allocates the dump with new.
        delete std::exchange(config::full_conf_map, _saved_conf_map);
        if (config::RegisterConfUpdateCallback::_s_field_update_callback != nullptr) {
            _saved_update_callbacks.swap(
                    *config::RegisterConfUpdateCallback::_s_field_update_callback);
        }
        if (config::RegisterConfValidator::_s_field_validator != nullptr) {
            _saved_validators.swap(*config::RegisterConfValidator::_s_field_validator);
        }
        _saved_fields.swap(*config::Register::_s_field_map);
    }

    std::map<std::string, config::Register::Field> _saved_fields;
    std::map<std::string, std::function<bool(const void*)>> _saved_validators;
    std::map<std::string, std::function<void(const void*, const void*)>> _saved_update_callbacks;
    std::map<std::string, std::string>* _saved_conf_map = nullptr;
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

TEST_F(ConfigTest, MutableStringConfigSemantics) {
    MutableStringConfig empty_cfg;
    EXPECT_TRUE(empty_cfg.empty());
    EXPECT_EQ(empty_cfg.get(), "");

    MutableStringConfig init_cfg("initial");
    EXPECT_FALSE(init_cfg.empty());
    EXPECT_EQ(init_cfg.get(), "initial");

    init_cfg.set("");
    EXPECT_TRUE(init_cfg.empty());
    EXPECT_EQ(init_cfg.get(), "");

    init_cfg = "cstr_value";
    EXPECT_FALSE(init_cfg.empty());
    EXPECT_EQ(init_cfg.get(), "cstr_value");

    init_cfg = static_cast<const char*>(nullptr);
    EXPECT_TRUE(init_cfg.empty());
    EXPECT_EQ(init_cfg.get(), "");

    init_cfg = std::string("streamed");
    std::ostringstream oss;
    oss << init_cfg;
    EXPECT_EQ(oss.str(), "streamed");

    init_cfg.clear();
    EXPECT_TRUE(init_cfg.empty());
    EXPECT_EQ(init_cfg.get(), "");

    DEFINE_CASE_FIELD(std::string, cfg_m_string, "init", true);
    ASSERT_TRUE(config::init(nullptr, true));
    EXPECT_FALSE(cfg_m_string.empty());
    EXPECT_EQ(cfg_m_string.get(), "init");

    ASSERT_TRUE(config::set_config("cfg_m_string", "").ok());
    EXPECT_TRUE(cfg_m_string.empty());
    EXPECT_EQ(cfg_m_string.get(), "");
    EXPECT_EQ((*config::full_conf_map)["cfg_m_string"], "");

    ASSERT_TRUE(config::set_config("cfg_m_string", "updated").ok());
    EXPECT_FALSE(cfg_m_string.empty());
    EXPECT_EQ(cfg_m_string.get(), "updated");
    EXPECT_EQ((*config::full_conf_map)["cfg_m_string"], "updated");
}

TEST_F(ConfigTest, AtomicAndMutableStringConcurrentReadWrite) {
    DEFINE_CASE_FIELD(bool, cfg_m_bool, "false", true);
    DEFINE_CASE_FIELD(int16_t, cfg_m_int16, "10", true);
    DEFINE_CASE_FIELD(int32_t, cfg_m_int32, "100", true);
    DEFINE_CASE_FIELD(int64_t, cfg_m_int64, "100000000000", true);
    DEFINE_CASE_FIELD(double, cfg_m_double, "1.25", true);
    DEFINE_CASE_FIELD(std::string, cfg_m_str, "", true);
    ASSERT_TRUE(config::init(nullptr, true));

    const std::string long_a(128, 'a');
    const std::string long_b(256, 'b');
    constexpr std::array<const char*, 3> kBoolVals = {"true", "false", "true"};
    constexpr std::array<const char*, 3> kInt16Vals = {"10", "20", "30"};
    constexpr std::array<const char*, 3> kInt32Vals = {"100", "200", "300"};
    constexpr std::array<const char*, 3> kInt64Vals = {"100000000000", "200000000000",
                                                       "300000000000"};
    constexpr std::array<const char*, 3> kDoubleVals = {"1.25", "2.5", "3.75"};
    const std::array<std::string, 3> str_vals = {"", long_a, long_b};

    auto check_snapshot = [&]() -> bool {
        (void)static_cast<bool>(cfg_m_bool);
        const int16_t v16 = cfg_m_int16.load();
        const int32_t v32 = cfg_m_int32;
        const int64_t v64 = cfg_m_int64.load();
        const double vd = cfg_m_double;
        (void)cfg_m_str.empty();
        const std::string vs = cfg_m_str.get();
        const bool ok16 = (v16 == 10 || v16 == 20 || v16 == 30);
        const bool ok32 = (v32 == 100 || v32 == 200 || v32 == 300);
        const bool ok64 = (v64 == 100000000000LL || v64 == 200000000000LL || v64 == 300000000000LL);
        const bool okd = (vd == 1.25 || vd == 2.5 || vd == 3.75);
        const bool oks = (vs.empty() || vs == long_a || vs == long_b);
        return ok16 && ok32 && ok64 && okd && oks;
    };

    std::atomic<bool> stop {false};
    std::atomic<int> unexpected_values {0};
    std::vector<std::thread> readers;
    for (int r = 0; r < 4; ++r) {
        readers.emplace_back([&] {
            while (!stop.load(std::memory_order_acquire)) {
                if (!check_snapshot()) {
                    unexpected_values.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    auto run_writer = [&](int id) {
        for (int i = 0; i < 150; ++i) {
            const size_t step = static_cast<size_t>((i + id) % 3);
            EXPECT_TRUE(config::set_config("cfg_m_bool", kBoolVals[step]).ok());
            EXPECT_TRUE(config::set_config("cfg_m_int16", kInt16Vals[step]).ok());
            EXPECT_TRUE(config::set_config("cfg_m_int32", kInt32Vals[step]).ok());
            EXPECT_TRUE(config::set_config("cfg_m_int64", kInt64Vals[step]).ok());
            EXPECT_TRUE(config::set_config("cfg_m_double", kDoubleVals[step]).ok());
            EXPECT_TRUE(config::set_config("cfg_m_str", str_vals[step]).ok());
        }
    };

    std::thread writer1(run_writer, 0);
    std::thread writer2(run_writer, 1);
    writer1.join();
    writer2.join();
    stop.store(true, std::memory_order_release);
    for (auto& t : readers) {
        t.join();
    }

    EXPECT_EQ(unexpected_values.load(), 0);
    EXPECT_EQ(cfg_m_str.empty(), cfg_m_str.get().empty());
}

TEST_F(ConfigTest, ValidateBeforePublishNeverExposesInvalidValue) {
    DEFINE_CASE_FIELD(int32_t, cfg_val_int, "100", true);
    DEFINE_CASE_FIELD(std::string, cfg_val_str, "good", true);
    ASSERT_TRUE(config::init(nullptr, true));

    std::promise<void> int_entered;
    std::promise<void> int_resume;
    auto int_resume_future = int_resume.get_future().share();
    bool pause_int = false;
    RegisterConfValidator reg_int_validator("cfg_val_int", [&](const void* new_ptr) -> bool {
        const int32_t candidate = *static_cast<const int32_t*>(new_ptr);
        if (pause_int) {
            int_entered.set_value();
            int_resume_future.wait();
        }
        return candidate > 0;
    });

    int int_callback_count = 0;
    int32_t int_callback_old = 0;
    int32_t int_callback_new = 0;
    RegisterConfUpdateCallback reg_int_cb(
            "cfg_val_int", [&](const void* old_ptr, const void* new_ptr) {
                int_callback_old = *static_cast<const int32_t*>(old_ptr);
                int_callback_new = *static_cast<const int32_t*>(new_ptr);
                int_callback_count++;
            });

    // Rejected scalar update must never expose candidate to concurrent readers.
    pause_int = true;
    Status rejected_int_status;
    std::thread writer_bad_int(
            [&] { rejected_int_status = config::set_config("cfg_val_int", "-1"); });
    int_entered.get_future().wait();
    EXPECT_EQ(cfg_val_int.load(), 100);
    EXPECT_EQ(config::full_conf_map->at("cfg_val_int"), "100");
    int_resume.set_value();
    writer_bad_int.join();
    EXPECT_FALSE(rejected_int_status.ok());
    EXPECT_EQ(cfg_val_int.load(), 100);
    EXPECT_EQ(int_callback_count, 0);

    // Accepted scalar update must still keep the old value until validation finishes.
    int_entered = std::promise<void>();
    int_resume = std::promise<void>();
    int_resume_future = int_resume.get_future().share();
    Status accepted_int_status;
    std::thread writer_good_int(
            [&] { accepted_int_status = config::set_config("cfg_val_int", "200"); });
    int_entered.get_future().wait();
    EXPECT_EQ(cfg_val_int.load(), 100);
    int_resume.set_value();
    writer_good_int.join();
    EXPECT_TRUE(accepted_int_status.ok()) << accepted_int_status;
    EXPECT_EQ(cfg_val_int.load(), 200);
    EXPECT_EQ(int_callback_count, 1);
    EXPECT_EQ(int_callback_old, 100);
    EXPECT_EQ(int_callback_new, 200);

    // Rejected string update must never expose candidate to concurrent readers.
    std::promise<void> str_entered;
    std::promise<void> str_resume;
    auto str_resume_future = str_resume.get_future().share();
    RegisterConfValidator reg_str_validator("cfg_val_str", [&](const void* new_ptr) -> bool {
        const auto& candidate = *static_cast<const std::string*>(new_ptr);
        str_entered.set_value();
        str_resume_future.wait();
        return candidate != "bad";
    });
    Status rejected_str_status;
    std::thread writer_bad_str(
            [&] { rejected_str_status = config::set_config("cfg_val_str", "bad"); });
    str_entered.get_future().wait();
    EXPECT_EQ(cfg_val_str.get(), "good");
    str_resume.set_value();
    writer_bad_str.join();
    EXPECT_FALSE(rejected_str_status.ok());
    EXPECT_EQ(cfg_val_str.get(), "good");
}

TEST_F(ConfigTest, PersistFailureNeverExposesUnpersistedValue) {
    DEFINE_CASE_FIELD(int32_t, cfg_persist_val, "42", true);
    ASSERT_TRUE(config::init(nullptr, true));

    int callback_count = 0;
    RegisterConfUpdateCallback reg_cb("cfg_persist_val",
                                      [&](const void*, const void*) { callback_count++; });

    const std::string saved_custom_dir = config::custom_config_dir;
    Defer restore_custom_dir([&] { config::custom_config_dir = saved_custom_dir; });
    config::custom_config_dir = "/dev/null";

    std::atomic<bool> stop {false};
    std::atomic<bool> saw_unpersisted {false};
    std::thread reader([&] {
        while (!stop.load(std::memory_order_acquire)) {
            if (cfg_persist_val.load() != 42) {
                saw_unpersisted.store(true, std::memory_order_relaxed);
            }
        }
    });

    for (int i = 0; i < 20; ++i) {
        Status st = config::set_config("cfg_persist_val", "99", true);
        EXPECT_FALSE(st.ok());
    }
    stop.store(true, std::memory_order_release);
    reader.join();

    EXPECT_FALSE(saw_unpersisted.load());
    EXPECT_EQ(cfg_persist_val.load(), 42);
    EXPECT_EQ(config::full_conf_map->at("cfg_persist_val"), "42");
    EXPECT_EQ(callback_count, 0);
}

TEST_F(ConfigTest, InitValidatesBeforePublishing) {
    DEFINE_CASE_FIELD(int32_t, cfg_init_int, "10", true);
    DEFINE_CASE_FIELD(std::string, cfg_init_str, "ok", true);
    ASSERT_TRUE(config::init(nullptr, true));

    int32_t observed_int_in_validator = 0;
    RegisterConfValidator reg_int("cfg_init_int", [&](const void* new_ptr) -> bool {
        observed_int_in_validator = cfg_init_int.load();
        return *static_cast<const int32_t*>(new_ptr) > 0;
    });
    std::string observed_str_in_validator;
    RegisterConfValidator reg_str("cfg_init_str", [&](const void* new_ptr) -> bool {
        observed_str_in_validator = cfg_init_str.get();
        return *static_cast<const std::string*>(new_ptr) != "invalid";
    });

    const std::filesystem::path dir =
            std::filesystem::path("./ut_dir") /
            ("config_test_init_" + std::to_string(static_cast<long>(getpid())));
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
    ASSERT_TRUE(std::filesystem::create_directories(dir, ec)) << ec.message();
    const std::string saved_custom_conf_path = config::get_custom_conf_path();
    Defer cleanup([&] {
        config::set_custom_conf_path(saved_custom_conf_path);
        std::error_code cleanup_ec;
        std::filesystem::remove_all(dir, cleanup_ec);
    });

    const std::filesystem::path conf_file = dir / "be.conf";
    {
        std::ofstream out(conf_file);
        out << "cfg_init_int = -5\n";
    }
    EXPECT_FALSE(config::init(conf_file.c_str(), false, true, false));
    EXPECT_EQ(observed_int_in_validator, 10);
    EXPECT_EQ(cfg_init_int.load(), 10);

    {
        std::ofstream out(conf_file);
        out << "cfg_init_str = invalid\n";
    }
    EXPECT_FALSE(config::init(conf_file.c_str(), false, true, false));
    EXPECT_EQ(observed_str_in_validator, "ok");
    EXPECT_EQ(cfg_init_str.get(), "ok");

    {
        std::ofstream out(conf_file);
        out << "cfg_init_int = 25\ncfg_init_str = updated\n";
    }
    EXPECT_TRUE(config::init(conf_file.c_str(), false, true, false));
    EXPECT_EQ(observed_int_in_validator, 10);
    EXPECT_EQ(observed_str_in_validator, "ok");
    EXPECT_EQ(cfg_init_int.load(), 25);
    EXPECT_EQ(cfg_init_str.get(), "updated");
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
