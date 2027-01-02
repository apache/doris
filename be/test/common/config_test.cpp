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

#include <gtest/gtest.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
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
#include "cpp/sync_point.h"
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

    // Sparse full_conf_map insertion path (staged node_type extraction).
    config::full_conf_map->erase("cfg_m_string");
    ASSERT_TRUE(config::set_config("cfg_m_string", "reinserted").ok());
    EXPECT_EQ(cfg_m_string.get(), "reinserted");
    EXPECT_EQ(config::full_conf_map->at("cfg_m_string"), "reinserted");
}

namespace config_test_detail {

struct ConcurrentConfigRefs {
    AtomicConfig<bool>& m_bool;
    AtomicConfig<int16_t>& m_int16;
    AtomicConfig<int32_t>& m_int32;
    AtomicConfig<int64_t>& m_int64;
    AtomicConfig<double>& m_double;
    MutableStringConfig& m_str;
    std::string long_a = std::string(128, 'a');
    std::string long_b = std::string(256, 'b');
    std::array<std::string, 3> str_vals = {"", long_a, long_b};

    bool check_snapshot(int32_t* out_v32, std::string* out_vs) const {
        (void)static_cast<bool>(m_bool);
        const int16_t v16 = m_int16.load();
        const int32_t v32 = m_int32;
        const int64_t v64 = m_int64.load();
        const double vd = m_double;
        (void)m_str.empty();
        std::string vs = m_str.get();
        const bool ok16 = (v16 == 10 || v16 == 20 || v16 == 30);
        const bool ok32 = (v32 == 100 || v32 == 200 || v32 == 300);
        const bool ok64 = (v64 == 100000000000LL || v64 == 200000000000LL || v64 == 300000000000LL);
        const bool okd = (vd == 1.25 || vd == 2.5 || vd == 3.75);
        const bool oks = (vs.empty() || vs == long_a || vs == long_b);
        *out_v32 = v32;
        *out_vs = std::move(vs);
        return ok16 && ok32 && ok64 && okd && oks;
    }

    void write_step(size_t step) const {
        static constexpr std::array<const char*, 3> kBoolVals = {"true", "false", "true"};
        static constexpr std::array<const char*, 3> kInt16Vals = {"10", "20", "30"};
        static constexpr std::array<const char*, 3> kInt32Vals = {"100", "200", "300"};
        static constexpr std::array<const char*, 3> kInt64Vals = {"100000000000", "200000000000",
                                                                  "300000000000"};
        static constexpr std::array<const char*, 3> kDoubleVals = {"1.25", "2.5", "3.75"};
        EXPECT_TRUE(config::set_config("cfg_m_bool", kBoolVals[step]).ok());
        EXPECT_TRUE(config::set_config("cfg_m_int16", kInt16Vals[step]).ok());
        EXPECT_TRUE(config::set_config("cfg_m_int32", kInt32Vals[step]).ok());
        EXPECT_TRUE(config::set_config("cfg_m_int64", kInt64Vals[step]).ok());
        EXPECT_TRUE(config::set_config("cfg_m_double", kDoubleVals[step]).ok());
        EXPECT_TRUE(config::set_config("cfg_m_str", str_vals[step]).ok());
    }
};

struct BlockingValidatorGate {
    static constexpr auto kTimeout = std::chrono::seconds(10);
    std::promise<void> entered;
    std::promise<void> resume;
    std::shared_future<void> resume_future = resume.get_future().share();
    std::atomic<bool> entered_once {false};
    std::atomic<bool> resumed {false};

    void enter_and_wait() {
        if (!entered_once.exchange(true)) {
            entered.set_value();
        }
        EXPECT_EQ(resume_future.wait_for(kTimeout), std::future_status::ready);
    }

    void release() {
        if (!resumed.exchange(true)) {
            resume.set_value();
        }
    }

    void reset() {
        entered = std::promise<void>();
        resume = std::promise<void>();
        resume_future = resume.get_future().share();
        entered_once.store(false);
        resumed.store(false);
    }
};

template <typename InspectWhileBlocked>
void run_gated_set_config(BlockingValidatorGate* gate, const char* field, const char* value,
                          Status* out_status, InspectWhileBlocked&& inspect) {
    auto entered_future = gate->entered.get_future();
    std::thread writer([&] { *out_status = config::set_config(field, value); });
    Defer join_writer([&] {
        gate->release();
        if (writer.joinable()) {
            writer.join();
        }
    });
    ASSERT_EQ(entered_future.wait_for(BlockingValidatorGate::kTimeout), std::future_status::ready);
    inspect();
    gate->release();
    writer.join();
}

void verify_sync_file_on_close_enable(SyncPoint* sp) {
    std::atomic<int> file_sync_calls {0};
    std::atomic<int> dir_sync_calls {0};
    std::atomic<bool> live_during_file_sync {true};
    std::atomic<bool> live_during_dir_sync {true};
    SyncPoint::CallbackGuard sync_guard;
    SyncPoint::CallbackGuard dir_sync_guard;
    sp->set_call_back(
            "LocalFileWriter::_sync_file_data",
            [&](auto&&) {
                live_during_file_sync.store(config::sync_file_on_close.load(),
                                            std::memory_order_relaxed);
                file_sync_calls.fetch_add(1, std::memory_order_relaxed);
            },
            &sync_guard);
    sp->set_call_back(
            "sync_dir",
            [&](auto&&) {
                live_during_dir_sync.store(config::sync_file_on_close.load(),
                                           std::memory_order_relaxed);
                dir_sync_calls.fetch_add(1, std::memory_order_relaxed);
            },
            &dir_sync_guard);
    ASSERT_TRUE(config::set_config("sync_file_on_close", "true", true).ok());
    EXPECT_GT(file_sync_calls.load(), 0);
    EXPECT_GT(dir_sync_calls.load(), 0);
    EXPECT_FALSE(live_during_file_sync.load());
    EXPECT_FALSE(live_during_dir_sync.load());
    EXPECT_TRUE(config::sync_file_on_close.load());
}

void verify_sync_file_on_close_disable(SyncPoint* sp) {
    std::atomic<int> file_sync_calls {0};
    std::atomic<int> dir_sync_calls {0};
    SyncPoint::CallbackGuard sync_guard;
    SyncPoint::CallbackGuard dir_sync_guard;
    sp->set_call_back(
            "LocalFileWriter::_sync_file_data",
            [&](auto&& values) {
                file_sync_calls.fetch_add(1, std::memory_order_relaxed);
                auto* pair = try_any_cast<std::pair<Status, bool>*>(values.back());
                pair->second = true;
            },
            &sync_guard);
    sp->set_call_back(
            "sync_dir",
            [&](auto&& values) {
                dir_sync_calls.fetch_add(1, std::memory_order_relaxed);
                auto* pair = try_any_cast<std::pair<Status, bool>*>(values.back());
                pair->second = true;
            },
            &dir_sync_guard);
    ASSERT_TRUE(config::set_config("sync_file_on_close", "false", true).ok());
    EXPECT_EQ(file_sync_calls.load(), 0);
    EXPECT_EQ(dir_sync_calls.load(), 0);
    EXPECT_FALSE(config::sync_file_on_close.load());
}

} // namespace config_test_detail

TEST_F(ConfigTest, AtomicAndMutableStringConcurrentReadWrite) {
    DEFINE_CASE_FIELD(bool, cfg_m_bool, "false", true);
    DEFINE_CASE_FIELD(int16_t, cfg_m_int16, "10", true);
    DEFINE_CASE_FIELD(int32_t, cfg_m_int32, "100", true);
    DEFINE_CASE_FIELD(int64_t, cfg_m_int64, "100000000000", true);
    DEFINE_CASE_FIELD(double, cfg_m_double, "1.25", true);
    DEFINE_CASE_FIELD(std::string, cfg_m_str, "", true);
    ASSERT_TRUE(config::init(nullptr, true));

    config_test_detail::ConcurrentConfigRefs refs {cfg_m_bool,  cfg_m_int16,  cfg_m_int32,
                                                   cfg_m_int64, cfg_m_double, cfg_m_str};

    constexpr int kNumReaders = 4;
    std::atomic<bool> stop {false};
    std::atomic<int> readers_ready {0};
    std::atomic<int64_t> total_samples {0};
    std::atomic<int64_t> observed_changes {0};
    std::atomic<int> unexpected_values {0};
    std::vector<std::thread> readers;
    Defer join_readers([&] {
        stop.store(true, std::memory_order_release);
        for (auto& t : readers) {
            if (t.joinable()) {
                t.join();
            }
        }
    });
    for (int r = 0; r < kNumReaders; ++r) {
        readers.emplace_back([&] {
            int32_t prev_v32 = 0;
            std::string prev_vs;
            if (!refs.check_snapshot(&prev_v32, &prev_vs)) {
                unexpected_values.fetch_add(1, std::memory_order_relaxed);
            }
            total_samples.fetch_add(1, std::memory_order_relaxed);
            readers_ready.fetch_add(1, std::memory_order_release);
            while (!stop.load(std::memory_order_acquire)) {
                int32_t v32 = 0;
                std::string vs;
                if (!refs.check_snapshot(&v32, &vs)) {
                    unexpected_values.fetch_add(1, std::memory_order_relaxed);
                }
                total_samples.fetch_add(1, std::memory_order_relaxed);
                if (v32 != prev_v32 || vs != prev_vs) {
                    observed_changes.fetch_add(1, std::memory_order_relaxed);
                    prev_v32 = v32;
                    prev_vs = std::move(vs);
                }
            }
        });
    }

    const auto ready_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (readers_ready.load(std::memory_order_acquire) < kNumReaders &&
           std::chrono::steady_clock::now() < ready_deadline) {
        std::this_thread::yield();
    }
    ASSERT_EQ(readers_ready.load(std::memory_order_acquire), kNumReaders);

    const auto write_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    auto run_writer = [&](int id) {
        for (int i = 0; i < 150 || (observed_changes.load(std::memory_order_relaxed) == 0 &&
                                    std::chrono::steady_clock::now() < write_deadline);
             ++i) {
            if (i >= 150) {
                std::this_thread::yield();
            }
            const auto step = static_cast<size_t>((i + id) % 3);
            refs.write_step(step);
        }
    };
    std::thread w0(run_writer, 0);
    std::thread w1(run_writer, 1);
    w0.join();
    w1.join();

    stop.store(true, std::memory_order_release);
    for (auto& t : readers) {
        t.join();
    }
    EXPECT_EQ(unexpected_values.load(std::memory_order_relaxed), 0);
    EXPECT_GT(total_samples.load(std::memory_order_relaxed), 0);
    EXPECT_GT(observed_changes.load(std::memory_order_relaxed), 0);
}

TEST_F(ConfigTest, ValidateBeforePublishNeverExposesInvalidValue) {
    DEFINE_CASE_FIELD(int32_t, cfg_val_int, "100", true);
    DEFINE_CASE_FIELD(std::string, cfg_val_str, "good", true);
    ASSERT_TRUE(config::init(nullptr, true));

    config_test_detail::BlockingValidatorGate int_gate;
    RegisterConfValidator reg_int_validator("cfg_val_int", [&](const void* new_ptr) -> bool {
        const int32_t candidate = *static_cast<const int32_t*>(new_ptr);
        int_gate.enter_and_wait();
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
    Status rejected_int_status;
    ASSERT_NO_FATAL_FAILURE(config_test_detail::run_gated_set_config(
            &int_gate, "cfg_val_int", "-1", &rejected_int_status, [&] {
                EXPECT_EQ(cfg_val_int.load(), 100);
                EXPECT_EQ(config::full_conf_map->at("cfg_val_int"), "100");
            }));
    EXPECT_FALSE(rejected_int_status.ok());
    EXPECT_EQ(cfg_val_int.load(), 100);
    EXPECT_EQ(int_callback_count, 0);

    // Accepted scalar update must still keep the old value until validation finishes.
    int_gate.reset();
    Status accepted_int_status;
    ASSERT_NO_FATAL_FAILURE(config_test_detail::run_gated_set_config(
            &int_gate, "cfg_val_int", "200", &accepted_int_status,
            [&] { EXPECT_EQ(cfg_val_int.load(), 100); }));
    EXPECT_TRUE(accepted_int_status.ok()) << accepted_int_status;
    EXPECT_EQ(cfg_val_int.load(), 200);
    EXPECT_EQ(int_callback_count, 1);
    EXPECT_EQ(int_callback_old, 100);
    EXPECT_EQ(int_callback_new, 200);

    // Rejected string update must never expose candidate to concurrent readers.
    config_test_detail::BlockingValidatorGate str_gate;
    RegisterConfValidator reg_str_validator("cfg_val_str", [&](const void* new_ptr) -> bool {
        const auto& candidate = *static_cast<const std::string*>(new_ptr);
        str_gate.enter_and_wait();
        return candidate != "bad";
    });
    Status rejected_str_status;
    ASSERT_NO_FATAL_FAILURE(config_test_detail::run_gated_set_config(
            &str_gate, "cfg_val_str", "bad", &rejected_str_status,
            [&] { EXPECT_EQ(cfg_val_str.get(), "good"); }));
    EXPECT_FALSE(rejected_str_status.ok());
    EXPECT_EQ(cfg_val_str.get(), "good");
}

DORIS_TEST_CONFIG(ConfigTest, PersistFailureNeverExposesUnpersistedValue) {
    config::custom_config_dir = "/dev/null";
}

TEST_F(ConfigTest, PersistFailureNeverExposesUnpersistedValue) {
    DEFINE_CASE_FIELD(int32_t, cfg_persist_val, "42", true);
    ASSERT_TRUE(config::init(nullptr, true));

    int callback_count = 0;
    RegisterConfUpdateCallback reg_cb("cfg_persist_val",
                                      [&](const void*, const void*) { callback_count++; });

    constexpr auto kTimeout = std::chrono::seconds(10);
    auto* sp = SyncPoint::get_instance();
    const bool sp_was_enabled = sp->get_enable();
    sp->enable_processing();
    Defer restore_sp([&] {
        if (!sp_was_enabled) {
            sp->disable_processing();
        }
    });

    std::promise<void> persist_entered;
    auto persist_entered_future = persist_entered.get_future();
    std::promise<void> persist_resume;
    auto persist_resume_future = persist_resume.get_future().share();
    std::atomic<bool> entered_once {false};
    std::atomic<bool> resumed {false};
    auto release_persist = [&] {
        if (!resumed.exchange(true)) {
            persist_resume.set_value();
        }
    };

    SyncPoint::CallbackGuard create_guard;
    sp->set_call_back(
            "LocalFileSystem::create_file_impl",
            [&](auto&& values) {
                if (!entered_once.exchange(true)) {
                    persist_entered.set_value();
                    EXPECT_EQ(persist_resume_future.wait_for(kTimeout), std::future_status::ready);
                }
                auto* pair = try_any_cast<std::pair<Status, bool>*>(values.back());
                pair->second = true;
            },
            &create_guard);

    Status persist_status;
    std::thread writer([&] { persist_status = config::set_config("cfg_persist_val", "99", true); });
    Defer join_writer([&] {
        release_persist();
        if (writer.joinable()) {
            writer.join();
        }
    });

    ASSERT_EQ(persist_entered_future.wait_for(kTimeout), std::future_status::ready);
    // While persistence is actively in progress, the unpersisted candidate must not be visible.
    EXPECT_EQ(cfg_persist_val.load(), 42);
    EXPECT_EQ(config::full_conf_map->at("cfg_persist_val"), "42");

    release_persist();
    writer.join();

    EXPECT_FALSE(persist_status.ok());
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

    observed_int_in_validator = -1;
    observed_str_in_validator.clear();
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

DORIS_TEST_CONFIG(S3WriteBufferConfigTest, RejectedReloadPreservesEarlierValidFields) {
    config::enable_file_cache = true;
    config::file_cache_each_block_size = kMiB;
}

TEST(S3WriteBufferConfigTest, RejectedReloadPreservesEarlierValidFields) {
    const double orig_ratio = config::inverted_index_candidate_pushdown_ratio.load();
    const int32_t orig_pool_size = config::lookup_connection_cache_block_pool_size.load();
    const int64_t orig_s3_buf = config::s3_write_buffer_size.load();
    const std::string orig_ratio_str = "orig_ratio";
    const std::string orig_pool_str = "orig_pool";
    std::map<std::string, std::string> conf_map {
            {"inverted_index_candidate_pushdown_ratio", orig_ratio_str},
            {"lookup_connection_cache_block_pool_size", orig_pool_str},
    };
    auto* saved_conf_map = std::exchange(config::full_conf_map, &conf_map);
    Defer restore_conf_map([&] { config::full_conf_map = saved_conf_map; });

    const std::filesystem::path dir =
            std::filesystem::path("./ut_dir") /
            ("config_reload_atomic_" + std::to_string(static_cast<long>(getpid())));
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
    ASSERT_TRUE(std::filesystem::create_directories(dir, ec)) << ec.message();
    const std::string saved_custom_conf_path = config::get_custom_conf_path();
    Defer cleanup([&] {
        config::set_custom_conf_path(saved_custom_conf_path);
        std::error_code cleanup_ec;
        std::filesystem::remove_all(dir, cleanup_ec);
    });

    const std::filesystem::path conf_file = dir / "be_custom.conf";
    {
        std::ofstream out(conf_file);
        out << "inverted_index_candidate_pushdown_ratio = 0.9\n"
            << "lookup_connection_cache_block_pool_size = 8\n"
            << "s3_write_buffer_size = 5767168\n";
    }
    EXPECT_FALSE(config::init(conf_file.c_str(), true, true, false));
    EXPECT_DOUBLE_EQ(config::inverted_index_candidate_pushdown_ratio.load(), orig_ratio);
    EXPECT_EQ(config::lookup_connection_cache_block_pool_size.load(), orig_pool_size);
    EXPECT_EQ(config::s3_write_buffer_size.load(), orig_s3_buf);
    EXPECT_EQ(config::full_conf_map->at("inverted_index_candidate_pushdown_ratio"), orig_ratio_str);
    EXPECT_EQ(config::full_conf_map->at("lookup_connection_cache_block_pool_size"), orig_pool_str);
    EXPECT_EQ(config::get_custom_conf_path(), saved_custom_conf_path);

    // Staged enable_file_cache + file_cache_each_block_size must reject a buffer smaller than the
    // staged block size even when live enable_file_cache is false, preserving both live fields.
    test::set_config(config::enable_file_cache, false);
    test::set_config(config::file_cache_each_block_size, kMiB);
    {
        std::ofstream out(conf_file);
        out << "enable_file_cache = true\n"
            << "file_cache_each_block_size = 8388608\n"
            << "s3_write_buffer_size = 4194304\n";
    }
    EXPECT_FALSE(config::init(conf_file.c_str(), true, true, false));
    EXPECT_FALSE(config::enable_file_cache);
    EXPECT_EQ(config::file_cache_each_block_size, kMiB);
    EXPECT_EQ(config::s3_write_buffer_size.load(), orig_s3_buf);

    // Staged file_cache_each_block_size must also allow a buffer aligned to the new block size
    // even when it is unaligned with the old live block size.
    test::set_config(config::enable_file_cache, true);
    test::set_config(config::file_cache_each_block_size, 8 * kMiB);
    test::set_config(config::s3_write_buffer_size, 8 * kMiB);
    test::expect_config_change(config::file_cache_each_block_size);
    test::expect_config_change(config::s3_write_buffer_size);
    {
        std::ofstream out(conf_file);
        out << "file_cache_each_block_size = 2097152\n"
            << "s3_write_buffer_size = 6291456\n";
    }
    EXPECT_TRUE(config::init(conf_file.c_str(), true, true, false));
    EXPECT_EQ(config::file_cache_each_block_size, 2 * kMiB);
    EXPECT_EQ(config::s3_write_buffer_size.load(), 6 * kMiB);
}

TEST(S3WriteBufferConfigTest, PersistSyncFileOnCloseAppliesProposedPolicy) {
    const std::filesystem::path dir =
            std::filesystem::path("./ut_dir") /
            ("config_sync_policy_" + std::to_string(static_cast<long>(getpid())));
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
    ASSERT_TRUE(std::filesystem::create_directories(dir, ec)) << ec.message();
    Defer cleanup([&] {
        std::error_code cleanup_ec;
        std::filesystem::remove_all(dir, cleanup_ec);
    });

    test::set_config(config::custom_config_dir, dir.string());
    test::set_config(config::sync_file_on_close, false);
    test::expect_config_change(config::sync_file_on_close);

    auto* sp = SyncPoint::get_instance();
    const bool sp_was_enabled = sp->get_enable();
    sp->enable_processing();
    Defer restore_sp([&] {
        if (!sp_was_enabled) {
            sp->disable_processing();
        }
    });

    // false -> true with persistence must sync both file data and parent dir without publishing true prematurely.
    ASSERT_NO_FATAL_FAILURE(config_test_detail::verify_sync_file_on_close_enable(sp));

    // true -> false with persistence must skip syncing both file data and parent dir even if either would fail.
    ASSERT_NO_FATAL_FAILURE(config_test_detail::verify_sync_file_on_close_disable(sp));
}

} // namespace doris
