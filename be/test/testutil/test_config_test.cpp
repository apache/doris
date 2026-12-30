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

#include "testutil/test_config.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "common/check.h"
#include "common/config.h"
#include "common/status.h"
#include "runtime/exec_env.h"
#include "storage/storage_engine.h"
#include "testutil/test_config_report.h"
#include "util/defer_op.h"

namespace doris {

// The fields these tests change. lookup_connection_cache_block_pool_size (int32_t, [1..32]) and
// inverted_index_candidate_pushdown_ratio (double, <= 1.0) are AtomicConfig fields with
// validators; group_commit_stream_load_plan_mode is a MutableStringConfig field with both a
// validator and a DEFINE_ON_UPDATE callback whose published value is read by
// config::get_group_commit_stream_load_plan_mode(). Nothing reads them while these tests run.
static int32_t pool_size() {
    return config::lookup_connection_cache_block_pool_size;
}
using config::GroupCommitPlanMode;

static GroupCommitPlanMode cached_plan_mode() {
    return config::get_group_commit_stream_load_plan_mode();
}

// Ensure a controlled baseline regardless of what local be.conf sets for this mode.
DORIS_TEST_SUITE_CONFIG(ConfigIsolationTest) {
    config::group_commit_stream_load_plan_mode = "round_robin";
}

// Drives a ConfigIsolation of its own, through a pretend suite, and records what it reports.
// Every test ends that suite, which puts each field back to where the test started, so the
// framework's own listener sees nothing left behind.
class ConfigIsolationTest : public testing::Test {
protected:
    ConfigIsolationTest()
            : _start_pool_size(pool_size()),
              _start_ratio(config::inverted_index_candidate_pushdown_ratio),
              _start_plan_mode(config::group_commit_stream_load_plan_mode.get()),
              _start_cached_plan_mode(cached_plan_mode()),
              _isolation([this](const test::ConfigWrite& write) { _writes.push_back(write); }) {}

    void SetUp() override {
        // The values the tests set must differ from where they start.
        for (int32_t value : {3, 5, 6, 7, 9}) {
            ASSERT_NE(value, _start_pool_size);
        }
        for (double value : {0.25, 0.5, 0.75}) {
            ASSERT_NE(value, _start_ratio);
        }
        ASSERT_EQ("round_robin", _start_plan_mode);
        ASSERT_EQ(GroupCommitPlanMode::ROUND_ROBIN, _start_cached_plan_mode);
        _isolation.begin_program();
    }

    const int32_t _start_pool_size;
    const double _start_ratio;
    const std::string _start_plan_mode;
    const GroupCommitPlanMode _start_cached_plan_mode;
    std::vector<test::ConfigWrite> _writes;
    test::ConfigIsolation _isolation;
};

TEST_F(ConfigIsolationTest, EndOfTestReportsWritesAndUndoesThemWithTheirCallbacks) {
    const std::string start_bucket = config::test_s3_bucket;
    const bool start_bitmap = config::enable_set_in_bitmap_value;
    const std::vector<std::string> start_modules = config::sys_log_verbose_modules;
    _isolation.begin_suite("FakeSuite", nullptr);
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.fake", nullptr));

    // config::set_config() runs the update callback; undoing the write has to run it again.
    ASSERT_TRUE(config::set_config("lookup_connection_cache_block_pool_size", "9").ok());
    ASSERT_TRUE(config::set_config("group_commit_stream_load_plan_mode", "master").ok());
    ASSERT_EQ(GroupCommitPlanMode::MASTER, cached_plan_mode());
    config::test_s3_bucket = "a\tb";
    config::enable_set_in_bitmap_value = !start_bitmap;
    config::sys_log_verbose_modules = {"x", "y"};
    _isolation.end_test();

    EXPECT_EQ(_start_pool_size, pool_size());
    EXPECT_EQ(_start_plan_mode, config::group_commit_stream_load_plan_mode.get());
    EXPECT_EQ(_start_cached_plan_mode, cached_plan_mode());
    EXPECT_EQ(start_bucket, config::test_s3_bucket);
    EXPECT_EQ(start_bitmap, config::enable_set_in_bitmap_value);
    EXPECT_EQ(start_modules, config::sys_log_verbose_modules);
    // One per field, in the order of the field names.
    ASSERT_EQ(5, _writes.size());
    EXPECT_EQ("test", _writes[0].scope);
    EXPECT_EQ("FakeSuite.fake", _writes[0].name);
    EXPECT_EQ("enable_set_in_bitmap_value", _writes[0].field);
    EXPECT_EQ(start_bitmap ? "true" : "false", _writes[0].expected);
    EXPECT_EQ(start_bitmap ? "false" : "true", _writes[0].actual);
    EXPECT_EQ("group_commit_stream_load_plan_mode", _writes[1].field);
    EXPECT_EQ(_start_plan_mode, _writes[1].expected);
    EXPECT_EQ("master", _writes[1].actual);
    EXPECT_EQ("lookup_connection_cache_block_pool_size", _writes[2].field);
    EXPECT_EQ(std::to_string(_start_pool_size), _writes[2].expected);
    EXPECT_EQ("9", _writes[2].actual);
    EXPECT_EQ("sys_log_verbose_modules", _writes[3].field);
    EXPECT_EQ("x,y", _writes[3].actual);
    EXPECT_EQ("test_s3_bucket", _writes[4].field);
    EXPECT_EQ(start_bucket, _writes[4].expected);
    EXPECT_EQ("a\tb", _writes[4].actual);
    EXPECT_EQ("config_write\ttest\tFakeSuite.fake\ttest_s3_bucket\t" + start_bucket + "\ta\\tb",
              test::format_config_write(_writes[4]));

    _isolation.end_suite();
    EXPECT_EQ(5, _writes.size());
}

TEST_F(ConfigIsolationTest, TestsStartFromTheBaselinePlusTheirDeclarations) {
    _isolation.begin_suite("FakeSuite", [] {
        config::lookup_connection_cache_block_pool_size = 7;
        config::inverted_index_candidate_pushdown_ratio = 0.5;
        config::group_commit_stream_load_plan_mode = "master";
    });
    // The declaration ran, and so did the update callbacks of the fields it set.
    EXPECT_EQ(7, pool_size());
    EXPECT_EQ(0.5, config::inverted_index_candidate_pushdown_ratio);
    EXPECT_EQ(GroupCommitPlanMode::MASTER, cached_plan_mode());

    // What SetUpTestSuite() writes is undone before the first test starts.
    config::lookup_connection_cache_block_pool_size = 9;
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.first", nullptr));
    EXPECT_EQ(7, pool_size());
    ASSERT_EQ(1, _writes.size());
    EXPECT_EQ("suite_setup", _writes[0].scope);
    EXPECT_EQ("FakeSuite", _writes[0].name);
    EXPECT_EQ("lookup_connection_cache_block_pool_size", _writes[0].field);
    EXPECT_EQ("7", _writes[0].expected);
    EXPECT_EQ("9", _writes[0].actual);
    _isolation.end_test();

    // A test's declaration goes on top of its suite's, and is no write to report.
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.second", [] {
        config::lookup_connection_cache_block_pool_size = 3;
        config::group_commit_stream_load_plan_mode = "non_master_round_robin";
    }));
    EXPECT_EQ(3, pool_size());
    EXPECT_EQ(GroupCommitPlanMode::NON_MASTER_ROUND_ROBIN, cached_plan_mode());
    EXPECT_EQ(0.5, config::inverted_index_candidate_pushdown_ratio);
    _isolation.end_test();
    EXPECT_EQ(1, _writes.size());
    // After a test, every field is back where the suite's tests start.
    EXPECT_EQ(7, pool_size());
    EXPECT_EQ(GroupCommitPlanMode::MASTER, cached_plan_mode());

    // What TearDownTestSuite() writes is reported; after the suite, all is back to the baseline.
    config::inverted_index_candidate_pushdown_ratio = 0.25;
    _isolation.end_suite();
    ASSERT_EQ(2, _writes.size());
    EXPECT_EQ("suite_teardown", _writes[1].scope);
    EXPECT_EQ("FakeSuite", _writes[1].name);
    EXPECT_EQ("0.5", _writes[1].expected);
    EXPECT_EQ("0.25", _writes[1].actual);
    EXPECT_EQ(_start_pool_size, pool_size());
    EXPECT_EQ(_start_ratio, config::inverted_index_candidate_pushdown_ratio);
    EXPECT_EQ(_start_cached_plan_mode, cached_plan_mode());
}

TEST_F(ConfigIsolationTest, SetConfigMovesWhatTheTestMayLeave) {
    _isolation.begin_suite("FakeSuite", nullptr);
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.first", nullptr));
    ASSERT_EQ("", _isolation.set_config(&config::lookup_connection_cache_block_pool_size,
                                        test::ConfigValue(std::in_place_type<int32_t>, 5)));
    EXPECT_EQ(5, pool_size());
    ASSERT_EQ("",
              _isolation.set_config(&config::group_commit_stream_load_plan_mode,
                                    test::ConfigValue(std::in_place_type<std::string>, "master")));
    EXPECT_EQ(GroupCommitPlanMode::MASTER, cached_plan_mode());
    ASSERT_EQ("", _isolation.set_config_by_name("inverted_index_candidate_pushdown_ratio", "0.75"));
    EXPECT_EQ(0.75, config::inverted_index_candidate_pushdown_ratio);
    _isolation.end_test();
    EXPECT_TRUE(_writes.empty());
    EXPECT_EQ(_start_pool_size, pool_size());
    EXPECT_EQ(_start_ratio, config::inverted_index_candidate_pushdown_ratio);
    EXPECT_EQ(_start_cached_plan_mode, cached_plan_mode());

    // A direct write after set_config() is still a write.
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.second", nullptr));
    ASSERT_EQ("", _isolation.set_config(&config::lookup_connection_cache_block_pool_size,
                                        test::ConfigValue(std::in_place_type<int32_t>, 5)));
    config::lookup_connection_cache_block_pool_size = 6;
    _isolation.end_test();
    ASSERT_EQ(1, _writes.size());
    EXPECT_EQ("test", _writes[0].scope);
    EXPECT_EQ("FakeSuite.second", _writes[0].name);
    EXPECT_EQ("5", _writes[0].expected);
    EXPECT_EQ("6", _writes[0].actual);
    _isolation.end_suite();
}

TEST_F(ConfigIsolationTest, ExpectedChangesAreUndoneButNotReported) {
    _isolation.begin_suite("FakeSuite", nullptr);
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.first", nullptr));
    _isolation.expect_config_change(&config::lookup_connection_cache_block_pool_size);
    _isolation.expect_config_change(&config::group_commit_stream_load_plan_mode);
    // The code under test changes the field the way a running BE does.
    ASSERT_TRUE(config::set_config("lookup_connection_cache_block_pool_size", "9").ok());
    ASSERT_TRUE(config::set_config("group_commit_stream_load_plan_mode", "master").ok());
    ASSERT_EQ(GroupCommitPlanMode::MASTER, cached_plan_mode());
    // The other fields are still checked.
    config::inverted_index_candidate_pushdown_ratio = 0.25;
    _isolation.end_test();
    ASSERT_EQ(1, _writes.size());
    EXPECT_EQ("test", _writes[0].scope);
    EXPECT_EQ("inverted_index_candidate_pushdown_ratio", _writes[0].field);
    // The expected change is undone like any other write, callback included.
    EXPECT_EQ(_start_pool_size, pool_size());
    EXPECT_EQ(_start_cached_plan_mode, cached_plan_mode());
    EXPECT_EQ(_start_ratio, config::inverted_index_candidate_pushdown_ratio);

    // The expectation ends with its test: a change after it, from a thread that outlived the
    // test, or in the next test, is reported.
    config::lookup_connection_cache_block_pool_size = 9;
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.second", nullptr));
    ASSERT_TRUE(config::set_config("lookup_connection_cache_block_pool_size", "5").ok());
    _isolation.end_test();
    ASSERT_EQ(3, _writes.size());
    EXPECT_EQ("between_tests", _writes[1].scope);
    EXPECT_EQ("FakeSuite.first", _writes[1].name);
    EXPECT_EQ("lookup_connection_cache_block_pool_size", _writes[1].field);
    EXPECT_EQ("9", _writes[1].actual);
    EXPECT_EQ("test", _writes[2].scope);
    EXPECT_EQ("FakeSuite.second", _writes[2].name);
    EXPECT_EQ("lookup_connection_cache_block_pool_size", _writes[2].field);
    EXPECT_EQ("5", _writes[2].actual);
    EXPECT_EQ(_start_pool_size, pool_size());
    _isolation.end_suite();
    EXPECT_EQ(3, _writes.size());
}

TEST_F(ConfigIsolationTest, ResetHooksRunOnceAfterTheResetAtTheEndOfTheirTest) {
    _isolation.begin_suite("FakeSuite", nullptr);
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.first", nullptr));
    std::vector<std::pair<int, GroupCommitPlanMode>> seen;
    // Each records its order and the callback-derived plan mode when the hook runs.
    _isolation.on_config_reset([&] { seen.emplace_back(1, cached_plan_mode()); });
    _isolation.on_config_reset([&] { seen.emplace_back(2, cached_plan_mode()); });
    ASSERT_EQ("",
              _isolation.set_config(&config::group_commit_stream_load_plan_mode,
                                    test::ConfigValue(std::in_place_type<std::string>, "master")));
    ASSERT_EQ(GroupCommitPlanMode::MASTER, cached_plan_mode());
    EXPECT_TRUE(seen.empty());
    _isolation.end_test();
    // After the reset and its update callback, in the reverse order of registration.
    EXPECT_EQ(
            (std::vector<std::pair<int, GroupCommitPlanMode>> {
                    {2, GroupCommitPlanMode::ROUND_ROBIN}, {1, GroupCommitPlanMode::ROUND_ROBIN}}),
            seen);

    // Only for their test.
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.second", nullptr));
    _isolation.end_test();
    EXPECT_EQ(2, seen.size());
    _isolation.end_suite();
    EXPECT_TRUE(_writes.empty());
}

// config::update_config() resizes the storage engine's flush pools for these fields and needs an
// engine; with none installed the framework leaves that out, as a direct write did.
TEST_F(ConfigIsolationTest, FlushPoolFieldsNeedNoStorageEngine) {
    auto* env = ExecEnv::GetInstance();
    auto engine = std::move(env->_storage_engine);
    Defer put_engine_back {[&] { env->_storage_engine = std::move(engine); }};
    const int32_t start = config::flush_thread_num_per_store;
    _isolation.begin_suite("FakeSuite", nullptr);
    ASSERT_EQ("", _isolation.begin_test("FakeSuite.first", nullptr));
    ASSERT_EQ("", _isolation.set_config(&config::flush_thread_num_per_store,
                                        test::ConfigValue(std::in_place_type<int32_t>, start + 1)));
    EXPECT_EQ(start + 1, config::flush_thread_num_per_store);
    _isolation.end_test();
    EXPECT_EQ(start, config::flush_thread_num_per_store);
    _isolation.end_suite();
    EXPECT_TRUE(_writes.empty());
}

TEST_F(ConfigIsolationTest, ValidatorsRejectDeclarationsAndSetConfig) {
    _isolation.begin_suite("FakeSuite", nullptr);
    const std::string error = _isolation.begin_test(
            "FakeSuite.first", [] { config::lookup_connection_cache_block_pool_size = 0; });
    EXPECT_EQ(
            "DORIS_TEST_CONFIG(FakeSuite.first) sets "
            "config::lookup_connection_cache_block_pool_size "
            "= 0, which the validator rejects",
            error);
    EXPECT_EQ(_start_pool_size, pool_size());
    EXPECT_NE("", _isolation.set_config(&config::lookup_connection_cache_block_pool_size,
                                        test::ConfigValue(std::in_place_type<int32_t>, 33)));
    EXPECT_NE("",
              _isolation.set_config(&config::group_commit_stream_load_plan_mode,
                                    test::ConfigValue(std::in_place_type<std::string>, "invalid")));
    EXPECT_NE("", _isolation.set_config_by_name("lookup_connection_cache_block_pool_size", "33"));
    EXPECT_NE("", _isolation.set_config_by_name("no_such_config", "1"));
    EXPECT_EQ(_start_pool_size, pool_size());
    EXPECT_EQ(_start_cached_plan_mode, cached_plan_mode());
    _isolation.end_test();
    _isolation.end_suite();

    // A suite's rejected declaration fails each of its tests.
    _isolation.begin_suite("BadSuite", [] { config::lookup_connection_cache_block_pool_size = 0; });
    EXPECT_EQ(_start_pool_size, pool_size());
    for (const char* test : {"BadSuite.first", "BadSuite.second"}) {
        EXPECT_EQ(
                "DORIS_TEST_SUITE_CONFIG(BadSuite) sets "
                "config::lookup_connection_cache_block_pool_size = 0, which the validator rejects",
                _isolation.begin_test(test, nullptr));
        _isolation.end_test();
    }
    _isolation.end_suite();
    EXPECT_TRUE(_writes.empty());
}

TEST(ConfigDeclarationNameTest, DeclarationsUseTheNamesOfTheTestMacros) {
    EXPECT_EQ("Foo", test::detail::declared_suite_name("Foo", false));
    // INSTANTIATE_TEST_SUITE_P(All, Foo, ...)
    EXPECT_EQ("Foo", test::detail::declared_suite_name("All/Foo", false));
    // TYPED_TEST_SUITE(Foo, ...)
    EXPECT_EQ("Foo", test::detail::declared_suite_name("Foo/0", true));
    // INSTANTIATE_TYPED_TEST_SUITE_P(My, Foo, ...) with a name generator
    EXPECT_EQ("Foo", test::detail::declared_suite_name("My/Foo/int", true));
    EXPECT_EQ("bar", test::detail::declared_test_name("bar"));
    // TEST_P(Foo, bar)
    EXPECT_EQ("bar", test::detail::declared_test_name("bar/3"));
}

TEST(ConfigDeclarationNameTest, CheckDeclarationsFindsUnknownAndRepeatedNames) {
    const std::set<std::pair<std::string, std::string>> tests {{"Foo", ""}, {"Foo", "bar"}};
    using Site = test::detail::DeclarationSite;
    EXPECT_TRUE(test::detail::check_declarations(
                        {Site {.suite = "Foo", .test = "", .file = "a.cpp", .line = 1},
                         Site {.suite = "Foo", .test = "bar", .file = "a.cpp", .line = 5}},
                        tests)
                        .empty());
    EXPECT_EQ((std::vector<std::string> {
                      "a.cpp:1: DORIS_TEST_SUITE_CONFIG(Fooo) names no suite of this binary",
                      "a.cpp:2: DORIS_TEST_CONFIG(Foo, baz) names no test of this binary",
                      "b.cpp:7: DORIS_TEST_SUITE_CONFIG(Foo) repeats the one at a.cpp:3"}),
              test::detail::check_declarations(
                      {Site {.suite = "Fooo", .test = "", .file = "a.cpp", .line = 1},
                       Site {.suite = "Foo", .test = "baz", .file = "a.cpp", .line = 2},
                       Site {.suite = "Foo", .test = "", .file = "a.cpp", .line = 3},
                       Site {.suite = "Foo", .test = "", .file = "b.cpp", .line = 7}},
                      tests));
}

// What main() returns for the writes the run reported, and what it prints (D-24).
static std::pair<int, std::string> report_exit_code(const std::vector<std::string>& writes,
                                                    const char* strict) {
    std::FILE* out = std::tmpfile();
    // DORIS_CHECK expands to an if with braces and an else without them (its failure branch).
    // NOLINTNEXTLINE(readability-inconsistent-ifelse-braces)
    DORIS_CHECK(out != nullptr);
    const int code = test::detail::config_report_exit_code(writes, strict, out);
    std::rewind(out);
    std::string printed;
    for (int c = std::fgetc(out); c != EOF; c = std::fgetc(out)) {
        printed += static_cast<char>(c);
    }
    std::fclose(out);
    return {code, printed};
}

TEST(ConfigReportExitCodeTest, ReportedWritesFailTheRunUnlessStrictIsZero) {
    EXPECT_EQ(std::pair(0, std::string()), report_exit_code({}, nullptr));
    EXPECT_EQ(std::pair(0, std::string()), report_exit_code({}, "0"));
    const std::vector<std::string> writes = {"config_write\ttest\tS.a\tx\t1\t2",
                                             "config_write\ttest\tS.b\ty\tfalse\ttrue"};
    for (const char* strict : {static_cast<const char*>(nullptr), "", "1"}) {
        const auto [code, printed] = report_exit_code(writes, strict);
        EXPECT_EQ(1, code) << (strict == nullptr ? "unset" : strict);
        EXPECT_NE(std::string::npos, printed.find("2 config write(s)")) << printed;
        EXPECT_NE(std::string::npos, printed.find(writes[0] + "\n" + writes[1])) << printed;
    }
    const auto [code, printed] = report_exit_code(writes, "0");
    EXPECT_EQ(0, code);
    EXPECT_NE(std::string::npos, printed.find(writes[1])) << printed;
}

// The listener that doris_be_test's main() installs, through gtest's own events: the
// declarations run before SetUpTestSuite() and before the fixture is built.
class TestConfigDeclarationTest : public testing::Test {
protected:
    static void SetUpTestSuite() { _seen_by_set_up_test_suite = pool_size(); }

    static inline int32_t _seen_by_set_up_test_suite = 0;
    const int32_t _seen_by_constructor = pool_size();
    const GroupCommitPlanMode _cached_mode_seen_by_constructor = cached_plan_mode();
};

DORIS_TEST_SUITE_CONFIG(TestConfigDeclarationTest) {
    config::lookup_connection_cache_block_pool_size = 11;
    config::group_commit_stream_load_plan_mode = "master";
}

TEST_F(TestConfigDeclarationTest, SuiteDeclarationRunsBeforeTheSuiteAndTheFixtureAreSetUp) {
    EXPECT_EQ(11, _seen_by_set_up_test_suite);
    EXPECT_EQ(11, _seen_by_constructor);
    EXPECT_EQ(GroupCommitPlanMode::MASTER, _cached_mode_seen_by_constructor);
}

DORIS_TEST_CONFIG(TestConfigDeclarationTest, TestDeclarationGoesOnTopOfTheSuiteDeclaration) {
    config::lookup_connection_cache_block_pool_size = 12;
    config::group_commit_stream_load_plan_mode = "non_master_round_robin";
}

TEST_F(TestConfigDeclarationTest, TestDeclarationGoesOnTopOfTheSuiteDeclaration) {
    EXPECT_EQ(12, _seen_by_constructor);
    EXPECT_EQ(GroupCommitPlanMode::NON_MASTER_ROUND_ROBIN, _cached_mode_seen_by_constructor);
}

TEST_F(TestConfigDeclarationTest, SetConfigChangesTheValueForTheRestOfTheTest) {
    test::set_config(config::lookup_connection_cache_block_pool_size, 13);
    EXPECT_EQ(13, pool_size());
    test::set_config(config::group_commit_stream_load_plan_mode, "non_master_round_robin");
    EXPECT_EQ(GroupCommitPlanMode::NON_MASTER_ROUND_ROBIN, cached_plan_mode());
    test::set_config_by_name("lookup_connection_cache_block_pool_size", "14");
    EXPECT_EQ(14, pool_size());
    test::set_config_by_name("group_commit_stream_load_plan_mode", "round_robin");
    EXPECT_EQ(GroupCommitPlanMode::ROUND_ROBIN, cached_plan_mode());
}

// The listener does not report the field after this test (the run's report shows it).
TEST_F(TestConfigDeclarationTest, CodeUnderTestMayChangeAnExpectedField) {
    test::expect_config_change(config::lookup_connection_cache_block_pool_size);
    test::expect_config_change(config::group_commit_stream_load_plan_mode);
    ASSERT_TRUE(config::set_config("lookup_connection_cache_block_pool_size", "13").ok());
    ASSERT_TRUE(config::set_config("group_commit_stream_load_plan_mode", "round_robin").ok());
    EXPECT_EQ(13, pool_size());
    EXPECT_EQ(GroupCommitPlanMode::ROUND_ROBIN, cached_plan_mode());
}

// After the tests above in source order (no GTEST_SHUFFLE), which ended with other values.
TEST_F(TestConfigDeclarationTest, EachTestStartsFromTheSuiteDeclaration) {
    EXPECT_EQ(11, _seen_by_constructor);
    EXPECT_EQ(GroupCommitPlanMode::MASTER, _cached_mode_seen_by_constructor);
}

// A thread-safe death test runs doris_be_test again in a child process for its statement, where
// gtest forwards no test event to the listener.
class TestConfigDeathTestChildTest : public testing::Test {
protected:
    void SetUp() override { GTEST_FLAG_SET(death_test_style, "threadsafe"); }
    void TearDown() override { GTEST_FLAG_SET(death_test_style, _death_test_style); }

    const std::string _death_test_style = GTEST_FLAG_GET(death_test_style);
};

DORIS_TEST_SUITE_CONFIG(TestConfigDeathTestChildTest) {
    config::lookup_connection_cache_block_pool_size = 17;
    config::group_commit_stream_load_plan_mode = "master";
}

TEST_F(TestConfigDeathTestChildTest, DeclarationsAndSetConfigHoldInTheChild) {
    EXPECT_EXIT(
            {
                // Exit code 0 only if the child started from the declaration (with its callback)
                // and test::set_config() found a running test; it stops the process otherwise.
                const bool declared =
                        pool_size() == 17 && cached_plan_mode() == GroupCommitPlanMode::MASTER;
                test::set_config(config::lookup_connection_cache_block_pool_size, 18);
                test::set_config(config::group_commit_stream_load_plan_mode,
                                 "non_master_round_robin");
                std::_Exit(declared && pool_size() == 18 &&
                                           cached_plan_mode() ==
                                                   GroupCommitPlanMode::NON_MASTER_ROUND_ROBIN
                                   ? 0
                                   : 2);
            },
            testing::ExitedWithCode(0), "");
}

class TestConfigParamTest : public testing::TestWithParam<int> {
protected:
    const int32_t _seen_by_constructor = pool_size();
};

DORIS_TEST_SUITE_CONFIG(TestConfigParamTest) {
    config::lookup_connection_cache_block_pool_size = 15;
}

DORIS_TEST_CONFIG(TestConfigParamTest, TestDeclarationApplies) {
    config::lookup_connection_cache_block_pool_size = 16;
}

TEST_P(TestConfigParamTest, SuiteDeclarationApplies) {
    EXPECT_EQ(15, _seen_by_constructor);
}

TEST_P(TestConfigParamTest, TestDeclarationApplies) {
    EXPECT_EQ(16, _seen_by_constructor);
}

INSTANTIATE_TEST_SUITE_P(Twice, TestConfigParamTest, testing::Values(1, 2));

template <typename T>
class TestConfigTypedTest : public testing::Test {
protected:
    const int32_t _seen_by_constructor = pool_size();
};

using TestConfigTypes = testing::Types<int, double>;
TYPED_TEST_SUITE(TestConfigTypedTest, TestConfigTypes);

DORIS_TEST_SUITE_CONFIG(TestConfigTypedTest) {
    config::lookup_connection_cache_block_pool_size = 17;
}

DORIS_TEST_CONFIG(TestConfigTypedTest, TestDeclarationApplies) {
    config::lookup_connection_cache_block_pool_size = 18;
}

TYPED_TEST(TestConfigTypedTest, SuiteDeclarationApplies) {
    EXPECT_EQ(17, this->_seen_by_constructor);
}

TYPED_TEST(TestConfigTypedTest, TestDeclarationApplies) {
    EXPECT_EQ(18, this->_seen_by_constructor);
}

template <typename T>
class TestConfigTypeParamTest : public testing::Test {
protected:
    const int32_t _seen_by_constructor = pool_size();
};

TYPED_TEST_SUITE_P(TestConfigTypeParamTest);

DORIS_TEST_SUITE_CONFIG(TestConfigTypeParamTest) {
    config::lookup_connection_cache_block_pool_size = 19;
}

TYPED_TEST_P(TestConfigTypeParamTest, SuiteDeclarationApplies) {
    EXPECT_EQ(19, this->_seen_by_constructor);
}

REGISTER_TYPED_TEST_SUITE_P(TestConfigTypeParamTest, SuiteDeclarationApplies);
INSTANTIATE_TYPED_TEST_SUITE_P(Prefixed, TestConfigTypeParamTest, TestConfigTypes);

} // namespace doris
