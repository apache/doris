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

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace testing {
class TestEventListener;
} // namespace testing

// Config in BE unit tests.
//
// The config fields (config::xxx) are plain globals, one set per process, and the code under
// test reads them directly. Tests used to change them in place and put back what they had
// remembered, when they remembered; a value one test left behind changed what the tests after it
// in the same process saw. Which tests run before a test in its process changes from run to run:
// the parallel runner groups suites into processes by their timings, and GTEST_SHUFFLE reorders
// tests. So doris_be_test starts every test from the same config:
//
//   - the baseline: every field as main() and the global test environments left it;
//   - then what the test's suite declares (DORIS_TEST_SUITE_CONFIG) — where each of its tests
//     starts;
//   - then what the test itself declares (DORIS_TEST_CONFIG).
//
// The declarations run before anything of the test is built: a suite's before its
// SetUpTestSuite(), a test's before its fixture is constructed, so an object that reads config
// when it is built sees the declared values. A test that changes a value while it runs (to test
// what a dynamic config change does) calls test::set_config(). Nothing has to be put back: after
// each test every field is set back to where the suite's tests start, and after each suite back
// to the baseline.
//
// Any other write — an assignment or a config::set_config() call in a fixture, SetUp(), a test
// body, TearDown(), SetUpTestSuite() or TearDownTestSuite() — is undone the same way, and
// reported, one line per field, to the file that the environment variable
// DORIS_UT_CONFIG_REPORT names (the parallel runner of run-be-ut.sh gives each process one), or
// to stderr. A value that SetUpTestSuite() writes is therefore gone before the suite's first test
// starts: values for a whole suite belong in its declaration. A test of code that changes config
// itself (config::set_config(), or a component that puts back a value it finds invalid) names the
// fields with test::expect_config_change(); they are undone the same way but not reported.

// Declares the config values every test of a suite starts from, as plain assignments, at file
// scope next to the suite's tests:
//
//   DORIS_TEST_SUITE_CONFIG(CloudCompactionTest) {
//       config::compaction_promotion_size_mbytes = 1024;
//   }
//
// A parameterized or typed suite is named the way its TEST_P or TYPED_TEST names it, without the
// instantiation prefix or the type suffix that gtest adds. A suite has at most one declaration,
// and a declaration has to name a suite of this binary; doris_be_test stops at start-up
// otherwise. Fixtures that share settings call a shared function from each declaration.
// Used by the test files, not here.
// NOLINTNEXTLINE(clang-diagnostic-unused-macros)
#define DORIS_TEST_SUITE_CONFIG(suite_name)                                                      \
    static void doris_test_suite_config_##suite_name();                                          \
    [[maybe_unused]] static const ::doris::test::ConfigDeclaration                               \
            doris_test_suite_config_declaration_##suite_name(                                    \
                    #suite_name, "", &doris_test_suite_config_##suite_name, __FILE__, __LINE__); \
    static void doris_test_suite_config_##suite_name()

// Declares config values for one test, applied after its suite's declaration and before its
// fixture is constructed. A parameterized test is named without the parameter suffix.
// Used by the test files, not here.
// NOLINTNEXTLINE(clang-diagnostic-unused-macros)
#define DORIS_TEST_CONFIG(suite_name, test_name)                                            \
    static void doris_test_config_##suite_name##_##test_name();                             \
    [[maybe_unused]] static const ::doris::test::ConfigDeclaration                          \
            doris_test_config_declaration_##suite_name##_##test_name(                       \
                    #suite_name, #test_name, &doris_test_config_##suite_name##_##test_name, \
                    __FILE__, __LINE__);                                                    \
    static void doris_test_config_##suite_name##_##test_name()

namespace doris::config {
template <typename T>
class AtomicConfig;
class MutableStringConfig;
} // namespace doris::config

namespace doris::test {

// The value of a config field, one alternative per type that DEFINE_FIELD supports.
using ConfigValue =
        std::variant<bool, int16_t, int32_t, int64_t, double, std::string, std::vector<bool>,
                     std::vector<int16_t>, std::vector<int32_t>, std::vector<int64_t>,
                     std::vector<double>, std::vector<std::string>>;

template <typename T, typename Variant>
constexpr bool kIsAlternativeOf = false;
template <typename T, typename... Ts>
constexpr bool kIsAlternativeOf<T, std::variant<Ts...>> = (std::is_same_v<T, Ts> || ...);

// The types a config field can have.
template <typename T>
concept ConfigFieldType = kIsAlternativeOf<T, ConfigValue>;

void set_config_value(void* field, ConfigValue value);

// Changes a config field in the middle of a test, the way config::set_config() changes it while
// a BE runs: the field's validator has to accept the value (else the test fails and the field
// keeps its value), and its update callback and config::update_config() run, so whatever caches
// the value follows it. The new value holds for the rest of the test; the test does not put it
// back. Only for tests: to give a whole suite or test a value from the start, declare it.
//
//   test::set_config(config::enable_parallel_cumu_compaction, false);
template <ConfigFieldType T>
void set_config(T& field, std::type_identity_t<T> value) {
    set_config_value(&field, ConfigValue(std::in_place_type<T>, std::move(value)));
}

template <ConfigFieldType T>
void set_config(config::AtomicConfig<T>& field, std::type_identity_t<T> value) {
    set_config_value(&field, ConfigValue(std::in_place_type<T>, std::move(value)));
}

inline void set_config(config::MutableStringConfig& field, std::string value) {
    set_config_value(&field, ConfigValue(std::in_place_type<std::string>, std::move(value)));
}

// The same by the field's name, with the value as config::set_config() takes it, for a test that
// has only the name.
void set_config_by_name(const std::string& name, const std::string& value);

void expect_config_change_of(const void* field);

// Says that the code under test may change a config field during this test: the test exercises
// config::set_config() itself (its validators, the mutable check, the update callbacks), or code
// that changes config as part of its job (a storage engine that records a broken path, a cache
// that puts back thresholds it finds invalid). The end of the test does not report the field,
// whatever value it has; the field is still set back like every other. Only for tests, from the
// fixture's construction to its destruction, and only for the rest of this test.
//
//   test::expect_config_change(config::lookup_connection_cache_block_pool_size);
//   EXPECT_TRUE(config::set_config("lookup_connection_cache_block_pool_size", "1").ok());
template <ConfigFieldType T>
void expect_config_change(T& field) {
    expect_config_change_of(&field);
}

template <ConfigFieldType T>
void expect_config_change(config::AtomicConfig<T>& field) {
    expect_config_change_of(&field);
}

inline void expect_config_change(config::MutableStringConfig& field) {
    expect_config_change_of(&field);
}

// Runs `fn` once at the end of this test, after every config field is back where the suite's
// tests start: for state derived from config that follows it only when told (it reads config in
// a refresh(), not through an update callback) and that the test made follow its own values. Such
// state would otherwise keep this test's values into the next test. Only for tests, from the
// fixture's construction to its destruction; the functions one test registers run in the reverse
// order of registration, and may not change config.
//
//   // The process's rate limiter manager reads the limiter config only in refresh().
//   test::on_config_reset([] { ObjStorageRateLimiterManager::instance().refresh(); });
void on_config_reset(std::function<void()> fn);

// The listener that does all of the above; run_all_tests.cpp hands it to gtest.
::testing::TestEventListener* create_config_listener();

// Registers a declaration; the two macros above create one each.
class ConfigDeclaration {
public:
    ConfigDeclaration(const char* suite, const char* test, void (*apply)(), const char* file,
                      int line);
};

// A field that a suite or test left different from what its declarations and test::set_config()
// set: one line of the report.
struct ConfigWrite {
    // Where the write happened: suite_setup (SetUpTestSuite), test (from the fixture's
    // construction to its destruction), suite_teardown (TearDownTestSuite), or between_tests and
    // between_suites (a thread that outlived its test).
    std::string scope;
    // The suite (suite_setup, suite_teardown, between_suites) or the test (Suite.Test), as gtest
    // names them.
    std::string name;
    std::string field;
    std::string expected;
    std::string actual;
};

// The report line of a write: "config_write", then the fields above, separated by tabs. Tabs,
// newlines and backslashes in values are escaped, so a line is always one line.
std::string format_config_write(const ConfigWrite& write);

// The state machine behind the listener. It is driven by names rather than gtest's objects, so
// the framework's own tests can drive one of their own; every instance works on the real config
// fields.
class ConfigIsolation {
public:
    using Declaration = void (*)();
    using Sink = std::function<void(const ConfigWrite&)>;

    explicit ConfigIsolation(Sink sink);
    ~ConfigIsolation();
    ConfigIsolation(const ConfigIsolation&) = delete;
    ConfigIsolation& operator=(const ConfigIsolation&) = delete;

    // Takes the baseline, the first time it is called.
    void begin_program();
    // Reports and undoes what was written since the last suite ended, then runs the suite's
    // declaration (nullptr: none). Its tests start from the result.
    void begin_suite(const std::string& suite, Declaration declaration);
    // Reports and undoes what was written since the suite began or the last test ended, then
    // runs the test's declaration. Returns why the test has to fail — a declaration of it or of
    // its suite that a validator rejects — or an empty string.
    std::string begin_test(const std::string& test, Declaration declaration);
    // Reports what the test left different from its declarations and set_config(), except the
    // fields it expected the code under test to change, sets every field back to where the
    // suite's tests start, and then runs the test's on_config_reset() functions.
    void end_test();
    // Reports what TearDownTestSuite() wrote, and sets every field back to the baseline.
    void end_suite();

    // test::set_config() and test::set_config_by_name() on this instance, between begin_test()
    // and end_test(). Return why the value was refused, or an empty string.
    std::string set_config(void* field, ConfigValue value);
    std::string set_config_by_name(const std::string& name, const std::string& value);
    // test::expect_config_change() on this instance, between begin_test() and end_test().
    void expect_config_change(const void* field);
    // test::on_config_reset() on this instance, between begin_test() and end_test().
    void on_config_reset(std::function<void()> fn);

private:
    struct State;
    std::unique_ptr<State> _state;
};

namespace detail {

// Where a declaration is, and what it names.
struct DeclarationSite {
    std::string suite;
    std::string test; // empty for a suite's declaration
    void (*apply)() = nullptr;
    std::string file;
    int line = 0;
};

// The suite name a declaration uses for a suite that gtest names `name` (`typed`: a TYPED_TEST
// or TYPED_TEST_P suite).
std::string declared_suite_name(std::string_view name, bool typed);
// The test name a declaration uses for a test that gtest names `name`.
std::string declared_test_name(std::string_view name);

// One message for each declaration that names no suite or test of `tests` ((suite, "") for a
// suite, (suite, test) for a test, in declared names), or that repeats an earlier one.
std::vector<std::string> check_declarations(
        const std::vector<DeclarationSite>& declarations,
        const std::set<std::pair<std::string, std::string>>& tests);

} // namespace detail
} // namespace doris::test
