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

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <mutex>
#include <optional>
#include <ranges>
#include <sstream>
#include <unordered_map>

#include "common/check.h"
#include "common/config.h"
#include "common/status.h"
#include "gtest/gtest.h"
#include "runtime/exec_env.h"
#include "testutil/test_config_report.h"

// DORIS_CHECK expands to an if with braces and an else without them (its streaming failure
// branch), which readability-inconsistent-ifelse-braces reports at every use.
// NOLINTBEGIN(readability-inconsistent-ifelse-braces)

namespace doris::test {
namespace {

// The type names DEFINE_FIELD records (#FIELD_TYPE), in the order of ConfigValue's alternatives.
constexpr std::array<std::string_view, 12> kTypeNames = {"bool",
                                                         "int16_t",
                                                         "int32_t",
                                                         "int64_t",
                                                         "double",
                                                         "std::string",
                                                         "std::vector<bool>",
                                                         "std::vector<int16_t>",
                                                         "std::vector<int32_t>",
                                                         "std::vector<int64_t>",
                                                         "std::vector<double>",
                                                         "std::vector<std::string>"};
static_assert(kTypeNames.size() == std::variant_size_v<ConfigValue>);

// A default-constructed value of each alternative, by index.
template <size_t... I>
constexpr auto make_value_makers(std::index_sequence<I...> /*indexes*/) {
    return std::array<ConfigValue (*)(), sizeof...(I)> {
            [] { return ConfigValue(std::in_place_index<I>); }...};
}
constexpr auto kValueMakers =
        make_value_makers(std::make_index_sequence<std::variant_size_v<ConfigValue>> {});

template <typename T>
constexpr bool kIsVector = false;
template <typename T>
constexpr bool kIsVector<std::vector<T>> = true;

struct Field {
    std::string name;
    size_t type = 0; // the index of the field's type in ConfigValue
    void* storage = nullptr;
    bool valmutable = false;
};

// Every registered config field, copied the first time it is needed. ConfigTest swaps
// config::Register's map for one that holds fields on its stack while it runs; the copy keeps to
// the real fields.
class Fields {
public:
    static const Fields& get() {
        static const Fields fields;
        return fields;
    }

    const std::vector<Field>& all() const { return _all; }

    size_t index_of(const void* storage) const {
        const auto it = _by_storage.find(storage);
        DORIS_CHECK(it != _by_storage.end()) << "test::set_config() takes a config field";
        return it->second;
    }

    size_t index_of(const std::string& name) const {
        const auto it = _by_name.find(name);
        DORIS_CHECK(it != _by_name.end()) << "config::" << name << " was registered after start-up";
        return it->second;
    }

private:
    Fields() {
        for (const auto& [name, field] : *config::Register::_s_field_map) {
            const auto* const type = std::ranges::find(kTypeNames, std::string_view(field.type));
            DORIS_CHECK(type != kTypeNames.end())
                    << "config::" << name << " has type " << field.type
                    << ", which test_config.cpp does not handle";
            _by_storage.emplace(field.storage, _all.size());
            _by_name.emplace(name, _all.size());
            _all.push_back({.name = name,
                            .type = static_cast<size_t>(type - kTypeNames.begin()),
                            .storage = field.storage,
                            .valmutable = field.valmutable});
        }
    }

    std::vector<Field> _all;
    std::unordered_map<const void*, size_t> _by_storage;
    std::unordered_map<std::string, size_t> _by_name;
};

using Snapshot = std::vector<ConfigValue>;

template <typename T>
T read_storage(const Field& field) {
    if constexpr (std::is_same_v<T, bool> || std::is_same_v<T, int16_t> ||
                  std::is_same_v<T, int32_t> || std::is_same_v<T, int64_t> ||
                  std::is_same_v<T, double>) {
        if (field.valmutable) {
            return static_cast<const config::AtomicConfig<T>*>(field.storage)->load();
        }
    } else if constexpr (std::is_same_v<T, std::string>) {
        if (field.valmutable) {
            return static_cast<const config::MutableStringConfig*>(field.storage)->get();
        }
    }
    return *static_cast<const T*>(field.storage);
}

template <typename T>
void write_storage(const Field& field, const T& value) {
    if constexpr (std::is_same_v<T, bool> || std::is_same_v<T, int16_t> ||
                  std::is_same_v<T, int32_t> || std::is_same_v<T, int64_t> ||
                  std::is_same_v<T, double>) {
        if (field.valmutable) {
            static_cast<config::AtomicConfig<T>*>(field.storage)->store(value);
            return;
        }
    } else if constexpr (std::is_same_v<T, std::string>) {
        if (field.valmutable) {
            static_cast<config::MutableStringConfig*>(field.storage)->set(value);
            return;
        }
    }
    *static_cast<T*>(field.storage) = value;
}

ConfigValue read(const Field& field) {
    ConfigValue value = kValueMakers[field.type]();
    std::visit([&]<typename T>(T& v) { v = read_storage<T>(field); }, value);
    return value;
}

void assign(const Field& field, const ConfigValue& value) {
    DORIS_CHECK(value.index() == field.type);
    std::visit([&]<typename T>(const T& v) { write_storage<T>(field, v); }, value);
}

// Doubles compare by their bits: a NaN equals itself, and a -0.0 that a test wrote over 0.0 is a
// write.
template <typename T>
bool same(const T& a, const T& b) {
    if constexpr (std::is_same_v<T, double>) {
        return std::bit_cast<uint64_t>(a) == std::bit_cast<uint64_t>(b);
    } else if constexpr (std::is_same_v<T, std::vector<double>>) {
        return std::ranges::equal(a, b, same<double>);
    } else {
        return a == b;
    }
}

bool holds(const Field& field, const ConfigValue& value) {
    return std::visit(
            [&]<typename T>(const T& v) {
                if constexpr (std::is_same_v<T, bool> || std::is_same_v<T, int16_t> ||
                              std::is_same_v<T, int32_t> || std::is_same_v<T, int64_t> ||
                              std::is_same_v<T, double>) {
                    if (field.valmutable) {
                        return same(
                                static_cast<const config::AtomicConfig<T>*>(field.storage)->load(),
                                v);
                    }
                } else if constexpr (std::is_same_v<T, std::string>) {
                    if (field.valmutable) {
                        return static_cast<const config::MutableStringConfig*>(field.storage)
                                ->equals(v);
                    }
                }
                return same(*static_cast<const T*>(field.storage), v);
            },
            value);
}

Snapshot take() {
    const auto& fields = Fields::get().all();
    Snapshot snapshot;
    snapshot.reserve(fields.size());
    for (const Field& field : fields) {
        snapshot.push_back(read(field));
    }
    return snapshot;
}

template <typename T>
std::string scalar_config_string(const T& v) {
    if constexpr (std::is_same_v<T, bool>) {
        return v ? "true" : "false";
    } else if constexpr (std::is_same_v<T, std::string>) {
        return v;
    } else {
        // Integers, and the shortest text that reads back as the same double.
        return fmt::format("{}", v);
    }
}

// The value as config::set_config() and be.conf take it; vectors are comma-separated.
std::string config_string(const ConfigValue& value) {
    return std::visit(
            []<typename T>(const T& v) {
                if constexpr (kIsVector<T>) {
                    std::string text;
                    for (size_t i = 0; i < v.size(); ++i) {
                        text += (i == 0 ? "" : ",");
                        text += scalar_config_string(static_cast<T::value_type>(v[i]));
                    }
                    return text;
                } else {
                    return scalar_config_string(v);
                }
            },
            value);
}

// The value as config::set_config() writes it into config::full_conf_map (operator<<).
std::string conf_map_string(const ConfigValue& value) {
    std::ostringstream out;
    std::visit(
            [&]<typename T>(const T& v) {
                if constexpr (kIsVector<T>) {
                    for (size_t i = 0; i < v.size(); ++i) {
                        out << (i == 0 ? "" : ", ") << static_cast<T::value_type>(v[i]);
                    }
                } else {
                    out << v;
                }
            },
            value);
    return out.str();
}

bool passes_validator(const Field& field, const ConfigValue& candidate) {
    const auto* validators = config::RegisterConfValidator::_s_field_validator;
    if (validators == nullptr) {
        return true;
    }
    const auto it = validators->find(field.name);
    if (it == validators->end()) {
        return true;
    }
    return std::visit([&]<typename T>(const T& v) { return it->second(&v); }, candidate);
}

// Whether config::update_config() for the field reaches the storage engine: for these it resizes
// the engine's memtable flush pools through ExecEnv::storage_engine(), which dereferences the
// engine. Most unit tests install none, and with none there is no pool to resize: the update is
// skipped then, as it was when tests wrote these fields directly.
bool update_needs_storage_engine(const std::string& name) {
    return name == "flush_thread_num_per_store" ||
           name == "high_priority_flush_thread_num_per_store" ||
           name == "max_flush_thread_num_per_cpu";
}

// What config::set_config() does once a value is stored (UPDATE_FIELD in config.cpp): the full
// config map, the field's update callback, and update_config(). The caller holds the config lock.
void publish(const Field& field, const ConfigValue& old_value, const ConfigValue& new_value) {
    if (config::full_conf_map != nullptr) {
        (*config::full_conf_map)[field.name] = conf_map_string(new_value);
    }
    const auto* callbacks = config::RegisterConfUpdateCallback::_s_field_update_callback;
    if (callbacks != nullptr) {
        const auto it = callbacks->find(field.name);
        if (it != callbacks->end()) {
            std::visit([&]<typename T>(
                               const T& old_v) { it->second(&old_v, &std::get<T>(new_value)); },
                       old_value);
        }
    }
    if (!update_needs_storage_engine(field.name) ||
        ExecEnv::GetInstance()->_storage_engine != nullptr) {
        config::update_config(field.name, config_string(new_value));
    }
}

// Reports every field that differs from `expected`, except the `unchecked` ones (indexes into
// Fields::all()).
void report(const ConfigIsolation::Sink& sink, const Snapshot& expected, const char* scope,
            const std::string& name, const std::set<size_t>& unchecked = {}) {
    const auto& fields = Fields::get().all();
    for (size_t i = 0; i < fields.size(); ++i) {
        if (!holds(fields[i], expected[i]) && !unchecked.contains(i)) {
            sink(ConfigWrite {.scope = scope,
                              .name = name,
                              .field = fields[i].name,
                              .expected = config_string(expected[i]),
                              .actual = config_string(read(fields[i]))});
        }
    }
}

// Sets every field that differs from `target` back to it, the way config::set_config() sets a
// value, except for the validator (a field may be valid only together with others that are not
// back yet) and persisting to be_custom.conf.
void reset(const Snapshot& target) {
    const auto& fields = Fields::get().all();
    for (size_t i = 0; i < fields.size(); ++i) {
        if (holds(fields[i], target[i])) {
            continue;
        }
        std::scoped_lock lock(*config::get_mutable_string_config_lock());
        const ConfigValue old_value = read(fields[i]);
        assign(fields[i], target[i]);
        publish(fields[i], old_value, target[i]);
    }
}

// Runs a declaration, which assigns fields directly, on top of `base`, then validates and
// publishes what it changed. Returns why the declaration is rejected, after undoing it, or an
// empty string.
std::string declare(ConfigIsolation::Declaration declaration, const Snapshot& base,
                    const std::string& what) {
    declaration();
    const auto& fields = Fields::get().all();
    std::vector<size_t> changed;
    for (size_t i = 0; i < fields.size(); ++i) {
        if (!holds(fields[i], base[i])) {
            changed.push_back(i);
        }
    }
    std::scoped_lock lock(*config::get_mutable_string_config_lock());
    std::vector<std::string> rejected;
    for (size_t i : changed) {
        const ConfigValue current = read(fields[i]);
        if (!passes_validator(fields[i], current)) {
            rejected.push_back(
                    fmt::format("config::{} = {}", fields[i].name, config_string(current)));
        }
    }
    if (!rejected.empty()) {
        // Nothing has seen the declared values yet: no callback to run.
        for (size_t i : changed) {
            assign(fields[i], base[i]);
        }
        return fmt::format("{} sets {}, which the validator rejects", what,
                           fmt::join(rejected, ", "));
    }
    for (size_t i : changed) {
        publish(fields[i], base[i], read(fields[i]));
    }
    return "";
}

std::string escape(std::string_view text) {
    std::string escaped;
    escaped.reserve(text.size());
    for (char c : text) {
        switch (c) {
        case '\\':
            escaped += "\\\\";
            break;
        case '\t':
            escaped += "\\t";
            break;
        case '\n':
            escaped += "\\n";
            break;
        case '\r':
            escaped += "\\r";
            break;
        default:
            escaped += c;
        }
    }
    return escaped;
}

std::vector<detail::DeclarationSite>& declarations() {
    static auto* sites = new std::vector<detail::DeclarationSite>();
    return *sites;
}

// The instance of the listener in main(), for test::set_config().
ConfigIsolation* g_listener_isolation = nullptr;

// Whether this process is the child a thread-safe death test starts: doris_be_test run again,
// with the one test that has the death test and a flag that names the statement expected to die.
// (A "fast" death test forks the test's own process instead, which keeps the parent's state.)
bool in_death_test_child() {
    return !GTEST_FLAG_GET(internal_run_death_test).empty();
}

// The report lines of this process, for config_report_exit_code().
std::vector<std::string>& reported_writes() {
    static auto* writes = new std::vector<std::string>();
    return *writes;
}

ConfigIsolation::Sink report_sink() {
    // The child would report the parent's writes once more: it runs the same test up to the
    // statement expected to die.
    if (in_death_test_child()) {
        return [](const ConfigWrite& /*write*/) {};
    }
    FILE* out = stderr;
    const char* path = std::getenv("DORIS_UT_CONFIG_REPORT");
    if (path != nullptr && path[0] != '\0') {
        out = std::fopen(path, "w");
        DORIS_CHECK(out != nullptr) << "cannot open DORIS_UT_CONFIG_REPORT " << path;
    }
    return [out](const ConfigWrite& write) {
        reported_writes().push_back(format_config_write(write));
        const std::string line = reported_writes().back() + "\n";
        std::fwrite(line.data(), 1, line.size(), out);
        std::fflush(out);
    };
}

std::string declared_suite_name_of(const ::testing::TestInfo& info) {
    return detail::declared_suite_name(info.test_suite_name(), info.type_param() != nullptr);
}

class ConfigListener final : public ::testing::EmptyTestEventListener {
public:
    ConfigListener() : _isolation(report_sink()) {
        DORIS_CHECK(g_listener_isolation == nullptr);
        g_listener_isolation = &_isolation;
    }
    ~ConfigListener() override { g_listener_isolation = nullptr; }

    ConfigListener(const ConfigListener&) = delete;
    ConfigListener& operator=(const ConfigListener&) = delete;

    void OnTestProgramStart(const ::testing::UnitTest& unit_test) override {
        // Every test of the binary, filtered out or not, so a declaration is checked the same
        // way whatever runs.
        std::set<std::pair<std::string, std::string>> tests;
        for (int i = 0; i < unit_test.total_test_suite_count(); ++i) {
            const ::testing::TestSuite* suite = unit_test.GetTestSuite(i);
            for (int j = 0; j < suite->total_test_count(); ++j) {
                const ::testing::TestInfo* info = suite->GetTestInfo(j);
                const std::string suite_name = declared_suite_name_of(*info);
                tests.emplace(suite_name, "");
                tests.emplace(suite_name, detail::declared_test_name(info->name()));
            }
        }
        const std::vector<std::string> errors = detail::check_declarations(declarations(), tests);
        DORIS_CHECK(errors.empty()) << ":\n" << fmt::format("{}", fmt::join(errors, "\n"));
        for (const auto& site : declarations()) {
            _declarations.emplace(std::pair(site.suite, site.test), site.apply);
        }
    }

    void OnEnvironmentsSetUpEnd(const ::testing::UnitTest& /*unit_test*/) override {
        _isolation.begin_program();
    }

    void OnTestSuiteStart(const ::testing::TestSuite& suite) override {
        const std::string declared =
                detail::declared_suite_name(suite.name(), suite.type_param() != nullptr);
        _isolation.begin_suite(suite.name(), find(declared, ""));
    }

    void OnTestStart(const ::testing::TestInfo& info) override {
        const std::string error = _isolation.begin_test(
                fmt::format("{}.{}", info.test_suite_name(), info.name()),
                find(declared_suite_name_of(info), detail::declared_test_name(info.name())));
        // A fatal failure here keeps gtest from running the test after building its fixture.
        ASSERT_TRUE(error.empty()) << error;
    }

    void OnTestEnd(const ::testing::TestInfo& /*info*/) override { _isolation.end_test(); }

    void OnTestSuiteEnd(const ::testing::TestSuite& /*suite*/) override { _isolation.end_suite(); }

    // In a thread-safe death test's child, gtest forwards no event to listeners, so none of the
    // above runs there. The child would run its test without the test's declarations, and
    // test::set_config() would stop it for want of a running test: if a suite declares
    // enable_x = true and its death test expects the statement to die because of it, the child
    // runs the statement with enable_x = false and it does not die. So the child's last global
    // environment calls this, and it starts the one test the child runs as the events would. The
    // child ends in that test's statement, so nothing ends the test; what SetUpTestSuite()
    // writes, which the parent undoes before the first test, stays.
    void start_death_test_child(const ::testing::UnitTest& unit_test) {
        OnTestProgramStart(unit_test);
        OnEnvironmentsSetUpEnd(unit_test);
        const ::testing::TestSuite* suite = nullptr;
        const ::testing::TestInfo* info = nullptr;
        for (int i = 0; i < unit_test.total_test_suite_count(); ++i) {
            for (int j = 0; j < unit_test.GetTestSuite(i)->total_test_count(); ++j) {
                if (unit_test.GetTestSuite(i)->GetTestInfo(j)->should_run()) {
                    DORIS_CHECK(info == nullptr) << "a death test's child runs one test";
                    suite = unit_test.GetTestSuite(i);
                    info = suite->GetTestInfo(j);
                }
            }
        }
        DORIS_CHECK(info != nullptr) << "a death test's child runs one test";
        OnTestSuiteStart(*suite);
        // The parent's test passed the same declarations before it started the child.
        const std::string error = _isolation.begin_test(
                fmt::format("{}.{}", info->test_suite_name(), info->name()),
                find(declared_suite_name_of(*info), detail::declared_test_name(info->name())));
        DORIS_CHECK(error.empty()) << error;
    }

private:
    ConfigIsolation::Declaration find(const std::string& suite, const std::string& test) const {
        const auto it = _declarations.find(std::pair(suite, test));
        return it == _declarations.end() ? nullptr : it->second;
    }

    ConfigIsolation _isolation;
    std::map<std::pair<std::string, std::string>, ConfigIsolation::Declaration> _declarations;
};

// Starts the test of a thread-safe death test's child (ConfigListener::start_death_test_child()).
class DeathTestChildEnvironment final : public ::testing::Environment {
public:
    explicit DeathTestChildEnvironment(ConfigListener* listener) : _listener(listener) {}

    void SetUp() override {
        _listener->start_death_test_child(*::testing::UnitTest::GetInstance());
    }

private:
    ConfigListener* const _listener;
};

} // namespace

struct ConfigIsolation::State {
    Sink sink;
    std::optional<Snapshot> baseline;
    // Where the current suite's tests start: the baseline plus the suite's declaration.
    std::optional<Snapshot> suite_start;
    std::string suite;
    // Why every test of the suite fails: its declaration was rejected.
    std::string suite_error;
    bool first_test = false;
    // What the current test may leave: where it started plus its set_config() calls.
    std::optional<Snapshot> test_expected;
    // The fields the current test expects the code under test to change (expect_config_change()),
    // which the end of the test does not check.
    std::set<size_t> expected_changes;
    // What the current test registered with on_config_reset(), in registration order.
    std::vector<std::function<void()>> reset_hooks;
    std::string test;
};

ConfigIsolation::ConfigIsolation(Sink sink) : _state(std::make_unique<State>()) {
    _state->sink = std::move(sink);
}

ConfigIsolation::~ConfigIsolation() = default;

void ConfigIsolation::begin_program() {
    // GTEST_REPEAT sets the environments up again for each round; every round starts from the
    // first round's baseline.
    if (!_state->baseline.has_value()) {
        _state->baseline = take();
    }
}

void ConfigIsolation::begin_suite(const std::string& suite, Declaration declaration) {
    State& s = *_state;
    DORIS_CHECK(s.baseline.has_value());
    DORIS_CHECK(!s.suite_start.has_value());
    report(s.sink, *s.baseline, "between_suites", s.suite);
    reset(*s.baseline);
    s.suite = suite;
    s.suite_error = declaration == nullptr
                            ? ""
                            : declare(declaration, *s.baseline,
                                      fmt::format("DORIS_TEST_SUITE_CONFIG({})", suite));
    s.suite_start = take();
    s.first_test = true;
}

std::string ConfigIsolation::begin_test(const std::string& test, Declaration declaration) {
    State& s = *_state;
    DORIS_CHECK(s.suite_start.has_value());
    DORIS_CHECK(!s.test_expected.has_value());
    if (s.first_test) {
        report(s.sink, *s.suite_start, "suite_setup", s.suite);
    } else {
        report(s.sink, *s.suite_start, "between_tests", s.test);
    }
    s.first_test = false;
    reset(*s.suite_start);
    s.test = test;
    std::string error = s.suite_error;
    if (error.empty() && declaration != nullptr) {
        error = declare(declaration, *s.suite_start, fmt::format("DORIS_TEST_CONFIG({})", test));
    }
    s.test_expected = take();
    return error;
}

void ConfigIsolation::end_test() {
    State& s = *_state;
    DORIS_CHECK(s.test_expected.has_value());
    report(s.sink, *s.test_expected, "test", s.test, s.expected_changes);
    reset(*s.suite_start);
    s.test_expected.reset();
    s.expected_changes.clear();
    // After the test has ended, so a hook cannot call set_config(); a direct write is reported
    // when the next test or the suite's end checks.
    std::vector<std::function<void()>> hooks = std::move(s.reset_hooks);
    s.reset_hooks.clear();
    for (const auto& hook : std::views::reverse(hooks)) {
        hook();
    }
}

void ConfigIsolation::end_suite() {
    State& s = *_state;
    DORIS_CHECK(s.suite_start.has_value());
    DORIS_CHECK(!s.test_expected.has_value());
    report(s.sink, *s.suite_start, "suite_teardown", s.suite);
    reset(*s.baseline);
    s.suite_start.reset();
}

std::string ConfigIsolation::set_config(void* field, ConfigValue value) {
    State& s = *_state;
    DORIS_CHECK(s.test_expected.has_value())
            << "test::set_config() is for a running test; declare a suite's or a test's values "
               "with DORIS_TEST_SUITE_CONFIG or DORIS_TEST_CONFIG";
    const size_t i = Fields::get().index_of(field);
    const Field& target = Fields::get().all()[i];
    DORIS_CHECK(value.index() == target.type);
    {
        std::scoped_lock lock(*config::get_mutable_string_config_lock());
        if (!passes_validator(target, value)) {
            return fmt::format("test::set_config(config::{}, {}): the validator rejects the value",
                               target.name, config_string(value));
        }
        const ConfigValue old_value = read(target);
        assign(target, value);
        publish(target, old_value, value);
    }
    (*s.test_expected)[i] = std::move(value);
    return "";
}

std::string ConfigIsolation::set_config_by_name(const std::string& name, const std::string& value) {
    State& s = *_state;
    DORIS_CHECK(s.test_expected.has_value()) << "test::set_config_by_name() is for a running test; "
                                                "declare a suite's or a test's values "
                                                "with DORIS_TEST_SUITE_CONFIG or DORIS_TEST_CONFIG";
    const Status status = config::set_config(name, value, false, true);
    if (!status.ok()) {
        return fmt::format(R"(test::set_config_by_name("{}", "{}"): {})", name, value,
                           status.to_string());
    }
    const size_t i = Fields::get().index_of(name);
    (*s.test_expected)[i] = read(Fields::get().all()[i]);
    return "";
}

void ConfigIsolation::expect_config_change(const void* field) {
    State& s = *_state;
    DORIS_CHECK(s.test_expected.has_value())
            << "test::expect_config_change() is for a running test, from its fixture's "
               "construction to its destruction";
    s.expected_changes.insert(Fields::get().index_of(field));
}

void ConfigIsolation::on_config_reset(std::function<void()> fn) {
    State& s = *_state;
    DORIS_CHECK(s.test_expected.has_value())
            << "test::on_config_reset() is for a running test, from its fixture's construction to "
               "its destruction";
    s.reset_hooks.push_back(std::move(fn));
}

void set_config_value(void* field, ConfigValue value) {
    DORIS_CHECK(g_listener_isolation != nullptr)
            << "test::set_config() needs the config listener that doris_be_test's main() installs";
    const std::string error = g_listener_isolation->set_config(field, std::move(value));
    ASSERT_TRUE(error.empty()) << error;
}

void set_config_by_name(const std::string& name, const std::string& value) {
    DORIS_CHECK(g_listener_isolation != nullptr)
            << "test::set_config_by_name() needs the config listener that doris_be_test's main() "
               "installs";
    const std::string error = g_listener_isolation->set_config_by_name(name, value);
    ASSERT_TRUE(error.empty()) << error;
}

void expect_config_change_of(const void* field) {
    DORIS_CHECK(g_listener_isolation != nullptr)
            << "test::expect_config_change() needs the config listener that doris_be_test's main() "
               "installs";
    g_listener_isolation->expect_config_change(field);
}

void on_config_reset(std::function<void()> fn) {
    DORIS_CHECK(g_listener_isolation != nullptr)
            << "test::on_config_reset() needs the config listener that doris_be_test's main() "
               "installs";
    g_listener_isolation->on_config_reset(std::move(fn));
}

::testing::TestEventListener* create_config_listener() {
    auto* listener = new ConfigListener();
    if (in_death_test_child()) {
        // main() calls this after the static initializers have added theirs, so it is the last
        // global environment and sees what the others set, as OnEnvironmentsSetUpEnd() does.
        ::testing::AddGlobalTestEnvironment(new DeathTestChildEnvironment(listener));
    }
    return listener;
}

int config_report_exit_code() {
    return detail::config_report_exit_code(reported_writes(), std::getenv("DORIS_UT_CONFIG_STRICT"),
                                           stderr);
}

ConfigDeclaration::ConfigDeclaration(const char* suite, const char* test, void (*apply)(),
                                     const char* file, int line) {
    declarations().push_back(
            {.suite = suite, .test = test, .apply = apply, .file = file, .line = line});
}

std::string format_config_write(const ConfigWrite& write) {
    return fmt::format("config_write\t{}\t{}\t{}\t{}\t{}", escape(write.scope), escape(write.name),
                       escape(write.field), escape(write.expected), escape(write.actual));
}

namespace detail {

int config_report_exit_code(const std::vector<std::string>& writes, const char* strict,
                            std::FILE* out) {
    if (writes.empty()) {
        return 0;
    }
    // Unset, empty or anything but "0" fails the run (D-24): what a test leaves in the config
    // reaches whichever test the same process runs next.
    const bool fail = strict == nullptr || std::string_view(strict) != "0";
    fmt::print(out, "{} config write(s) that no declaration or test::set_config() covers{}:\n{}\n",
               writes.size(),
               fail ? " (the run fails; DORIS_UT_CONFIG_STRICT=0 only reports them)"
                    : " (DORIS_UT_CONFIG_STRICT=0: reported only)",
               fmt::join(writes, "\n"));
    return fail ? 1 : 0;
}

std::string declared_suite_name(std::string_view name, bool typed) {
    if (typed) {
        // TYPED_TEST suites are Suite/0, TYPED_TEST_P ones Prefix/Suite/0.
        const size_t suffix = name.rfind('/');
        DORIS_CHECK(suffix != std::string_view::npos) << name;
        name = name.substr(0, suffix);
    }
    // TEST_P suites are Prefix/Suite.
    const size_t prefix = name.rfind('/');
    return std::string(prefix == std::string_view::npos ? name : name.substr(prefix + 1));
}

std::string declared_test_name(std::string_view name) {
    // TEST_P tests are Test/0.
    return std::string(name.substr(0, name.find('/')));
}

std::vector<std::string> check_declarations(
        const std::vector<DeclarationSite>& declarations,
        const std::set<std::pair<std::string, std::string>>& tests) {
    std::vector<std::string> errors;
    std::map<std::pair<std::string, std::string>, const DeclarationSite*> seen;
    for (const DeclarationSite& site : declarations) {
        const std::string what =
                site.test.empty() ? fmt::format("DORIS_TEST_SUITE_CONFIG({})", site.suite)
                                  : fmt::format("DORIS_TEST_CONFIG({}, {})", site.suite, site.test);
        const auto key = std::pair(site.suite, site.test);
        if (!tests.contains(key)) {
            errors.push_back(fmt::format("{}:{}: {} names no {} of this binary", site.file,
                                         site.line, what, site.test.empty() ? "suite" : "test"));
        }
        const auto [earlier, inserted] = seen.emplace(key, &site);
        if (!inserted) {
            errors.push_back(fmt::format("{}:{}: {} repeats the one at {}:{}", site.file, site.line,
                                         what, earlier->second->file, earlier->second->line));
        }
    }
    return errors;
}

} // namespace detail
} // namespace doris::test

// NOLINTEND(readability-inconsistent-ifelse-braces)
