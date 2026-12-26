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

#include "exprs/regexp_jit.h"

#include <gtest/gtest.h>
#include <re2/re2.h>

#include <array>
#include <string>

namespace doris {
namespace {

constexpr char Q28_PATTERN[] = R"(^https?://(?:www\.)?([^/]+)/.*$)";

#if defined(__linux__) && (defined(__x86_64__) || defined(__AARCH64EL__))
void expect_same_capture(const RegexpJitMatcher& matcher, const re2::RE2& re,
                         const std::string& input) {
    SCOPED_TRACE(input);
    std::array<re2::StringPiece, 2> captures;
    const bool expected = re.Match(input, 0, input.size(), re2::RE2::UNANCHORED, captures.data(),
                                   captures.size());
    uint64_t capture[2];
    const auto function = matcher.function();
    ASSERT_NE(function, nullptr);
    ASSERT_EQ(RegexpJitMatcher::match(function, input.data(), input.size(), capture), expected);
    if (expected) {
        EXPECT_EQ(captures[0].data(), input.data());
        EXPECT_EQ(captures[0].size(), input.size());
        EXPECT_EQ(input.data() + capture[0], captures[1].data());
        EXPECT_EQ(capture[1] - capture[0], captures[1].size());
    }
}
#endif

TEST(RegexpJitTest, CompareCapturesWithRe2) {
#if defined(__linux__) && (defined(__x86_64__) || defined(__AARCH64EL__))
    re2::RE2::Options options;
    options.set_dot_nl(true);
    const re2::RE2 re(Q28_PATTERN, options);
    ASSERT_TRUE(re.ok());
    const auto matcher = RegexpJitMatcher::compile(re);
    ASSERT_NE(matcher, nullptr);

    const std::array<std::string, 11> cases {
            "http://example.com/path",
            "https://www.example.com/",
            "https://www./",
            "https://例子.test/path\n",
            "https://1234567890123456789012345678901234567890.example/path",
            "https://0123456789abcdef/",
            "https://0123456789abcde/",
            "https:///path",
            "https://example.com",
            "plain",
            "",
    };
    for (const auto& input : cases) {
        expect_same_capture(*matcher, re, input);
    }
#else
    const re2::RE2 re(Q28_PATTERN);
    EXPECT_EQ(RegexpJitMatcher::compile(re), nullptr);
#endif
}

#if defined(__linux__) && (defined(__x86_64__) || defined(__AARCH64EL__))
TEST(RegexpJitTest, OptionalLiteralAndWildcardMatchOneCodePoint) {
    re2::RE2::Options options;
    options.set_dot_nl(true);
    // SQL string unescaping turns the ClickBench prefix into www plus a dot.
    const re2::RE2 re(R"(^https?://(?:www.)?([^/]+)/.*$)", options);
    ASSERT_TRUE(re.ok());
    const auto matcher = RegexpJitMatcher::compile(re);
    ASSERT_NE(matcher, nullptr);
    for (const auto* input :
         {"https://www.example.org/a", "http://wwwXexample.org/z", "https://wwwéhost/a",
          "https://www点例子/a", "https://www😀host/a", "https://www\nhost/\n",
          "https://www/host/z", "https://www./", "https://www😀/", "https://www/a", "https://www",
          "http://foo/", "https:///a", "other", ""}) {
        ASSERT_NO_FATAL_FAILURE(expect_same_capture(*matcher, re, input));
    }
    ASSERT_NO_FATAL_FAILURE(
            expect_same_capture(*matcher, re, std::string("http://www\0host/", 16)));
}

TEST(RegexpJitTest, OptionalWildcardRestoresPositionAndCapture) {
    re2::RE2::Options options;
    options.set_dot_nl(true);
    const re2::RE2 re(R"(^(?:pre.)?([^:]+):end$)", options);
    ASSERT_TRUE(re.ok());
    const auto matcher = RegexpJitMatcher::compile(re);
    ASSERT_NE(matcher, nullptr);
    for (const auto* input : {"pre:end", "preA:end", "preé:end", "pre界text:end", "prex:y:end",
                              "pre", "preyabc:end", "foo:end", "pre\nzzz:end"}) {
        ASSERT_NO_FATAL_FAILURE(expect_same_capture(*matcher, re, input));
    }
    // Without dot-all the wildcard does not accept newline.
    EXPECT_EQ(RegexpJitMatcher::compile(re2::RE2(R"(^(?:pre.)?([^:]+):end$)")), nullptr);
}

TEST(RegexpJitTest, CompareCapturesAcrossTwoDelimiterScans) {
    const re2::RE2 re(R"(^a?(a?)[^:]+:[^/]+/z$)");
    ASSERT_TRUE(re.ok());
    const auto matcher = RegexpJitMatcher::compile(re);
    ASSERT_NE(matcher, nullptr);

    const std::array<std::string, 6> cases {
            "ab:c/z",
            "aab:c/z",
            // The capture must give up the second 'a' so [^:]+ can consume it.
            "aa:c/z",
            // The colon occupies the last lane of the first 16-byte scan.
            "aa1234567890123é:c/z",
            "aab:/z",
            "aab:c/zz",
    };
    for (const auto& input : cases) {
        ASSERT_NO_FATAL_FAILURE(expect_same_capture(*matcher, re, input));
    }
}
#endif

TEST(RegexpJitTest, RejectUnsupportedPatterns) {
    re2::RE2::Options options;
    options.set_dot_nl(true);
    for (const char* pattern : {"([^/]+)/.*", "(?m)^([^/]+)/.*$", "^([^/]+)x.*$", "^([^/]{2})/.*$",
                                "^([^/]+?)/.*$", "^([^/]+)/(.+)$", "^(?:pre..)?([^/]+)/.*$",
                                "^(?:pre.x)?([^/]+)/.*$", "^(?:(?i:pre).)?([^/]+)/.*$"}) {
        SCOPED_TRACE(pattern);
        const re2::RE2 re(pattern, options);
        ASSERT_TRUE(re.ok());
        EXPECT_EQ(RegexpJitMatcher::compile(re), nullptr);
    }
}

} // namespace
} // namespace doris
