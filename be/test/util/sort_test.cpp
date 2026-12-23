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

#include "util/sort.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <limits>
#include <numeric>
#include <random>
#include <string>
#include <type_traits>
#include <vector>

#include "common/compare.h"

namespace doris::util_sort_test {

const std::vector<size_t> kTestSizes = {0,  1,  2,  3,   7,   16,  17,   20,   21,   31,
                                        32, 33, 64, 127, 128, 300, 1000, 5000, 40000};

enum class Pattern {
    Random,
    Sorted,
    Reverse,
    FewUnique,
    OrganPipe,
    AllEqual,
};

const std::vector<Pattern> kTestPatterns = {Pattern::Random,    Pattern::Sorted,
                                            Pattern::Reverse,   Pattern::FewUnique,
                                            Pattern::OrganPipe, Pattern::AllEqual};

std::vector<int> make_keys(size_t n, Pattern pattern, std::mt19937_64& rng) {
    std::vector<int> keys(n);
    switch (pattern) {
    case Pattern::Random:
        for (auto& k : keys) {
            k = static_cast<int>(rng() % 1000000);
        }
        break;
    case Pattern::Sorted:
        for (size_t i = 0; i < n; ++i) {
            keys[i] = static_cast<int>(i);
        }
        break;
    case Pattern::Reverse:
        for (size_t i = 0; i < n; ++i) {
            keys[i] = static_cast<int>(n - i);
        }
        break;
    case Pattern::FewUnique:
        for (auto& k : keys) {
            k = static_cast<int>(rng() % 8);
        }
        break;
    case Pattern::OrganPipe:
        for (size_t i = 0; i < n; ++i) {
            keys[i] = static_cast<int>(i < n / 2 ? i : n - i);
        }
        break;
    case Pattern::AllEqual:
        for (auto& k : keys) {
            k = 42;
        }
        break;
    }
    return keys;
}

struct Tracked {
    int value = 0;
    static inline int live = 0;

    explicit Tracked(int v) : value(v) { ++live; }
    Tracked(const Tracked& o) : value(o.value) { ++live; }
    Tracked(Tracked&& o) noexcept : value(o.value) { ++live; }
    Tracked& operator=(const Tracked&) = default;
    Tracked& operator=(Tracked&&) noexcept = default;
    ~Tracked() { --live; }
};

struct ComparisonLimitReached : std::exception {};

} // namespace doris::util_sort_test

namespace doris {

TEST(UtilSortTest, MatchesStdSortTriviallyCopyable) {
    using namespace util_sort_test;
    std::mt19937_64 rng(12345);
    for (size_t n : kTestSizes) {
        for (Pattern pattern : kTestPatterns) {
            std::vector<int> keys = make_keys(n, pattern, rng);

            std::vector<int> a = keys;
            std::vector<int> b = keys;
            doris::sort(a.begin(), a.end());
            std::sort(b.begin(), b.end());
            ASSERT_EQ(a, b) << "size=" << n << " pattern=" << static_cast<int>(pattern);

            std::vector<int> c = keys;
            std::vector<int> d = keys;
            auto greater = [](int x, int y) { return x > y; };
            doris::sort(c.begin(), c.end(), greater);
            std::sort(d.begin(), d.end(), greater);
            ASSERT_EQ(c, d) << "size=" << n << " pattern=" << static_cast<int>(pattern)
                            << " (reverse comparator)";
        }
    }
}

TEST(UtilSortTest, FloatingLessPreservesNaNAndFiniteValues) {
    const auto check_type = []<typename T>() {
        using Bits = std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>;
        const T nan = std::numeric_limits<T>::quiet_NaN();
        std::vector<T> values = {1,  2,  3,  4,  5,  6,  7,  8,  9,  10, nan,
                                 12, 13, 14, 15, 16, 17, 18, 19, 20, 0};
        const std::vector<T> expected = {0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10,
                                         12, 13, 14, 15, 16, 17, 18, 19, 20, nan};
        doris::Less<T> less;
        doris::sort(values.begin(), values.end(), less);
        EXPECT_TRUE(std::is_sorted(values.begin(), values.end(), less));
        for (size_t i = 0; i < expected.size(); ++i) {
            EXPECT_EQ(std::bit_cast<Bits>(expected[i]), std::bit_cast<Bits>(values[i])) << i;
        }
    };
    check_type.template operator()<float>();
    check_type.template operator()<double>();
}

TEST(UtilSortTest, ReversedDisjointHalves) {
    for (size_t n = 2; n <= 64; ++n) {
        std::vector<uint32_t> expected(n);
        std::iota(expected.begin(), expected.end(), 0);
        auto values = expected;
        // At n = 22 every backward merge step takes from the left half [11, 21].
        std::ranges::rotate(values, values.begin() + n / 2);
        doris::sort(values.begin(), values.end());
        EXPECT_EQ(expected, values) << "size=" << n;
    }
}

TEST(UtilSortTest, NonDefaultConstructibleTriviallyCopyable) {
    using namespace util_sort_test;
    struct NoDefault {
        int key;
        int payload;
        NoDefault() = delete;
        NoDefault(int k, int p) : key(k), payload(p) {}
    };
    static_assert(std::is_trivially_copyable_v<NoDefault>);

    auto less = [](const NoDefault& x, const NoDefault& y) { return x.key < y.key; };

    std::mt19937_64 rng(11111);
    for (size_t n : kTestSizes) {
        std::vector<int> keys = make_keys(n, Pattern::Random, rng);

        std::vector<NoDefault> a;
        a.reserve(n);
        for (size_t i = 0; i < n; ++i) {
            a.emplace_back(keys[i], static_cast<int>(i));
        }

        doris::sort(a.begin(), a.end(), less);

        for (size_t i = 1; i < n; ++i) {
            ASSERT_FALSE(less(a[i], a[i - 1])) << "size=" << n;
        }
    }
}

TEST(UtilSortTest, OverAlignedTriviallyCopyable) {
    struct alignas(64) Aligned {
        uint64_t key;
        char padding[56];
    };
    static_assert(std::is_trivially_copyable_v<Aligned>);
    static_assert(alignof(Aligned) == 64);

    auto less = [](const Aligned& x, const Aligned& y) {
        EXPECT_EQ(reinterpret_cast<uintptr_t>(&x) % alignof(Aligned), size_t {0});
        EXPECT_EQ(reinterpret_cast<uintptr_t>(&y) % alignof(Aligned), size_t {0});
        return x.key < y.key;
    };

    std::mt19937_64 rng(22222);
    for (size_t n : {size_t {65}, size_t {128}, size_t {300}, size_t {5000}}) {
        std::vector<Aligned> a(n);
        for (size_t i = 0; i < n; ++i) {
            a[i] = Aligned {rng() % 100000, {}};
        }

        doris::sort(a.begin(), a.end(), less);

        for (size_t i = 1; i < n; ++i) {
            ASSERT_LE(a[i - 1].key, a[i].key) << "size=" << n;
        }
    }
}

TEST(UtilSortTest, NonTriviallyCopyableMovePath) {
    using namespace util_sort_test;
    struct Item {
        std::string key;
        int original_index = 0;
    };

    auto less = [](const Item& x, const Item& y) { return x.key < y.key; };

    std::mt19937_64 rng(33333);
    for (size_t n : kTestSizes) {
        std::vector<Item> a(n);
        for (size_t i = 0; i < n; ++i) {
            a[i] = Item {std::to_string(rng() % 1000), static_cast<int>(i)};
        }
        std::vector<Item> ref = a;

        doris::sort(a.begin(), a.end(), less);
        std::sort(ref.begin(), ref.end(), less);
        for (size_t i = 0; i < n; ++i) {
            ASSERT_EQ(a[i].key, ref[i].key) << "size=" << n << " i=" << i;
        }
    }
}

TEST(UtilSortTest, MoveBasedPartitionExceptionSafety) {
    using namespace util_sort_test;
    const size_t n = 512;
    std::mt19937_64 rng(44444);

    for (size_t limit = 1; limit <= 400; ++limit) {
        size_t calls = 0;
        auto less = [&](const Tracked& x, const Tracked& y) {
            if (++calls > limit) {
                throw ComparisonLimitReached {};
            }
            return x.value < y.value;
        };

        {
            std::vector<Tracked> v;
            v.reserve(n);
            for (size_t i = 0; i < n; ++i) {
                v.emplace_back(static_cast<int>(rng() % 1000000));
            }

            bool threw = false;
            try {
                doris::sort(v.begin(), v.end(), less);
            } catch (const ComparisonLimitReached&) {
                threw = true;
            }
            ASSERT_TRUE(threw) << "comparator did not throw at comparison " << limit;
        }

        ASSERT_EQ(Tracked::live, 0)
                << "element leaked when comparator threw at comparison " << limit;
    }
}

TEST(UtilSortTest, NonContiguousIteratorFallback) {
    using namespace util_sort_test;
    std::mt19937_64 rng(55555);
    for (size_t n : {size_t {0}, size_t {1}, size_t {17}, size_t {300}, size_t {2000}}) {
        std::vector<int> keys = make_keys(n, Pattern::Random, rng);

        std::deque<int> deq_a(keys.begin(), keys.end());
        std::deque<int> deq_b(keys.begin(), keys.end());
        doris::sort(deq_a.begin(), deq_a.end());
        std::sort(deq_b.begin(), deq_b.end());
        ASSERT_EQ(deq_a, deq_b) << "deque size=" << n;

        std::vector<bool> bool_a(n);
        for (size_t i = 0; i < n; ++i) {
            bool_a[i] = (keys[i] & 1) != 0;
        }
        std::vector<bool> bool_b = bool_a;
        doris::sort(bool_a.begin(), bool_a.end());
        std::sort(bool_b.begin(), bool_b.end());
        ASSERT_EQ(bool_a, bool_b) << "vector<bool> size=" << n;

        std::vector<int> rev_a = keys;
        std::vector<int> rev_b = keys;
        doris::sort(rev_a.rbegin(), rev_a.rend());
        std::sort(rev_b.rbegin(), rev_b.rend());
        ASSERT_EQ(rev_a, rev_b) << "reverse_iterator size=" << n;
    }
}

} // namespace doris
