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

#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace doris {

// Each scan task counts *all* rows by bin. Only frequent bins are worth
// tracking by value. Missing a heavy hitter can only weaken the lower bound.
template <template <typename...> class Alloc>
class CountTopKHistogram {
    using Key = std::basic_string<char, std::char_traits<char>, Alloc<char>>;

public:
    static constexpr size_t BINS = 1 << 16;
    static constexpr size_t PROMOTION_ROWS = 4096;
    static constexpr size_t MAX_KEY_BYTES = 1 << 20;
    static constexpr size_t MAX_WITNESSES = 1024;

    CountTopKHistogram() : _counts(BINS), _indices(BINS) {}

    void add(uint16_t bin, std::string_view key) {
        const auto count = ++_counts[bin];
        if (count < PROMOTION_ROWS) {
            return;
        }
        auto& index = _indices[bin];
        if (count == PROMOTION_ROWS) {
            if (_witnesses.size() < MAX_WITNESSES && key.size() <= MAX_KEY_BYTES - _key_bytes) {
                _key_bytes += key.size();
                _witnesses.push_back({Key(key), 1});
                index = static_cast<uint16_t>(_witnesses.size());
            }
        } else if (index != 0) {
            auto& witness = _witnesses[index - 1];
            witness.count += witness.key == key;
        }
    }

    // Sample a single block for the entire scan. Require both high cardinality
    // and enough frequent bins to plausibly promote K witnesses per task.
    // No sample statistic participates in pruning.
    template <typename BinAt>
    static bool worth_probing(size_t rows, uint64_t estimated_rows, size_t tasks, size_t k,
                              BinAt bin_at) {
        if (rows < 1024 || estimated_rows == 0 || tasks == 0 || k == 0) {
            return false;
        }
        const size_t n = std::min<size_t>(rows, 16384);
        const auto hits =
                std::max<uint64_t>(3, 1 + (n * PROMOTION_ROWS * tasks - 1) / estimated_rows);
        std::vector<uint16_t, Alloc<uint16_t>> sample(BINS);
        size_t distinct = 0;
        size_t frequent = 0;
        for (size_t i = 0; i < n; ++i) {
            const auto count = ++sample[bin_at(i * rows / n)];
            distinct += count == 1;
            frequent += count == hits;
        }
        return distinct * 8 >= n && frequent >= k;
    }

private:
    template <template <typename...> class>
    friend class CountTopKBounds;
    struct Witness {
        Key key;
        uint64_t count;
    };
    std::vector<uint64_t, Alloc<uint64_t>> _counts;
    std::vector<uint16_t, Alloc<uint16_t>> _indices;
    std::vector<Witness, Alloc<Witness>> _witnesses;
    size_t _key_bytes = 0;
};

template <template <typename...> class Alloc>
class CountTopKBounds {
    using Histogram = CountTopKHistogram<Alloc>;
    using Key = typename Histogram::Key;

public:
    void merge(Histogram&& local) {
        if (_counts.empty()) {
            _counts = std::move(local._counts);
        } else {
            for (size_t i = 0; i < _counts.size(); ++i) {
                _counts[i] += local._counts[i];
            }
        }
        for (auto& witness : local._witnesses) {
            _witnesses[std::move(witness.key)] += witness.count;
        }
    }

    // For every key, witnessed occurrences <= COUNT(*) <= bin population.
    // Merge by full key before selecting the Kth lower bound: copies of one
    // value on different tasks must never count as different groups. Keep ties.
    // Without K distinct witnesses the second pass must forward every row.
    uint64_t finish(size_t k) {
        uint64_t cutoff = 0;
        if (k > 0 && _witnesses.size() >= k) {
            std::vector<uint64_t, Alloc<uint64_t>> counts;
            counts.reserve(_witnesses.size());
            for (const auto& entry : _witnesses) {
                counts.push_back(entry.second);
            }
            auto kth = counts.begin() + k - 1;
            std::nth_element(counts.begin(), kth, counts.end(), std::greater<>());
            cutoff = *kth;
        }
        _witnesses.clear();
        if (cutoff == 0) {
            return 0;
        }
        _keep.resize(_counts.size());
        for (size_t i = 0; i < _counts.size(); ++i) {
            _keep[i] = _counts[i] >= cutoff;
        }
        return cutoff;
    }

    bool keep(uint16_t bin) const { return _keep.empty() || _keep[bin]; }

private:
    std::vector<uint64_t, Alloc<uint64_t>> _counts;
    std::map<Key, uint64_t, std::less<>, Alloc<std::pair<const Key, uint64_t>>> _witnesses;
    std::vector<uint8_t, Alloc<uint8_t>> _keep;
};

} // namespace doris
