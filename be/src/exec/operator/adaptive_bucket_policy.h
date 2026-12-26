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

#include <cstddef>

namespace doris {

// Sample whole blocks so a decision can never split the aggregate update for a row.
// Keep the decision local to one sink. A different sink can see a different distribution.
class AdaptiveBucketPolicy {
public:
    void start_sampling() { _mode = Mode::SAMPLE; }
    bool deferring() const { return _mode == Mode::DEFER; }
    void observe(size_t batch_rows, size_t cumulative_groups) {
        if (_mode != Mode::SAMPLE) {
            return;
        }
        _rows += batch_rows;
        if (_rows >= MIN_SAMPLE_ROWS) {
            _mode = cumulative_groups * 10 >= _rows * 9 ? Mode::DEFER : Mode::AGGREGATE;
        }
    }

    // A hot bucket can serialize almost all replay on one source. Resume local
    // aggregation before staging this block and never oscillate back to deferral.
    bool resume_if_skewed(size_t rows, size_t largest_bucket) {
        if (deferring() && rows >= 256 && largest_bucket * 4 >= rows) {
            _mode = Mode::AGGREGATE;
            return true;
        }
        return false;
    }

private:
    static constexpr size_t MIN_SAMPLE_ROWS = 16384;
    enum class Mode { AGGREGATE, SAMPLE, DEFER };
    Mode _mode = Mode::AGGREGATE;
    size_t _rows = 0;
};

// Sampling belongs to one sink, independently of bucket freezing. For random
// keys we sample blocks 1, 2, 3, 19, 35, ... . If block 19 contains long runs,
// block 20 is sampled as usual. Small tails do not advance the schedule.
class IntegerRunSamplingPolicy {
public:
    static constexpr size_t SAMPLE_PAIRS = 256;
    enum class Action { IGNORE, SKIP, SAMPLE, RETRY };

    Action next(size_t rows) {
        if (rows <= SAMPLE_PAIRS) {
            return Action::IGNORE;
        }
        if (_remaining != 0) {
            --_remaining;
            return Action::SKIP;
        }
        return _misses == MISS_LIMIT ? Action::RETRY : Action::SAMPLE;
    }

    // Only the full boundary check confirms a hit. An optimistic sample that
    // fails this check must also count toward suspending sampling.
    void observe(bool accepted) {
        if (accepted) {
            _misses = 0;
            _remaining = 0;
            return;
        }
        if (_misses < MISS_LIMIT) {
            ++_misses;
        }
        if (_misses == MISS_LIMIT) {
            _remaining = SKIP_BLOCKS;
        }
    }

private:
    static constexpr unsigned char MISS_LIMIT = 3;
    static constexpr unsigned char SKIP_BLOCKS = 15;
    unsigned char _misses = 0;
    unsigned char _remaining = 0;
};

// One instance per sink and bucket. The key limit is exact, while the memory
// guard is sampled at block boundaries. Both transitions are monotonic.
class BucketFreezePolicy {
public:
    bool should_freeze(size_t groups, size_t limit, bool budget_reached) const {
        return !_frozen && (groups >= limit || budget_reached);
    }
    void freeze() { _frozen = true; }
    bool frozen() const { return _frozen; }
    bool bypass() const { return _bypass; }

    // Return true only on transition, for the profile. The local sample is
    // proportional to the bucket's share of a 64K-row probe window.
    bool observe_probes(size_t probes, size_t hits, size_t num_buckets) {
        if (!_frozen || _bypass || !probes) {
            return false;
        }
        _probes += probes;
        _hits += hits;
        _bypass = _probes >= 65536 / num_buckets && _hits * 4 < _probes;
        return _bypass;
    }

private:
    size_t _probes = 0;
    size_t _hits = 0;
    bool _frozen = false;
    bool _bypass = false;
};

} // namespace doris
