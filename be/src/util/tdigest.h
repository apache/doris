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

/*
 * Licensed to Derrick R. Burns under one or more
 * contributor license agreements.  See the NOTICES file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// T-Digest :  Percentile and Quantile Estimation of Big Data
// A new data structure for accurate on-line accumulation of rank-based statistics
// such as quantiles and trimmed means.
// See original paper: "Computing extremely accurate quantiles using t-digest"
// by Ted Dunning and Otmar Ertl for more details
// https://github.com/tdunning/t-digest/blob/07b8f2ca2be8d0a9f04df2feadad5ddc1bb73c88/docs/t-digest-paper/histo.pdf.
// https://github.com/derrickburns/tdigest

#pragma once

#include <pdqsort.h>

#include <algorithm>
#include <cfloat>
#include <cmath>
#include <iostream>
#include <memory>
#include <queue>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/factory_creator.h"
#include "common/logging.h"
#include "core/custom_allocator.h"

namespace doris {

using Value = float;
using Weight = float;
using Index = size_t;

constexpr size_t K_HIGH_WATER = 40000;

class Centroid {
public:
    Centroid() : Centroid(0.0, 0.0) {}

    Centroid(Value mean, Weight weight) : _mean(mean), _weight(weight) {}

    Value mean() const noexcept { return _mean; }

    Weight weight() const noexcept { return _weight; }

    Value& mean() noexcept { return _mean; }

    Weight& weight() noexcept { return _weight; }

    void add(const Centroid& c) {
        DCHECK_GT(c._weight, 0);
        if (_weight != 0.0) {
            _weight += c._weight;
            _mean += c._weight * (c._mean - _mean) / _weight;
        } else {
            _weight = c._weight;
            _mean = c._mean;
        }
    }

private:
    Value _mean = 0;
    Weight _weight = 0;
};

struct CentroidComparator {
    bool operator()(const Centroid& a, const Centroid& b) const { return a.mean() < b.mean(); }
};

// Shared T-Digest implementation parameterized by container tracking policy.
// When TrackMemory is true, the three core centroid/cumulative buffers and
// _merge_processed's temporary sorted vector use DorisVector so allocations are
// reported to the current thread's MemTrackerLimiter and consumer trackers.
// Tiny transient queues (TDigestQueue, CentroidListQueue, batch) stay on
// std::vector to avoid per-call address-sanitizer overhead.
template <bool TrackMemory, typename Derived>
class TDigestImpl {
protected:
    ~TDigestImpl() = default;

public:
    template <typename T>
    using Buffer = std::conditional_t<TrackMemory, DorisVector<T>, std::vector<T>>;
    using CentroidVector = Buffer<Centroid>;
    using WeightVector = Buffer<Weight>;

private:
    struct CentroidList {
        explicit CentroidList(const CentroidVector& s) : iter(s.cbegin()), end(s.cend()) {}
        typename CentroidVector::const_iterator iter;
        typename CentroidVector::const_iterator end;

        bool advance() { return ++iter != end; }
    };

    class CentroidListComparator {
    public:
        CentroidListComparator() = default;

        bool operator()(const CentroidList& left, const CentroidList& right) const {
            return left.iter->mean() > right.iter->mean();
        }
    };

    using CentroidListQueue =
            std::priority_queue<CentroidList, std::vector<CentroidList>, CentroidListComparator>;

    class TDigestComparator {
    public:
        TDigestComparator() = default;

        bool operator()(const Derived* left, const Derived* right) const {
            return left->total_size() > right->total_size();
        }
    };
    using TDigestQueue =
            std::priority_queue<const Derived*, std::vector<const Derived*>, TDigestComparator>;

public:
    TDigestImpl() : TDigestImpl(10000) {}

    explicit TDigestImpl(Value compression) : TDigestImpl(compression, 0) {}

    TDigestImpl(Value compression, Index buffer_size) : TDigestImpl(compression, buffer_size, 0) {}

    TDigestImpl(Value compression, Index unmerged_size, Index merged_size)
            : _compression(compression),
              _max_processed(processed_size(merged_size, compression)),
              _max_unprocessed(unprocessed_size(unmerged_size, compression)) {
        // Deliberately do not preallocate. Aggregations keep one digest per group
        // (percentile_approx, quantile_union), so reserving 2*compression processed and
        // 8*compression unprocessed centroids up front costs O(groups * compression) memory
        // before any value is stored: 800KB per group at the default compression 10000, which
        // is 480GB of virtual address space for 600K singleton groups. The buffers grow on
        // demand instead; _max_processed and _max_unprocessed still bound them and drive
        // exactly the same compression thresholds as before.
    }

    TDigestImpl(CentroidVector&& processed, CentroidVector&& unprocessed, Value compression,
                Index unmerged_size, Index merged_size)
            : TDigestImpl(compression, unmerged_size, merged_size) {
        _processed = std::move(processed);
        _unprocessed = std::move(unprocessed);

        _processed_weight = weight(_processed);
        _unprocessed_weight = weight(_unprocessed);
        if (_processed.size() > 0) {
            _min = std::min(_min, _processed[0].mean());
            _max = std::max(_max, (_processed.cend() - 1)->mean());
        }
        _update_cumulative();
    }

    static Weight weight(CentroidVector& centroids) noexcept {
        Weight w = 0.0;
        for (auto centroid : centroids) {
            w += centroid.weight();
        }
        return w;
    }

    TDigestImpl(const TDigestImpl&) = default;
    TDigestImpl& operator=(const TDigestImpl&) = delete;

    TDigestImpl& operator=(TDigestImpl&& o) {
        _compression = o._compression;
        _max_processed = o._max_processed;
        _max_unprocessed = o._max_unprocessed;
        _processed_weight = o._processed_weight;
        _unprocessed_weight = o._unprocessed_weight;
        _processed = std::move(o._processed);
        _unprocessed = std::move(o._unprocessed);
        _cumulative = std::move(o._cumulative);
        _min = o._min;
        _max = o._max;
        return *this;
    }

    TDigestImpl(TDigestImpl&& o)
            : TDigestImpl(std::move(o._processed), std::move(o._unprocessed), o._compression,
                          o._max_unprocessed, o._max_processed) {}

    static inline Index processed_size(Index size, Value compression) noexcept {
        return (size == 0) ? static_cast<Index>(2 * std::ceil(compression)) : size;
    }

    static inline Index unprocessed_size(Index size, Value compression) noexcept {
        return (size == 0) ? static_cast<Index>(8 * std::ceil(compression)) : size;
    }

    // merge in another t-digest
    void merge(const Derived* other) {
        std::vector<const Derived*> others {other};
        add(others.cbegin(), others.cend());
    }

    void merge_preserving_extrema(const Derived* other) {
        // A low-C source can have min=0 while its first weighted centroid has mean=33.
        // Bulk merging centroids alone would lose the true endpoint in a high-C target.
        const TDigestImpl* src = other;
        _min = std::min(_min, src->_min);
        _max = std::max(_max, src->_max);
        merge(other);
    }

    // Recompress a larger partial into a low-compression state without retaining its
    // entire pending buffer. A bulk merge of 60000 pending centroids into C=128
    // otherwise leaves that allocation behind even after _process() clears it.
    void merge_bounded(const Derived* other) {
        // Processed centroids carry weights, but their means are not the original
        // endpoints. Preserve the source's recorded extrema as well as pending values.
        const TDigestImpl* src = other;
        _min = std::min(_min, src->_min);
        _max = std::max(_max, src->_max);
        for (const auto& centroid : src->_processed) {
            add(centroid.mean(), centroid.weight());
        }
        for (const auto& centroid : src->_unprocessed) {
            _min = std::min(_min, centroid.mean());
            _max = std::max(_max, centroid.mean());
            add(centroid.mean(), centroid.weight());
        }
        if (have_unprocessed()) {
            compress();
        }
        // This path merges digest partials, not individual raw samples. Rebuild
        // once per partial so capacities follow the compressed sizes rather than
        // the high-C source or prior geometric growth.
        // NOLINTNEXTLINE(modernize-shrink-to-fit): shrink_to_fit is nonbinding.
        CentroidVector(_processed).swap(_processed);
        CentroidVector().swap(_unprocessed);
        // NOLINTNEXTLINE(modernize-shrink-to-fit): shrink_to_fit is nonbinding.
        WeightVector(_cumulative).swap(_cumulative);
    }

    const CentroidVector& processed() const { return _processed; }

    const CentroidVector& unprocessed() const { return _unprocessed; }

    Index max_unprocessed() const { return _max_unprocessed; }

    Index max_processed() const { return _max_processed; }

    void add(std::vector<const Derived*> digests) { add(digests.cbegin(), digests.cend()); }

    // merge in a vector of tdigests in the most efficient manner possible
    // in constant space
    // works for any value of K_HIGH_WATER
    void add(typename std::vector<const Derived*>::const_iterator iter,
             typename std::vector<const Derived*>::const_iterator end) {
        if (iter != end) {
            auto size = std::distance(iter, end);
            TDigestQueue pq(TDigestComparator {});
            for (; iter != end; iter++) {
                pq.push((*iter));
            }
            std::vector<const Derived*> batch;
            batch.reserve(size);

            size_t total_size = 0;
            while (!pq.empty()) {
                const auto* td = pq.top();
                batch.push_back(td);
                pq.pop();
                total_size += td->total_size();
                if (total_size >= K_HIGH_WATER || pq.empty()) {
                    _merge_processed(batch);
                    _merge_unprocessed(batch);
                    _process_if_necessary();
                    batch.clear();
                    total_size = 0;
                }
            }
            _update_cumulative();
        }
    }

    Weight processed_weight() const { return _processed_weight; }

    Weight unprocessed_weight() const { return _unprocessed_weight; }

    bool have_unprocessed() const { return _unprocessed.size() > 0; }

    size_t total_size() const { return _processed.size() + _unprocessed.size(); }

    long total_weight() const { return static_cast<long>(_processed_weight + _unprocessed_weight); }

    // return the cdf on the t-digest
    Value cdf(Value x) {
        if (have_unprocessed() || is_dirty()) {
            _process();
        }
        return cdf_processed(x);
    }

    bool is_dirty() {
        return _processed.size() > _max_processed || _unprocessed.size() > _max_unprocessed;
    }

    // return the cdf on the processed values
    Value cdf_processed(Value x) const {
        VLOG_CRITICAL << "cdf value " << x;
        VLOG_CRITICAL << "processed size " << _processed.size();
        if (_processed.size() == 0) {
            // no data to examine
            VLOG_CRITICAL << "no processed values";

            return 0.0;
        } else if (_processed.size() == 1) {
            VLOG_CRITICAL << "one processed value "
                          << " _min " << _min << " _max " << _max;
            // exactly one centroid, should have _max==_min
            auto width = _max - _min;
            if (x < _min) {
                return 0.0;
            } else if (x > _max) {
                return 1.0;
            } else if (x - _min <= width) {
                // _min and _max are too close together to do any viable interpolation
                return 0.5;
            } else {
                // interpolate if somehow we have weight > 0 and _max != _min
                return (x - _min) / (_max - _min);
            }
        } else {
            auto n = _processed.size();
            if (x <= _min) {
                VLOG_CRITICAL << "below _min "
                              << " _min " << _min << " x " << x;
                return 0;
            }

            if (x >= _max) {
                VLOG_CRITICAL << "above _max "
                              << " _max " << _max << " x " << x;
                return 1;
            }

            // check for the left tail
            if (x <= _mean(0)) {
                VLOG_CRITICAL << "left tail "
                              << " _min " << _min << " mean(0) " << _mean(0) << " x " << x;

                // note that this is different than mean(0) > _min ... this guarantees interpolation works
                if (_mean(0) - _min > 0) {
                    return static_cast<Value>((x - _min) / (_mean(0) - _min) * _weight(0) /
                                              _processed_weight / 2.0);
                } else {
                    return 0;
                }
            }

            // and the right tail
            if (x >= _mean(n - 1)) {
                VLOG_CRITICAL << "right tail"
                              << " _max " << _max << " mean(n - 1) " << _mean(n - 1) << " x " << x;

                if (_max - _mean(n - 1) > 0) {
                    return static_cast<Value>(1.0 - (_max - x) / (_max - _mean(n - 1)) *
                                                            _weight(n - 1) / _processed_weight /
                                                            2.0);
                } else {
                    return 1;
                }
            }

            CentroidComparator cc;
            auto iter =
                    std::upper_bound(_processed.cbegin(), _processed.cend(), Centroid(x, 0), cc);

            auto i = std::distance(_processed.cbegin(), iter);
            auto z1 = x - (iter - 1)->mean();
            auto z2 = (iter)->mean() - x;
            DCHECK_LE(0.0, z1);
            DCHECK_LE(0.0, z2);
            VLOG_CRITICAL << "middle "
                          << " z1 " << z1 << " z2 " << z2 << " x " << x;

            return _weighted_average(_cumulative[i - 1], z2, _cumulative[i], z1) /
                   _processed_weight;
        }
    }

    // this returns a quantile on the t-digest
    Value quantile(Value q) {
        if (have_unprocessed() || is_dirty()) {
            _process();
        }
        return quantile_processed(q);
    }

    void quantiles(const double* quantile_levels, const size_t* permutation, size_t size,
                   double* result) {
        if (size == 0) {
            return;
        }
        if (have_unprocessed() || is_dirty()) {
            _process();
        }

        if (_processed.empty()) {
            std::fill(result, result + size, NAN);
            return;
        }

        if (_processed.size() == 1) {
            std::fill(result, result + size, static_cast<double>(_mean(0)));
            return;
        }

        const auto n = _processed.size();
        size_t cumulative_index = 0;
        for (size_t result_index = 0; result_index < size; ++result_index) {
            const size_t level_index = permutation[result_index];
            const auto q = static_cast<Value>(quantile_levels[level_index]);
            DCHECK_GE(q, 0);
            DCHECK_LE(q, 1);

            const auto index = q * _processed_weight;
            if (index <= _weight(0) / 2.0) {
                DCHECK_GT(_weight(0), 0);
                result[level_index] =
                        static_cast<Value>(_min + 2.0 * index / _weight(0) * (_mean(0) - _min));
                continue;
            }

            while (cumulative_index < _cumulative.size() && _cumulative[cumulative_index] < index) {
                ++cumulative_index;
            }

            if (cumulative_index > 0 && cumulative_index + 1 < _cumulative.size()) {
                auto z1 = index - _cumulative[cumulative_index - 1];
                auto z2 = _cumulative[cumulative_index] - index;
                result[level_index] = static_cast<double>(_weighted_average(
                        _mean(cumulative_index - 1), z2, _mean(cumulative_index), z1));
                continue;
            }

            DCHECK_LE(index, _processed_weight);
            DCHECK_GE(index, _processed_weight - _weight(n - 1) / 2.0);
            auto z1 = static_cast<Value>(index - _processed_weight - _weight(n - 1) / 2.0);
            auto z2 = static_cast<Value>(_weight(n - 1) / 2 - z1);
            result[level_index] =
                    static_cast<double>(_weighted_average(_mean(n - 1), z1, _max, z2));
        }
    }

    // this returns a quantile on the currently processed values without changing the t-digest
    // the value will not represent the unprocessed values
    Value quantile_processed(Value q) const {
        if (q < 0 || q > 1) {
            VLOG_CRITICAL << "q should be in [0,1], got " << q;
            return NAN;
        }

        if (_processed.size() == 0) {
            // no sorted means no data, no way to get a quantile
            return NAN;
        } else if (_processed.size() == 1) {
            // with one data point, all quantiles lead to Rome

            return _mean(0);
        }

        // we know that there are at least two sorted now
        auto n = _processed.size();

        // if values were stored in a sorted array, index would be the offset we are Weighterested in
        const auto index = q * _processed_weight;

        // at the boundaries, we return _min or _max
        if (index <= _weight(0) / 2.0) {
            DCHECK_GT(_weight(0), 0);
            return static_cast<Value>(_min + 2.0 * index / _weight(0) * (_mean(0) - _min));
        }

        auto iter = std::lower_bound(_cumulative.cbegin(), _cumulative.cend(), index);

        if (iter != _cumulative.cend() && iter != _cumulative.cbegin() &&
            iter + 1 != _cumulative.cend()) {
            auto i = std::distance(_cumulative.cbegin(), iter);
            auto z1 = index - *(iter - 1);
            auto z2 = *(iter)-index;
            // VLOG_CRITICAL << "z2 " << z2 << " index " << index << " z1 " << z1;
            return _weighted_average(_mean(i - 1), z2, _mean(i), z1);
        }

        DCHECK_LE(index, _processed_weight);
        DCHECK_GE(index, _processed_weight - _weight(n - 1) / 2.0);

        auto z1 = static_cast<Value>(index - _processed_weight - _weight(n - 1) / 2.0);
        auto z2 = static_cast<Value>(_weight(n - 1) / 2 - z1);
        return _weighted_average(_mean(n - 1), z1, _max, z2);
    }

    Value compression() const { return _compression; }

    void add(Value x) { add(x, 1); }

    // Low-compression states must retain an actual sample endpoint even when
    // processing folds that sample into a weighted tail centroid (e.g. 60000
    // after a processed 0..59999 partial at C=128).
    void add_preserving_extrema(Value x) {
        if (add(x, 1)) {
            _min = std::min(_min, x);
            _max = std::max(_max, x);
        }
    }

    void compress() { _process(); }

    // add a single centroid to the unprocessed vector, processing previously unprocessed sorted if our limit has
    // been reached.
    bool add(Value x, Weight w) {
        if (std::isnan(x)) {
            return false;
        }
        _unprocessed.emplace_back(x, w);
        _unprocessed_weight += w;
        _process_if_necessary();
        return true;
    }

    void add(typename CentroidVector::const_iterator iter,
             typename CentroidVector::const_iterator end) {
        while (iter != end) {
            const size_t diff = std::distance(iter, end);
            const size_t room = _max_unprocessed - _unprocessed.size();
            auto mid = iter + std::min(diff, room);
            while (iter != mid) {
                _unprocessed.push_back(*(iter++));
            }
            if (_unprocessed.size() >= _max_unprocessed) {
                _process();
            }
        }
    }

    uint32_t serialized_size() {
        return static_cast<uint32_t>(sizeof(uint32_t) + sizeof(Value) * 5 + sizeof(Index) * 2 +
                                     sizeof(uint32_t) * 3 + _processed.size() * sizeof(Centroid) +
                                     _unprocessed.size() * sizeof(Centroid) +
                                     _cumulative.size() * sizeof(Weight));
    }

    size_t serialize(uint8_t* writer) {
        uint8_t* dst = writer;
        uint32_t total_size = serialized_size();
        memcpy(writer, &total_size, sizeof(uint32_t));
        writer += sizeof(uint32_t);
        memcpy(writer, &_compression, sizeof(Value));
        writer += sizeof(Value);
        memcpy(writer, &_min, sizeof(Value));
        writer += sizeof(Value);
        memcpy(writer, &_max, sizeof(Value));
        writer += sizeof(Value);
        memcpy(writer, &_max_processed, sizeof(Index));
        writer += sizeof(Index);
        memcpy(writer, &_max_unprocessed, sizeof(Index));
        writer += sizeof(Index);
        memcpy(writer, &_processed_weight, sizeof(Value));
        writer += sizeof(Value);
        memcpy(writer, &_unprocessed_weight, sizeof(Value));
        writer += sizeof(Value);

        auto size = static_cast<uint32_t>(_processed.size());
        memcpy(writer, &size, sizeof(uint32_t));
        writer += sizeof(uint32_t);
        for (int i = 0; i < size; i++) {
            memcpy(writer, &_processed[i], sizeof(Centroid));
            writer += sizeof(Centroid);
        }

        size = static_cast<uint32_t>(_unprocessed.size());
        memcpy(writer, &size, sizeof(uint32_t));
        writer += sizeof(uint32_t);
        //TODO(weixiang): may be once memcpy is enough!
        for (int i = 0; i < size; i++) {
            memcpy(writer, &_unprocessed[i], sizeof(Centroid));
            writer += sizeof(Centroid);
        }

        size = static_cast<uint32_t>(_cumulative.size());
        memcpy(writer, &size, sizeof(uint32_t));
        writer += sizeof(uint32_t);
        for (int i = 0; i < size; i++) {
            memcpy(writer, &_cumulative[i], sizeof(Weight));
            writer += sizeof(Weight);
        }
        return writer - dst;
    }

    void unserialize(const uint8_t* type_reader) {
        uint32_t total_length = 0;
        memcpy(&total_length, type_reader, sizeof(uint32_t));
        type_reader += sizeof(uint32_t);
        memcpy(&_compression, type_reader, sizeof(Value));
        type_reader += sizeof(Value);
        memcpy(&_min, type_reader, sizeof(Value));
        type_reader += sizeof(Value);
        memcpy(&_max, type_reader, sizeof(Value));
        type_reader += sizeof(Value);

        memcpy(&_max_processed, type_reader, sizeof(Index));
        type_reader += sizeof(Index);
        memcpy(&_max_unprocessed, type_reader, sizeof(Index));
        type_reader += sizeof(Index);
        memcpy(&_processed_weight, type_reader, sizeof(Value));
        type_reader += sizeof(Value);
        memcpy(&_unprocessed_weight, type_reader, sizeof(Value));
        type_reader += sizeof(Value);

        uint32_t size;
        memcpy(&size, type_reader, sizeof(uint32_t));
        type_reader += sizeof(uint32_t);
        _processed.resize(size);
        for (int i = 0; i < size; i++) {
            memcpy(&_processed[i], type_reader, sizeof(Centroid));
            type_reader += sizeof(Centroid);
        }
        memcpy(&size, type_reader, sizeof(uint32_t));
        type_reader += sizeof(uint32_t);
        _unprocessed.resize(size);
        for (int i = 0; i < size; i++) {
            memcpy(&_unprocessed[i], type_reader, sizeof(Centroid));
            type_reader += sizeof(Centroid);
        }
        memcpy(&size, type_reader, sizeof(uint32_t));
        type_reader += sizeof(uint32_t);
        _cumulative.resize(size);
        for (int i = 0; i < size; i++) {
            memcpy(&_cumulative[i], type_reader, sizeof(Weight));
            type_reader += sizeof(Weight);
        }
    }

private:
    Value _compression;

    Value _min = std::numeric_limits<Value>::max();

    // min() is the smallest positive value, so use lowest() for all-negative input,
    // e.g. {-3, -2, -1} must set _max to -1.
    Value _max = std::numeric_limits<Value>::lowest();

    Index _max_processed;

    Index _max_unprocessed;

    Value _processed_weight = 0.0;

    Value _unprocessed_weight = 0.0;

    CentroidVector _processed;

    CentroidVector _unprocessed;

    WeightVector _cumulative;

    // return mean of i-th centroid
    Value _mean(int64_t i) const noexcept { return _processed[i].mean(); }

    // return weight of i-th centroid
    Weight _weight(int64_t i) const noexcept { return _processed[i].weight(); }

    // append all unprocessed centroids into current unprocessed vector
    void _merge_unprocessed(const std::vector<const Derived*>& tdigests) {
        if (tdigests.size() == 0) {
            return;
        }

        // Insert directly instead of reserving the exact merged size: reserve() reallocates
        // and copies the whole buffer whenever `total` exceeds the current capacity, so
        // merging many small digests would cost O(n^2) copies. insert() grows geometrically.
        for (const auto& td : tdigests) {
            const TDigestImpl* src = td;
            _unprocessed.insert(_unprocessed.end(), src->_unprocessed.cbegin(),
                                src->_unprocessed.cend());
            _unprocessed_weight += src->_unprocessed_weight;
        }
    }

    // merge all processed centroids together into a single sorted vector
    void _merge_processed(const std::vector<const Derived*>& tdigests) {
        if (tdigests.size() == 0) {
            return;
        }

        size_t total = 0;
        CentroidListQueue pq(CentroidListComparator {});
        for (const auto& td : tdigests) {
            const TDigestImpl* src = td;
            const auto& sorted = src->_processed;
            auto size = sorted.size();
            if (size > 0) {
                pq.push(CentroidList(sorted));
                total += size;
                _processed_weight += src->_processed_weight;
            }
        }
        if (total == 0) {
            return;
        }

        if (_processed.size() > 0) {
            pq.push(CentroidList(_processed));
            total += _processed.size();
        }

        CentroidVector sorted;
        VLOG_CRITICAL << "total " << total;
        sorted.reserve(total);

        while (!pq.empty()) {
            auto best = pq.top();
            pq.pop();
            sorted.push_back(*(best.iter));
            if (best.advance()) {
                pq.push(best);
            }
        }
        _processed = std::move(sorted);
        if (_processed.size() > 0) {
            _min = std::min(_min, _processed[0].mean());
            _max = std::max(_max, (_processed.cend() - 1)->mean());
        }
    }

    void _process_if_necessary() {
        if (is_dirty()) {
            _process();
        }
    }

    void _update_cumulative() {
        const auto n = _processed.size();
        _cumulative.clear();
        _cumulative.reserve(n + 1);
        Weight previous = 0.0;
        for (Index i = 0; i < n; i++) {
            Weight current = _weight(i);
            auto half_current = static_cast<Weight>(current / 2.0);
            _cumulative.push_back(previous + half_current);
            previous = previous + current;
        }
        _cumulative.push_back(previous);
    }

    // merges _unprocessed centroids and _processed centroids together and processes them
    // when complete, _unprocessed will be empty and _processed will have at most _max_processed centroids
    void _process() {
        CentroidComparator cc;
        // select percentile_approx(lo_orderkey,0.5) from lineorder;
        // have test pdqsort and RadixSort, find here pdqsort performance is better when data is struct Centroid
        // But when sort plain type like int/float of std::vector<T>, find RadixSort is better
        pdqsort(_unprocessed.begin(), _unprocessed.end(), cc);
        auto count = _unprocessed.size();
        _unprocessed.insert(_unprocessed.end(), _processed.cbegin(), _processed.cend());
        std::inplace_merge(_unprocessed.begin(), _unprocessed.begin() + count, _unprocessed.end(),
                           cc);

        _processed_weight += _unprocessed_weight;
        _unprocessed_weight = 0;
        _processed.clear();

        _processed.push_back(_unprocessed[0]);
        Weight w_so_far = _unprocessed[0].weight();
        Weight w_limit = _processed_weight * _integrated_q(1.0);

        auto end = _unprocessed.end();
        for (auto iter = _unprocessed.cbegin() + 1; iter < end; iter++) {
            const auto& centroid = *iter;
            Weight projected_w = w_so_far + centroid.weight();
            if (projected_w <= w_limit) {
                w_so_far = projected_w;
                (_processed.end() - 1)->add(centroid);
            } else {
                auto k1 = _integrated_location(w_so_far / _processed_weight);
                w_limit = _processed_weight * _integrated_q(static_cast<Value>(k1 + 1.0));
                w_so_far += centroid.weight();
                _processed.emplace_back(centroid);
            }
        }
        _unprocessed.clear();
        _min = std::min(_min, _processed[0].mean());
        VLOG_CRITICAL << "new _min " << _min;
        _max = std::max(_max, (_processed.cend() - 1)->mean());
        VLOG_CRITICAL << "new _max " << _max;
        _update_cumulative();
    }

    size_t _check_weights(const CentroidVector& sorted, Value total) {
        size_t bad_weight = 0;
        auto k1 = 0.0;
        auto q = 0.0;
        for (auto iter = sorted.cbegin(); iter != sorted.cend(); iter++) {
            auto w = iter->weight();
            auto dq = w / total;
            auto k2 = _integrated_location(static_cast<Value>(q + dq));
            if (k2 - k1 > 1 && w != 1) {
                VLOG_CRITICAL << "Oversize centroid at " << std::distance(sorted.cbegin(), iter)
                              << " k1 " << k1 << " k2 " << k2 << " dk " << (k2 - k1) << " w " << w
                              << " q " << q;
                bad_weight++;
            }
            if (k2 - k1 > 1.5 && w != 1) {
                VLOG_CRITICAL << "Egregiously Oversize centroid at "
                              << std::distance(sorted.cbegin(), iter) << " k1 " << k1 << " k2 "
                              << k2 << " dk " << (k2 - k1) << " w " << w << " q " << q;
                bad_weight++;
            }
            q += dq;
            k1 = k2;
        }

        return bad_weight;
    }

    /**
    * Converts a quantile into a centroid scale value.  The centroid scale is nomin_ally
    * the number k of the centroid that a quantile point q should belong to.  Due to
    * round-offs, however, we can't align things perfectly without splitting points
    * and sorted.  We don't want to do that, so we have to allow for offsets.
    * In the end, the criterion is that any quantile range that spans a centroid
    * scale range more than one should be split across more than one centroid if
    * possible.  This won't be possible if the quantile range refers to a single point
    * or an already existing centroid.
    * <p/>
    * This mapping is steep near q=0 or q=1 so each centroid there will correspond to
    * less q range.  Near q=0.5, the mapping is flatter so that sorted there will
    * represent a larger chunk of quantiles.
    *
    * @param q The quantile scale value to be mapped.
    * @return The centroid scale value corresponding to q.
    */
    Value _integrated_location(Value q) const {
        return static_cast<Value>(_compression * (std::asin(2.0 * q - 1.0) + M_PI / 2) / M_PI);
    }

    Value _integrated_q(Value k) const {
        return static_cast<Value>(
                (std::sin(std::min(k, _compression) * M_PI / _compression - M_PI / 2) + 1) / 2);
    }

    /**
     * Same as {@link #_weighted_average_sorted(Value, Value, Value, Value)} but flips
     * the order of the variables if <code>x2</code> is greater than
     * <code>x1</code>.
    */
    static Value _weighted_average(Value x1, Value w1, Value x2, Value w2) {
        return (x1 <= x2) ? _weighted_average_sorted(x1, w1, x2, w2)
                          : _weighted_average_sorted(x2, w2, x1, w1);
    }

    /**
    * Compute the weighted average between <code>x1</code> with a weight of
    * <code>w1</code> and <code>x2</code> with a weight of <code>w2</code>.
    * This expects <code>x1</code> to be less than or equal to <code>x2</code>
    * and is guaranteed to return a number between <code>x1</code> and
    * <code>x2</code>.
    */
    static Value _weighted_average_sorted(Value x1, Value w1, Value x2, Value w2) {
        DCHECK_LE(x1, x2);
        const Value x = (x1 * w1 + x2 * w2) / (w1 + w2);
        return std::max(x1, std::min(x, x2));
    }

    static Value _interpolate(Value x, Value x0, Value x1) { return (x - x0) / (x1 - x0); }

    /**
    * Computes an interpolated value of a quantile that is between two sorted.
    *
    * Index is the quantile desired multiplied by the total number of samples - 1.
    *
    * @param index              Denormalized quantile desired
    * @param previous_index     The denormalized quantile corresponding to the center of the previous centroid.
    * @param next_index         The denormalized quantile corresponding to the center of the following centroid.
    * @param previous_mean      The mean of the previous centroid.
    * @param next_mean          The mean of the following centroid.
    * @return  The interpolated mean.
    */
    static Value _quantile(Value index, Value previous_index, Value next_index, Value previous_mean,
                           Value next_mean) {
        const auto delta = next_index - previous_index;
        const auto previous_weight = (next_index - index) / delta;
        const auto next_weight = (index - previous_index) / delta;
        return previous_mean * previous_weight + next_mean * next_weight;
    }
};

// Concrete std::vector-backed digest kept as a named class (not a type alias) so
// core/value/quantile_state.h's forward declaration `class TDigest;` stays valid.
// QuantileState shares digests across trackers via COW shared_ptr, so its buffers
// remain on std::vector alongside BitmapValue and HyperLogLog.
class TDigest final : public TDigestImpl<false, TDigest> {
    ENABLE_FACTORY_CREATOR(TDigest);

public:
    using Base = TDigestImpl<false, TDigest>;
    using Base::Base;

    TDigest() = default;
    TDigest(const TDigest&) = default;
    TDigest(TDigest&&) = default;
    // Match the original TDigest special-member contract (copy assignment deleted
    // because move operations are user-declared) and avoid -Wdefaulted-function-deleted.
    TDigest& operator=(const TDigest&) = delete;
    TDigest& operator=(TDigest&&) = default;
};

// DorisVector-backed digest for exclusively owned aggregate states
// (PercentileApproxState / PercentileApproxArrayState), where allocation, growth,
// and destruction stay paired under the same task's MemTrackerLimiter.
class TrackedTDigest final : public TDigestImpl<true, TrackedTDigest> {
    ENABLE_FACTORY_CREATOR(TrackedTDigest);

public:
    using Base = TDigestImpl<true, TrackedTDigest>;
    using Base::Base;

    TrackedTDigest() = default;
    TrackedTDigest(const TrackedTDigest&) = default;
    TrackedTDigest(TrackedTDigest&&) = default;
    TrackedTDigest& operator=(const TrackedTDigest&) = delete;
    TrackedTDigest& operator=(TrackedTDigest&&) = default;
};

static_assert(std::is_copy_constructible_v<TDigest>);
static_assert(!std::is_copy_assignable_v<TDigest>);
static_assert(std::is_move_constructible_v<TDigest>);
static_assert(std::is_move_assignable_v<TDigest>);
static_assert(std::is_copy_constructible_v<TrackedTDigest>);
static_assert(!std::is_copy_assignable_v<TrackedTDigest>);
static_assert(std::is_move_constructible_v<TrackedTDigest>);
static_assert(std::is_move_assignable_v<TrackedTDigest>);

} // namespace doris
