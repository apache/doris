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

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <memory>
#include <vector>

#include "common/exception.h"
#include "util/slice.h"

namespace doris {

class Block;
class MutableBlock;
class TDigest;

const static int QUANTILE_STATE_EXPLICIT_MAX_NUM = 2048;
const static int QUANTILE_STATE_COMPRESSION_MIN = 32;
const static int QUANTILE_STATE_COMPRESSION_DEFAULT = 2048;
const static int QUANTILE_STATE_COMPRESSION_MAX = 10000;

enum QuantileStateType {
    EMPTY = 0,
    SINGLE = 1,   // single element
    EXPLICIT = 2, // more than one elements,stored in vector
    TDIGEST = 3   // TDIGEST object
};

class QuantileState {
public:
    QuantileState();
    explicit QuantileState(float compression);
    explicit QuantileState(const Slice& slice);
    QuantileState& operator=(const QuantileState& other) = default;
    QuantileState(const QuantileState& other) = default;
    QuantileState& operator=(QuantileState&& other) noexcept = default;
    QuantileState(QuantileState&& other) noexcept = default;

    // Only native TDIGEST cells have shared vector storage. Serialized AGG_STATE
    // columns and the inline forms of QUANTILE_STATE need no special handling.
    static bool has_digest(const Block& block);
    static Status prepare_for_serialization(const Block& block);
    // A private, transient view for serialization within this BE. The caller
    // must keep the source alive until serialization completes.
    static Block snapshot_for_local_queue(const Block& block);

    // The source must remain alive until this finishes. The destination owns
    // its columns and can share copies within the newly appended batch.
    static void detach_digests(MutableBlock& block, size_t first_row);

    // A compact, independent value for retained window results.
    QuantileState copy_for_result() const;

    void set_compression(float compression);
    bool deserialize(const Slice& slice);
    size_t serialize(uint8_t* dst) const;
    void merge(const QuantileState& other);
    void add_value(const double& value);
    // Clear samples while retaining explicit capacity for the next aggregate frame.
    void reset();
    void clear();
    bool is_valid(const Slice& slice);
    size_t get_serialized_size() const;
    double get_value_by_percentile(float percentile) const;
    double get_explicit_value_by_percentile(float percentile) const;
#ifdef BE_TEST
    std::string to_string() const {
        throw Exception(Status::NotSupported("QuantileState::to_string() not implemented"));
    }
#endif
    ~QuantileState() = default;

private:
    // Copies share a digest until the first sample write. Concurrent const
    // operations are supported; mutating the same state requires exclusive access.
    struct TDigestHolder;
    TDigest& _mutable_tdigest();
    void _add_to_digest(TDigest& digest, double value) const;
    size_t _explicit_limit() const;
    void _convert_to_tdigest();
    void _normalize_digest();
    void _merge_explicit(const QuantileState& other);

    QuantileStateType _type = EMPTY;
    std::shared_ptr<TDigestHolder> _tdigest_ptr;
    double _single_data = 0;
    std::vector<double> _explicit_data;
    float _compression = QUANTILE_STATE_COMPRESSION_DEFAULT;
};

} // namespace doris
