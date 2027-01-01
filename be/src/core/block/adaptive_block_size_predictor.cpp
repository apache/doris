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

#include "core/block/adaptive_block_size_predictor.h"

#include <algorithm>
#include <cstddef>

#include "common/check.h"
#include "core/block/block.h"

namespace doris {
AdaptiveBlockSizePredictor::AdaptiveBlockSizePredictor(size_t preferred_block_size_bytes,
                                                       double metadata_hint_bytes_per_row,
                                                       size_t probe_rows, size_t block_size_rows)
        : _block_size_bytes(preferred_block_size_bytes),
          _block_size_rows(block_size_rows),
          _initial_probe_rows(probe_rows),
          _metadata_hint_bytes_per_row(metadata_hint_bytes_per_row) {}

void AdaptiveBlockSizePredictor::update(const Block& block) {
    size_t rows = block.rows();
    if (rows == 0) {
        return;
    }

    if (!_has_history) {
        // All steps of a split first batch count as one measurement.
        const size_t requested_rows = predict_next_rows();
        _first_step_rows = std::numeric_limits<size_t>::max();
        _measured_rows += rows;
        _measured_bytes += block.bytes();
        _bytes_per_row = static_cast<double>(_measured_bytes) / static_cast<double>(_measured_rows);
        _finish_step(requested_rows);
    } else {
        double cur = static_cast<double>(block.bytes()) / static_cast<double>(rows);
        _bytes_per_row = kAlpha * _bytes_per_row + kBeta * cur;
    }
}

void AdaptiveBlockSizePredictor::seed_history(double bytes_per_row) {
    DORIS_CHECK(bytes_per_row > 0);
    _bytes_per_row = bytes_per_row;
    _has_history = true;
}

void AdaptiveBlockSizePredictor::split_first_batch(size_t first_step_rows) {
    _split_batch_rows = predict_next_rows();
    _first_step_rows = first_step_rows;
}

void AdaptiveBlockSizePredictor::skip_batch() {
    if (_has_history) {
        return;
    }
    const size_t requested_rows = predict_next_rows();
    if (_first_step_rows < kMaxFirstStepRows) {
        _first_step_rows = std::min(_first_step_rows * 2, kMaxFirstStepRows);
    }
    _finish_step(requested_rows);
}

void AdaptiveBlockSizePredictor::_finish_step(size_t requested_rows) {
    _requested_rows += requested_rows;
    if (_requested_rows >= _split_batch_rows) {
        // If no row survived, the next batch is a first batch again.
        _requested_rows = 0;
        _has_history = _measured_rows > 0;
    }
}

size_t AdaptiveBlockSizePredictor::predict_next_rows() const {
    if (_block_size_bytes == 0) {
        return _block_size_rows;
    }

    auto clamp_predicted_rows = [&](size_t predicted_rows) {
        size_t clamped_rows = std::min(predicted_rows, _block_size_rows);
        if (!_has_history) {
            clamped_rows = std::min({clamped_rows, _initial_probe_rows, _first_step_rows});
            if (_split_batch_rows > 0) {
                clamped_rows = std::min(clamped_rows, _split_batch_rows - _requested_rows);
            }
        }
        return std::max(size_t(1), clamped_rows);
    };

    // The steps of a split first batch already use the width measured so far.
    const double estimated_bytes_per_row =
            _has_history || _measured_rows > 0 ? _bytes_per_row : _metadata_hint_bytes_per_row;

    if (estimated_bytes_per_row <= 0.0) {
        return clamp_predicted_rows(_block_size_rows);
    }

    auto predicted =
            static_cast<size_t>(static_cast<double>(_block_size_bytes) / estimated_bytes_per_row);

    return clamp_predicted_rows(predicted);
}

} // namespace doris
