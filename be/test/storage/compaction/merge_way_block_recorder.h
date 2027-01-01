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
#include <any>
#include <string>
#include <utility>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "cpp/sync_point.h"

namespace doris {

// Records the blocks that merge ways load during vertical compaction. Column groups are compacted
// one after another, and only the numbers of the last group are kept.
class MergeWayBlockRecorder {
public:
    MergeWayBlockRecorder() : _was_enabled(SyncPoint::get_instance()->get_enable()) {
        auto* sync_point = SyncPoint::get_instance();
        sync_point->set_call_back(
                "VerticalMergeIteratorContext::_load_next_block",
                [this](std::vector<std::any>&& args) {
                    _record(*try_any_cast<Block*>(args[0]), *try_any_cast<Status*>(args[1]));
                },
                &_guard);
        sync_point->enable_processing();
    }
    ~MergeWayBlockRecorder() {
        if (!_was_enabled) {
            SyncPoint::get_instance()->disable_processing();
        }
    }

    MergeWayBlockRecorder(const MergeWayBlockRecorder&) = delete;
    MergeWayBlockRecorder& operator=(const MergeWayBlockRecorder&) = delete;

    // Lets the given load of a group fail, counted from 1 over all merge ways.
    void fail_load(std::string group, size_t load) {
        _failing_group = std::move(group);
        _failing_load = load;
    }

    // The first column of the recorded group.
    const std::string& group() const { return _group; }
    // All loaded blocks, also those whose rows were all deleted.
    size_t loads() const { return _loads; }
    // The rows of the first block that has any.
    size_t first_rows() const { return _first_rows; }
    size_t max_rows() const { return _max_rows; }
    size_t max_bytes() const { return _max_bytes; }

private:
    void _record(const Block& block, Status& status) {
        if (!status.ok()) {
            return;
        }
        if (block.get_by_position(0).name != _group) {
            _group = block.get_by_position(0).name;
            _loads = 0;
            _first_rows = 0;
            _max_rows = 0;
            _max_bytes = 0;
        }
        ++_loads;
        if (_group == _failing_group && _loads == _failing_load) {
            status = Status::IOError("injected");
            return;
        }
        if (_first_rows == 0) {
            _first_rows = block.rows();
        }
        _max_rows = std::max(_max_rows, block.rows());
        _max_bytes = std::max(_max_bytes, block.bytes());
    }

    const bool _was_enabled;
    SyncPoint::CallbackGuard _guard;
    std::string _failing_group;
    size_t _failing_load = 0;
    std::string _group;
    size_t _loads = 0;
    size_t _first_rows = 0;
    size_t _max_rows = 0;
    size_t _max_bytes = 0;
};

} // namespace doris
