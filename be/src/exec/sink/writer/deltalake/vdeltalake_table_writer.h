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

#include <gen_cpp/DataSinks_types.h>

#include <functional>
#include <optional>
#include <set>

#include "core/custom_allocator.h"
#include "exprs/vexpr_fwd.h"
#include "runtime/runtime_profile.h"

namespace doris {
class Block;
class RuntimeState;
class VDeltaLakePartitionWriter;

class VDeltaLakeTableWriter {
public:
    VDeltaLakeTableWriter(const TDataSink& sink, const VExprContextSPtrs& exprs);
    ~VDeltaLakeTableWriter();

    Status open(RuntimeState* state, RuntimeProfile* profile);
    Status write(RuntimeState* state, Block& block);
    Status write_prepared_block(Block& block);
    Status close(Status status);
    void defer_file_cleanup_until_outer_close() { _deferred = true; }
    void finish_deferred_file_cleanup(Status status);

private:
    using Key = DorisVector<std::optional<std::string>>;
    Status _write(Block block);
    Status _finish(const Key& key, VDeltaLakePartitionWriter* writer);
    Status _write_partition(const Key& key, Block& block);
    void _abort();
    void _handoff();
    std::string _relative_path(const Key& key);

    const TDeltaLakeTableSink _sink;
    const VExprContextSPtrs& _exprs;
    VExprContextSPtrs _file_exprs;
    schema::external::TSchema _file_schema;
    std::set<size_t> _partition_indices;
    RuntimeState* _state = nullptr;
    DorisMap<Key, std::unique_ptr<VDeltaLakePartitionWriter>> _writers;
    DorisVector<std::function<void()>> _closed_files;
    bool _deferred = false;
    int64_t _target_size = 0;
    RuntimeProfile::Counter* _rows = nullptr;
    RuntimeProfile::Counter* _files = nullptr;
    RuntimeProfile::Counter* _bytes = nullptr;
    RuntimeProfile::Counter* _write_time = nullptr;
    RuntimeProfile::Counter* _close_time = nullptr;
    RuntimeProfile::Counter* _validate_time = nullptr;
    RuntimeProfile::Counter* _stats_time = nullptr;
};
} // namespace doris
