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

#include <functional>

#include "core/custom_allocator.h"
#include "exprs/vexpr_fwd.h"
#include "runtime/runtime_profile.h"

namespace doris {

class Block;
class RuntimeState;

// One local sink driver. Files stay owned through EOS and outer cancellation checks,
// then the coordinator's final report decides whether they can be reclaimed.
class VDeltaLakeWriter {
public:
    explicit VDeltaLakeWriter(const VExprContextSPtrs& exprs) : _exprs(exprs) {}
    virtual ~VDeltaLakeWriter();

    Status open(RuntimeState* state, RuntimeProfile* profile);
    Status write(RuntimeState* state, Block& block);
    Status write_prepared_block(Block& block);
    Status close(Status status);
    void defer_file_cleanup_until_outer_close() { _deferred = true; }
    void finish_deferred_file_cleanup(Status status);

protected:
    const VExprContextSPtrs& _exprs;
    RuntimeState* _state = nullptr;
    DorisVector<std::function<void()>> _closed_files;

private:
    virtual Status _open(RuntimeProfile* profile) = 0;
    virtual Status _write(Block block) = 0;
    virtual Status _finish_writes() = 0;
    virtual void _reset() = 0;
    void _abort_files();
    void _handoff();

    bool _deferred = false;
    RuntimeProfile::Counter* _write_time = nullptr;
};

} // namespace doris
