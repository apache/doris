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

#include <memory>
#include <string>

#include "exec/sink/writer/deltalake/vdeltalake_writer.h"
#include "format/table/deletion_vector.h"

namespace doris {
class TDeltaLakeTableSink;

Status calculate_delta_deletion_vector_frame_size(size_t bitmap_size, size_t* bytes);

class VDeltaLakeDeleteWriter final : public VDeltaLakeWriter {
public:
    VDeltaLakeDeleteWriter(std::shared_ptr<const TDeltaLakeTableSink> sink,
                           const VExprContextSPtrs& exprs)
            : VDeltaLakeWriter(exprs), _sink(std::move(sink)) {}

private:
    Status _open(RuntimeProfile* profile) override;
    Status _write(Block block) override;
    Status _finish_writes() override;
    void _reset() override { _positions.clear(); }

    const std::shared_ptr<const TDeltaLakeTableSink> _sink;
    DorisMap<std::string, DeletionVector, std::less<>> _positions;
    RuntimeProfile* _profile = nullptr;
    RuntimeProfile::Counter* _rows = nullptr;
    RuntimeProfile::Counter* _files = nullptr;
    RuntimeProfile::Counter* _bytes = nullptr;
    RuntimeProfile::Counter* _bitmap_bytes = nullptr;
    RuntimeProfile::Counter* _read_bytes = nullptr;
    RuntimeProfile::Counter* _close_time = nullptr;
};

} // namespace doris
