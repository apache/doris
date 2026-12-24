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

#include <optional>
#include <set>

#include "exec/sink/writer/deltalake/vdeltalake_writer.h"

namespace doris {
class Block;
class Field;
class IDataType;
class RuntimeState;
class VDeltaLakePartitionWriter;

class VDeltaLakeTableWriter final : public VDeltaLakeWriter {
public:
    VDeltaLakeTableWriter(const TDataSink& sink, const VExprContextSPtrs& exprs);
    ~VDeltaLakeTableWriter() override;

    using Key = DorisVector<std::optional<std::string>>;
    static std::string relative_path(RuntimeState* state, const TDeltaLakeTableSink& sink,
                                     const Key& key, bool cdc = false);
    static Status partition_constant(RuntimeState* state,
                                     const std::shared_ptr<const IDataType>& type,
                                     const schema::external::TField& field,
                                     const std::optional<std::string>& value, Field* result);

private:
    Status _open(RuntimeProfile* profile) override;
    Status _write(Block block) override;
    Status _finish_writes() override;
    void _reset() override;
    Status _finish(const Key& key, VDeltaLakePartitionWriter* writer);
    Status _write_partition(const Key& key, Block& block);

    const TDeltaLakeTableSink _sink;
    VExprContextSPtrs _file_exprs;
    schema::external::TSchema _file_schema;
    std::set<size_t> _partition_indices;
    DorisMap<Key, std::unique_ptr<VDeltaLakePartitionWriter>> _writers;
    int64_t _target_size = 0;
    RuntimeProfile::Counter* _rows = nullptr;
    RuntimeProfile::Counter* _files = nullptr;
    RuntimeProfile::Counter* _bytes = nullptr;
    RuntimeProfile::Counter* _close_time = nullptr;
    RuntimeProfile::Counter* _validate_time = nullptr;
    RuntimeProfile::Counter* _stats_time = nullptr;
};
} // namespace doris
