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

#include <cstdint>
#include <memory>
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
    // A row change publishes its data and CDC files only after every source file
    // has been validated. Even a rolled file stays owned by the outer writer.
    struct ImageOutput {
        DorisVector<TDeltaLakeCommitData>& reports;
        DorisVector<std::function<void()>>& cleanups;
    };

    VDeltaLakeTableWriter(const TDataSink& sink, const VExprContextSPtrs& exprs);
    VDeltaLakeTableWriter(std::shared_ptr<const TDeltaLakeTableSink> sink,
                          const VExprContextSPtrs& exprs, ImageOutput output);
    ~VDeltaLakeTableWriter() override;

    using Key = DorisVector<std::optional<std::string>>;
    static std::string relative_path(RuntimeState* state, const TDeltaLakeTableSink& sink,
                                     const Key& key, bool cdc = false);
    static Status partition_constant(RuntimeState* state,
                                     const std::shared_ptr<const IDataType>& type,
                                     const schema::external::TField& field,
                                     const std::optional<std::string>& value, Field* result);
    static void append_hidden(schema::external::TSchema& schema, const std::string& name,
                              TPrimitiveType::type type);
    static size_t data_field_count(const TDeltaLakeTableSink& sink);
    static void append_tracking(schema::external::TSchema& schema, const TDeltaLakeTableSink& sink,
                                bool include_version);

private:
    struct Partition;
    Status _open(RuntimeProfile* profile) override;
    Status _init_rewrite_options(size_t field_count, size_t* expected_extra);
    Status _write(Block block) override;
    Status _finish_writes() override;
    void _reset() override;
    Status _finish(const Key& key, Partition& partition);
    Status _finish_file(const Key& key, VDeltaLakePartitionWriter& writer, bool cdc,
                        int64_t updates);
    Status _write_partition(const Key& key, Block& block);
    Status _write_images(Partition& partition, Block& block);

    const std::shared_ptr<const TDeltaLakeTableSink> _spec;
    const TDeltaLakeTableSink& _sink;
    schema::external::TSchema _input_schema;
    std::optional<ImageOutput> _images;
    bool _rewrite_row_tracking = false;
    VExprContextSPtrs _file_exprs;
    schema::external::TSchema _file_schema;
    schema::external::TSchema _cdc_schema;
    std::set<size_t> _partition_indices;
    DorisMap<Key, std::unique_ptr<Partition>> _writers;
    int64_t _target_size = 0;
    RuntimeProfile::Counter* _rows = nullptr;
    RuntimeProfile::Counter* _files = nullptr;
    RuntimeProfile::Counter* _bytes = nullptr;
    RuntimeProfile::Counter* _close_time = nullptr;
    RuntimeProfile::Counter* _validate_time = nullptr;
    RuntimeProfile::Counter* _stats_time = nullptr;
};
} // namespace doris
