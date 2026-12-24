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
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/custom_allocator.h"
#include "io/fs/file_reader_writer_fwd.h"

namespace doris {
namespace io {
class FileSystem;
}

class Block;
class RuntimeState;
class VDeltaLakeParquetWriter;
class TDeltaLakeCommitData;
class TDeltaLakeTableSink;
class VExprContext;
namespace schema::external {
class TSchema;
}

// Own one physical output until its final report can take over cleanup. A DV file
// can back several independent logical actions.
class DeltaLakeOutputFile {
public:
    DeltaLakeOutputFile();
    ~DeltaLakeOutputFile();
    Status open(const TDeltaLakeTableSink& sink, const std::string& relative_path);
    io::FileWriter* writer() const { return _file.get(); }
    const std::string& commit_path() const { return _commit_path; }
    void transfer_cleanup(DorisVector<std::function<void()>>& cleanups);

private:
    std::shared_ptr<io::FileSystem> _fs;
    std::string _path;
    std::string _commit_path;
    io::FileWriterPtr _file;
    bool _owns_file = false;
};

class VDeltaLakePartitionWriter {
public:
    VDeltaLakePartitionWriter();
    ~VDeltaLakePartitionWriter();
    Status open(RuntimeState* state, const TDeltaLakeTableSink& sink,
                const schema::external::TSchema& schema,
                const std::vector<std::shared_ptr<VExprContext>>& exprs, std::string relative_path);
    Status write(Block& block);
    bool should_roll(int64_t target) const;
    Status finish(TDeltaLakeCommitData* data, bool collect_stats, int64_t* stats_ns);
    void transfer_cleanup(DorisVector<std::function<void()>>& cleanups);

private:
    DeltaLakeOutputFile _output;
    std::unique_ptr<VDeltaLakeParquetWriter> _parquet;
    int64_t _buffered_input_bytes = 0;
};
} // namespace doris
