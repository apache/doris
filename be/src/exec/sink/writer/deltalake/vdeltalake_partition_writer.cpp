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

#include "exec/sink/writer/deltalake/vdeltalake_partition_writer.h"

#include <gen_cpp/DataSinks_types.h>

#include "common/config.h"
#include "core/block/block.h"
#include "format/transformer/vdeltalake_parquet_writer.h"
#include "io/file_factory.h"
#include "io/fs/file_system.h"
#include "io/fs/file_writer.h"
#include "runtime/runtime_profile.h"
#include "util/time.h"

namespace doris {
namespace {
std::string append_relative_path(const std::string& root, const std::string& relative) {
    return root + (root.back() == '/' ? "" : "/") + relative;
}
} // namespace

DeltaLakeOutputFile::DeltaLakeOutputFile() = default;

DeltaLakeOutputFile::~DeltaLakeOutputFile() {
    if (_owns_file) {
        _file.reset();
        WARN_IF_ERROR(_fs->delete_file(_path), "delete uncommitted Delta Lake file");
    }
}

Status DeltaLakeOutputFile::open(const TDeltaLakeTableSink& sink,
                                 const std::string& relative_path) {
    _path = append_relative_path(sink.output_path, relative_path);
    _commit_path = append_relative_path(sink.original_output_path, relative_path);
    io::FSPropertiesRef properties(sink.file_type);
    properties.properties = &sink.hadoop_config;
    if (!sink.broker_addresses.empty()) {
        properties.broker_addresses = &sink.broker_addresses;
    }
    _fs = DORIS_TRY(FileFactory::create_fs(properties, {.path = _path, .fs_name = {}}));
    if (sink.file_type == TFileType::FILE_LOCAL || sink.file_type == TFileType::FILE_HDFS) {
        RETURN_IF_ERROR(_fs->create_directory(io::Path(_path).parent_path()));
    }
    io::FileWriterOptions file_options {.used_by_s3_committer = false};
    RETURN_IF_ERROR(_fs->create_file(_path, &_file, &file_options));
    _owns_file = true;
    return Status::OK();
}

void DeltaLakeOutputFile::transfer_cleanup(DorisVector<std::function<void()>>& cleanups) {
    _file.reset();
    cleanups.emplace_back([fs = _fs, path = _path] {
        WARN_IF_ERROR(fs->delete_file(path), "delete rejected Delta Lake file");
    });
    _owns_file = false;
}

VDeltaLakePartitionWriter::VDeltaLakePartitionWriter() = default;

VDeltaLakePartitionWriter::~VDeltaLakePartitionWriter() = default;

Status VDeltaLakePartitionWriter::open(RuntimeState* state, const TDeltaLakeTableSink& sink,
                                       const schema::external::TSchema& schema,
                                       const VExprContextSPtrs& exprs, std::string relative_path) {
    auto compression = DORIS_TRY(ParquetBuildHelper::to_parquet_compression_type(
            sink.__isset.compression_type ? sink.compression_type
                                          : TFileCompressType::SNAPPYBLOCK));
    RETURN_IF_ERROR(_output.open(sink, relative_path));
    ParquetFileOptions options {.compression_type = compression,
                                .parquet_version = TParquetVersion::PARQUET_2_LATEST,
                                .parquet_disable_dictionary = false,
                                .enable_int96_timestamps = false};
    _parquet = std::make_unique<VDeltaLakeParquetWriter>(state, _output.writer(), exprs, options,
                                                         schema, sink);
    return _parquet->open();
}

Status VDeltaLakePartitionWriter::write(Block& block) {
    int64_t emitted = _parquet->written_len();
    RETURN_IF_ERROR(_parquet->write(block));
    if (_parquet->written_len() != emitted) {
        // Starting another Arrow row group flushed the previously buffered group.
        _buffered_input_bytes = 0;
    }
    _buffered_input_bytes += block.bytes();
    return Status::OK();
}

bool VDeltaLakePartitionWriter::should_roll(int64_t target) const {
    const auto emitted = _parquet->written_len();
    // Until Arrow flushes a buffered row group, the stream may contain only the Parquet magic.
    // For smaller file targets use the pending input size as a block-boundary estimate.
    return emitted >= target ||
           (target < config::min_row_group_size && _buffered_input_bytes >= target - emitted);
}

Status VDeltaLakePartitionWriter::finish(TDeltaLakeCommitData* data, bool collect_stats,
                                         int64_t* stats_ns) {
    RETURN_IF_ERROR(_parquet->close());
    data->__set_modification_time(UnixMillis());
    int64_t rows = 0;
    TDeltaLakeColumnStats stats;
    {
        SCOPED_RAW_TIMER(stats_ns);
        RETURN_IF_ERROR(_parquet->collect_file_statistics_after_close(&stats, &rows));
    }
    data->__set_file_path(_output.commit_path());
    data->__set_row_count(rows);
    data->__set_file_size(_parquet->written_len());
    if (collect_stats) {
        data->__set_column_stats(stats);
    }
    _parquet.reset();
    return Status::OK();
}

void VDeltaLakePartitionWriter::transfer_cleanup(DorisVector<std::function<void()>>& cleanups) {
    _output.transfer_cleanup(cleanups);
}

} // namespace doris
