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

#include <set>

#include "core/custom_allocator.h"
#include "format/table/deltalake/delta_arrow_block_convertor.h"
#include "format/transformer/vparquet_writer.h"

namespace doris {

class VDeltaLakeParquetWriter final : public VParquetWriter {
public:
    VDeltaLakeParquetWriter(RuntimeState* state, io::FileWriter* file_writer,
                            const VExprContextSPtrs& output_vexpr_ctxs,
                            const ParquetFileOptions& parquet_options,
                            const schema::external::TSchema& file_schema,
                            const TDeltaLakeTableSink& sink);

    Status open() override;
    Status write(const Block& block) override;
    Status close() override;
    Status collect_file_statistics_after_close(TDeltaLakeColumnStats* stats, int64_t* row_count);

protected:
    std::unique_ptr<ArrowBlockConvertor> _create_arrow_block_convertor(
            DataTypes types, std::vector<std::string> names, const std::string& timezone_name,
            const cctz::time_zone& timezone, bool enable_int96_timestamps) const override;
    arrow::Status _open_file_writer() override;

private:
    using Paths = std::set<std::string, std::less<>, CustomStdAllocator<std::string>>;
    struct FloatLeaf {
        DorisVector<size_t> ordinals;
        bool has_nan = false;
    };

    void _bind_float_leaves(const schema::external::TStructField& fields, const std::string& prefix,
                            DorisVector<size_t>& ordinals);

    const schema::external::TSchema& _file_schema;
    const TDeltaLakeTableSink& _sink;
    deltalake::DeltaVariantLayouts _variant_layouts;
    const Block* _sample = nullptr;
    bool _needs_sample = false;
    Paths _min_max_paths;
    Paths _null_count_paths;
    DorisMap<std::string, FloatLeaf> _float_leaves;
};

} // namespace doris
