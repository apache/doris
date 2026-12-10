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

#include <gen_cpp/PlanNodes_types.h>

#include <map>

#include "format/arrow/arrow_block_convertor.h"

namespace arrow {
class DataType;
} // namespace arrow

namespace doris::schema::external {
class TField;
class TSchema;
} // namespace doris::schema::external

namespace doris::deltalake {

using DeltaVariantLayouts =
        std::map<const schema::external::TField*, std::shared_ptr<arrow::DataType>>;

class DeltaArrowBlockConvertor final : public ArrowBlockConvertor {
public:
    DeltaArrowBlockConvertor(const schema::external::TSchema& schema,
                             TDeltaLakeColumnMappingMode::type mode,
                             const cctz::time_zone& timezone, const DeltaVariantLayouts& layouts,
                             const Block* sample)
            : ArrowBlockConvertor(nullptr, timezone),
              _schema(schema),
              _mode(mode),
              _layouts(layouts),
              _sample(sample) {}

    static constexpr auto SHREDDED_VARIANT_KEY = "doris.parquet.shredded_variant";

    static Status resolve_shredding_layouts(const schema::external::TSchema& schema,
                                            const std::map<std::string, std::string>& descriptions,
                                            DeltaVariantLayouts* layouts, bool* needs_sample);

    Status init() override;

protected:
    Status write_column(const DataTypePtr& type, const DataTypeSerDe& serde, const IColumn& column,
                        const NullMap* null_map, const std::shared_ptr<arrow::Field>& field,
                        arrow::ArrayBuilder* builder, int64_t start, int64_t end,
                        const cctz::time_zone& timezone) const override;

private:
    const schema::external::TSchema& _schema;
    TDeltaLakeColumnMappingMode::type _mode;
    const DeltaVariantLayouts& _layouts;
    const Block* _sample;
};
} // namespace doris::deltalake
