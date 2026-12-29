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
#include <gen_cpp/types.pb.h>
#include <glog/logging.h>

#include <cstdint>

#include "core/data_type_serde/data_type_number_serde.h"
#include "core/value/time_value.h"

namespace doris {
class JsonbOutStream;
class DataTypeTimeV2SerDe : public DataTypeNumberSerDe<PrimitiveType::TYPE_TIMEV2> {
public:
    DataTypeTimeV2SerDe(int scale = 0, int nesting_level = 1)
            : DataTypeNumberSerDe<PrimitiveType::TYPE_TIMEV2>(nesting_level), _scale(scale) {};
    Status write_column_to_mysql_binary(const IColumn& column, MysqlRowBinaryBuffer& row_buffer,
                                        int64_t row_idx, bool col_const,
                                        const FormatOptions& options) const override;

    Status from_string(StringRef& str, IColumn& column,
                       const FormatOptions& options) const override;

    Status from_string_strict_mode(StringRef& str, IColumn& column,
                                   const FormatOptions& options) const override;

    Status from_string_batch(const ColumnString& str, ColumnNullable& column,
                             const FormatOptions& options,
                             const NullMap::value_type* null_map = nullptr) const final;

    Status from_string_strict_mode_batch(const ColumnString& str, IColumn& column,
                                         const FormatOptions& options,
                                         const NullMap::value_type* null_map = nullptr) const final;

    Status read_column_from_arrow(IColumn& column, const arrow::Array* arrow_array, int64_t start,
                                  int64_t end, const cctz::time_zone& ctz) const override;

    template <typename IntDataType>
    Status from_int_batch(const typename IntDataType::ColumnType& int_col,
                          ColumnNullable& target_col) const;
    template <typename IntDataType>
    Status from_int_strict_mode_batch(const typename IntDataType::ColumnType& int_col,
                                      IColumn& target_col,
                                      const NullMap::value_type* null_map = nullptr) const;

    template <typename FloatDataType>
    Status from_float_batch(const typename FloatDataType::ColumnType& float_col,
                            ColumnNullable& target_col) const;
    template <typename FloatDataType>
    Status from_float_strict_mode_batch(const typename FloatDataType::ColumnType& float_col,
                                        IColumn& target_col,
                                        const NullMap::value_type* null_map = nullptr) const;

    template <typename DecimalDataType>
    Status from_decimal_batch(const typename DecimalDataType::ColumnType& decimal_col,
                              ColumnNullable& target_col) const;
    template <typename DecimalDataType>
    Status from_decimal_strict_mode_batch(const typename DecimalDataType::ColumnType& decimal_col,
                                          IColumn& target_col,
                                          const NullMap::value_type* null_map = nullptr) const;
    Status read_column_from_decoded_values(IColumn& column,
                                           const DecodedColumnView& view) const override;
    Status read_column_from_parquet(IColumn& column, ParquetDecodeSource& source,
                                    const ParquetDecodeContext& context, size_t num_values,
                                    ParquetMaterializationState& state) const override;
    Status read_parquet_dictionary(IColumn& column, ParquetDecodeSource& source,
                                   const ParquetDecodeContext& context) const override;
    bool supports_parquet_raw_predicate(const ParquetDecodeContext& context) const override;
    Status read_parquet_raw_predicate(ParquetDecodeSource& source,
                                      const ParquetDecodeContext& context, size_t num_values,
                                      bool enable_strict_mode,
                                      ParquetLogicalValueConsumer& consumer) const override;
    int get_scale() const override { return _scale; }

protected:
    Status from_olap_string(const std::string& str, Field& field,
                            const FormatOptions& options) const override;

private:
    int _scale;
};
} // namespace doris
