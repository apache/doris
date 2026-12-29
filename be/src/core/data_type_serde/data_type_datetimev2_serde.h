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
#include <string>

#include "common/status.h"
#include "core/column/column.h"
#include "core/data_type_serde/data_type_number_serde.h"
#include "core/string_ref.h"
#include "core/types.h"
#include "core/value/vdatetime_value.h"

namespace doris {
class Arena;

class DataTypeDateTimeV2SerDe : public DataTypeNumberSerDe<PrimitiveType::TYPE_DATETIMEV2> {
public:
    Status decode_bson_value(IColumn& column, const BsonValueView& value,
                             const BsonDecodeContext& context) const override;

    DataTypeDateTimeV2SerDe(int scale, int nesting_level = 1)
            : DataTypeNumberSerDe<PrimitiveType::TYPE_DATETIMEV2>(nesting_level), _scale(scale) {};

    Status from_string_batch(const ColumnString& str, ColumnNullable& column,
                             const FormatOptions& options,
                             const NullMap::value_type* null_map = nullptr) const final;

    Status from_string_strict_mode_batch(const ColumnString& str, IColumn& column,
                                         const FormatOptions& options,
                                         const NullMap::value_type* null_map = nullptr) const final;

    Status from_string(StringRef& str, IColumn& column, const FormatOptions& options) const final;

    Status from_string_strict_mode(StringRef& str, IColumn& column,
                                   const FormatOptions& options) const final;

    template <typename IntDataType>
    Status from_int_batch(const IntDataType::ColumnType& int_col, ColumnNullable& target_col) const;
    template <typename IntDataType>
    Status from_int_strict_mode_batch(const IntDataType::ColumnType& int_col, IColumn& target_col,
                                      const NullMap::value_type* null_map = nullptr) const;

    template <typename FloatDataType>
    Status from_float_batch(const FloatDataType::ColumnType& float_col,
                            ColumnNullable& target_col) const;
    template <typename FloatDataType>
    Status from_float_strict_mode_batch(const FloatDataType::ColumnType& float_col,
                                        IColumn& target_col,
                                        const NullMap::value_type* null_map = nullptr) const;

    template <typename DecimalDataType>
    Status from_decimal_batch(const DecimalDataType::ColumnType& decimal_col,
                              ColumnNullable& target_col) const;
    template <typename DecimalDataType>
    Status from_decimal_strict_mode_batch(const DecimalDataType::ColumnType& decimal_col,
                                          IColumn& target_col,
                                          const NullMap::value_type* null_map = nullptr) const;

    Status serialize_one_cell_to_json(const IColumn& column, int64_t row_num, BufferWritable& bw,
                                      FormatOptions& options) const override;

    Status serialize_column_to_json(const IColumn& column, int64_t start_idx, int64_t end_idx,
                                    BufferWritable& bw, FormatOptions& options) const override;

    Status deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                          const FormatOptions& options) const override;

    Status deserialize_column_from_json_vector(IColumn& column, std::vector<Slice>& slices,
                                               uint64_t* num_deserialized,
                                               const FormatOptions& options) const override;

    Status write_column_to_arrow(const IColumn& column, const NullMap* null_map,
                                 arrow::ArrayBuilder* array_builder, int64_t start, int64_t end,
                                 const cctz::time_zone& ctz) const override;
    Status write_column_to_paimon_arrow(const std::shared_ptr<const IDataType>& type,
                                        const IColumn& column, const NullMap* null_map,
                                        const std::shared_ptr<arrow::Field>& field,
                                        arrow::ArrayBuilder* array_builder, int64_t start,
                                        int64_t end, const cctz::time_zone& ctz) const override;
    Status read_column_from_arrow(IColumn& column, const arrow::Array* arrow_array, int64_t start,
                                  int64_t end, const cctz::time_zone& ctz) const override;
    Status read_column_from_decoded_values(IColumn& column,
                                           const DecodedColumnView& view) const override;
    Status read_column_from_parquet(IColumn& column, ParquetDecodeSource& source,
                                    const ParquetDecodeContext& context, size_t num_values,
                                    ParquetMaterializationState& state) const override;
    bool supports_parquet_raw_predicate(const ParquetDecodeContext& context) const override;
    Status read_parquet_raw_predicate(ParquetDecodeSource& source,
                                      const ParquetDecodeContext& context, size_t num_values,
                                      bool enable_strict_mode,
                                      ParquetLogicalValueConsumer& consumer) const override;
    Status read_parquet_dictionary(IColumn& column, ParquetDecodeSource& source,
                                   const ParquetDecodeContext& context) const override;
    Status read_column_from_orc(IColumn& column, const OrcDecodedColumnView& view) const override;

    Status write_column_to_mysql_binary(const IColumn& column, MysqlRowBinaryBuffer& row_buffer,
                                        int64_t row_idx, bool col_const,
                                        const FormatOptions& options) const override;

    Status write_column_to_orc(const std::string& timezone, const IColumn& column,
                               const NullMap* null_map, orc::ColumnVectorBatch* orc_col_batch,
                               int64_t start, int64_t end, Arena& arena,
                               const FormatOptions& options) const override;

    Status deserialize_column_from_fixed_json(IColumn& column, Slice& slice, uint64_t rows,
                                              uint64_t* num_deserialized,
                                              const FormatOptions& options) const override;
    void insert_column_last_value_multiple_times(IColumn& column, uint64_t times) const override;

    void write_one_cell_to_binary(const IColumn& src_column, ColumnString::Chars& chars,
                                  int64_t row_num) const override;
    int get_scale() const override { return _scale; }

    std::string to_olap_string(const Field& field) const override;

protected:
    Status from_olap_string(const std::string& str, Field& field,
                            const FormatOptions& options) const override;

private:
    int _scale;
};
} // namespace doris
