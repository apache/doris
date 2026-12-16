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

#include <simdjson.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <orc/OrcFile.hh>
#include <vector>

#include "arrow/status.h"
#include "common/cast_set.h"
#include "common/status.h"
#include "core/column/column_nullable.h"
#include "core/data_type_serde/decoded_column_view.h"
#include "core/field.h"
#include "core/string_buffer.hpp"
#include "core/types.h"
#include "util/jsonb_document.h"
#include "util/mysql_row_buffer.h"

namespace arrow {
class ArrayBuilder;
class Array;
class Field;
} // namespace arrow
namespace cctz {
class time_zone;
} // namespace cctz
namespace orc {
class Type;
struct ColumnVectorBatch;
} // namespace orc

#define SERIALIZE_COLUMN_TO_JSON()                                            \
    for (auto i = start_idx; i < end_idx; ++i) {                              \
        if (i != start_idx) {                                                 \
            bw.write(options.field_delim.data(), options.field_delim.size()); \
        }                                                                     \
        RETURN_IF_ERROR(serialize_one_cell_to_json(column, i, bw, options));  \
    }                                                                         \
    return Status::OK();

#define DESERIALIZE_COLUMN_FROM_JSON_VECTOR()                                       \
    for (int i = 0; i < slices.size(); ++i) {                                       \
        if (Status st = deserialize_one_cell_from_json(column, slices[i], options); \
            st != Status::OK()) {                                                   \
            return st;                                                              \
        }                                                                           \
        ++*num_deserialized;                                                        \
    }

#define DESERIALIZE_COLUMN_FROM_HIVE_TEXT_VECTOR()                                       \
    for (int i = 0; i < slices.size(); ++i) {                                            \
        if (Status st = deserialize_one_cell_from_hive_text(                             \
                    column, slices[i], options, hive_text_complex_type_delimiter_level); \
            st != Status::OK()) {                                                        \
            return st;                                                                   \
        }                                                                                \
        ++*num_deserialized;                                                             \
    }

namespace doris {
class PValues;
struct JsonbValue;
class JsonbOutStream;
class SlotDescriptor;

template <class OS_TYPE>
class JsonbWriterT;

using JsonbWriter = JsonbWriterT<JsonbOutStream>;

class IColumn;
class Arena;
class IDataType;
struct CastParameters;

struct BsonValueView;
struct BsonDecodeContext;
struct SimdJsonReadContext;
class DataTypeSerDe;
using DataTypeSerDeSPtr = std::shared_ptr<DataTypeSerDe>;
using DataTypeSerDeSPtrs = std::vector<DataTypeSerDeSPtr>;
class ParquetDecodeSource;
class ParquetLogicalValueConsumer;
struct ParquetDecodeContext;
struct ParquetMaterializationState;

/// Info that represents a scalar or array field in a decomposed view.
/// It allows to recreate field with different number
/// of dimensions or nullability.
struct FieldInfo {
    /// The common type id of of all scalars in field.
    PrimitiveType scalar_type_id = PrimitiveType::INVALID_TYPE;
    /// Do we have NULL scalar in field.
    bool have_nulls = false;
    /// If true then we have scalars with different types in array and
    /// we need to convert scalars to the common type.
    bool need_convert = false;
    /// Number of dimension in array. 0 if field is scalar.
    size_t num_dimensions = 0;

    // decimal info
    int scale = 0;
    int precision = 0;
};

struct OrcTimestampDecodeContext;

struct OrcDecodedColumnView {
    const orc::Type* file_type = nullptr;
    const orc::Type* selected_type = nullptr;
    const orc::ColumnVectorBatch* batch = nullptr;
    size_t rows = 0;
    const std::vector<size_t>* selected_rows = nullptr;
    const OrcTimestampDecodeContext* timestamp_context = nullptr;
    bool enable_mapping_timestamp_tz = false;
};

// Deserialize means read from different file format or memory format,
// for example read from arrow, read from parquet.
// Serialize means write the column cell or the total column into another
// memory format or file format.
// Every data type should implement this interface.
// In the past, there are many switch cases in the code and we do not know
// how many cases or files we has to modify when we add a new type. And also
// it is very difficult to add a new read file format or write file format because
// the developer does not know how many datatypes has to deal.
class DataTypeSerDe {
public:
    // return type name , such as "BOOL", "BIGINT", "ARRAY<DATE>"
    virtual std::string get_name() const = 0;

    // Text serialization/deserialization of data types depend on some settings witch we define
    // in formatOptions.
    struct FormatOptions {
        /**
         * field delimiter is used to separate fields in one row
         */
        std::string field_delim = ",";
        /**
         * collection_delim is used to separate elements in collection, such as array, map
         */
        char collection_delim = ',';
        /**
         * map_key_delim is used to separate key and value in map , eg. key:value
         */
        char map_key_delim = ':';
        /**
         * used in deserialize with text format, if the element is packed in string using "" or '', but not string type, and this switch is open
         *  we can convert the string to the element type, such as int, float, double, date, datetime, timestamp, decimal
         *  by dropping the "" or ''.
         */
        bool converted_from_string = false;

        char quote_char = '"';

        char escape_char = 0;
        /**
         * flags for each byte to indicate if escape is needed.
         */
        bool need_escape[256] = {false};

        /**
         * only used for export data
         */
        bool _output_object_data = true;

        /**
         * The format of null value in nested type, eg:
         *      NULL
         *      null
         */
        const char* null_format = "\\N";
        size_t null_len = 2;

        /**
         * The wrapper char for string type in nested type.
         *  eg, if set to empty, the array<string> will be:
         *       [abc, def, , hig]
         *      if set to '"', the array<string> will be:
         *       ["abc", "def", "", "hig"]
         */
        const char* nested_string_wrapper;
        int wrapper_len = 0;

        /**
         * mysql_collection_delim is used to separate elements in collection, such as array, map, struct
         * It is used to write to mysql.
         */
        std::string mysql_collection_delim = ", ";

        /**
         * is_bool_value_num is used to display bool value in collection, such as array, map, struct
         * eg, if set to true, the array<true> will be:
         *      [1]
         *     if set to false, the array<true> will be:
         *      [true]
         */
        bool is_bool_value_num = true;

        const cctz::time_zone* timezone = nullptr;

        // Only used when writing row-store JSONB bytes.
        bool enable_row_store_compact_jsonb = false;

        /**
         * Controls how the `scale` parameter is passed to decimal parsing in from_olap_string().
         *
         * - true:  parse with scale=0 (treat the string as a raw unscaled integer).
         *          Used for DecimalV3 (Decimal32/64/128I/256) whose zonemap stores the raw
         *          internal integer. E.g., Decimal(9,2) value 123.45 is stored as "12345";
         *          parsing with scale=0 yields internal int 12345, which is correct.
         *
         * - false: parse with the data type's actual scale.
         *          Used for DecimalV2 whose zonemap stores a human-readable string with
         *          decimal point via decimal12_t::to_string().
         *          E.g., DecimalV2 value 123.456 is stored as "123.456000000";
         *          parsing with scale=9 correctly restores the original value.
         *
         * Note: for DecimalV2, CastToDecimal::from_string() currently hardcodes
         * DecimalV2Value::SCALE=9 regardless of the passed-in scale, so the flag
         * does not actually affect DecimalV2 parsing today. However, callers should
         * still set it correctly for semantic clarity and future-proofing.
         */
        bool ignore_scale = false;

        [[nodiscard]] char get_collection_delimiter(
                int hive_text_complex_type_delimiter_level) const {
            CHECK(0 <= hive_text_complex_type_delimiter_level &&
                  hive_text_complex_type_delimiter_level <= 153);

            char ans;
            //https://github.com/apache/hive/blob/master/serde/src/java/org/apache/hadoop/hive/serde2/lazy/LazySerDeParameters.java#L250
            //use only control chars that are very unlikely to be part of the string
            // the following might/likely to be used in text files for strings
            // 9 (horizontal tab, HT, \t, ^I)
            // 10 (line feed, LF, \n, ^J),
            // 12 (form feed, FF, \f, ^L),
            // 13 (carriage return, CR, \r, ^M),
            // 27 (escape, ESC, \e [GCC only], ^[).
            if (hive_text_complex_type_delimiter_level == 0) {
                ans = field_delim[0];
            } else if (hive_text_complex_type_delimiter_level == 1) {
                ans = collection_delim;
            } else if (hive_text_complex_type_delimiter_level == 2) {
                ans = map_key_delim;
            } else if (hive_text_complex_type_delimiter_level <= 7) {
                // [3, 7] -> [4, 8]
                ans = cast_set<char, int, false>(hive_text_complex_type_delimiter_level + 1);
            } else if (hive_text_complex_type_delimiter_level == 8) {
                // [8] -> [11]
                ans = 11;
            } else if (hive_text_complex_type_delimiter_level <= 21) {
                // [9, 21] -> [14, 26]
                ans = cast_set<char, int, false>(hive_text_complex_type_delimiter_level + 5);
            } else if (hive_text_complex_type_delimiter_level <= 25) {
                // [22, 25] -> [28, 31]
                ans = cast_set<char, int, false>(hive_text_complex_type_delimiter_level + 6);
            } else {
                // [26, 153] -> [-128, -1]
                ans = cast_set<char, int, false>(hive_text_complex_type_delimiter_level +
                                                 (-26 - 128));
            }

            return ans;
        }
    };

    static FormatOptions get_default_format_options() {
        FormatOptions options;
        // eg:
        //  array: ["abc", "def", "", null]
        //  map: {"k1":null, "k2":"v3"}
        options.nested_string_wrapper = "\"";
        options.wrapper_len = 1;
        options.map_key_delim = ':';
        options.null_format = "null";
        options.null_len = 4;
        options.mysql_collection_delim = ", ";
        options.is_bool_value_num = true;
        return options;
    }

    // only used for orc file format.
    // Buffer used by date/datetime/datev2/datetimev2/largeint type
    // date/datetime/datev2/datetimev2/largeint type will be converted to string bytes to store in Buffer
    // The minimum value of largeint has 40 bytes after being converted to string(a negative number occupies a byte)
    // The bytes of date/datetime/datev2/datetimev2 after converted to string are smaller than largeint
    // Because a block is 4064 rows by default, here is 4064*40 bytes to BUFFER,
    static constexpr size_t BUFFER_UNIT_SIZE = 4064 * 40;
    // buffer reserves 40 bytes. The reserved space is just to prevent Headp-Buffer-Overflow
    static constexpr size_t BUFFER_RESERVED_SIZE = 40;

    // For the NULL value in the complex type, we use the `null` of the lowercase
    static const std::string NULL_IN_COMPLEX_TYPE;

    // For the NULL value in the ordinary type in csv file format, we use `\N`
    static const std::string NULL_IN_CSV_FOR_ORDINARY_TYPE;

public:
    DataTypeSerDe(int nesting_level = 1) : _nesting_level(nesting_level) {};
    virtual ~DataTypeSerDe();

    Status default_from_string(StringRef& str, IColumn& column) const;

    virtual void to_string_batch(const IColumn& column, ColumnString& column_to,
                                 const FormatOptions& options) const;

    virtual void to_string(const IColumn& column, size_t row_num, BufferWritable& bw,
                           const FormatOptions& options) const;

    virtual std::string to_olap_string(const Field& field) const;

    // All types can override this function
    // When this function is called, column should be of the corresponding type
    // everytime call this, should insert new cell to the end of column
    virtual Status from_string(StringRef& str, IColumn& column,
                               const FormatOptions& options) const {
        return Status::NotSupported("from_string is not supported {}", get_name());
    }

    // Similar to from_string, but in strict mode, we should not handle errors.
    // If conversion from string fails, we should return immediately
    virtual Status from_string_strict_mode(StringRef& str, IColumn& column,
                                           const FormatOptions& options) const {
        return from_string(str, column, options);
    }

    // Parse a complete child token from ARRAY/MAP/STRUCT text. Scalar parsers normally
    // receive unquoted text; types whose syntax owns the quotes override this entry point.
    virtual Status from_string_as_nested(StringRef& str, IColumn& column,
                                         const FormatOptions& options, bool is_strict_mode) const;

    // Nullable uses the same marker when reading and writing a child SQL NULL.
    virtual StringRef get_nested_null_format() const { return {"null", 4}; }

    // Override functions with _batch suffix only when performance is critical
    // Only used for basic data types, such as Ip, Date, Number, etc.
    virtual Status from_string_batch(const ColumnString& str, ColumnNullable& column,
                                     const FormatOptions& options) const {
        return Status::NotSupported("from_string is not supported");
    }
    /// Parse a string stored in ZoneMap index back into a Field.
    /// This is the inverse of to_olap_string(). For DecimalV3, to_olap_string() stores the
    /// raw unscaled integer, so from_zonemap_string() internally sets ignore_scale=true to
    /// avoid double-scaling. For DecimalV2 and other types, ignore_scale has no effect.
    /// Callers: zone_map_index.cpp (min/max deserialization).
    virtual Status from_zonemap_string(const std::string& str, Field& field) const {
        FormatOptions options;
        options.ignore_scale = true;
        return from_olap_string(str, field, options);
    }

    /// Parse a human-readable string from FE (delete conditions, default values,
    /// schema change defaults) into a Field. Uses standard decimal parsing with full
    /// scale. Callers: delete_handler.cpp, segment.cpp (Segment::get_default_value_field),
    /// schema_change.cpp.
    virtual Status from_fe_string(const std::string& str, Field& field) const {
        FormatOptions options;
        return from_olap_string(str, field, options);
    }

    // For strict mode, we should not have nullable columns, as we will directly report errors when string conversion fails instead of handling them
    virtual Status from_string_strict_mode_batch(
            const ColumnString& str, IColumn& column, const FormatOptions& options,
            const NullMap::value_type* null_map = nullptr) const {
        return Status::NotSupported("from_string is not supported");
    }

    // Text serializer and deserializer with formatOptions to handle different text format
    virtual Status serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                              BufferWritable& bw, FormatOptions& options) const = 0;

    // this function serialize multi-column to one row text to avoid virtual function call in complex type nested loop
    virtual Status serialize_column_to_json(const IColumn& column, int64_t start_idx,
                                            int64_t end_idx, BufferWritable& bw,
                                            FormatOptions& options) const = 0;

    // Consumes one borrowed value and appends one cell. Errors propagate to the caller;
    // the reader retains responsibility for handling invalid rows.
    virtual Status deserialize_one_cell_from_simdjson(IColumn& column,
                                                      simdjson::ondemand::value& value,
                                                      const FormatOptions& options,
                                                      SimdJsonReadContext& context,
                                                      const std::string& column_name) const;

    virtual Status deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                                  const FormatOptions& options) const = 0;

    // In some cases, CSV and JSON deserialization behaviors may differ
    // so we provide a default implementation that uses JSON deserialization
    virtual Status deserialize_one_cell_from_csv(IColumn& column, Slice& slice,
                                                 const FormatOptions& options) const {
        return deserialize_one_cell_from_json(column, slice, options);
    }

    // deserialize text vector is to avoid virtual function call in complex type nested loop
    virtual Status deserialize_column_from_json_vector(IColumn& column, std::vector<Slice>& slices,
                                                       uint64_t* num_deserialized,
                                                       const FormatOptions& options) const = 0;
    // deserialize fixed values.Repeatedly insert the value row times into the column.
    virtual Status deserialize_column_from_fixed_json(IColumn& column, Slice& slice, uint64_t rows,
                                                      uint64_t* num_deserialized,
                                                      const FormatOptions& options) const {
        //In this function implementation, we need to consider the case where rows is 0, 1, and other larger integers.
        if (rows < 1) [[unlikely]] {
            return Status::OK();
        }
        Status st = deserialize_one_cell_from_json(column, slice, options);
        if (!st.ok()) {
            *num_deserialized = 0;
            return st;
        }
        if (rows > 1) [[likely]] {
            insert_column_last_value_multiple_times(column, rows - 1);
        }
        *num_deserialized = rows;
        return Status::OK();
    }
    // Insert the last value to the end of this column multiple times.
    virtual void insert_column_last_value_multiple_times(IColumn& column, uint64_t times) const {
        if (times < 1) [[unlikely]] {
            return;
        }
        //If you try to simplify this operation by using `column.insert_many_from(column, column.size() - 1, rows - 1);`
        // you are likely to get incorrect data results.
        MutableColumnPtr dum_col = column.clone_empty();
        dum_col->insert_from(column, column.size() - 1);
        column.insert_many_from(*dum_col.get(), 0, times);
    }

    virtual Status deserialize_one_cell_from_hive_text(
            IColumn& column, Slice& slice, const FormatOptions& options,
            int hive_text_complex_type_delimiter_level = 1) const {
        return deserialize_one_cell_from_json(column, slice, options);
    };
    virtual Status deserialize_column_from_hive_text_vector(
            IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
            const FormatOptions& options, int hive_text_complex_type_delimiter_level = 1) const {
        return deserialize_column_from_json_vector(column, slices, num_deserialized, options);
    };
    virtual Status serialize_one_cell_to_hive_text(
            const IColumn& column, int64_t row_num, BufferWritable& bw, FormatOptions& options,
            int hive_text_complex_type_delimiter_level = 1) const {
        return serialize_one_cell_to_json(column, row_num, bw, options);
    }

    virtual Status serialize_column_to_jsonb(const IColumn& from_column, int64_t row_num,
                                             JsonbWriter& writer,
                                             const FormatOptions& options) const {
        return Status::NotSupported("{} does not support serialize_column_to_jsonb", get_name());
    }

    // Skip rows in source_null_map and insert a default value for each skipped row.
    virtual Status serialize_column_to_jsonb_vector(
            const IColumn& from_column, ColumnString& to_column, const FormatOptions& options,
            const NullMap::value_type* source_null_map = nullptr) const;

    virtual Status deserialize_column_from_jsonb(IColumn& column, const JsonbValue* jsonb_value,
                                                 CastParameters& castParms) const {
        return Status::NotSupported("{} does not support serialize_column_to_jsonb_vector",
                                    get_name());
    }

    // Return nullptr for invalid input. An opt-in string cast preserves JSON null
    // as the text "null", while other conversions produce SQL NULL.
    static const JsonbValue* handle_jsonb_value(const StringRef& val, bool keep_json_null = false);

    // Skip rows in source_null_map and insert NULL for each skipped row.
    virtual Status deserialize_column_from_jsonb_vector(
            ColumnNullable& column_to, const ColumnString& from_column, CastParameters& castParms,
            const NullMap::value_type* source_null_map = nullptr) const;

    Status parse_column_from_jsonb_string(IColumn& column, const JsonbValue* jsonb_value,
                                          CastParameters& castParms) const;
    // Protobuf serializer and deserializer
    virtual Status write_column_to_pb(const IColumn& column, PValues& result, int64_t start,
                                      int64_t end) const = 0;

    virtual Status read_column_from_pb(IColumn& column, const PValues& arg) const = 0;

    // JSONB serializer and deserializer, should write col_id
    virtual void write_one_cell_to_jsonb(const IColumn& column, JsonbWriter& result,
                                         Arena& mem_pool, int32_t col_id, int64_t row_num,
                                         const FormatOptions& options) const = 0;

    virtual void read_one_cell_from_jsonb(IColumn& column, const JsonbValue* arg) const = 0;

    Status read_one_cell_from_bson(IColumn& column, const BsonValueView& value,
                                   const BsonDecodeContext& context) const;
    virtual Status decode_bson_value(IColumn& column, const BsonValueView& value,
                                     const BsonDecodeContext& context) const;

    // return true if output as string
    // return false if output null
    virtual bool write_column_to_mysql_text(const IColumn& column, BufferWritable& bw,
                                            int64_t row_idx, const FormatOptions& options) const;

    virtual bool write_column_to_presto_text(const IColumn& column, BufferWritable& bw,
                                             int64_t row_idx, const FormatOptions& options) const;

    virtual bool write_column_to_hive_text(const IColumn& column, BufferWritable& bw,
                                           int64_t row_idx, const FormatOptions& options) const;

    virtual Status write_column_to_mysql_binary(const IColumn& column,
                                                MysqlRowBinaryBuffer& row_buffer, int64_t row_idx,
                                                bool col_const,
                                                const FormatOptions& options) const = 0;
    // Thrift serializer and deserializer

    // JSON serializer and deserializer

    // Arrow serializer and deserializer
    virtual Status write_column_to_arrow(const IColumn& column, const NullMap* null_map,
                                         arrow::ArrayBuilder* array_builder, int64_t start,
                                         int64_t end, const cctz::time_zone& ctz) const = 0;
    // Most scalar types deliberately share their physical Arrow encoding across these protocols.
    // Target-specific SerDes override the corresponding method; callers never retry another
    // protocol method after an error.
    virtual Status write_column_to_paimon_arrow(const std::shared_ptr<const IDataType>&,
                                                const IColumn& column, const NullMap* null_map,
                                                const std::shared_ptr<arrow::Field>&,
                                                arrow::ArrayBuilder* array_builder, int64_t start,
                                                int64_t end, const cctz::time_zone& ctz) const {
        return write_column_to_arrow(column, null_map, array_builder, start, end, ctz);
    }
    virtual Status write_column_to_iceberg_arrow(const std::shared_ptr<const IDataType>&,
                                                 const IColumn& column, const NullMap* null_map,
                                                 const std::shared_ptr<arrow::Field>&,
                                                 arrow::ArrayBuilder* array_builder, int64_t start,
                                                 int64_t end, const cctz::time_zone& ctz) const {
        return write_column_to_arrow(column, null_map, array_builder, start, end, ctz);
    }
    virtual Status read_column_from_arrow(IColumn& column, const arrow::Array* arrow_array,
                                          int64_t start, int64_t end,
                                          const cctz::time_zone& ctz) const = 0;

    // Read already decoded column values into a Doris column. The input view is format-neutral:
    // file readers translate their decoder output into DecodedColumnView, while SerDe owns
    // the Doris-type-specific materialization into IColumn.
    virtual Status read_column_from_decoded_values(IColumn& column,
                                                   const DecodedColumnView& view) const;

    // Read encoded Parquet values directly into the destination Doris column. ColumnReader owns
    // levels/null/filter handling; the source owns only encoding-stream state; the target SerDe
    // owns all physical/logical type interpretation and materialization.
    virtual Status read_column_from_parquet(IColumn& column, ParquetDecodeSource& source,
                                            const ParquetDecodeContext& context, size_t num_values,
                                            ParquetMaterializationState& state) const;
    // Convert decoder-owned physical values into contiguous Doris logical POD values and publish
    // them directly to a predicate sink. Implementations must not construct an IColumn.
    virtual bool supports_parquet_raw_predicate(const ParquetDecodeContext& context) const;
    virtual Status read_parquet_raw_predicate(ParquetDecodeSource& source,
                                              const ParquetDecodeContext& context,
                                              size_t num_values, bool enable_strict_mode,
                                              ParquetLogicalValueConsumer& consumer) const;
    // Raw conversion scratch is owned by the persistent leaf SerDe. The reader accounts active
    // and retained bytes separately, then asks the SerDe to discard idle oversized capacity using
    // the same bounded high-water policy as decoder scratch.
    virtual size_t retained_parquet_raw_predicate_scratch_bytes() const { return 0; }
    virtual size_t active_parquet_raw_predicate_scratch_bytes() const { return 0; }
    virtual void release_parquet_raw_predicate_scratch(size_t max_retained_bytes) const {}
    // Decode one dictionary page into the selected Doris type without consuming data-page
    // indices. Dictionary filters use this to keep type interpretation in SerDe instead of
    // exposing dictionary bytes or decoder-owned strings to ColumnReader.
    virtual Status read_parquet_dictionary(IColumn& column, ParquetDecodeSource& source,
                                           const ParquetDecodeContext& context) const;
    virtual Status read_field_from_decoded_value(const IDataType& data_type, Field* field,
                                                 const DecodedColumnView& view) const;

    // ORC serializer
    virtual Status write_column_to_orc(const std::string& timezone, const IColumn& column,
                                       const NullMap* null_map,
                                       orc::ColumnVectorBatch* orc_col_batch, int64_t start,
                                       int64_t end, Arena& arena,
                                       const FormatOptions& options) const = 0;
    // ORC deserializer
    virtual Status read_column_from_orc(IColumn& column, const OrcDecodedColumnView& view) const;

    virtual void set_return_object_as_string(bool value) { _return_object_as_string = value; }

    virtual DataTypeSerDeSPtrs get_nested_serdes() const {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "Method get_nested_serdes is not supported for this serde");
    }

    virtual void write_one_cell_to_binary(const IColumn& src_column, ColumnString::Chars& chars,
                                          int64_t row_num) const {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR, "write_one_cell_to_binary");
    }

    static const uint8_t* deserialize_binary_to_column(const uint8_t* data, IColumn& column);

    static const uint8_t* deserialize_binary_to_field(const uint8_t* data, Field& field,
                                                      FieldInfo& info);

protected:
    /// Internal implementation for parsing OLAP storage strings into Fields.
    /// Not called directly by external code — use from_zonemap_string() or from_fe_string()
    /// instead. Subclasses override this to provide type-specific deserialization.
    /// For decimals, options.ignore_scale controls whether scale is applied during parsing.
    virtual Status from_olap_string(const std::string& str, Field& field,
                                    const FormatOptions& options) const {
        return Status::NotSupported("from_olap_string is not supported");
    }

    bool _return_object_as_string = false;
    // This parameter indicates what level the serde belongs to and is mainly used for complex types
    // The default level is 1, and each time you nest, the level increases by 1,
    // for example: struct<string>
    // The _nesting_level of StructSerde is 1
    // The _nesting_level of StringSerde is 2
    int _nesting_level = 1;
};

/// Invert values since Arrow interprets 1 as a non-null value, while doris as a null
inline static NullMap revert_null_map(const NullMap* null_bytemap, size_t start, size_t end) {
    NullMap res;
    if (!null_bytemap) {
        return res;
    }

    res.resize(end - start);
    const auto* __restrict src_data = (*null_bytemap).data();
    auto* __restrict res_data = res.data();
    for (size_t i = 0; i < res.size(); ++i) {
        res_data[i] = !src_data[i + start];
    }
    return res;
}

template <typename ColumnType, typename BuilderType>
inline Status checkArrowStatus(const arrow::Status& status, const ColumnType& column,
                               const BuilderType& builder) {
    if (!status.ok()) {
        return Status::FatalError("arrow serde with arrow: {} with column : {} with error msg: {}",
                                  builder.type()->name(), column.get_name(), status.ToString());
    }
    return Status::OK();
}

inline const JsonbValue* DataTypeSerDe::handle_jsonb_value(const StringRef& val,
                                                           bool keep_json_null) {
    const JsonbDocument* doc = nullptr;
    if (val.size == 0) {
        return nullptr;
    }
    auto st = JsonbDocument::checkAndCreateDocument(val.data, val.size, &doc);
    if (!st.ok() || !doc || !doc->getValue()) [[unlikely]] {
        return nullptr;
    }
    const JsonbValue* value = doc->getValue();
    if (UNLIKELY(!value)) {
        return nullptr;
    }
    if (!keep_json_null && value->isNull()) {
        return nullptr;
    }
    return value;
}

DataTypeSerDeSPtrs create_data_type_serdes(
        const std::vector<std::shared_ptr<const IDataType>>& types);
DataTypeSerDeSPtrs create_data_type_serdes(const std::vector<SlotDescriptor*>& slots);
} // namespace doris
