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

#include <gtest/gtest.h>
#include <parquet/encoding.h>
#include <parquet/schema.h>
#include <parquet/types.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "core/column/column_nullable.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_spatial.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type_serde/parquet_decode_source.h"
#include "core/data_type_serde/parquet_timestamp.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format_v2/parquet/parquet_column_schema.h"
#include "format_v2/parquet/reader/native/byte_array_dict_decoder.h"
#include "format_v2/parquet/reader/native/column_reader.h"
#include "format_v2/parquet/reader/native/decoder.h"
#include "format_v2/parquet/reader/native/delta_bit_pack_decoder.h"
#include "format_v2/parquet/reader/native/fix_length_plain_decoder.h"
#include "format_v2/parquet/reader/native/level_decoder.h"
#include "format_v2/parquet/reader/native/level_reader.h"
#include "format_v2/parquet/reader/native/page_reader.h"
#include "format_v2/parquet/reader/native_column_reader.h"
#include "format_v2/parquet/reader/variant_column_reader.h"
#include "io/fs/buffered_reader.h"
#include "io/fs/file_reader.h"
#include "runtime/thread_context.h"
#include "storage/segment/row_ranges.h"
#include "util/block_compression.h"
#include "util/coding.h"
#include "util/faststring.h"
#include "util/rle_encoding.h"
#include "util/thrift_util.h"
#include "util/timezone_utils.h"

namespace doris::format::parquet::native {
namespace {

VExprSPtr create_int32_raw_comparison(int column_id, const std::string& function_name,
                                      TExprOpcode::type opcode, int32_t literal,
                                      bool literal_on_left = false) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({int_type->to_thrift(), int_type->to_thrift()});
    fn.__set_ret_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    fn.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_opcode(opcode);
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    node.__set_fn(fn);
    node.__set_num_children(2);
    node.__set_is_nullable(false);
    auto root = VectorizedFnCall::create_shared(node);
    auto slot = VSlotRef::create_shared(column_id, column_id, -1, int_type, "plain_int");
    auto value = VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(literal));
    if (literal_on_left) {
        root->add_child(value);
        root->add_child(slot);
    } else {
        root->add_child(slot);
        root->add_child(value);
    }
    return root;
}

VExprSPtr create_float_raw_comparison(int column_id, const std::string& function_name,
                                      TExprOpcode::type opcode, float literal) {
    const auto float_type = std::make_shared<DataTypeFloat32>();
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({float_type->to_thrift(), float_type->to_thrift()});
    fn.__set_ret_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    fn.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_opcode(opcode);
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    node.__set_fn(fn);
    node.__set_num_children(2);
    node.__set_is_nullable(false);
    auto root = VectorizedFnCall::create_shared(node);
    root->add_child(VSlotRef::create_shared(column_id, column_id, -1, float_type, "plain_float"));
    root->add_child(VLiteral::create_shared(float_type, Field::create_field<TYPE_FLOAT>(literal)));
    return root;
}

TEST(ParquetV2NativeDecoderTest, RawExprEvaluatesPhysicalValuesWithoutColumn) {
    const std::array<int32_t, 6> values = {1, 4, 7, 10, 13, 16};
    std::array<uint8_t, values.size()> matches {};
    matches.fill(1);
    const auto greater_equal = create_int32_raw_comparison(0, "ge", TExprOpcode::GE, 7);
    const auto less_than = create_int32_raw_comparison(0, "lt", TExprOpcode::LT, 16);
    const auto int_type = std::make_shared<DataTypeInt32>();

    ASSERT_TRUE(greater_equal->can_execute_on_raw_fixed_values(int_type, 0));
    ASSERT_TRUE(greater_equal
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), int_type, 0, matches.data())
                        .ok());
    ASSERT_TRUE(less_than
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), int_type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (std::array<uint8_t, values.size()> {0, 0, 1, 1, 1, 0}));

    matches.fill(1);
    const auto literal_less_than_slot =
            create_int32_raw_comparison(0, "lt", TExprOpcode::LT, 7, true);
    ASSERT_TRUE(literal_less_than_slot
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), int_type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (std::array<uint8_t, values.size()> {0, 0, 0, 1, 1, 1}));
}

TEST(ParquetV2NativeDecoderTest, RawExprPreservesFloatNanOrdering) {
    const float nan = std::numeric_limits<float>::quiet_NaN();
    const std::array<float, 4> values {-1, 0, 1, nan};
    const auto float_type = std::make_shared<DataTypeFloat32>();

    std::array<uint8_t, values.size()> matches {};
    matches.fill(1);
    const auto greater_than_zero = create_float_raw_comparison(0, "gt", TExprOpcode::GT, 0);
    ASSERT_TRUE(greater_than_zero
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(float), float_type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (std::array<uint8_t, values.size()> {0, 0, 1, 1}));

    matches.fill(1);
    const auto equals_nan = create_float_raw_comparison(0, "eq", TExprOpcode::EQ, nan);
    ASSERT_TRUE(equals_nan
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(float), float_type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (std::array<uint8_t, values.size()> {0, 0, 0, 1}));
}

TEST(ParquetV2NativeDecoderTest, RawFilterSupportsDecoderEncodingTypes) {
    using Reader = ColumnChunkReader<false, false>;
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::PLAIN,
                                                           tparquet::Type::BOOLEAN));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::RLE,
                                                           tparquet::Type::BOOLEAN));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::PLAIN,
                                                           tparquet::Type::INT96));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::PLAIN,
                                                           tparquet::Type::FIXED_LEN_BYTE_ARRAY));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::BYTE_STREAM_SPLIT,
                                                           tparquet::Type::INT32));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::BYTE_STREAM_SPLIT,
                                                           tparquet::Type::INT64));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::BYTE_STREAM_SPLIT,
                                                           tparquet::Type::FLOAT));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::BYTE_STREAM_SPLIT,
                                                           tparquet::Type::DOUBLE));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::BYTE_STREAM_SPLIT,
                                                           tparquet::Type::FIXED_LEN_BYTE_ARRAY));
    EXPECT_TRUE(Reader::supports_raw_binary_filter_encoding(tparquet::Encoding::BYTE_STREAM_SPLIT,
                                                            tparquet::Type::FIXED_LEN_BYTE_ARRAY));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::DELTA_BINARY_PACKED,
                                                           tparquet::Type::INT32));
    EXPECT_TRUE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::DELTA_BINARY_PACKED,
                                                           tparquet::Type::INT64));
    EXPECT_FALSE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::DELTA_BINARY_PACKED,
                                                            tparquet::Type::FLOAT));
    EXPECT_FALSE(Reader::supports_raw_fixed_filter_encoding(tparquet::Encoding::RLE_DICTIONARY,
                                                            tparquet::Type::INT32));
}

class RejectFixedConsumer final : public ParquetFixedValueConsumer {
public:
    Status consume(const uint8_t* values, size_t num_values, size_t value_width) override {
        return Status::InternalError("Unexpected fixed dictionary");
    }
};

class CaptureBinaryConsumer final : public ParquetBinaryValueConsumer {
public:
    Status consume(const StringRef* values, size_t num_values) override {
        refs.assign(values, values + num_values);
        return Status::OK();
    }

    std::vector<StringRef> refs;
};

class CapturePlainBinaryLayoutConsumer final : public ParquetBinaryValueConsumer {
public:
    Status consume(const StringRef*, size_t) override {
        legacy_consume_called = true;
        return Status::InternalError("PLAIN BYTE_ARRAY used the legacy StringRef path");
    }

    Status consume_plain_byte_array(
            const char* encoded_data, const uint32_t* payload_offsets,
            const uint32_t* value_offsets, size_t num_values,
            const std::vector<ParquetSelectionRange>& value_spans) override {
        base = encoded_data;
        source_offsets.assign(payload_offsets, payload_offsets + num_values);
        output_offsets.assign(value_offsets, value_offsets + num_values + 1);
        spans = value_spans;
        return Status::OK();
    }

    const char* base = nullptr;
    bool legacy_consume_called = false;
    std::vector<uint32_t> source_offsets;
    std::vector<uint32_t> output_offsets;
    std::vector<ParquetSelectionRange> spans;
};

class CaptureFixedConsumer final : public ParquetFixedValueConsumer {
public:
    Status consume(const uint8_t* values, size_t num_values, size_t value_width) override {
        ++consume_calls;
        if (width == 0) {
            width = value_width;
        }
        DORIS_CHECK_EQ(width, value_width);
        bytes.insert(bytes.end(), values, values + num_values * value_width);
        return Status::OK();
    }

    template <typename T>
    std::vector<T> values() const {
        DORIS_CHECK_EQ(width, sizeof(T));
        DORIS_CHECK_EQ(bytes.size() % sizeof(T), 0);
        std::vector<T> result(bytes.size() / sizeof(T));
        memcpy(result.data(), bytes.data(), bytes.size());
        return result;
    }

    size_t width = 0;
    size_t consume_calls = 0;
    std::vector<uint8_t> bytes;
};

class CaptureDictionaryConsumer final : public ParquetDictionaryValueConsumer {
public:
    Status consume_indices(const uint32_t* values, size_t num_values) override {
        ++consume_calls;
        indices.insert(indices.end(), values, values + num_values);
        return Status::OK();
    }

    Status consume_repeated(uint32_t value, size_t num_values) override {
        ++consume_calls;
        indices.insert(indices.end(), num_values, value);
        return Status::OK();
    }

    size_t consume_calls = 0;
    std::vector<uint32_t> indices;
};

TEST(ParquetV2NativeDecoderTest, BooleanDictionaryUnpacksPlainEntries) {
    for (const auto encoding :
         {tparquet::Encoding::RLE_DICTIONARY, tparquet::Encoding::PLAIN_DICTIONARY}) {
        SCOPED_TRACE(encoding);
        for (const size_t count : {1, 2, 8, 9, 129}) {
            SCOPED_TRACE(count);
            std::unique_ptr<Decoder> decoder;
            ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BOOLEAN, encoding, decoder).ok());
            decoder->set_type_length(-1);
            const size_t bytes = (count + 7) / 8;
            auto dictionary = make_unique_buffer<uint8_t>(bytes);
            memset(dictionary.get(), 0xaa, bytes);
            ASSERT_TRUE(decoder->set_dict(dictionary, bytes, count).ok());
            CaptureFixedConsumer values;
            CaptureBinaryConsumer unused;
            ASSERT_TRUE(decoder->decode_dictionary(values, unused).ok());
            EXPECT_EQ(values.width, 1);
            ASSERT_EQ(values.bytes.size(), count);
            for (size_t row = 0; row < count; ++row) {
                EXPECT_EQ(values.bytes[row], row % 2);
            }
        }
    }
}

TEST(ParquetV2NativeDecoderTest, BooleanDictionaryReadSkipSelectionAndBounds) {
    for (const auto encoding :
         {tparquet::Encoding::RLE_DICTIONARY, tparquet::Encoding::PLAIN_DICTIONARY}) {
        SCOPED_TRACE(encoding);
        std::unique_ptr<Decoder> decoder;
        ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BOOLEAN, encoding, decoder).ok());
        auto dictionary = make_unique_buffer<uint8_t>(1);
        dictionary[0] = 2;
        ASSERT_TRUE(decoder->set_dict(dictionary, 1, 2).ok());
        faststring encoded;
        RleEncoder<uint32_t> encoder(&encoded, 2);
        const std::vector<uint32_t> ids {1, 0, 1, 1, 0, 0, 1, 0};
        for (const auto id : ids) {
            encoder.Put(id);
        }
        encoder.Flush();
        std::string payload(1, 2);
        payload.append(reinterpret_cast<const char*>(encoded.data()), encoded.size());
        Slice data(payload);
        ASSERT_TRUE(decoder->set_data(&data).ok());
        std::vector<uint32_t> actual;
        ASSERT_TRUE(decoder->decode_dictionary_indices(2, &actual).ok());
        EXPECT_EQ(actual, (std::vector<uint32_t> {1, 0}));
        ASSERT_TRUE(decoder->skip_values(2).ok());
        ParquetSelection selection {
                .total_values = 4, .selected_values = 2, .ranges = {{.first = 1, .count = 2}}};
        actual.clear();
        ASSERT_TRUE(decoder->decode_selected_dictionary_indices(selection, &actual).ok());
        EXPECT_EQ(actual, (std::vector<uint32_t> {0, 1}));

        const auto generation = decoder->dictionary_generation();
        auto replacement = make_unique_buffer<uint8_t>(1);
        replacement[0] = 1;
        ASSERT_TRUE(decoder->set_dict(replacement, 1, 1).ok());
        EXPECT_GT(decoder->dictionary_generation(), generation);
        CaptureFixedConsumer values;
        CaptureBinaryConsumer unused;
        ASSERT_TRUE(decoder->decode_dictionary(values, unused).ok());
        EXPECT_EQ(values.bytes, (std::vector<uint8_t> {1}));
        ASSERT_TRUE(decoder->set_data(&data).ok());
        EXPECT_TRUE(decoder->skip_values(1).is<ErrorCode::CORRUPTION>());
        ASSERT_TRUE(decoder->set_data(&data).ok());
        EXPECT_TRUE(decoder->decode_dictionary_indices(1, &actual).is<ErrorCode::CORRUPTION>());
    }
}

TEST(ParquetV2NativeDecoderTest, BooleanDictionaryRejectsInvalidPackedExtent) {
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BOOLEAN, tparquet::Encoding::RLE_DICTIONARY,
                                     decoder)
                        .ok());
    auto dictionary = make_unique_buffer<uint8_t>(2);
    EXPECT_TRUE(decoder->set_dict(dictionary, 0, 1).is<ErrorCode::CORRUPTION>());
    EXPECT_TRUE(decoder->set_dict(dictionary, 1, 9).is<ErrorCode::CORRUPTION>());
    EXPECT_TRUE(decoder->set_dict(dictionary, 2, 2).is<ErrorCode::CORRUPTION>());
    EXPECT_TRUE(decoder->set_dict(dictionary, -1, 2).is<ErrorCode::CORRUPTION>());
    EXPECT_TRUE(decoder->set_dict(dictionary, 1, std::numeric_limits<size_t>::max())
                        .is<ErrorCode::CORRUPTION>());
    DorisUniqueBufferPtr<uint8_t> missing;
    EXPECT_TRUE(decoder->set_dict(missing, 1, 2).is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, FragmentedPlainSelectionUsesOneConsumerBatch) {
    std::array<int32_t, 32> input {};
    std::iota(input.begin(), input.end(), 0);
    Slice data(reinterpret_cast<char*>(input.data()), input.size() * sizeof(int32_t));
    FixLengthPlainDecoder decoder;
    decoder.set_type_length(sizeof(int32_t));
    ASSERT_TRUE(decoder.set_data(&data).ok());

    ParquetSelection selection {
            .total_values = input.size(), .selected_values = input.size() / 2, .ranges = {}};
    for (size_t row = 0; row < input.size(); row += 2) {
        selection.ranges.push_back({.first = row, .count = 1});
    }
    CaptureFixedConsumer consumer;
    ASSERT_TRUE(decoder.decode_selected_fixed_values(selection, consumer).ok());

    EXPECT_EQ(consumer.consume_calls, 1);
    std::vector<int32_t> expected;
    for (int32_t value = 0; value < static_cast<int32_t>(input.size()); value += 2) {
        expected.push_back(value);
    }
    EXPECT_EQ(consumer.values<int32_t>(), expected);
}

TEST(ParquetV2NativeDecoderTest, FragmentedDictionarySelectionUsesOneConsumerBatch) {
    constexpr size_t VALUE_COUNT = 32;
    std::array<int32_t, VALUE_COUNT> dictionary_values {};
    std::iota(dictionary_values.begin(), dictionary_values.end(), 0);
    auto dictionary = make_unique_buffer<uint8_t>(sizeof(dictionary_values));
    memcpy(dictionary.get(), dictionary_values.data(), sizeof(dictionary_values));

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::RLE_DICTIONARY, decoder)
                    .ok());
    decoder->set_type_length(sizeof(int32_t));
    ASSERT_TRUE(decoder->set_dict(dictionary, sizeof(dictionary_values), dictionary_values.size())
                        .ok());

    faststring encoded_ids;
    RleEncoder<uint32_t> encoder(&encoded_ids, 5);
    for (uint32_t id = 0; id < VALUE_COUNT; ++id) {
        encoder.Put(id);
    }
    encoder.Flush();
    std::vector<uint8_t> payload(encoded_ids.size() + 1);
    payload[0] = 5;
    memcpy(payload.data() + 1, encoded_ids.data(), encoded_ids.size());
    Slice data(payload.data(), payload.size());
    ASSERT_TRUE(decoder->set_data(&data).ok());

    ParquetSelection selection {
            .total_values = VALUE_COUNT, .selected_values = VALUE_COUNT / 2, .ranges = {}};
    std::vector<uint32_t> expected;
    for (uint32_t id = 0; id < VALUE_COUNT; id += 2) {
        selection.ranges.push_back({.first = id, .count = 1});
        expected.push_back(id);
    }
    CaptureDictionaryConsumer consumer;
    ASSERT_TRUE(decoder->decode_selected_dictionary_values(selection, consumer).ok());

    EXPECT_EQ(consumer.consume_calls, 1);
    EXPECT_EQ(consumer.indices, expected);

    ASSERT_TRUE(decoder->set_data(&data).ok());
    std::vector<uint32_t> selected_indices;
    ASSERT_TRUE(decoder->decode_selected_dictionary_indices(selection, &selected_indices).ok());
    EXPECT_EQ(selected_indices, expected);
}

TEST(ParquetV2NativeDecoderTest, HighlySparseDictionarySelectionAvoidsFullBatchDecode) {
    constexpr size_t DICTIONARY_SIZE = 32;
    constexpr size_t VALUE_COUNT = 256;
    std::array<int32_t, DICTIONARY_SIZE> dictionary_values {};
    std::iota(dictionary_values.begin(), dictionary_values.end(), 0);
    auto dictionary = make_unique_buffer<uint8_t>(sizeof(dictionary_values));
    memcpy(dictionary.get(), dictionary_values.data(), sizeof(dictionary_values));

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::RLE_DICTIONARY, decoder)
                    .ok());
    decoder->set_type_length(sizeof(int32_t));
    ASSERT_TRUE(decoder->set_dict(dictionary, sizeof(dictionary_values), DICTIONARY_SIZE).ok());

    faststring encoded_ids;
    RleEncoder<uint32_t> encoder(&encoded_ids, 5);
    for (uint32_t row = 0; row < VALUE_COUNT; ++row) {
        encoder.Put(row % DICTIONARY_SIZE);
    }
    encoder.Flush();
    std::vector<uint8_t> payload(encoded_ids.size() + 1);
    payload[0] = 5;
    memcpy(payload.data() + 1, encoded_ids.data(), encoded_ids.size());
    Slice data(payload.data(), payload.size());
    ASSERT_TRUE(decoder->set_data(&data).ok());

    ParquetSelection selection {.total_values = VALUE_COUNT, .selected_values = 8, .ranges = {}};
    for (size_t row = 0; row < selection.selected_values; ++row) {
        selection.ranges.push_back({.first = row * 32, .count = 1});
    }
    CaptureDictionaryConsumer consumer;
    ASSERT_TRUE(decoder->decode_selected_dictionary_values(selection, consumer).ok());

    EXPECT_EQ(consumer.consume_calls, selection.ranges.size());
    EXPECT_EQ(consumer.indices, std::vector<uint32_t>(selection.selected_values, 0));
}

class ScriptedDictionaryMaterializationSource final : public ParquetDecodeSource {
public:
    ScriptedDictionaryMaterializationSource(std::vector<uint32_t> ids, bool prefer_indices)
            : _ids(std::move(ids)), _prefer_indices(prefer_indices) {}

    Status decode_fixed_values(size_t, ParquetFixedValueConsumer&) override {
        return Status::NotSupported("scripted dictionary source has no fixed values");
    }

    Status decode_binary_values(size_t, ParquetBinaryValueConsumer&) override {
        return Status::NotSupported("scripted dictionary source has no binary values");
    }

    Status skip_values(size_t) override { return Status::OK(); }

    Status decode_dictionary_indices(size_t num_values, std::vector<uint32_t>* indices) override {
        DORIS_CHECK_EQ(num_values, _ids.size());
        ++index_batches;
        *indices = _ids;
        return Status::OK();
    }

    Status decode_dictionary_values(size_t num_values,
                                    ParquetDictionaryValueConsumer& consumer) override {
        DORIS_CHECK_EQ(num_values, _ids.size());
        ++direct_batches;
        return consumer.consume_indices(_ids.data(), _ids.size());
    }

    bool prefer_dictionary_index_materialization(size_t) const override { return _prefer_indices; }

    size_t direct_batches = 0;
    size_t index_batches = 0;

private:
    std::vector<uint32_t> _ids;
    bool _prefer_indices;
};

const RowRanges& scripted_row_ranges() {
    static const RowRanges ranges;
    return ranges;
}

class ScriptedColumnReader final : public ColumnReader {
public:
    ScriptedColumnReader(size_t rows, size_t values, bool eof, std::vector<level_t> rep_levels,
                         std::vector<level_t> def_levels)
            : ColumnReader(scripted_row_ranges(), rows, nullptr, nullptr),
              _rows(rows),
              _values(values),
              _eof(eof),
              _rep_levels(std::move(rep_levels)),
              _def_levels(std::move(def_levels)) {}

    Status read_column_data(ColumnPtr& column, const DataTypePtr&,
                            const std::shared_ptr<NativeSchemaNode>&, FilterMap&, size_t,
                            size_t* read_rows, bool* eof, bool, int64_t = -1) override {
        if (_used) {
            *read_rows = 0;
            *eof = true;
            return Status::OK();
        }
        column = IColumn::mutate(std::move(column));
        column->assert_mutable()->insert_many_defaults(_values);
        *read_rows = _rows;
        *eof = _eof;
        _used = true;
        return Status::OK();
    }

    Status read_column_levels(FilterMap&, size_t, size_t* read_rows, bool* eof) override {
        *read_rows = _rows;
        *eof = _eof;
        return Status::OK();
    }

    const std::vector<level_t>& get_rep_level() const override { return _rep_levels; }
    const std::vector<level_t>& get_def_level() const override { return _def_levels; }
    ColumnStatistics column_statistics() override { return {}; }
    void close() override {}
    void release_batch_scratch(size_t) override {}
    void reset_filter_map_index() override {}

private:
    size_t _rows;
    size_t _values;
    bool _eof;
    bool _used = false;
    std::vector<level_t> _rep_levels;
    std::vector<level_t> _def_levels;
};

class MemoryBufferedReader final : public io::BufferedStreamReader {
public:
    explicit MemoryBufferedReader(std::vector<uint8_t> data) : _data(std::move(data)) {}

    Status read_bytes(const uint8_t** buf, uint64_t offset, size_t bytes_to_read,
                      const io::IOContext*) override {
        ++_read_count;
        if (offset > _data.size() || bytes_to_read > _data.size() - offset) {
            return Status::IOError("out of bounds");
        }
        *buf = _data.data() + offset;
        return Status::OK();
    }
    Status read_bytes(Slice& slice, uint64_t offset, const io::IOContext*) override {
        ++_read_count;
        if (offset > _data.size() || slice.size > _data.size() - offset) {
            return Status::IOError("out of bounds");
        }
        slice.data = reinterpret_cast<char*>(_data.data() + offset);
        return Status::OK();
    }
    std::string path() override { return "memory.parquet"; }
    int64_t mtime() const override { return 0; }
    size_t read_count() const { return _read_count; }

private:
    std::vector<uint8_t> _data;
    size_t _read_count = 0;
};

class NativeDecoderMemoryFileReader final : public io::FileReader {
public:
    explicit NativeDecoderMemoryFileReader(std::vector<uint8_t> data)
            : _data(std::move(data)), _path("native-decoder-memory.parquet") {}

    Status close() override {
        _closed = true;
        return Status::OK();
    }
    const io::Path& path() const override { return _path; }
    size_t size() const override { return _data.size(); }
    bool closed() const override { return _closed; }
    int64_t mtime() const override { return 1; }
    size_t read_count() const { return _read_count; }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext*) override {
        ++_read_count;
        if (offset > _data.size() || result.size > _data.size() - offset) {
            return Status::IOError("native decoder memory read exceeds file");
        }
        memcpy(result.data, _data.data() + offset, result.size);
        *bytes_read = result.size;
        return Status::OK();
    }

private:
    std::vector<uint8_t> _data;
    io::Path _path;
    bool _closed = false;
    size_t _read_count = 0;
};

std::shared_ptr<::parquet::ColumnDescriptor> descriptor(::parquet::Type::type physical_type) {
    auto node = ::parquet::schema::PrimitiveNode::Make("value", ::parquet::Repetition::REQUIRED,
                                                       physical_type);
    return std::make_shared<::parquet::ColumnDescriptor>(node, 0, 0);
}

DorisUniqueBufferPtr<uint8_t> make_byte_array_dictionary(const std::vector<std::string>& values,
                                                         int32_t* length) {
    size_t total_size = 0;
    for (const auto& value : values) {
        total_size += sizeof(uint32_t) + value.size();
    }
    *length = static_cast<int32_t>(total_size);
    auto dictionary = make_unique_buffer<uint8_t>(total_size);
    size_t offset = 0;
    for (const auto& value : values) {
        encode_fixed32_le(dictionary.get() + offset, static_cast<uint32_t>(value.size()));
        offset += sizeof(uint32_t);
        memcpy(dictionary.get() + offset, value.data(), value.size());
        offset += value.size();
    }
    return dictionary;
}

std::vector<uint8_t> encode_plain_byte_arrays(const std::vector<std::string>& values) {
    size_t total_size = 0;
    for (const auto& value : values) {
        total_size += sizeof(uint32_t) + value.size();
    }
    std::vector<uint8_t> encoded(total_size);
    size_t offset = 0;
    for (const auto& value : values) {
        encode_fixed32_le(encoded.data() + offset, static_cast<uint32_t>(value.size()));
        offset += sizeof(uint32_t);
        memcpy(encoded.data() + offset, value.data(), value.size());
        offset += value.size();
    }
    return encoded;
}

std::vector<uint8_t> serialize_page(tparquet::PageHeader header,
                                    const std::vector<uint8_t>& payload) {
    std::vector<uint8_t> bytes;
    ThriftSerializer serializer(/*compact=*/true, 128);
    DORIS_CHECK(serializer.serialize(&header, &bytes).ok());
    bytes.insert(bytes.end(), payload.begin(), payload.end());
    return bytes;
}

TEST(ParquetV2NativeDecoderTest, LargeDictionaryInt32Projection) {
    constexpr size_t page_rows = 4099;
    std::vector<uint8_t> raw(65536 * sizeof(int32_t));
    auto typed = ColumnInt32::create();
    for (uint32_t i = 0; i < 65536; ++i) {
        encode_fixed32_le(raw.data() + i * 4, i + 90);
        typed->insert_value(static_cast<int32_t>(i + 90));
    }
    // Parquet bit width 16, followed by a literal run of 513 groups of eight.
    std::vector<uint8_t> data {16, 0x83, 0x08};
    for (uint32_t i = 0; i < 513 * 8; ++i) {
        const uint32_t id = (i * 131 + 65535) % 65536;
        data.push_back(static_cast<uint8_t>(id));
        data.push_back(static_cast<uint8_t>(id >> 8));
    }
    for (unsigned cutoff : {0u, 1u, 20u, 25u, 30u, 100u}) {
        tparquet::DictionaryPageHeader dictionary;
        dictionary.__set_num_values(65536);
        dictionary.__set_encoding(tparquet::Encoding::PLAIN);
        tparquet::PageHeader dictionary_header;
        dictionary_header.__set_type(tparquet::PageType::DICTIONARY_PAGE);
        dictionary_header.__set_compressed_page_size(65536 * sizeof(int32_t));
        dictionary_header.__set_uncompressed_page_size(65536 * sizeof(int32_t));
        dictionary_header.__set_dictionary_page_header(dictionary);
        const auto dictionary_page = serialize_page(dictionary_header, raw);
        std::vector<uint8_t> bytes {0};
        bytes.insert(bytes.end(), dictionary_page.begin(), dictionary_page.end());
        const auto data_offset = bytes.size();
        tparquet::DataPageHeader data_page;
        data_page.__set_num_values(cast_set<int32_t>(page_rows));
        data_page.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
        data_page.__set_definition_level_encoding(tparquet::Encoding::RLE);
        data_page.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        tparquet::PageHeader data_header;
        data_header.__set_type(tparquet::PageType::DATA_PAGE);
        data_header.__set_compressed_page_size(cast_set<int32_t>(data.size()));
        data_header.__set_uncompressed_page_size(cast_set<int32_t>(data.size()));
        data_header.__set_data_page_header(data_page);
        const auto page = serialize_page(data_header, data);
        bytes.insert(bytes.end(), page.begin(), page.end());

        tparquet::ColumnChunk chunk;
        chunk.meta_data.__set_type(tparquet::Type::INT32);
        chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
        chunk.meta_data.__set_num_values(page_rows);
        chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
        chunk.meta_data.__set_dictionary_page_offset(1);
        chunk.meta_data.__set_data_page_offset(data_offset);
        chunk.meta_data.__set_encodings(
                {tparquet::Encoding::PLAIN, tparquet::Encoding::RLE_DICTIONARY});
        NativeFieldSchema field;
        field.physical_type = tparquet::Type::INT32;
        field.data_type = std::make_shared<DataTypeInt32>();
        field.parquet_schema.__set_type(tparquet::Type::INT32);
        field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
        auto file = std::make_shared<NativeDecoderMemoryFileReader>(std::move(bytes));
        const auto ranges = RowRanges::create_single(0, page_rows);
        ScalarColumnReader<false, false> reader(ranges, page_rows, chunk, nullptr, nullptr,
                                                nullptr);
        ColumnReaderOptions options;
        options.max_buf_size = file->size();
        options.enable_strict_mode = true;
        ASSERT_TRUE(reader.init(file, &field, options).ok());
        auto output = ColumnInt32::create();
        IColumn::Filter result;

        IColumn::Filter flags;
        flags.resize(65536);
        for (size_t i = 0; i < flags.size(); ++i) {
            flags[i] = i % 100 < cutoff ? 255 : 0;
        }
        FilterMap filter;
        ASSERT_TRUE(filter.init(nullptr, page_rows, false).ok());
        size_t survivors = 0, rows = 0;
        bool eof = false, direct = false, used = false;
        auto status = reader.read_dictionary_filter(flags, filter, page_rows, typed.get(),
                                                    output.get(), nullptr, &result, &survivors,
                                                    &rows, &eof, &direct, &used);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(used && direct);
        ASSERT_EQ(rows, page_rows);
        ASSERT_EQ(result.size(), page_rows);
        size_t k = 0;
        for (size_t i = 0; i < rows; i++) {
            const auto id = (i * 131 + 65535) % 65536;
            ASSERT_EQ(result[i], flags[id] != 0);
            if (flags[id]) {
                ASSERT_LT(k, output->size());
                EXPECT_EQ(output->get_data()[k++], id + 90);
            }
        }
        ASSERT_EQ(k, survivors);
        ASSERT_EQ(k, output->size());
    }
}

std::shared_ptr<NativeDecoderMemoryFileReader> make_test_dictionary_chunk(
        std::initializer_list<std::vector<uint8_t>> pages, size_t page_rows,
        tparquet::ColumnChunk* chunk, const std::vector<int32_t>& values = {0}) {
    std::vector<uint8_t> raw(values.size() * sizeof(int32_t));
    memcpy(raw.data(), values.data(), raw.size());
    tparquet::DictionaryPageHeader dictionary;
    dictionary.__set_num_values(cast_set<int32_t>(values.size()));
    dictionary.__set_encoding(tparquet::Encoding::PLAIN);
    tparquet::PageHeader dictionary_header;
    dictionary_header.__set_type(tparquet::PageType::DICTIONARY_PAGE);
    dictionary_header.__set_compressed_page_size(cast_set<int32_t>(raw.size()));
    dictionary_header.__set_uncompressed_page_size(cast_set<int32_t>(raw.size()));
    dictionary_header.__set_dictionary_page_header(dictionary);
    const auto dictionary_page = serialize_page(dictionary_header, raw);
    std::vector<uint8_t> bytes {0};
    bytes.insert(bytes.end(), dictionary_page.begin(), dictionary_page.end());
    const auto data_offset = bytes.size();
    tparquet::DataPageHeader data_page;
    data_page.__set_num_values(cast_set<int32_t>(page_rows));
    data_page.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
    data_page.__set_definition_level_encoding(tparquet::Encoding::RLE);
    data_page.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    tparquet::PageHeader data_header;
    data_header.__set_type(tparquet::PageType::DATA_PAGE);
    for (const auto& data : pages) {
        data_header.__set_compressed_page_size(cast_set<int32_t>(data.size()));
        data_header.__set_uncompressed_page_size(cast_set<int32_t>(data.size()));
        data_header.__set_data_page_header(data_page);
        const auto page = serialize_page(data_header, data);
        bytes.insert(bytes.end(), page.begin(), page.end());
    }
    chunk->meta_data.__set_type(tparquet::Type::INT32);
    chunk->meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk->meta_data.__set_num_values(page_rows * pages.size());
    chunk->meta_data.__set_total_compressed_size(bytes.size() - 1);
    chunk->meta_data.__set_dictionary_page_offset(1);
    chunk->meta_data.__set_data_page_offset(data_offset);
    chunk->meta_data.__set_encodings(
            {tparquet::Encoding::PLAIN, tparquet::Encoding::RLE_DICTIONARY});
    return std::make_shared<NativeDecoderMemoryFileReader>(std::move(bytes));
}

Status read_test_dictionary_ids(const std::vector<uint8_t>& data, std::span<const uint8_t> mask,
                                bool read_prefix = false, size_t* selected_capacity = nullptr,
                                bool nullable = false) {
    const size_t page_rows = mask.size() + (read_prefix ? 2 : 0);
    tparquet::ColumnChunk chunk;
    auto file = make_test_dictionary_chunk({data}, page_rows, &chunk);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(nullable ? tparquet::FieldRepetitionType::OPTIONAL
                                                        : tparquet::FieldRepetitionType::REQUIRED);
    if (nullable) {
        field.definition_level = 1;
        field.data_type = make_nullable(field.data_type);
    }
    const auto ranges = RowRanges::create_single(0, page_rows);
    ScalarColumnReader<false, false> reader(ranges, page_rows, chunk, nullptr, nullptr, nullptr);
    ColumnReaderOptions options;
    options.max_buf_size = file->size();
    options.enable_strict_mode = true;
    RETURN_IF_ERROR(reader.init(file, &field, options));
    auto output = ColumnInt32::create();
    IColumn::Filter result;
    auto read = [&](std::span<const uint8_t> mask) {
        reader.reset_filter_map_index();
        FilterMap filter;
        RETURN_IF_ERROR(filter.init(mask.data(), mask.size(), false));
        auto typed_dictionary = ColumnInt32::create();
        typed_dictionary->insert_value(0);
        size_t survivors = 0;
        size_t rows = 0;
        bool eof = false;
        bool direct = false;
        bool used = false;
        return reader.read_dictionary_filter(IColumn::Filter {1}, filter, mask.size(),
                                             typed_dictionary.get(), output.get(), nullptr, &result,
                                             &survivors, &rows, &eof, &direct, &used);
    };
    if (read_prefix) {
        RETURN_IF_ERROR(read(std::array<uint8_t, 2> {1, 1}));
    }
    RETURN_IF_ERROR(read(mask));
    if (selected_capacity != nullptr) {
        *selected_capacity = reader._chunk_reader->_selected_dictionary_indices.capacity();
    }
    return Status::OK();
}

TEST(ParquetV2NativeDecoderTest, WideSparseDictionaryKeepsCursorAndChecksSkippedIds) {
    constexpr size_t page_rows = 32768;
    for (bool filtered_tail : {false, true}) {
        SCOPED_TRACE(filtered_tail);
        const size_t total_rows = filtered_tail ? page_rows : 2 * page_rows;
        const std::array<size_t, 8> positions {0, 8191, 8192, 24576, 32767, 32768, 65534, 65535};
        const size_t expected = filtered_tail ? 1 : positions.size() - 1;
        std::vector<int32_t> values {0};
        std::vector<uint32_t> ids(total_rows, 0);
        if (!filtered_tail) {
            // Keep literal runs in complete groups of eight and mark each boundary distinctly.
            values.push_back(1);
            for (size_t i = 0; i < total_rows; ++i) {
                ids[i] = i % 2;
            }
            for (size_t i = 0; i < positions.size(); ++i) {
                ids[positions[i]] = cast_set<uint32_t>(values.size());
                values.push_back(cast_set<int32_t>(10 + i));
            }
        }
        for (bool predicate : {false, true}) {
            for (bool corrupt : {false, true}) {
                SCOPED_TRACE(predicate);
                SCOPED_TRACE(corrupt);
                auto page = [&](size_t offset) {
                    faststring encoded;
                    RleEncoder<uint32_t> encoder(&encoded, 4);
                    for (size_t i = offset; i < offset + page_rows; ++i) {
                        encoder.Put(corrupt && i == 8209 ? cast_set<uint32_t>(values.size())
                                                         : ids[i]);
                    }
                    encoder.Flush();
                    std::vector<uint8_t> payload(encoded.size() + 1, 4);
                    memcpy(payload.data() + 1, encoded.data(), encoded.size());
                    return payload;
                };
                tparquet::ColumnChunk chunk;
                auto file = filtered_tail ? make_test_dictionary_chunk({page(0)}, page_rows, &chunk,
                                                                       values)
                                          : make_test_dictionary_chunk({page(0), page(page_rows)},
                                                                       page_rows, &chunk, values);
                NativeFieldSchema field;
                field.physical_type = tparquet::Type::INT32;
                field.data_type = std::make_shared<DataTypeInt32>();
                field.parquet_schema.__set_type(tparquet::Type::INT32);
                field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
                const auto ranges = segment_v2::RowRanges::create_single(0, total_rows);
                auto native = std::make_unique<ScalarColumnReader<false, false>>(
                        ranges, total_rows, chunk, nullptr, nullptr, nullptr);
                ColumnReaderOptions options;
                options.max_buf_size = file->size();
                options.enable_strict_mode = true;
                ASSERT_TRUE(native->init(file, &field, options).ok());
                ParquetColumnSchema schema;
                schema.name = "value";
                schema.type = field.data_type;
                NativeColumnReader reader(schema, schema.type, schema.type, nullptr, {});
                if (predicate && filtered_tail) {
                    ASSERT_TRUE(native->dictionary_values(field.data_type).has_value());
                }
                auto* chunk_reader = native->_chunk_reader.get();
                reader._native_reader = std::move(native);
                reader._row_group_rows = total_rows;
                if (predicate && filtered_tail) {
                    // One candidate followed by a long gap must stay on the range path.
                    reader._selected_ranges = {{0, page_rows}};
                    reader._dictionary_filter_enabled = true;
                    auto projected = make_nullable(field.data_type)->create_column();
                    projected->insert_default();
                    SelectionVector selection(1);
                    selection.set_index(0, 0);
                    IColumn::Filter matches;
                    uint16_t survivors = 0;
                    bool used = false;
                    const auto st = reader.select_with_dictionary_filter(
                            selection, 1, page_rows, IColumn::Filter {1}, projected.get(), &matches,
                            &survivors, &used);
                    const auto& nullable = assert_cast<const ColumnNullable&>(*projected);
                    const auto& nulls = nullable.get_null_map_data();
                    EXPECT_EQ(nullable.get_nested_column().size(), nulls.size());
                    if (corrupt) {
                        EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
                        EXPECT_NE(st.to_string().find("dictionary index 1 at skipped row 8209 "),
                                  std::string::npos)
                                << st;
                        EXPECT_EQ(nulls, (NullMap {1}));
                    } else {
                        ASSERT_TRUE(st.ok()) << st;
                        EXPECT_TRUE(used);
                        EXPECT_EQ(survivors, 1);
                        EXPECT_EQ(nulls, (NullMap {1, 0}));
                        EXPECT_LT(chunk_reader->_selected_dictionary_indices.capacity(), 4096);
                        EXPECT_LE(chunk_reader->dictionary_decoder()->retained_scratch_bytes(),
                                  4096 * sizeof(uint32_t));
                    }
                    continue;
                }
                auto dict = ColumnInt32::create();
                for (int32_t v : values) {
                    dict->insert_value(v);
                }
                MutableColumnPtr output = ColumnInt32::create();
                std::vector<uint8_t> mask(filtered_tail ? total_rows : total_rows - 1, 0);
                for (size_t i = 0; i < expected; ++i) {
                    mask[positions[i]] = 1;
                }
                int64_t rows = 0;
                auto read = [&]() {
                    if (!predicate) {
                        return reader.read_with_filter(mask.size(), mask.data(), false, output,
                                                       schema.type, false, &rows);
                    }
                    IColumn::Filter matches;
                    int64_t survivors = 0;
                    bool direct = false;
                    bool used = false;
                    auto st = reader.read_with_dictionary_filter(
                            mask.size(), mask.data(), false, IColumn::Filter(values.size(), 1),
                            dict.get(), output.get(), nullptr, &matches, &survivors, &rows, &direct,
                            &used);
                    if (st.ok()) {
                        EXPECT_TRUE(used && direct);
                        EXPECT_EQ(survivors, expected);
                        EXPECT_EQ(matches, IColumn::Filter(expected, 1));
                    }
                    return st;
                };
                const auto status = read();
                if (corrupt) {
                    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
                    EXPECT_NE(status.to_string().find("row 8209 "), std::string::npos) << status;
                    continue;
                }
                ASSERT_TRUE(status.ok()) << status;
                EXPECT_EQ(rows, mask.size());
                ASSERT_EQ(output->size(), expected);
                if (!predicate) {
                    // Plan the logical selection once per page, regardless of ID batch size.
                    EXPECT_EQ(chunk_reader->chunk_statistics().hybrid_selection_batches,
                              filtered_tail ? 1 : 2);
                }
                if (filtered_tail) {
                    continue;
                }
                for (size_t i = 0; i < expected; ++i) {
                    EXPECT_EQ(assert_cast<const ColumnInt32&>(*output).get_element(i),
                              values[ids[positions[i]]]);
                }
                ASSERT_TRUE(reader.read_with_filter(1, nullptr, false, output, schema.type, false,
                                                    &rows)
                                    .ok());
                EXPECT_EQ(rows, 1);
                ASSERT_EQ(output->size(), 8);
                EXPECT_EQ(assert_cast<const ColumnInt32&>(*output).get_element(7), values.back());
            }
        }
    }
}

TEST(ParquetV2NativeDecoderTest, DictionaryFilterRollsBackNullableProjectionAcrossPages) {
    // The first page appends a survivor. The final ID on the second page is invalid.
    tparquet::ColumnChunk chunk;
    auto file = make_test_dictionary_chunk({{1, 4, 0}, {1, 2, 0, 2, 1}}, 2, &chunk);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    const auto ranges = segment_v2::RowRanges::create_single(0, 4);
    auto native = std::make_unique<ScalarColumnReader<false, false>>(ranges, 4, chunk, nullptr,
                                                                     nullptr, nullptr);
    ColumnReaderOptions options;
    options.max_buf_size = file->size();
    options.enable_strict_mode = true;
    ASSERT_TRUE(native->init(file, &field, options).ok());
    ASSERT_TRUE(native->dictionary_values(field.data_type).has_value());
    ParquetColumnSchema schema;
    schema.name = "value";
    schema.type = field.data_type;
    NativeColumnReader reader(schema, schema.type, schema.type, nullptr, {});
    reader._native_reader = std::move(native);
    reader._row_group_rows = 4;
    reader._selected_ranges = {{0, 4}};
    reader._dictionary_filter_enabled = true;
    auto projected = make_nullable(field.data_type)->create_column();
    projected->insert_default();
    SelectionVector selection(2);
    selection.set_index(0, 0);
    selection.set_index(1, 2);
    IColumn::Filter matches;
    uint16_t survivors = 0;
    bool used = false;
    const auto st = reader.select_with_dictionary_filter(
            selection, 2, 4, IColumn::Filter {1}, projected.get(), &matches, &survivors, &used);
    ASSERT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
    EXPECT_NE(st.to_string().find("row 1 "), std::string::npos) << st;
    const auto& nullable = assert_cast<const ColumnNullable&>(*projected);
    EXPECT_EQ(nullable.get_nested_column().size(), 1);
    EXPECT_EQ(nullable.get_null_map_data(), (NullMap {1}));
}

TEST(ParquetV2NativeDecoderTest, DictionaryFilterHandlesEmptyIdSectionBetweenPages) {
    // Two RLE definition levels per page. Only the first and last pages contain dictionary IDs.
    const std::vector<uint8_t> present {2, 0, 0, 0, 4, 1, 1, 4, 0};
    const std::vector<uint8_t> all_null {2, 0, 0, 0, 4, 0};
    const std::vector<uint8_t> missing_ids {2, 0, 0, 0, 4, 1};
    for (bool malformed : {false, true}) {
        tparquet::ColumnChunk chunk;
        auto file = make_test_dictionary_chunk(
                {present, malformed ? missing_ids : all_null, present}, 2, &chunk);
        NativeFieldSchema field;
        field.physical_type = tparquet::Type::INT32;
        field.definition_level = 1;
        field.data_type = make_nullable(std::make_shared<DataTypeInt32>());
        field.parquet_schema.__set_type(tparquet::Type::INT32);
        field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::OPTIONAL);
        const auto ranges = RowRanges::create_single(0, 6);
        ScalarColumnReader<false, false> reader(ranges, 6, chunk, nullptr, nullptr, nullptr);
        ColumnReaderOptions options;
        options.max_buf_size = file->size();
        options.enable_strict_mode = true;
        ASSERT_TRUE(reader.init(file, &field, options).ok());
        auto dictionary = ColumnInt32::create();
        dictionary->insert_value(0);
        auto output = ColumnInt32::create();
        IColumn::Filter result;
        const std::array<uint8_t, 6> mask {1, 1, 1, 0, 1, 1};
        FilterMap filter;
        ASSERT_TRUE(filter.init(mask.data(), mask.size(), false).ok());
        for (int page = 0; page < 3; ++page) {
            size_t survivors = 0;
            size_t rows = 0;
            bool eof = false;
            bool direct = false;
            bool used = false;
            auto st = reader.read_dictionary_filter(
                    IColumn::Filter {1}, filter, 2, dictionary.get(), output.get(), nullptr,
                    &result, &survivors, &rows, &eof, &direct, &used);
            if (malformed && page == 1) {
                EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
                EXPECT_EQ(result.size(), 2);
                EXPECT_EQ(output->size(), 2);
                break;
            }
            ASSERT_TRUE(st.ok()) << st;
            EXPECT_TRUE(used);
            EXPECT_TRUE(direct);
            EXPECT_EQ(rows, 2);
            EXPECT_EQ(survivors, page == 1 ? 0 : 2);
            EXPECT_EQ(eof, page == 2);
        }
        if (!malformed) {
            EXPECT_EQ(output->size(), 4);
            EXPECT_EQ(std::vector<uint8_t>(result.begin(), result.end()),
                      (std::vector<uint8_t> {1, 1, 0, 1, 1}));
        }
    }
}

TEST(ParquetV2NativeDecoderTest, DictionaryFilterRejectsInvalidIdOnDiscardedRow) {
    // Four one-value RLE runs with bit width 2. The invalid ID is on the discarded row.
    const auto status = read_test_dictionary_ids({2, 2, 0, 2, 3, 2, 0, 2, 0},
                                                 std::array<uint8_t, 4> {1, 0, 1, 1});
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
    EXPECT_NE(status.to_string().find("dictionary index 3 at row 1"), std::string::npos) << status;
}

TEST(ParquetV2NativeDecoderTest, DictionaryFilterReportsPagePositionAfterPrefix) {
    // Two valid IDs in the first read. The second read rejects both rows.
    const auto st = read_test_dictionary_ids({2, 6, 0, 2, 3}, std::array<uint8_t, 2> {0, 0}, true);
    EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
    EXPECT_NE(st.to_string().find("dictionary index 3 at skipped row 3 "), std::string::npos) << st;
}

TEST(ParquetV2NativeDecoderTest, DictionaryFilterReportsLogicalRowsAcrossNullRuns) {
    // Read a two-row prefix, then four rows. The only bad ID is at logical row 4.
    // Put the NULL in the prefix, before the bad ID, or after it. A NULL consumes no ID.
    for (const auto& page :
         std::vector<std::vector<uint8_t>> {{4, 0, 0, 0, 2, 0, 10, 1, 1, 6, 0, 2, 1, 2, 0},
                                            {6, 0, 0, 0, 4, 1, 2, 0, 6, 1, 1, 6, 0, 2, 1, 2, 0},
                                            {4, 0, 0, 0, 10, 1, 2, 0, 1, 8, 0, 2, 1}}) {
        for (uint8_t keep : std::array<uint8_t, 2> {0, 1}) {
            const auto st = read_test_dictionary_ids(page, std::array<uint8_t, 4> {0, 0, keep, 0},
                                                     true, nullptr, true);
            EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
            EXPECT_NE(st.to_string().find("row 4 "), std::string::npos) << st;
        }
    }
}

TEST(ParquetV2NativeDecoderTest, DictionaryFilterAccumulatesNullRunsAfterPrefix) {
    // Two valid prefix rows, then [valid, NULL, valid, NULL, bad ID].
    const std::vector<uint8_t> page {10, 0, 0, 0, 6, 1, 2, 0, 2, 1, 2, 0, 2, 1, 1, 8, 0, 2, 1};
    for (uint8_t keep : std::array<uint8_t, 2> {0, 1}) {
        const auto st = read_test_dictionary_ids(page, std::array<uint8_t, 5> {1, 0, 0, 0, keep},
                                                 true, nullptr, true);
        ASSERT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
        EXPECT_NE(st.to_string().find("row 6 "), std::string::npos) << st;
    }
}

TEST(ParquetV2NativeDecoderTest, DictionaryFilterReportsPartialDecodePosition) {
    // The page declares four IDs but has three, so the second read starts at row two and reads one.
    const auto status = read_test_dictionary_ids({2, 6, 0}, std::array<uint8_t, 2> {1, 0}, true);
    EXPECT_TRUE(status.is<ErrorCode::IO_ERROR>()) << status;
    EXPECT_NE(status.to_string().find("at row 2: 1 of 2"), std::string::npos) << status;
}

TEST(ParquetV2NativeDecoderTest, SparseDictionaryFilterKeepsOnlySelectedIds) {
    // RLE stream with 65,535 zero IDs and the bit width of one. The mask retains a single run.
    const std::vector<uint8_t> ids {1, 0xfe, 0xff, 0x07, 0};
    std::vector<uint8_t> mask(65535, 0);
    std::fill_n(mask.begin() + 4096, 64, 1);
    size_t capacity = 0;
    const auto status = read_test_dictionary_ids(ids, mask, false, &capacity);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_GE(capacity, 64);
    EXPECT_LT(capacity, 4096);
}

TEST(ParquetV2NativeDecoderTest, BooleanDictionaryAcrossPagesAndPlainFallback) {
    for (const bool page_v2 : {false, true}) {
        for (const auto encoding :
             {tparquet::Encoding::RLE_DICTIONARY, tparquet::Encoding::PLAIN_DICTIONARY}) {
            SCOPED_TRACE(page_v2);
            SCOPED_TRACE(encoding);
            tparquet::PageHeader dict_header;
            dict_header.__set_type(tparquet::PageType::DICTIONARY_PAGE);
            dict_header.__set_compressed_page_size(1);
            dict_header.__set_uncompressed_page_size(1);
            tparquet::DictionaryPageHeader dict_info;
            dict_info.__set_num_values(2);
            dict_info.__set_encoding(tparquet::Encoding::PLAIN);
            dict_header.__set_dictionary_page_header(dict_info);
            // A nonzero dictionary offset distinguishes this chunk from one without a dictionary.
            std::vector<uint8_t> bytes(1, 0);
            const auto dictionary = serialize_page(dict_header, {2});
            bytes.insert(bytes.end(), dictionary.begin(), dictionary.end());
            const auto data_offset = bytes.size();
            for (size_t page = 0; page < 3; ++page) {
                const auto page_encoding = page == 2 ? tparquet::Encoding::PLAIN : encoding;
                // Width 1 + a literal run of eight IDs (0x55); PLAIN uses the opposite polarity.
                const std::vector<uint8_t> payload =
                        page == 2 ? std::vector<uint8_t> {0xaa} : std::vector<uint8_t> {1, 3, 0x55};
                tparquet::PageHeader header;
                header.__set_type(page_v2 ? tparquet::PageType::DATA_PAGE_V2
                                          : tparquet::PageType::DATA_PAGE);
                header.__set_compressed_page_size(payload.size());
                header.__set_uncompressed_page_size(payload.size());
                if (page_v2) {
                    tparquet::DataPageHeaderV2 info;
                    info.__set_num_values(8);
                    info.__set_num_rows(8);
                    info.__set_num_nulls(0);
                    info.__set_encoding(page_encoding);
                    info.__set_definition_levels_byte_length(0);
                    info.__set_repetition_levels_byte_length(0);
                    info.__set_is_compressed(false);
                    header.__set_data_page_header_v2(info);
                } else {
                    tparquet::DataPageHeader info;
                    info.__set_num_values(8);
                    info.__set_encoding(page_encoding);
                    info.__set_definition_level_encoding(tparquet::Encoding::RLE);
                    info.__set_repetition_level_encoding(tparquet::Encoding::RLE);
                    header.__set_data_page_header(info);
                }
                const auto serialized = serialize_page(header, payload);
                bytes.insert(bytes.end(), serialized.begin(), serialized.end());
            }
            MemoryBufferedReader stream(bytes);
            tparquet::ColumnChunk chunk;
            chunk.meta_data.__set_type(tparquet::Type::BOOLEAN);
            chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
            chunk.meta_data.__set_num_values(24);
            chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
            chunk.meta_data.__set_dictionary_page_offset(1);
            chunk.meta_data.__set_data_page_offset(data_offset);
            NativeFieldSchema field;
            field.physical_type = tparquet::Type::BOOLEAN;
            ParquetPageReadContext page_context(false, "");
            ColumnChunkReader<false, false> reader(&stream, &chunk, &field, nullptr, 24, nullptr,
                                                   page_context);
            ASSERT_TRUE(reader.init().ok());
            DataTypeUInt8 type;
            auto column = type.create_column();
            ParquetDecodeContext context;
            context.physical_type = ParquetPhysicalType::BOOLEAN;
            ParquetMaterializationState state;
            for (size_t page = 0; page < 3; ++page) {
                ASSERT_TRUE(reader.parse_page_header().ok());
                ASSERT_TRUE(reader.load_page_data().ok());
                ASSERT_TRUE(reader.skip_values(2).ok());
                const std::vector<uint8_t> selected {1, 0, 1, 1, 0, 1};
                FilterMap filter;
                ASSERT_TRUE(filter.init(selected.data(), selected.size(), false).ok());
                ColumnSelectVector selection;
                const std::array<uint16_t, 2> runs {6, 0};
                ASSERT_TRUE(selection.init(runs, 6, nullptr, &filter, 0).ok());
                const auto status = reader.materialize_values(column, *type.get_serde(), context,
                                                              state, selection);
                ASSERT_TRUE(status.ok()) << status;
                EXPECT_EQ(reader.remaining_num_values(), 0);
                ASSERT_TRUE(reader.next_page().ok());
            }
            EXPECT_FALSE(reader.has_next_page());
            const std::vector<uint8_t> expected {1, 1, 0, 0, 1, 1, 0, 0, 0, 0, 1, 1};
            ASSERT_EQ(column->size(), expected.size());
            const auto& values = assert_cast<const ColumnUInt8&>(*column).get_data();
            EXPECT_TRUE(std::equal(expected.begin(), expected.end(), values.begin()));
        }
    }
}

std::vector<uint8_t> serialize_plain_int32_page(const std::vector<int32_t>& values,
                                                bool repeated = false, int32_t declared_rows = -1) {
    std::vector<uint8_t> payload;
    if (repeated) {
        for (level_t level : {0, 1}) {
            faststring encoded;
            RleEncoder<level_t> encoder(&encoded, 1);
            for (size_t value = 0; value < values.size(); ++value) {
                encoder.Put(level);
            }
            encoder.Flush();
            const size_t offset = payload.size();
            payload.resize(offset + sizeof(uint32_t));
            encode_fixed32_le(payload.data() + offset, encoded.size());
            payload.insert(payload.end(), encoded.data(), encoded.data() + encoded.size());
        }
    }
    const auto* value_bytes = reinterpret_cast<const uint8_t*>(values.data());
    payload.insert(payload.end(), value_bytes, value_bytes + values.size() * sizeof(int32_t));
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE;
    header.__set_compressed_page_size(payload.size());
    header.__set_uncompressed_page_size(payload.size());
    header.__isset.data_page_header = true;
    header.data_page_header.__set_num_values(declared_rows < 0 ? static_cast<int32_t>(values.size())
                                                               : declared_rows);
    header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    return serialize_page(header, payload);
}

void verify_context_factory_modes(bool in_collection) {
    std::vector<uint8_t> bytes;
    tparquet::OffsetIndex index;
    for (int32_t first : {10, 20, 30}) {
        const auto page = serialize_plain_int32_page({first, first + 1}, in_collection);
        tparquet::PageLocation location;
        location.__set_offset(bytes.size());
        location.__set_compressed_page_size(page.size());
        location.__set_first_row_index(index.page_locations.size() * 2);
        index.page_locations.push_back(location);
        bytes.insert(bytes.end(), page.begin(), page.end());
    }
    tparquet::ColumnMetaData metadata;
    metadata.__set_type(tparquet::Type::INT32);
    metadata.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    metadata.__set_num_values(6);
    metadata.__set_total_compressed_size(bytes.size());
    metadata.__set_data_page_offset(0);
    tparquet::ColumnChunk chunk;
    chunk.__set_meta_data(metadata);
    tparquet::RowGroup group;
    group.__set_columns({chunk});
    group.__set_num_rows(6);
    NativeFieldSchema field;
    field.physical_column_index = 0;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.repetition_level = in_collection ? 1 : 0;
    field.definition_level = in_collection ? 1 : 0;
    field.repeated_parent_def_level = in_collection ? 1 : 0;
    field.parquet_schema.__set_repetition_type(in_collection
                                                       ? tparquet::FieldRepetitionType::REPEATED
                                                       : tparquet::FieldRepetitionType::REQUIRED);
    const auto ranges = RowRanges::create_single(2, 4);
    const std::set<uint64_t> column_ids;
    for (bool indexed : {false, true}) {
        SCOPED_TRACE(testing::Message() << in_collection << "/" << indexed);
        std::unordered_map<int, tparquet::OffsetIndex> indexes;
        if (indexed) {
            indexes.emplace(0, index);
        }
        std::unique_ptr<ColumnReader> reader;
        {
            // Readers borrow row-group data, never this temporary context.
            const ColumnReaderCreateContext context {
                    .file = std::make_shared<NativeDecoderMemoryFileReader>(bytes),
                    .row_group = group,
                    .row_ranges = ranges,
                    .col_offsets = indexes,
                    .column_ids = column_ids,
                    .filter_column_ids = column_ids,
                    .row_group_ordinal = 0,
                    .options = {.max_buf_size = bytes.size(),
                                .page_cache_file_key = "native-context-range"}};
            ASSERT_TRUE(ColumnReader::create(context, &field, in_collection, reader).ok());
        }
        if (in_collection) {
            reader->set_column_in_nested();
        }
        FilterMap filter;
        ASSERT_TRUE(filter.init(nullptr, 2, false).ok());
        ColumnPtr values = field.data_type->create_column();
        size_t rows = 0;
        bool eof = false;
        while (rows < 2 && !eof) {
            size_t read = 0;
            ASSERT_TRUE(reader->read_column_data(values, field.data_type, nullptr, filter, 2 - rows,
                                                 &read, &eof, false)
                                .ok());
            rows += read;
        }
        ASSERT_EQ(rows, 2);
        EXPECT_EQ((*values)[0].get<TYPE_INT>(), 20);
        EXPECT_EQ((*values)[1].get<TYPE_INT>(), 21);
    }
}

TEST(ParquetV2NativeDecoderTest, ColumnReaderContextPreservesRangesAcrossFactoryModes) {
    verify_context_factory_modes(false);
    verify_context_factory_modes(true);
}

TEST(ParquetV2NativeDecoderTest, ColumnChunkInitDoesNotReadFirstDataPage) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE;
    header.__set_compressed_page_size(sizeof(int32_t));
    header.__set_uncompressed_page_size(sizeof(int32_t));
    header.__isset.data_page_header = true;
    header.data_page_header.__set_num_values(1);
    header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    auto bytes = serialize_page(header, std::vector<uint8_t>(sizeof(int32_t)));
    MemoryBufferedReader stream(bytes);

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(1);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<false, false> reader(&stream, &chunk, &field, nullptr, 1, nullptr, context);

    ASSERT_TRUE(reader.init().ok());
    EXPECT_EQ(stream.read_count(), 0);
    ASSERT_TRUE(reader.parse_page_header().ok());
    EXPECT_GT(stream.read_count(), 0);
}

Status materialize_level_only_page(bool data_page_v2, tparquet::Type::type physical_type,
                                   tparquet::Encoding::type encoding, bool all_null) {
    constexpr size_t VALUE_COUNT = 3;
    const std::vector<uint8_t> encoded_levels {static_cast<uint8_t>(VALUE_COUNT << 1),
                                               static_cast<uint8_t>(all_null ? 0 : 1)};
    std::vector<uint8_t> payload;
    tparquet::PageHeader header;
    if (data_page_v2) {
        payload = encoded_levels;
        header.type = tparquet::PageType::DATA_PAGE_V2;
        header.__isset.data_page_header_v2 = true;
        header.data_page_header_v2.__set_num_values(VALUE_COUNT);
        header.data_page_header_v2.__set_num_nulls(all_null ? VALUE_COUNT : 0);
        header.data_page_header_v2.__set_num_rows(VALUE_COUNT);
        header.data_page_header_v2.__set_encoding(encoding);
        header.data_page_header_v2.__set_definition_levels_byte_length(encoded_levels.size());
        header.data_page_header_v2.__set_repetition_levels_byte_length(0);
        header.data_page_header_v2.__set_is_compressed(false);
    } else {
        payload.resize(sizeof(uint32_t));
        encode_fixed32_le(payload.data(), encoded_levels.size());
        payload.insert(payload.end(), encoded_levels.begin(), encoded_levels.end());
        header.type = tparquet::PageType::DATA_PAGE;
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(VALUE_COUNT);
        header.data_page_header.__set_encoding(encoding);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    }
    header.__set_compressed_page_size(payload.size());
    header.__set_uncompressed_page_size(payload.size());

    auto bytes = serialize_page(header, payload);
    MemoryBufferedReader reader(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(physical_type);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(VALUE_COUNT);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = physical_type;
    if (physical_type == tparquet::Type::BOOLEAN) {
        field.data_type = std::make_shared<DataTypeUInt8>();
    } else {
        field.data_type = std::make_shared<DataTypeInt32>();
    }
    field.definition_level = 1;
    field.parquet_schema.__set_type(physical_type);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::OPTIONAL);
    ParquetPageReadContext page_context(false, "");
    ColumnChunkReader<false, false> chunk_reader(&reader, &chunk, &field, nullptr, VALUE_COUNT,
                                                 nullptr, page_context);
    RETURN_IF_ERROR(chunk_reader.init());
    RETURN_IF_ERROR(chunk_reader.parse_page_header());
    const auto load_status = chunk_reader.load_page_data();
    EXPECT_TRUE(load_status.ok()) << load_status;
    RETURN_IF_ERROR(load_status);

    level_t level = -1;
    EXPECT_EQ(chunk_reader.def_level_decoder().get_next_run(&level, VALUE_COUNT), VALUE_COUNT);
    EXPECT_EQ(level, all_null ? 0 : 1);
    FilterMap filter;
    RETURN_IF_ERROR(filter.init(nullptr, VALUE_COUNT, false));
    NullMap null_map;
    ColumnSelectVector select_vector;
    const std::vector<uint16_t> null_runs {static_cast<uint16_t>(all_null ? 0 : VALUE_COUNT),
                                           static_cast<uint16_t>(all_null ? VALUE_COUNT : 0)};
    RETURN_IF_ERROR(select_vector.init(null_runs, VALUE_COUNT, &null_map, &filter, 0));
    auto column = field.data_type->create_column();
    ParquetDecodeContext decode_context;
    static const auto utc = cctz::utc_time_zone();
    RETURN_IF_ERROR(init_decode_context_for_test(field, &utc, &decode_context));
    ParquetMaterializationState state;
    state.enable_strict_mode = true;
    const auto status = chunk_reader.materialize_values(column, *field.data_type->get_serde(),
                                                        decode_context, state, select_vector);
    if (status.ok()) {
        EXPECT_EQ(column->size(), VALUE_COUNT);
        EXPECT_EQ(null_map, NullMap(VALUE_COUNT, all_null ? 1 : 0));
    }
    return status;
}

Status load_scripted_page(tparquet::PageHeader header, const std::vector<uint8_t>& payload,
                          tparquet::CompressionCodec::type codec, bool preload_page_cache = false,
                          tparquet::Type::type physical_type = tparquet::Type::INT32) {
    std::vector<uint8_t> bytes;
    ThriftSerializer serializer(/*compact=*/true, 128);
    RETURN_IF_ERROR(serializer.serialize(&header, &bytes));
    bytes.insert(bytes.end(), payload.begin(), payload.end());
    const size_t chunk_size = bytes.size();
    const std::string page_cache_file_key = "native-scripted-page-" +
                                            std::to_string(static_cast<int>(header.type)) + "-" +
                                            std::to_string(header.compressed_page_size) + "-" +
                                            std::to_string(header.uncompressed_page_size);
    if (preload_page_cache) {
        auto* page = new DataPage(bytes.size(), true, segment_v2::DATA_PAGE);
        memcpy(page->data(), bytes.data(), bytes.size());
        page->reset_size(bytes.size());
        PageCacheHandle handle;
        StoragePageCache::instance()->insert(
                StoragePageCache::CacheKey(page_cache_file_key, chunk_size, 0), page, &handle,
                segment_v2::DATA_PAGE);
    }
    MemoryBufferedReader reader(std::move(bytes));

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(physical_type);
    chunk.meta_data.__set_codec(codec);
    chunk.meta_data.__set_num_values(1);
    chunk.meta_data.__set_total_compressed_size(chunk_size);
    if (header.type == tparquet::PageType::DICTIONARY_PAGE) {
        chunk.meta_data.__set_dictionary_page_offset(0);
        chunk.meta_data.__set_data_page_offset(0);
    } else {
        chunk.meta_data.__set_data_page_offset(0);
    }
    NativeFieldSchema field;
    field.physical_type = physical_type;
    if (physical_type == tparquet::Type::BYTE_ARRAY) {
        field.data_type = std::make_shared<DataTypeString>();
    } else {
        field.data_type = std::make_shared<DataTypeInt32>();
    }
    field.repetition_level = 0;
    field.definition_level = 0;
    ParquetPageReadContext context(preload_page_cache, page_cache_file_key);
    ColumnChunkReader<false, false> chunk_reader(&reader, &chunk, &field, nullptr, 1, nullptr,
                                                 context);
    RETURN_IF_ERROR(chunk_reader.init());
    RETURN_IF_ERROR(chunk_reader.parse_page_header());
    return chunk_reader.load_page_data();
}

Status load_malformed_nested_page(tparquet::PageHeader header, const std::vector<uint8_t>& payload,
                                  int64_t metadata_values = std::numeric_limits<int32_t>::max(),
                                  level_t max_repetition_level = 1) {
    auto bytes = serialize_page(header, payload);
    MemoryBufferedReader reader(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(metadata_values);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.repetition_level = max_repetition_level;
    field.definition_level = 0;
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<true, false> chunk_reader(&reader, &chunk, &field, nullptr, 1, nullptr,
                                                context);
    RETURN_IF_ERROR(chunk_reader.init());
    RETURN_IF_ERROR(chunk_reader.parse_page_header());
    RETURN_IF_ERROR(chunk_reader.load_page_data());
    std::vector<level_t> rep_levels;
    size_t result_rows = 0;
    bool cross_page = false;
    return chunk_reader.load_page_nested_rows(rep_levels, 1, &result_rows, &cross_page);
}

Status materialize_plain_int96(const std::vector<ParquetInt96Timestamp>& values,
                               const std::vector<uint8_t>& filter_values = {}) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE;
    header.__set_compressed_page_size(values.size() * sizeof(ParquetInt96Timestamp));
    header.__set_uncompressed_page_size(values.size() * sizeof(ParquetInt96Timestamp));
    header.__isset.data_page_header = true;
    header.data_page_header.__set_num_values(values.size());
    header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    auto bytes = serialize_page(
            header, std::vector<uint8_t>(reinterpret_cast<const uint8_t*>(values.data()),
                                         reinterpret_cast<const uint8_t*>(values.data()) +
                                                 values.size() * sizeof(ParquetInt96Timestamp)));
    MemoryBufferedReader reader(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT96);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(values.size());
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT96;
    ParquetPageReadContext page_context(false, "");
    ColumnChunkReader<false, false> chunk_reader(&reader, &chunk, &field, nullptr, values.size(),
                                                 nullptr, page_context);
    RETURN_IF_ERROR(chunk_reader.init());
    RETURN_IF_ERROR(chunk_reader.parse_page_header());
    RETURN_IF_ERROR(chunk_reader.load_page_data());

    DataTypeDateTimeV2 type(6);
    auto column = type.create_column();
    ParquetDecodeContext decode_context;
    decode_context.physical_type = ParquetPhysicalType::INT96;
    static const auto utc = cctz::utc_time_zone();
    decode_context.timezone = &utc;
    ParquetMaterializationState state;
    state.enable_strict_mode = true;
    FilterMap filter;
    RETURN_IF_ERROR(filter.init(filter_values.empty() ? nullptr : filter_values.data(),
                                filter_values.size(), false));
    ColumnSelectVector select_vector;
    const std::vector<uint16_t> run_length_null_map {static_cast<uint16_t>(values.size()), 0};
    RETURN_IF_ERROR(select_vector.init(run_length_null_map, values.size(), nullptr, &filter, 0));
    return chunk_reader.materialize_values(column, *type.get_serde(), decode_context, state,
                                           select_vector);
}

template <typename PhysicalType, typename DataType>
Status materialize_selected_plain_fixed(
        const std::vector<PhysicalType>& physical_values, size_t logical_values,
        const std::vector<uint16_t>& run_length_null_map, const std::vector<uint8_t>& filter_values,
        tparquet::Type::type parquet_physical_type, ParquetPhysicalType decode_physical_type,
        const DataType& type, MutableColumnPtr* column, NullMap* null_map,
        ColumnChunkReaderStatistics* statistics, bool strict_mode = false,
        const ParquetDecodeContext* context_override = nullptr) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE;
    header.__set_compressed_page_size(physical_values.size() * sizeof(PhysicalType));
    header.__set_uncompressed_page_size(physical_values.size() * sizeof(PhysicalType));
    header.__isset.data_page_header = true;
    header.data_page_header.__set_num_values(static_cast<int32_t>(logical_values));
    header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    std::vector<uint8_t> payload(physical_values.size() * sizeof(PhysicalType));
    if (!payload.empty()) {
        memcpy(payload.data(), physical_values.data(), payload.size());
    }
    auto bytes = serialize_page(header, payload);

    MemoryBufferedReader reader(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(parquet_physical_type);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(static_cast<int64_t>(logical_values));
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = parquet_physical_type;
    ParquetPageReadContext page_context(false, "");
    ColumnChunkReader<false, false> chunk_reader(&reader, &chunk, &field, nullptr, logical_values,
                                                 nullptr, page_context);
    RETURN_IF_ERROR(chunk_reader.init());
    RETURN_IF_ERROR(chunk_reader.parse_page_header());
    RETURN_IF_ERROR(chunk_reader.load_page_data());

    ParquetDecodeContext decode_context;
    decode_context.physical_type = decode_physical_type;
    if (context_override != nullptr) {
        decode_context = *context_override;
    }
    ParquetMaterializationState state;
    state.enable_strict_mode = strict_mode;
    state.conversion_failure_null_map = null_map;
    FilterMap filter;
    RETURN_IF_ERROR(filter.init(filter_values.data(), filter_values.size(), false));
    ColumnSelectVector select_vector;
    RETURN_IF_ERROR(select_vector.init(run_length_null_map, logical_values, null_map, &filter, 0));
    RETURN_IF_ERROR(chunk_reader.materialize_values(*column, *type.get_serde(), decode_context,
                                                    state, select_vector));
    *statistics = chunk_reader.statistics();
    return Status::OK();
}

template <typename DataType>
Status materialize_selected_plain_int32(const std::vector<int32_t>& physical_values,
                                        size_t logical_values,
                                        const std::vector<uint16_t>& run_length_null_map,
                                        const std::vector<uint8_t>& filter_values,
                                        const DataType& type, MutableColumnPtr* column,
                                        NullMap* null_map, ColumnChunkReaderStatistics* statistics,
                                        bool strict_mode = false,
                                        const ParquetDecodeContext* context_override = nullptr) {
    return materialize_selected_plain_fixed(physical_values, logical_values, run_length_null_map,
                                            filter_values, tparquet::Type::INT32,
                                            ParquetPhysicalType::INT32, type, column, null_map,
                                            statistics, strict_mode, context_override);
}

template <typename DataType>
Status materialize_selected_plain_int64(const std::vector<int64_t>& physical_values,
                                        size_t logical_values,
                                        const std::vector<uint16_t>& run_length_null_map,
                                        const std::vector<uint8_t>& filter_values,
                                        const DataType& type, MutableColumnPtr* column,
                                        NullMap* null_map, ColumnChunkReaderStatistics* statistics,
                                        const ParquetDecodeContext& context) {
    return materialize_selected_plain_fixed(physical_values, logical_values, run_length_null_map,
                                            filter_values, tparquet::Type::INT64,
                                            ParquetPhysicalType::INT64, type, column, null_map,
                                            statistics, false, &context);
}

template <typename PhysicalType, typename DataType>
Status materialize_selected_dictionary_fixed(
        const std::vector<PhysicalType>& dictionary, const std::vector<uint32_t>& physical_ids,
        size_t logical_values, const std::vector<uint16_t>& run_length_null_map,
        const std::vector<uint8_t>& filter_values, const DataType& type, MutableColumnPtr* column,
        NullMap* null_map, ColumnChunkReaderStatistics* statistics,
        tparquet::Type::type parquet_physical_type, ParquetPhysicalType decode_physical_type,
        const ParquetDecodeContext* context_override = nullptr) {
    std::vector<uint8_t> dictionary_payload(dictionary.size() * sizeof(PhysicalType));
    memcpy(dictionary_payload.data(), dictionary.data(), dictionary_payload.size());
    tparquet::PageHeader dictionary_header;
    dictionary_header.type = tparquet::PageType::DICTIONARY_PAGE;
    dictionary_header.__set_compressed_page_size(dictionary_payload.size());
    dictionary_header.__set_uncompressed_page_size(dictionary_payload.size());
    dictionary_header.__isset.dictionary_page_header = true;
    dictionary_header.dictionary_page_header.__set_num_values(
            static_cast<int32_t>(dictionary.size()));
    dictionary_header.dictionary_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    // Real Parquet files place column chunks after the file header. Keep the dictionary offset
    // non-zero because zero is the metadata sentinel for "no dictionary page".
    std::vector<uint8_t> bytes(1, 0);
    auto dictionary_page = serialize_page(dictionary_header, dictionary_payload);
    bytes.insert(bytes.end(), dictionary_page.begin(), dictionary_page.end());
    const size_t data_page_offset = bytes.size();

    faststring encoded_ids;
    RleEncoder<uint32_t> encoder(&encoded_ids, 4);
    for (const auto id : physical_ids) {
        encoder.Put(id);
    }
    // Parquet bit-packed dictionary runs declare groups of eight; emit the trailing padding so a
    // decoder that buffers the declared run never reads beyond the synthetic page.
    for (size_t padding = physical_ids.size(); padding % 8 != 0; ++padding) {
        encoder.Put(0);
    }
    encoder.Flush();
    std::vector<uint8_t> data_payload(encoded_ids.size() + 1);
    data_payload[0] = 4;
    memcpy(data_payload.data() + 1, encoded_ids.data(), encoded_ids.size());
    tparquet::PageHeader data_header;
    data_header.type = tparquet::PageType::DATA_PAGE;
    data_header.__set_compressed_page_size(data_payload.size());
    data_header.__set_uncompressed_page_size(data_payload.size());
    data_header.__isset.data_page_header = true;
    data_header.data_page_header.__set_num_values(static_cast<int32_t>(logical_values));
    data_header.data_page_header.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
    data_header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    data_header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    auto data_page = serialize_page(data_header, data_payload);
    bytes.insert(bytes.end(), data_page.begin(), data_page.end());

    MemoryBufferedReader reader(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(parquet_physical_type);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(static_cast<int64_t>(logical_values));
    chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
    chunk.meta_data.__set_dictionary_page_offset(1);
    chunk.meta_data.__set_data_page_offset(static_cast<int64_t>(data_page_offset));
    NativeFieldSchema field;
    field.physical_type = parquet_physical_type;
    ParquetPageReadContext page_context(false, "");
    ColumnChunkReader<false, false> chunk_reader(&reader, &chunk, &field, nullptr, logical_values,
                                                 nullptr, page_context);
    RETURN_IF_ERROR(chunk_reader.init());
    RETURN_IF_ERROR(chunk_reader.parse_page_header());
    RETURN_IF_ERROR(chunk_reader.load_page_data());

    ParquetDecodeContext decode_context;
    decode_context.physical_type = decode_physical_type;
    if (context_override != nullptr) {
        decode_context = *context_override;
    }
    ParquetMaterializationState state;
    state.conversion_failure_null_map = null_map;
    FilterMap filter;
    RETURN_IF_ERROR(filter.init(filter_values.data(), filter_values.size(), false));
    ColumnSelectVector select_vector;
    RETURN_IF_ERROR(select_vector.init(run_length_null_map, logical_values, null_map, &filter, 0));
    RETURN_IF_ERROR(chunk_reader.materialize_values(*column, *type.get_serde(), decode_context,
                                                    state, select_vector));
    *statistics = chunk_reader.statistics();
    return Status::OK();
}

template <typename DataType>
Status materialize_selected_dictionary_int32(
        const std::vector<int32_t>& dictionary, const std::vector<uint32_t>& physical_ids,
        size_t logical_values, const std::vector<uint16_t>& run_length_null_map,
        const std::vector<uint8_t>& filter_values, const DataType& type, MutableColumnPtr* column,
        NullMap* null_map, ColumnChunkReaderStatistics* statistics) {
    return materialize_selected_dictionary_fixed(
            dictionary, physical_ids, logical_values, run_length_null_map, filter_values, type,
            column, null_map, statistics, tparquet::Type::INT32, ParquetPhysicalType::INT32);
}

template <typename DataType>
Status materialize_selected_dictionary_int64(
        const std::vector<int64_t>& dictionary, const std::vector<uint32_t>& physical_ids,
        size_t logical_values, const std::vector<uint16_t>& run_length_null_map,
        const std::vector<uint8_t>& filter_values, const DataType& type, MutableColumnPtr* column,
        NullMap* null_map, ColumnChunkReaderStatistics* statistics,
        const ParquetDecodeContext& context) {
    return materialize_selected_dictionary_fixed(dictionary, physical_ids, logical_values,
                                                 run_length_null_map, filter_values, type, column,
                                                 null_map, statistics, tparquet::Type::INT64,
                                                 ParquetPhysicalType::INT64, &context);
}

Status materialize_selected_dictionary_strings(const std::vector<std::string>& dictionary,
                                               const std::vector<uint32_t>& physical_ids,
                                               size_t logical_values,
                                               const std::vector<uint16_t>& run_length_null_map,
                                               const std::vector<uint8_t>& filter_values,
                                               MutableColumnPtr* column, NullMap* null_map,
                                               ColumnChunkReaderStatistics* statistics) {
    auto dictionary_payload = encode_plain_byte_arrays(dictionary);
    tparquet::PageHeader dictionary_header;
    dictionary_header.type = tparquet::PageType::DICTIONARY_PAGE;
    dictionary_header.__set_compressed_page_size(dictionary_payload.size());
    dictionary_header.__set_uncompressed_page_size(dictionary_payload.size());
    dictionary_header.__isset.dictionary_page_header = true;
    dictionary_header.dictionary_page_header.__set_num_values(
            static_cast<int32_t>(dictionary.size()));
    dictionary_header.dictionary_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    std::vector<uint8_t> bytes(1, 0);
    auto dictionary_page = serialize_page(dictionary_header, dictionary_payload);
    bytes.insert(bytes.end(), dictionary_page.begin(), dictionary_page.end());
    const size_t data_page_offset = bytes.size();

    faststring encoded_ids;
    RleEncoder<uint32_t> encoder(&encoded_ids, 2);
    for (const auto id : physical_ids) {
        encoder.Put(id);
    }
    for (size_t padding = physical_ids.size(); padding % 8 != 0; ++padding) {
        encoder.Put(0);
    }
    encoder.Flush();
    std::vector<uint8_t> data_payload(encoded_ids.size() + 1);
    data_payload[0] = 2;
    memcpy(data_payload.data() + 1, encoded_ids.data(), encoded_ids.size());
    tparquet::PageHeader data_header;
    data_header.type = tparquet::PageType::DATA_PAGE;
    data_header.__set_compressed_page_size(data_payload.size());
    data_header.__set_uncompressed_page_size(data_payload.size());
    data_header.__isset.data_page_header = true;
    data_header.data_page_header.__set_num_values(static_cast<int32_t>(logical_values));
    data_header.data_page_header.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
    data_header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    data_header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    auto data_page = serialize_page(data_header, data_payload);
    bytes.insert(bytes.end(), data_page.begin(), data_page.end());

    MemoryBufferedReader reader(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::BYTE_ARRAY);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(static_cast<int64_t>(logical_values));
    chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
    chunk.meta_data.__set_dictionary_page_offset(1);
    chunk.meta_data.__set_data_page_offset(static_cast<int64_t>(data_page_offset));
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::BYTE_ARRAY;
    ParquetPageReadContext page_context(false, "");
    ColumnChunkReader<false, false> chunk_reader(&reader, &chunk, &field, nullptr, logical_values,
                                                 nullptr, page_context);
    RETURN_IF_ERROR(chunk_reader.init());
    RETURN_IF_ERROR(chunk_reader.parse_page_header());
    RETURN_IF_ERROR(chunk_reader.load_page_data());

    DataTypeString type;
    ParquetDecodeContext decode_context;
    decode_context.physical_type = ParquetPhysicalType::BYTE_ARRAY;
    ParquetMaterializationState state;
    state.conversion_failure_null_map = null_map;
    FilterMap filter;
    RETURN_IF_ERROR(filter.init(filter_values.data(), filter_values.size(), false));
    ColumnSelectVector select_vector;
    RETURN_IF_ERROR(select_vector.init(run_length_null_map, logical_values, null_map, &filter, 0));
    RETURN_IF_ERROR(chunk_reader.materialize_values(*column, *type.get_serde(), decode_context,
                                                    state, select_vector));
    *statistics = chunk_reader.statistics();
    return Status::OK();
}

TEST(ParquetV2NativeDecoderTest, RawExprMapsNullableSparseRowsDirectly) {
    const std::vector<int32_t> physical_values {1, 4, 7, 10, 13};
    constexpr size_t LOGICAL_VALUES = 7;
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE;
    header.__set_compressed_page_size(physical_values.size() * sizeof(int32_t));
    header.__set_uncompressed_page_size(physical_values.size() * sizeof(int32_t));
    header.__isset.data_page_header = true;
    header.data_page_header.__set_num_values(LOGICAL_VALUES);
    header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    std::vector<uint8_t> payload(physical_values.size() * sizeof(int32_t));
    memcpy(payload.data(), physical_values.data(), payload.size());
    auto bytes = serialize_page(header, payload);

    MemoryBufferedReader reader(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(LOGICAL_VALUES);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    ParquetPageReadContext page_context(false, "");
    ColumnChunkReader<false, false> chunk_reader(&reader, &chunk, &field, nullptr, LOGICAL_VALUES,
                                                 nullptr, page_context);
    ASSERT_TRUE(chunk_reader.init().ok());
    ASSERT_TRUE(chunk_reader.parse_page_header().ok());
    ASSERT_TRUE(chunk_reader.load_page_data().ok());

    const std::vector<uint16_t> null_runs {1, 1, 2, 1, 2};
    const std::vector<uint8_t> input_filter {1, 0, 1, 1, 1, 0, 1};
    FilterMap filter;
    ASSERT_TRUE(filter.init(input_filter.data(), input_filter.size(), false).ok());
    ColumnSelectVector select_vector;
    ASSERT_TRUE(select_vector.init(null_runs, LOGICAL_VALUES, nullptr, &filter, 0).ok());
    const VExprSPtrs predicates {create_int32_raw_comparison(0, "ge", TExprOpcode::GE, 4),
                                 create_int32_raw_comparison(0, "lt", TExprOpcode::LT, 13)};
    NullMap selected_nulls;
    IColumn::Filter physical_matches;
    auto projected_column = make_nullable(field.data_type)->create_column();
    IColumn::Filter row_filter;
    DataTypeNumberSerDe<TYPE_INT> serde;
    ParquetDecodeContext decode_context;
    decode_context.physical_type = ParquetPhysicalType::INT32;
    decode_context.encoding = ParquetValueEncoding::PLAIN;
    bool used_filter = false;
    IColumn::Filter conversion_nulls;
    DirectPredicateExecutionKind execution_kind = DirectPredicateExecutionKind::NONE;
    ASSERT_TRUE(chunk_reader
                        .filter_fixed_width_values(
                                predicates, 0, select_vector, &selected_nulls, &physical_matches,
                                projected_column.get(), &conversion_nulls, &row_filter, serde,
                                decode_context, false, &used_filter, &execution_kind)
                        .ok());

    EXPECT_TRUE(used_filter);
    EXPECT_EQ(selected_nulls, (NullMap {0, 0, 0, 1, 0}));
    EXPECT_EQ(physical_matches, (IColumn::Filter {0, 1, 1, 0}));
    EXPECT_EQ(row_filter, (IColumn::Filter {0, 1, 1, 0, 0}));
    ASSERT_EQ(projected_column->size(), 2);
    EXPECT_FALSE(projected_column->is_null_at(0));
    EXPECT_FALSE(projected_column->is_null_at(1));
    const auto& projected_values =
            assert_cast<const ColumnInt32&>(
                    assert_cast<const ColumnNullable&>(*projected_column).get_nested_column())
                    .get_data();
    EXPECT_EQ(projected_values[0], 4);
    EXPECT_EQ(projected_values[1], 7);
    EXPECT_EQ(chunk_reader.remaining_num_values(), 0);
}

TEST(ParquetV2NativeDecoderTest, NullableSparsePlainPrimitiveSelectionBatchesPhysicalPayload) {
    constexpr size_t LOGICAL_VALUES = 4095;
    std::vector<uint16_t> null_runs(LOGICAL_VALUES, 1);
    std::vector<int32_t> physical_values((LOGICAL_VALUES + 1) / 2);
    std::iota(physical_values.begin(), physical_values.end(), 0);
    std::vector<uint8_t> filter(LOGICAL_VALUES, 0);
    for (const size_t selected_row : {0, 1000, 1001, 2000, 4001}) {
        filter[selected_row] = 1;
    }

    DataTypeInt32 type;
    auto column = type.create_column();
    assert_cast<ColumnInt32&>(*column).get_data().push_back(-7);
    NullMap null_map;
    null_map.push_back(0);
    ColumnChunkReaderStatistics statistics;
    ASSERT_TRUE(materialize_selected_plain_int32(physical_values, LOGICAL_VALUES, null_runs, filter,
                                                 type, &column, &null_map, &statistics)
                        .ok());

    EXPECT_EQ(assert_cast<const ColumnInt32&>(*column).get_data(),
              (ColumnInt32::Container {-7, 0, 500, 0, 1000, 0}));
    EXPECT_EQ(null_map, (NullMap {0, 0, 0, 1, 0, 1}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_ranges, 3);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);
}

TEST(ParquetV2NativeDecoderTest, NullableSparsePlainDecimalSelectionBatchesPhysicalPayload) {
    constexpr size_t LOGICAL_VALUES = 4095;
    std::vector<uint16_t> null_runs(LOGICAL_VALUES, 1);
    std::vector<int32_t> physical_values((LOGICAL_VALUES + 1) / 2);
    std::iota(physical_values.begin(), physical_values.end(), 0);
    std::vector<uint8_t> filter(LOGICAL_VALUES, 0);
    for (const size_t selected_row : {0, 1000, 1001, 2000, 4001}) {
        filter[selected_row] = 1;
    }

    DataTypeDecimal32 type(9, 0);
    auto column = type.create_column();
    NullMap null_map;
    ColumnChunkReaderStatistics statistics;
    const ParquetDecodeContext context {.physical_type = ParquetPhysicalType::INT32,
                                        .logical_type = ParquetLogicalType::DECIMAL,
                                        .decimal_precision = 9,
                                        .decimal_scale = 0};
    ASSERT_TRUE(materialize_selected_plain_int32(physical_values, LOGICAL_VALUES, null_runs, filter,
                                                 type, &column, &null_map, &statistics, false,
                                                 &context)
                        .ok());

    const auto& values = assert_cast<const ColumnDecimal32&>(*column).get_data();
    ASSERT_EQ(values.size(), 5);
    EXPECT_EQ(values[0].value, 0);
    EXPECT_EQ(values[1].value, 500);
    EXPECT_EQ(values[2].value, 0);
    EXPECT_EQ(values[3].value, 1000);
    EXPECT_EQ(values[4].value, 0);
    EXPECT_EQ(null_map, (NullMap {0, 0, 1, 0, 1}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_ranges, 3);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);
}

TEST(ParquetV2NativeDecoderTest, NullableSparsePlainDateSelectionBatchesPhysicalPayload) {
    const std::vector<int32_t> physical_days {0, 1, 2, 3, 4};
    constexpr size_t LOGICAL_VALUES = 9;
    const std::vector<uint16_t> null_runs(LOGICAL_VALUES, 1);
    const std::vector<uint8_t> filter {1, 1, 1, 0, 0, 1, 1, 1, 0};

    DataTypeDateV2 type;
    auto column = type.create_column();
    NullMap null_map;
    ColumnChunkReaderStatistics statistics;
    const ParquetDecodeContext context {.physical_type = ParquetPhysicalType::INT32,
                                        .logical_type = ParquetLogicalType::DATE};
    ASSERT_TRUE(materialize_selected_plain_int32(physical_days, LOGICAL_VALUES, null_runs, filter,
                                                 type, &column, &null_map, &statistics, false,
                                                 &context)
                        .ok());

    ASSERT_EQ(column->size(), 6);
    EXPECT_EQ(type.to_string(*column, 0), "1970-01-01");
    EXPECT_EQ(type.to_string(*column, 2), "1970-01-02");
    EXPECT_EQ(type.to_string(*column, 4), "1970-01-04");
    EXPECT_EQ(null_map, (NullMap {0, 1, 0, 1, 0, 1}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_ranges, 2);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);
}

TEST(ParquetV2NativeDecoderTest, NullableSparsePlainDateTimeSelectionBatchesPhysicalPayload) {
    const std::vector<int64_t> physical_micros {0, 1'000'000, 2'000'000, 3'000'000, 4'000'000};
    constexpr size_t LOGICAL_VALUES = 9;
    const std::vector<uint16_t> null_runs(LOGICAL_VALUES, 1);
    const std::vector<uint8_t> filter {1, 1, 1, 0, 0, 1, 1, 1, 0};

    DataTypeDateTimeV2 type(6);
    auto column = type.create_column();
    NullMap null_map;
    ColumnChunkReaderStatistics statistics;
    const ParquetDecodeContext context {.physical_type = ParquetPhysicalType::INT64,
                                        .logical_type = ParquetLogicalType::TIMESTAMP,
                                        .time_unit = ::doris::ParquetTimeUnit::MICROS};
    ASSERT_TRUE(materialize_selected_plain_int64(physical_micros, LOGICAL_VALUES, null_runs, filter,
                                                 type, &column, &null_map, &statistics, context)
                        .ok());

    ASSERT_EQ(column->size(), 6);
    EXPECT_EQ(type.to_string(*column, 0), "1970-01-01 00:00:00.000000");
    EXPECT_EQ(type.to_string(*column, 2), "1970-01-01 00:00:01.000000");
    EXPECT_EQ(type.to_string(*column, 4), "1970-01-01 00:00:03.000000");
    EXPECT_EQ(null_map, (NullMap {0, 1, 0, 1, 0, 1}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_ranges, 2);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);
}

TEST(ParquetV2NativeDecoderTest, NullableNanosSelectionBatchesPhysicalPayload) {
    const std::vector<int64_t> nanos {-1, 123456789, 987654321, 1, 999999999};
    const std::vector<uint32_t> ids {0, 1, 2, 3, 4};
    const std::vector<uint16_t> null_runs(9, 1);
    const std::vector<uint8_t> filter {1, 1, 1, 0, 0, 1, 1, 1, 0};
    const ParquetDecodeContext context {.physical_type = ParquetPhysicalType::INT64,
                                        .logical_type = ParquetLogicalType::TIMESTAMP,
                                        .time_unit = ::doris::ParquetTimeUnit::NANOS};
    for (bool dictionary : {false, true}) {
        DataTypeTimeStampNs type;
        auto column = type.create_column();
        NullMap nulls;
        ColumnChunkReaderStatistics statistics;
        auto status = dictionary ? materialize_selected_dictionary_int64(
                                           nanos, ids, 9, null_runs, filter, type, &column, &nulls,
                                           &statistics, context)
                                 : materialize_selected_plain_int64(nanos, 9, null_runs, filter,
                                                                    type, &column, &nulls,
                                                                    &statistics, context);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column->size(), 6);
        const auto& values = assert_cast<const ColumnTimeStampNs&>(*column);
        EXPECT_EQ(values.get_element(0).epoch_nanos(), -1);
        EXPECT_EQ(values.get_element(2).epoch_nanos(), 123456789);
        EXPECT_EQ(values.get_element(4).epoch_nanos(), 1);
        EXPECT_EQ(nulls, (NullMap {0, 1, 0, 1, 0, 1}));
        EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);
    }
}

TEST(ParquetV2NativeDecoderTest, NegativeNanosFloorAcrossPlainAndDictionaryTimestamps) {
    const std::vector<int64_t> nanos {-1, -999, -1000, -1001, 0, 1001};
    const std::vector<uint32_t> dictionary_ids {0, 1, 2, 3, 4, 5};
    const std::vector<uint16_t> no_nulls {static_cast<uint16_t>(nanos.size()), 0};
    const std::vector<uint8_t> select_all(nanos.size(), 1);
    const std::vector<std::string> expected {
            "1969-12-31 23:59:59.999999", "1969-12-31 23:59:59.999999",
            "1969-12-31 23:59:59.999999", "1969-12-31 23:59:59.999998",
            "1970-01-01 00:00:00.000000", "1970-01-01 00:00:00.000001"};
    const ParquetDecodeContext local_context {.physical_type = ParquetPhysicalType::INT64,
                                              .logical_type = ParquetLogicalType::TIMESTAMP,
                                              .time_unit = ::doris::ParquetTimeUnit::NANOS};
    const ParquetDecodeContext utc_context {.physical_type = ParquetPhysicalType::INT64,
                                            .logical_type = ParquetLogicalType::TIMESTAMP,
                                            .time_unit = ::doris::ParquetTimeUnit::NANOS,
                                            .timestamp_is_adjusted_to_utc = true};

    for (const bool dictionary : {false, true}) {
        SCOPED_TRACE(dictionary ? "dictionary" : "plain");
        DataTypeDateTimeV2 datetime_type(6);
        auto datetime_column = datetime_type.create_column();
        NullMap datetime_nulls;
        ColumnChunkReaderStatistics datetime_statistics;
        const auto datetime_status =
                dictionary ? materialize_selected_dictionary_int64(
                                     nanos, dictionary_ids, nanos.size(), no_nulls, select_all,
                                     datetime_type, &datetime_column, &datetime_nulls,
                                     &datetime_statistics, local_context)
                           : materialize_selected_plain_int64(nanos, nanos.size(), no_nulls,
                                                              select_all, datetime_type,
                                                              &datetime_column, &datetime_nulls,
                                                              &datetime_statistics, local_context);
        ASSERT_TRUE(datetime_status.ok()) << datetime_status;
        ASSERT_EQ(datetime_column->size(), expected.size());
        for (size_t row = 0; row < expected.size(); ++row) {
            EXPECT_EQ(datetime_type.to_string(*datetime_column, row), expected[row]);
        }

        DataTypeTimeStampTz timestamptz_type(6);
        auto timestamptz_column = timestamptz_type.create_column();
        NullMap timestamptz_nulls;
        ColumnChunkReaderStatistics timestamptz_statistics;
        const auto timestamptz_status =
                dictionary ? materialize_selected_dictionary_int64(
                                     nanos, dictionary_ids, nanos.size(), no_nulls, select_all,
                                     timestamptz_type, &timestamptz_column, &timestamptz_nulls,
                                     &timestamptz_statistics, utc_context)
                           : materialize_selected_plain_int64(
                                     nanos, nanos.size(), no_nulls, select_all, timestamptz_type,
                                     &timestamptz_column, &timestamptz_nulls,
                                     &timestamptz_statistics, utc_context);
        ASSERT_TRUE(timestamptz_status.ok()) << timestamptz_status;
        const auto& tz_column = assert_cast<const ColumnTimeStampTz&>(*timestamptz_column);
        const auto utc = cctz::utc_time_zone();
        for (size_t row = 0; row < expected.size(); ++row) {
            EXPECT_EQ(tz_column.get_element(row).to_string(utc, 6), expected[row] + "+00:00");
        }
    }
}

TEST(ParquetV2NativeDecoderTest, NullableSparseDictionarySelectionBatchesPhysicalPayload) {
    constexpr size_t LOGICAL_VALUES = 4095;
    std::vector<int32_t> dictionary(16);
    std::iota(dictionary.begin(), dictionary.end(), 100);
    // One value followed by nineteen NULLs exercises the sparse-null threshold (<10%).
    std::vector<uint16_t> null_runs;
    for (size_t row = 0; row < LOGICAL_VALUES;) {
        null_runs.push_back(1);
        ++row;
        const auto null_count = std::min<size_t>(19, LOGICAL_VALUES - row);
        null_runs.push_back(cast_set<uint16_t>(null_count));
        row += null_count;
    }
    std::vector<uint32_t> physical_ids((LOGICAL_VALUES + 19) / 20);
    for (size_t index = 0; index < physical_ids.size(); ++index) {
        physical_ids[index] = static_cast<uint32_t>(index % dictionary.size());
    }
    std::vector<uint8_t> filter(LOGICAL_VALUES, 0);
    for (const size_t selected_row : {0, 1000, 1001, 2000, 4001}) {
        filter[selected_row] = 1;
    }

    DataTypeInt32 type;
    auto column = type.create_column();
    assert_cast<ColumnInt32&>(*column).get_data().push_back(-7);
    NullMap null_map;
    null_map.push_back(0);
    ColumnChunkReaderStatistics statistics;
    const auto status = materialize_selected_dictionary_int32(
            dictionary, physical_ids, LOGICAL_VALUES, null_runs, filter, type, &column, &null_map,
            &statistics);
    ASSERT_TRUE(status.ok()) << status;

    EXPECT_EQ(assert_cast<const ColumnInt32&>(*column).get_data(),
              (ColumnInt32::Container {-7, 100, 102, 0, 104, 0}));
    EXPECT_EQ(null_map, (NullMap {0, 0, 0, 1, 0, 1}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_ranges, 3);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);
}

TEST(ParquetV2NativeDecoderTest, DictionaryMaterializationSkipsFailureScanWhenDictionaryIsClean) {
    ParquetMaterializationState state;
    state.typed_dictionary = ColumnInt32::create();
    auto& dictionary = assert_cast<ColumnInt32&>(*state.typed_dictionary).get_data();
    dictionary = {10, 20, 30, 40};
    state.dictionary_indices = {3, 0, 2, 1, 3};
    state.dictionary_conversion_failures.resize_fill(dictionary.size(), 0);

    auto output = ColumnInt32::create();
    ASSERT_TRUE(state.materialize_dictionary(*output).ok());
    EXPECT_EQ(output->get_data(), (ColumnInt32::Container {40, 10, 30, 20, 40}));
    EXPECT_EQ(state.dictionary_failure_scan_rows, 0);
}

TEST(ParquetV2NativeDecoderTest, DictionaryMaterializationUsesCacheAwareExecutionShape) {
    auto verify_strategy = [](bool prefer_indices,
                              ParquetDictionaryMaterializationStrategy expected_strategy,
                              size_t expected_direct_batches, size_t expected_index_batches) {
        ParquetMaterializationState state;
        state.typed_dictionary = ColumnInt32::create();
        assert_cast<ColumnInt32&>(*state.typed_dictionary).get_data() = {10, 20, 30, 40};
        const std::vector<uint32_t> ids {3, 0, 2, 1, 3, 1, 0, 2, 3, 3, 1};
        ScriptedDictionaryMaterializationSource source(ids, prefer_indices);
        auto output = ColumnInt32::create();

        const auto status = state.materialize_dictionary(*output, source, ids.size());
        EXPECT_TRUE(status.ok()) << status;
        EXPECT_EQ(output->get_data(),
                  (ColumnInt32::Container {40, 10, 30, 20, 40, 20, 10, 30, 40, 40, 20}));
        EXPECT_EQ(state.dictionary_materialization_strategy, expected_strategy);
        EXPECT_EQ(source.direct_batches, expected_direct_batches);
        EXPECT_EQ(source.index_batches, expected_index_batches);
    };

    verify_strategy(false, ParquetDictionaryMaterializationStrategy::DIRECT, 1, 0);
    verify_strategy(true, ParquetDictionaryMaterializationStrategy::INDICES, 0, 1);
}

TEST(ParquetV2NativeDecoderTest, DictionaryProbeMaterializesTypedValuesOnlyOnce) {
    const std::array<int32_t, 2> dictionary {10, 20};
    std::vector<uint8_t> dictionary_payload(sizeof(dictionary));
    memcpy(dictionary_payload.data(), dictionary.data(), dictionary_payload.size());
    tparquet::PageHeader dictionary_header;
    dictionary_header.type = tparquet::PageType::DICTIONARY_PAGE;
    dictionary_header.__set_compressed_page_size(dictionary_payload.size());
    dictionary_header.__set_uncompressed_page_size(dictionary_payload.size());
    dictionary_header.__isset.dictionary_page_header = true;
    dictionary_header.dictionary_page_header.__set_num_values(dictionary.size());
    dictionary_header.dictionary_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    std::vector<uint8_t> bytes(1, 0);
    const auto dictionary_page = serialize_page(dictionary_header, dictionary_payload);
    bytes.insert(bytes.end(), dictionary_page.begin(), dictionary_page.end());
    const size_t data_page_offset = bytes.size();

    faststring encoded_ids;
    RleEncoder<uint32_t> encoder(&encoded_ids, 1);
    for (const uint32_t id : {1U, 0U, 0U, 0U, 0U, 0U, 0U, 0U}) {
        encoder.Put(id);
    }
    encoder.Flush();
    std::vector<uint8_t> data_payload(encoded_ids.size() + 1);
    data_payload[0] = 1;
    memcpy(data_payload.data() + 1, encoded_ids.data(), encoded_ids.size());
    tparquet::PageHeader data_header;
    data_header.type = tparquet::PageType::DATA_PAGE;
    data_header.__set_compressed_page_size(data_payload.size());
    data_header.__set_uncompressed_page_size(data_payload.size());
    data_header.__isset.data_page_header = true;
    data_header.data_page_header.__set_num_values(2);
    data_header.data_page_header.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
    data_header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    data_header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    const auto data_page = serialize_page(data_header, data_payload);
    bytes.insert(bytes.end(), data_page.begin(), data_page.end());

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(2);
    chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
    chunk.meta_data.__set_dictionary_page_offset(1);
    chunk.meta_data.__set_data_page_offset(data_page_offset);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
    const auto row_ranges = segment_v2::RowRanges::create_single(2);
    ScalarColumnReader<false, false> reader(row_ranges, 2, chunk, nullptr, nullptr, nullptr);
    ASSERT_TRUE(reader.init(file, &field,
                            ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                 .page_cache_file_key = {},
                                                 .enable_strict_mode = true})
                        .ok());
    EXPECT_EQ(file->read_count(), 0);
    auto dictionary_result = reader.dictionary_values(field.data_type);
    ASSERT_TRUE(dictionary_result.has_value()) << dictionary_result.error();
    EXPECT_GT(file->read_count(), 0);
    EXPECT_EQ(reader.dictionary_materialization_count_for_test(), 1);

    FilterMap filter;
    ASSERT_TRUE(filter.init(nullptr, 2, false).ok());
    ColumnPtr ids = ColumnInt32::create();
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader.read_column_data(ids, field.data_type, nullptr, filter, 2, &rows, &eof, true)
                        .ok());
    ASSERT_EQ(rows, 2);
    auto matched_values = reader.materialize_dictionary_values(
            &assert_cast<const ColumnInt32&>(*ids), field.data_type);
    ASSERT_TRUE(matched_values.has_value()) << matched_values.error();
    EXPECT_EQ(reader.dictionary_materialization_count_for_test(), 1);
    EXPECT_EQ(assert_cast<const ColumnInt32&>(**matched_values).get_data(),
              (ColumnInt32::Container {20, 10}));

    auto nullable_output = make_nullable(std::make_shared<DataTypeInt32>())->create_column();
    ASSERT_TRUE(reader.append_dictionary_values(&assert_cast<const ColumnInt32&>(*ids),
                                                field.data_type, nullable_output.get())
                        .ok());
    const auto& nullable = assert_cast<const ColumnNullable&>(*nullable_output);
    EXPECT_EQ(assert_cast<const ColumnInt32&>(nullable.get_nested_column()).get_data(),
              (ColumnInt32::Container {20, 10}));
    EXPECT_EQ(nullable.get_null_map_data(), (NullMap {0, 0}));
    EXPECT_EQ(reader.dictionary_materialization_count_for_test(), 1);
}

TEST(ParquetV2NativeDecoderTest, IndexedSkipLoadsDictionaryBeforeJumpingToDataPage) {
    const std::array<int32_t, 2> dictionary {10, 20};
    std::vector<uint8_t> dictionary_payload(sizeof(dictionary));
    memcpy(dictionary_payload.data(), dictionary.data(), dictionary_payload.size());
    tparquet::PageHeader dictionary_header;
    dictionary_header.type = tparquet::PageType::DICTIONARY_PAGE;
    dictionary_header.__set_compressed_page_size(dictionary_payload.size());
    dictionary_header.__set_uncompressed_page_size(dictionary_payload.size());
    dictionary_header.__isset.dictionary_page_header = true;
    dictionary_header.dictionary_page_header.__set_num_values(dictionary.size());
    dictionary_header.dictionary_page_header.__set_encoding(tparquet::Encoding::PLAIN);

    std::vector<uint8_t> bytes(1, 0);
    const auto dictionary_page = serialize_page(dictionary_header, dictionary_payload);
    bytes.insert(bytes.end(), dictionary_page.begin(), dictionary_page.end());

    auto make_data_page = [] {
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE;
        header.__set_compressed_page_size(1);
        header.__set_uncompressed_page_size(1);
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(1);
        header.data_page_header.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        return serialize_page(header, {0});
    };
    const size_t first_data_offset = bytes.size();
    const auto first_data_page = make_data_page();
    bytes.insert(bytes.end(), first_data_page.begin(), first_data_page.end());
    const size_t second_data_offset = bytes.size();
    const auto second_data_page = make_data_page();
    bytes.insert(bytes.end(), second_data_page.begin(), second_data_page.end());

    tparquet::OffsetIndex offset_index;
    tparquet::PageLocation first_location;
    first_location.__set_offset(first_data_offset);
    first_location.__set_compressed_page_size(first_data_page.size());
    first_location.__set_first_row_index(0);
    tparquet::PageLocation second_location;
    second_location.__set_offset(second_data_offset);
    second_location.__set_compressed_page_size(second_data_page.size());
    second_location.__set_first_row_index(1);
    offset_index.__set_page_locations({first_location, second_location});

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(2);
    chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
    chunk.meta_data.__set_dictionary_page_offset(1);
    chunk.meta_data.__set_data_page_offset(first_data_offset);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    MemoryBufferedReader stream(bytes);
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<false, true> reader(&stream, &chunk, &field, &offset_index, 2, nullptr,
                                          context);

    ASSERT_TRUE(reader.init().ok());
    EXPECT_EQ(stream.read_count(), 0);
    ASSERT_TRUE(reader.next_page().ok());
    EXPECT_GT(stream.read_count(), 0);
    bool has_dict = false;
    const size_t reads_after_seek = stream.read_count();
    ASSERT_TRUE(reader.load_dictionary_page(&has_dict).ok());
    EXPECT_TRUE(has_dict);
    EXPECT_EQ(stream.read_count(), reads_after_seek);
    ASSERT_NE(reader.dictionary_decoder(), nullptr);
    EXPECT_EQ(reader.dictionary_decoder()->dictionary_size(), dictionary.size());
    ASSERT_TRUE(reader.parse_page_header().ok());
    EXPECT_EQ(reader.page_start_row(), 1);
}

TEST(ParquetV2NativeDecoderTest, DictionaryRepeatedRunsGatherDirectlyIntoDestination) {
    for (const auto encoding :
         {tparquet::Encoding::RLE_DICTIONARY, tparquet::Encoding::PLAIN_DICTIONARY}) {
        const std::array<int32_t, 2> dictionary_values {10, 20};
        auto dictionary = make_unique_buffer<uint8_t>(sizeof(dictionary_values));
        memcpy(dictionary.get(), dictionary_values.data(), sizeof(dictionary_values));
        std::unique_ptr<Decoder> decoder;
        ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::INT32, encoding, decoder).ok());
        decoder->set_type_length(sizeof(int32_t));
        ASSERT_TRUE(
                decoder->set_dict(dictionary, sizeof(dictionary_values), dictionary_values.size())
                        .ok());

        faststring encoded_ids;
        RleEncoder<uint32_t> encoder(&encoded_ids, 1);
        for (size_t row = 0; row < 64; ++row) {
            encoder.Put(1);
        }
        encoder.Flush();
        std::vector<uint8_t> payload(encoded_ids.size() + 1);
        payload[0] = 1;
        memcpy(payload.data() + 1, encoded_ids.data(), encoded_ids.size());
        Slice id_slice(payload.data(), payload.size());
        ASSERT_TRUE(decoder->set_data(&id_slice).ok());

        DataTypeInt32 type;
        auto output = type.create_column();
        ParquetMaterializationState state;
        ParquetDecodeContext context {.physical_type = ParquetPhysicalType::INT32,
                                      .encoding = ParquetValueEncoding::DICTIONARY};
        ASSERT_TRUE(type.get_serde()
                            ->read_column_from_parquet(*output, *decoder, context, 64, state)
                            .ok());
        EXPECT_EQ(state.dictionary_materialization_strategy,
                  ParquetDictionaryMaterializationStrategy::DIRECT);
        ASSERT_EQ(output->size(), 64);
        for (size_t row = 0; row < output->size(); ++row) {
            EXPECT_EQ(assert_cast<const ColumnInt32&>(*output).get_element(row), 20);
        }
    }
}

TEST(ParquetV2NativeDecoderTest, DictionaryDirectGatherRollsBackLateCorruptRun) {
    const std::array<int32_t, 2> dictionary_values {10, 20};
    auto dictionary = make_unique_buffer<uint8_t>(sizeof(dictionary_values));
    memcpy(dictionary.get(), dictionary_values.data(), sizeof(dictionary_values));
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::RLE_DICTIONARY, decoder)
                    .ok());
    decoder->set_type_length(sizeof(int32_t));
    ASSERT_TRUE(decoder->set_dict(dictionary, sizeof(dictionary_values), dictionary_values.size())
                        .ok());

    faststring encoded_ids;
    RleEncoder<uint32_t> encoder(&encoded_ids, 2);
    for (size_t row = 0; row < 8; ++row) {
        encoder.Put(0);
    }
    for (size_t row = 0; row < 8; ++row) {
        encoder.Put(3);
    }
    encoder.Flush();
    std::vector<uint8_t> payload(encoded_ids.size() + 1);
    payload[0] = 2;
    memcpy(payload.data() + 1, encoded_ids.data(), encoded_ids.size());
    Slice id_slice(payload.data(), payload.size());
    ASSERT_TRUE(decoder->set_data(&id_slice).ok());

    DataTypeInt32 type;
    auto output = type.create_column();
    ParquetMaterializationState state;
    ParquetDecodeContext context {.physical_type = ParquetPhysicalType::INT32,
                                  .encoding = ParquetValueEncoding::DICTIONARY};
    const auto status =
            type.get_serde()->read_column_from_parquet(*output, *decoder, context, 16, state);
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
    EXPECT_TRUE(output->empty());
}

TEST(ParquetV2NativeDecoderTest, DictionaryIndexBoundsCheckHandlesVectorTailAndUnsignedIds) {
    const std::vector<uint32_t> valid {0, 7, 1, 6, 2, 5, 3, 4, 7, 0, 6};
    EXPECT_TRUE(native::dictionary_indices_in_bounds(valid.data(), valid.size(), 8));

    auto invalid_tail = valid;
    invalid_tail.back() = 8;
    EXPECT_FALSE(native::dictionary_indices_in_bounds(invalid_tail.data(), invalid_tail.size(), 8));

    auto invalid_unsigned = valid;
    invalid_unsigned[3] = std::numeric_limits<uint32_t>::max();
    EXPECT_FALSE(native::dictionary_indices_in_bounds(invalid_unsigned.data(),
                                                      invalid_unsigned.size(), 8));
}

TEST(ParquetV2NativeDecoderTest, NullableSparseSelectionRemapsConversionFailures) {
    const std::vector<int32_t> dictionary {1, 1000, 2, 3};
    const std::vector<uint32_t> physical_ids {0, 1, 2, 3};
    const std::vector<uint16_t> null_runs(7, 1);
    std::vector<uint8_t> filter(7, 0);
    for (const size_t selected_row : {1, 2, 4, 5}) {
        filter[selected_row] = 1;
    }

    DataTypeInt8 type;
    auto column = type.create_column();
    assert_cast<ColumnInt8&>(*column).get_data().push_back(9);
    NullMap null_map;
    null_map.push_back(0);
    ColumnChunkReaderStatistics statistics;
    ASSERT_TRUE(materialize_selected_dictionary_int32(dictionary, physical_ids, 7, null_runs,
                                                      filter, type, &column, &null_map, &statistics)
                        .ok());

    EXPECT_EQ(assert_cast<const ColumnInt8&>(*column).get_data(),
              (ColumnInt8::Container {9, 0, 0, 2, 0}));
    EXPECT_EQ(null_map, (NullMap {0, 1, 1, 0, 1}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);
}

TEST(ParquetV2NativeDecoderTest, SparseDictionarySizesStringOutputOnceAcrossWindows) {
    // A small dictionary can produce a large result. Two independent appends would
    // grow the character buffer from 4 to 8 MiB while the old 4 MiB is still charged.
    constexpr size_t rows = 16384;
    const std::string value(4095, 'x');
    std::vector<uint8_t> filter(rows, 0);
    for (size_t row = 0; row < rows; row += 8) {
        filter[row] = 1;
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "dict-string");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto output = DataTypeString().create_column();
    ColumnChunkReaderStatistics statistics;
    auto status = materialize_selected_dictionary_strings({value}, std::vector<uint32_t>(rows, 0),
                                                          rows, {rows, 0}, filter, &output, nullptr,
                                                          &statistics);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output->size(), rows / 8);
    EXPECT_EQ(output->get_data_at(0).to_string_view(), value);
    EXPECT_EQ(output->get_data_at(output->size() - 1).to_string_view(), value);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    RecordProperty("peak_memory_bytes", std::to_string(tracker->peak_consumption()));
    EXPECT_LT(tracker->peak_consumption(), 10 * 1024 * 1024);
}

TEST(ParquetV2NativeDecoderTest, NullableSparseSelectionExpandsStringsInPlace) {
    const std::vector<std::string> dictionary {"a", "bbb", "cc", "dddd"};
    const std::vector<uint32_t> physical_ids {0, 1, 2, 3};
    const std::vector<uint16_t> null_runs(7, 1);
    std::vector<uint8_t> filter(7, 0);
    for (const size_t selected_row : {1, 2, 4, 5}) {
        filter[selected_row] = 1;
    }

    DataTypeString type;
    auto column = type.create_column();
    assert_cast<ColumnString&>(*column).insert_data("prefix", 6);
    NullMap null_map;
    null_map.push_back(0);
    ColumnChunkReaderStatistics statistics;
    ASSERT_TRUE(materialize_selected_dictionary_strings(dictionary, physical_ids, 7, null_runs,
                                                        filter, &column, &null_map, &statistics)
                        .ok());

    ASSERT_EQ(column->size(), 5);
    EXPECT_EQ(column->get_data_at(0).to_string_view(), "prefix");
    EXPECT_EQ(column->get_data_at(1).to_string_view(), "");
    EXPECT_EQ(column->get_data_at(2).to_string_view(), "bbb");
    EXPECT_EQ(column->get_data_at(3).to_string_view(), "cc");
    EXPECT_EQ(column->get_data_at(4).to_string_view(), "");
    EXPECT_EQ(null_map, (NullMap {0, 1, 0, 0, 1}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);
}

TEST(ParquetV2NativeDecoderTest, NullableSparseSelectionHandlesEmptyOutputShapes) {
    DataTypeInt32 type;
    ColumnChunkReaderStatistics statistics;

    auto all_null_column = type.create_column();
    assert_cast<ColumnInt32&>(*all_null_column).get_data().push_back(8);
    NullMap all_null_map;
    all_null_map.push_back(0);
    const std::vector<uint8_t> select_alternating {1, 0, 1, 0, 1};
    ASSERT_TRUE(materialize_selected_plain_int32({}, 5, {0, 5}, select_alternating, type,
                                                 &all_null_column, &all_null_map, &statistics)
                        .ok());
    EXPECT_EQ(assert_cast<const ColumnInt32&>(*all_null_column).get_data(),
              (ColumnInt32::Container {8, 0, 0, 0}));
    EXPECT_EQ(all_null_map, (NullMap {0, 1, 1, 1}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_ranges, 0);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);

    auto dictionary_all_null_column = type.create_column();
    assert_cast<ColumnInt32&>(*dictionary_all_null_column).get_data().push_back(8);
    NullMap dictionary_all_null_map;
    dictionary_all_null_map.push_back(0);
    statistics = {};
    ASSERT_TRUE(materialize_selected_dictionary_int32({10}, {}, 5, {0, 5}, select_alternating, type,
                                                      &dictionary_all_null_column,
                                                      &dictionary_all_null_map, &statistics)
                        .ok());
    EXPECT_EQ(assert_cast<const ColumnInt32&>(*dictionary_all_null_column).get_data(),
              (ColumnInt32::Container {8, 0, 0, 0}));
    EXPECT_EQ(dictionary_all_null_map, (NullMap {0, 1, 1, 1}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_ranges, 0);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);

    auto all_filtered_column = type.create_column();
    assert_cast<ColumnInt32&>(*all_filtered_column).get_data().push_back(9);
    NullMap all_filtered_map;
    all_filtered_map.push_back(0);
    statistics = {};
    ASSERT_TRUE(materialize_selected_plain_int32(
                        {10, 20, 30}, 5, {1, 1, 1, 1, 1}, std::vector<uint8_t>(5, 0), type,
                        &all_filtered_column, &all_filtered_map, &statistics)
                        .ok());
    EXPECT_EQ(assert_cast<const ColumnInt32&>(*all_filtered_column).get_data(),
              (ColumnInt32::Container {9}));
    EXPECT_EQ(all_filtered_map, (NullMap {0}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_ranges, 0);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);

    auto dictionary_all_filtered_column = type.create_column();
    assert_cast<ColumnInt32&>(*dictionary_all_filtered_column).get_data().push_back(9);
    NullMap dictionary_all_filtered_map;
    dictionary_all_filtered_map.push_back(0);
    statistics = {};
    ASSERT_TRUE(materialize_selected_dictionary_int32({10, 20, 30}, {0, 1, 2}, 5, {1, 1, 1, 1, 1},
                                                      std::vector<uint8_t>(5, 0), type,
                                                      &dictionary_all_filtered_column,
                                                      &dictionary_all_filtered_map, &statistics)
                        .ok());
    EXPECT_EQ(assert_cast<const ColumnInt32&>(*dictionary_all_filtered_column).get_data(),
              (ColumnInt32::Container {9}));
    EXPECT_EQ(dictionary_all_filtered_map, (NullMap {0}));
    EXPECT_EQ(statistics.hybrid_selection_batches, 1);
    EXPECT_EQ(statistics.hybrid_selection_ranges, 0);
    EXPECT_EQ(statistics.hybrid_selection_null_fallback_batches, 0);
}

TEST(ParquetV2NativeDecoderTest, ByteArrayDictionaryReferencesOwnedPageAndValidatesIndices) {
    int32_t dictionary_length = 0;
    auto dictionary = make_byte_array_dictionary({"alpha", "beta"}, &dictionary_length);
    const uint8_t* dictionary_address = dictionary.get();
    ByteArrayDictDecoder decoder;

    ASSERT_TRUE(decoder.set_dict(dictionary, dictionary_length, 2).ok());
    EXPECT_EQ(dictionary.get(), nullptr);

    RejectFixedConsumer fixed_consumer;
    CaptureBinaryConsumer binary_consumer;
    ASSERT_TRUE(decoder.decode_dictionary(fixed_consumer, binary_consumer).ok());
    ASSERT_EQ(binary_consumer.refs.size(), 2);
    EXPECT_EQ(binary_consumer.refs[0].to_string_view(), "alpha");
    EXPECT_EQ(binary_consumer.refs[1].to_string_view(), "beta");
    EXPECT_EQ(binary_consumer.refs[0].data,
              reinterpret_cast<const char*>(dictionary_address + sizeof(uint32_t)));

    // bit width 1, an RLE run of three values (header = 3 << 1), dictionary id 1.
    char valid_indices[] = {1, 6, 1};
    Slice valid_slice(valid_indices, sizeof(valid_indices));
    ASSERT_TRUE(decoder.set_data(&valid_slice).ok());
    std::vector<uint32_t> decoded_indices;
    ASSERT_TRUE(decoder.decode_dictionary_indices(3, &decoded_indices).ok());
    EXPECT_EQ(decoded_indices, std::vector<uint32_t>({1, 1, 1}));

    // bit width 2, one RLE value with dictionary id 3. Skipping still validates the encoded id so
    // filter selection cannot hide a corrupt dictionary stream.
    char invalid_indices[] = {2, 2, 3};
    Slice invalid_slice(invalid_indices, sizeof(invalid_indices));
    ASSERT_TRUE(decoder.set_data(&invalid_slice).ok());
    ParquetDecodeSource& source = decoder;
    EXPECT_TRUE(source.skip_values(1).is<ErrorCode::CORRUPTION>());

    // Sparse decode must validate filtered dictionary ids too. Predicate selection must never
    // turn a corrupt page into a successful read merely because the bad row was not selected.
    ASSERT_TRUE(decoder.set_data(&invalid_slice).ok());
    ParquetSelection filtered_corrupt {.total_values = 1, .selected_values = 0, .ranges = {}};
    EXPECT_TRUE(decoder.decode_selected_dictionary_indices(filtered_corrupt, &decoded_indices)
                        .is<ErrorCode::CORRUPTION>());

    Slice empty_indices;
    EXPECT_TRUE(decoder.set_data(&empty_indices).is<ErrorCode::CORRUPTION>());

    // Dictionary indices are uint32_t. Wider external bit widths would make the RLE decoder copy
    // a five-byte repeated value into four-byte state before it can validate an index.
    char oversized_bit_width[] = {33, 2, 0};
    Slice oversized_bit_width_slice(oversized_bit_width, sizeof(oversized_bit_width));
    EXPECT_TRUE(decoder.set_data(&oversized_bit_width_slice).is<ErrorCode::CORRUPTION>());
}

std::vector<uint8_t> make_sparse_dictionary_ids(size_t count, bool corrupt, size_t bad_row = 20) {
    faststring ids;
    RleEncoder<uint32_t> encoder(&ids, 2);
    for (size_t row = 0; row < count; ++row) {
        encoder.Put(corrupt && row == bad_row ? 3 : row % 2);
    }
    // Parquet bit-packed literal runs contain complete groups of eight values.
    for (size_t padding = count; padding % 8 != 0; ++padding) {
        encoder.Put(0);
    }
    encoder.Flush();
    std::vector<uint8_t> payload(ids.size() + 1);
    payload[0] = 2;
    memcpy(payload.data() + 1, ids.data(), ids.size());
    return payload;
}

void check_sparse_dictionary_selection(size_t count, bool corrupt, size_t stride = 21) {
    int32_t length = 0;
    auto dictionary = make_byte_array_dictionary({"a", "b"}, &length);
    ByteArrayDictDecoder decoder;
    ASSERT_TRUE(decoder.set_dict(dictionary, length, 2).ok());

    ParquetSelection selection {.total_values = count, .selected_values = 0, .ranges = {}};
    std::vector<uint32_t> expected;
    for (size_t row = 1; row < count; row += stride) {
        selection.ranges.push_back({.first = row, .count = 1});
        expected.push_back(row % 2);
    }
    selection.selected_values = expected.size();

    auto payload = make_sparse_dictionary_ids(count, corrupt);
    Slice data(payload.data(), payload.size());
    ASSERT_TRUE(decoder.set_data(&data).ok());
    CaptureDictionaryConsumer consumer;
    auto status = decoder.decode_selected_dictionary_values(selection, consumer);
    Slice replay(payload.data(), payload.size());
    ASSERT_TRUE(decoder.set_data(&replay).ok());
    std::vector<uint32_t> indices;
    auto index_status = decoder.decode_selected_dictionary_indices(selection, &indices);
    if (corrupt) {
        EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>());
        EXPECT_TRUE(index_status.is<ErrorCode::CORRUPTION>());
        return;
    }
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(index_status.ok()) << index_status.to_string();
    // The 8193rd ID is filtered in both stride fixtures, but still needs validation.
    EXPECT_EQ(consumer.consume_calls, 1);
    EXPECT_LE(decoder.retained_scratch_bytes(), 8192 * sizeof(uint32_t));
    EXPECT_EQ(consumer.indices, expected);
    EXPECT_EQ(indices, expected);
}

TEST(ParquetV2NativeDecoderTest, SparseShortGapsBatchAndValidateUnselectedIds) {
    for (size_t count : {192, 8192, 8193}) {
        SCOPED_TRACE(count);
        check_sparse_dictionary_selection(count, false);
        check_sparse_dictionary_selection(count, true);
    }
}

TEST(ParquetV2NativeDecoderTest, FragmentedLongGapsStillValidateUnselectedIds) {
    // The skipped id at row 20 must fail even if only one row per 128 survives.
    for (size_t count : {4096, 8192, 8193}) {
        SCOPED_TRACE(count);
        check_sparse_dictionary_selection(count, false, 128);
        check_sparse_dictionary_selection(count, true, 128);
    }
}

TEST(ParquetV2NativeDecoderTest, FragmentedDictionaryBoundsRetainedScratch) {
    int32_t length = 0;
    auto dictionary = make_byte_array_dictionary({"a", "b"}, &length);
    ByteArrayDictDecoder decoder;
    ASSERT_TRUE(decoder.set_dict(dictionary, length, 2).ok());
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "dict-scratch");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto charged = [&] {
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        return tracker->consumption();
    };
    const auto before = charged();
    // One fewer physical ID in the first fragment must not double the next allocation.
    for (size_t count : {8191, 8192}) {
        auto payload = make_sparse_dictionary_ids(count, false);
        Slice data(payload.data(), payload.size());
        ASSERT_TRUE(decoder.set_data(&data).ok());
        ParquetSelection selection {.total_values = count, .selected_values = 32, .ranges = {}};
        for (size_t row = 0; row < count; row += 256) {
            selection.ranges.push_back({.first = row, .count = 1});
        }
        CaptureDictionaryConsumer consumer;
        ASSERT_TRUE(decoder.decode_selected_dictionary_values(selection, consumer).ok());
        EXPECT_EQ(consumer.consume_calls, 1);
        EXPECT_EQ(consumer.indices, std::vector<uint32_t>(32, 0));
        EXPECT_LE(decoder.retained_scratch_bytes(), 8192 * sizeof(uint32_t));
        EXPECT_EQ(charged() - before, decoder.retained_scratch_bytes());
    }
    decoder.release_scratch(0);
    EXPECT_EQ(charged(), before);
}

TEST(ParquetV2NativeDecoderTest, FragmentedDictionaryReservesActualInitialBatch) {
    int32_t length = 0;
    auto dictionary = make_byte_array_dictionary({"a", "b"}, &length);
    ByteArrayDictDecoder decoder;
    ASSERT_TRUE(decoder.set_dict(dictionary, length, 2).ok());

    constexpr size_t count = 4097;
    auto payload = make_sparse_dictionary_ids(count, false);
    Slice data(payload.data(), payload.size());
    ASSERT_TRUE(decoder.set_data(&data).ok());
    ParquetSelection selection {.total_values = count, .selected_values = 0, .ranges = {}};
    for (size_t row = 1; row < count; row += 16) {
        selection.ranges.push_back({.first = row, .count = 1});
        ++selection.selected_values;
    }
    CaptureDictionaryConsumer consumer;
    ASSERT_TRUE(decoder.decode_selected_dictionary_values(selection, consumer).ok());
    EXPECT_EQ(consumer.consume_calls, 1);
    EXPECT_EQ(consumer.indices, std::vector<uint32_t>(selection.selected_values, 1));
    EXPECT_LE(decoder.retained_scratch_bytes(), count * sizeof(uint32_t));
}

TEST(ParquetV2NativeDecoderTest, FragmentedDictionaryAccountsForLiveCompactIndices) {
    int32_t length = 0;
    auto dictionary = make_byte_array_dictionary({"a", "b"}, &length);
    ByteArrayDictDecoder decoder;
    ASSERT_TRUE(decoder.set_dict(dictionary, length, 2).ok());
    constexpr size_t count = 16385;
    auto payload = make_sparse_dictionary_ids(count, false);
    Slice data(payload.data(), payload.size());
    ASSERT_TRUE(decoder.set_data(&data).ok());
    ParquetSelection selection {.total_values = count, .selected_values = 0, .ranges = {}};
    for (size_t row = 1; row < count; row += 8) {
        selection.ranges.push_back({.first = row, .count = 1});
        ++selection.selected_values;
    }
    class AccountingConsumer final : public ParquetDictionaryValueConsumer {
    public:
        explicit AccountingConsumer(MemTrackerLimiter* tracker) : tracker(tracker) {}
        Status consume_indices(const uint32_t* indices, size_t count) override {
            thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
            live_bytes = tracker->consumption();
            ++calls;
            EXPECT_TRUE(std::all_of(indices, indices + count, [](uint32_t id) { return id == 1; }));
            return Status::OK();
        }
        MemTrackerLimiter* tracker;
        int64_t live_bytes = 0;
        size_t calls = 0;
    };
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "compact-ids");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto charged = [&] {
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        return tracker->consumption();
    };
    const auto before = charged();
    AccountingConsumer consumer(tracker.get());
    ASSERT_TRUE(decoder.decode_selected_dictionary_values(selection, consumer).ok());
    EXPECT_EQ(consumer.calls, 1);
    EXPECT_EQ(consumer.live_bytes - before, (8192 + selection.selected_values) * sizeof(uint32_t));
    EXPECT_EQ(charged() - before, decoder.retained_scratch_bytes());
    decoder.release_scratch(0);
    EXPECT_EQ(charged(), before);
}

TEST(ParquetV2NativeDecoderTest, FragmentedDictionaryReusesWindowForShortTail) {
    int32_t length = 0;
    auto dictionary = make_byte_array_dictionary({"a", "b"}, &length);
    ByteArrayDictDecoder decoder;
    ASSERT_TRUE(decoder.set_dict(dictionary, length, 2).ok());
    constexpr size_t count = 8193;
    ParquetSelection selection {.total_values = count, .selected_values = 1024, .ranges = {}};
    for (size_t row = 1; row < count; row += 8) {
        selection.ranges.push_back({.first = row, .count = 1});
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "short-tail");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    class MeasuringConsumer final : public ParquetDictionaryValueConsumer {
    public:
        explicit MeasuringConsumer(MemTrackerLimiter* tracker) : tracker(tracker) {}
        Status consume_indices(const uint32_t* ids, size_t count) override {
            thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
            live_bytes = tracker->consumption();
            ++calls;
            EXPECT_TRUE(std::all_of(ids, ids + count, [](uint32_t id) { return id == 1; }));
            return Status::OK();
        }
        MemTrackerLimiter* tracker;
        int64_t live_bytes = 0;
        size_t calls = 0;
    };
    auto valid = make_sparse_dictionary_ids(count, false);
    auto invalid = make_sparse_dictionary_ids(count, true, count - 1);
    for (auto* payload : {&valid, &invalid}) {
        Slice data(payload->data(), payload->size());
        ASSERT_TRUE(decoder.set_data(&data).ok());
        MeasuringConsumer consumer(tracker.get());
        auto status = decoder.decode_selected_dictionary_values(selection, consumer);
        if (payload == &invalid) {
            EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
            EXPECT_EQ(consumer.calls, 0);
        } else {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(consumer.calls, 1);
            EXPECT_EQ(consumer.live_bytes, 8192 * sizeof(uint32_t));
        }
        EXPECT_EQ(decoder.retained_scratch_bytes(), 8192 * sizeof(uint32_t));
    }
    decoder.release_scratch(0);
}

TEST(ParquetV2NativeDecoderTest, FragmentedDictionaryPredicateUsesBoundedPhysicalWindows) {
    constexpr size_t rows = 16384;
    tparquet::ColumnChunk chunk;
    auto file = make_test_dictionary_chunk({make_sparse_dictionary_ids(rows + 1, false)}, rows + 1,
                                           &chunk, {10, 20});
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    const auto ranges = RowRanges::create_single(0, rows + 1);
    ScalarColumnReader<false, false> reader(ranges, rows + 1, chunk, nullptr, nullptr, nullptr);
    ASSERT_TRUE(reader.init(file, &field,
                            ColumnReaderOptions {.max_buf_size = file->size(),
                                                 .page_cache_file_key = {},
                                                 .enable_strict_mode = true})
                        .ok());

    std::vector<uint8_t> mask(rows, 0);
    std::vector<int32_t> expected;
    for (size_t row = 1; row < rows; row += 17) {
        mask[row] = 1;
        expected.push_back(cast_set<int32_t>(row % 2));
    }
    auto matched = ColumnInt32::create();
    IColumn::Filter matches;
    auto read = [&](std::span<const uint8_t> selection) {
        reader.reset_filter_map_index();
        FilterMap filter;
        RETURN_IF_ERROR(filter.init(selection.data(), selection.size(), false));
        size_t survivors = 0;
        size_t read_rows = 0;
        bool eof = false;
        bool direct = false;
        bool used = false;
        RETURN_IF_ERROR(reader.read_dictionary_filter(
                IColumn::Filter {1, 1}, filter, selection.size(), nullptr, nullptr, matched.get(),
                &matches, &survivors, &read_rows, &eof, &direct, &used));
        EXPECT_TRUE(used);
        EXPECT_EQ(read_rows, selection.size());
        return Status::OK();
    };
    ASSERT_TRUE(read(mask).ok());
    ASSERT_EQ(matched->size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(matched->get_element(i), expected[i]);
    }
    EXPECT_EQ(reader._chunk_reader->dictionary_decoder()->retained_scratch_bytes(),
              8192 * sizeof(uint32_t));
    ASSERT_TRUE(read(std::array<uint8_t, 1> {1}).ok());
    EXPECT_EQ(matched->get_element(expected.size()), 0);
}

void check_sparse_dictionary_decompression_aging(const std::array<bool, 3>& sparse_checks,
                                                 bool interrupt = false) {
    constexpr size_t budget = 64UL << 10;
    constexpr size_t large_rows = 20480;
    constexpr size_t page_rows = 15360;
    constexpr size_t batch_rows = 4096;
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::SNAPPY, &codec).ok());
    auto compress_page = [&](tparquet::PageHeader header, const uint8_t* input, size_t size) {
        faststring compressed;
        DORIS_CHECK(codec->compress(Slice(input, size), &compressed).ok());
        header.__set_compressed_page_size(cast_set<int32_t>(compressed.size()));
        header.__set_uncompressed_page_size(cast_set<int32_t>(size));
        return serialize_page(header, std::vector<uint8_t>(compressed.data(),
                                                           compressed.data() + compressed.size()));
    };
    std::array<int32_t, 2> dictionary {10, 20};
    tparquet::DictionaryPageHeader dict_page;
    dict_page.__set_num_values(dictionary.size());
    dict_page.__set_encoding(tparquet::Encoding::PLAIN);
    tparquet::PageHeader dict_header;
    dict_header.__set_type(tparquet::PageType::DICTIONARY_PAGE);
    dict_header.__set_dictionary_page_header(dict_page);
    auto bytes = compress_page(dict_header, reinterpret_cast<const uint8_t*>(dictionary.data()),
                               sizeof(dictionary));
    bytes.insert(bytes.begin(), 0);
    const size_t data_offset = bytes.size();
    auto append_page = [&](size_t rows) {
        faststring encoded;
        RleEncoder<uint32_t> encoder(&encoded, 32);
        for (size_t row = 0; row < rows; ++row) {
            encoder.Put(row % 2);
        }
        encoder.Flush();
        std::vector<uint8_t> payload(encoded.size() + 1, 32);
        memcpy(payload.data() + 1, encoded.data(), encoded.size());
        if (rows == page_rows) {
            EXPECT_LT(payload.size(), budget);
            EXPECT_GT(payload.size() + batch_rows * sizeof(uint32_t), budget);
        }
        tparquet::DataPageHeader page;
        page.__set_num_values(cast_set<int32_t>(rows));
        page.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
        page.__set_definition_level_encoding(tparquet::Encoding::RLE);
        page.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        tparquet::PageHeader header;
        header.__set_type(tparquet::PageType::DATA_PAGE);
        header.__set_data_page_header(page);
        auto serialized = compress_page(header, payload.data(), payload.size());
        bytes.insert(bytes.end(), serialized.begin(), serialized.end());
    };
    append_page(large_rows);
    append_page(page_rows);
    if (interrupt) {
        append_page(large_rows);
        append_page(page_rows);
    }
    append_page(page_rows);
    const size_t total = (interrupt ? 2 : 1) * large_rows + (interrupt ? 3 : 2) * page_rows;
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::SNAPPY);
    chunk.meta_data.__set_num_values(total);
    chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
    chunk.meta_data.__set_dictionary_page_offset(1);
    chunk.meta_data.__set_data_page_offset(data_offset);
    chunk.meta_data.__set_encodings(
            {tparquet::Encoding::PLAIN, tparquet::Encoding::RLE_DICTIONARY});
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    auto file = std::make_shared<NativeDecoderMemoryFileReader>(std::move(bytes));
    const auto ranges = RowRanges::create_single(0, total);
    ScalarColumnReader<false, false> reader(ranges, total, chunk, nullptr, nullptr, nullptr);
    ASSERT_TRUE(reader.init(file, &field,
                            ColumnReaderOptions {.max_buf_size = file->size(),
                                                 .page_cache_file_key = {},
                                                 .enable_strict_mode = true})
                        .ok());
    auto* chunks = reader._chunk_reader.get();
    ColumnPtr output = ColumnInt32::create();
    auto read = [&](size_t count, const uint8_t* keep, bool none) {
        reader.reset_filter_map_index();
        FilterMap filter;
        RETURN_IF_ERROR(filter.init(keep, count, none));
        size_t rows = 0;
        bool eof = false;
        RETURN_IF_ERROR(reader.read_column_data(output, field.data_type, nullptr, filter, count,
                                                &rows, &eof, false));
        EXPECT_EQ(rows, count);
        return Status::OK();
    };
    ASSERT_TRUE(read(1, nullptr, false).ok());
    ASSERT_EQ(chunks->_decompress_buf_size, 2 * budget);
    for (int check = 0; check < 3; ++check) {
        reader.release_batch_scratch(budget);
        EXPECT_FALSE(chunks->_decompress_release_pending);
    }
    ASSERT_TRUE(read(large_rows - 1, nullptr, true).ok());
    std::array<uint8_t, batch_rows> mask {};
    for (size_t row = 127; row < batch_rows; row += 128) {
        mask[row] = 1;
    }
    std::array<uint8_t, batch_rows> one_survivor {};
    // The range path still records recent skip demand, unlike a completed bounded gather.
    one_survivor[1] = 1;
    size_t kept = 0;
    if (interrupt) {
        for (int check = 0; check < 2; ++check) {
            ASSERT_TRUE(read(batch_rows, mask.data(), false).ok());
            kept += batch_rows / 128;
            reader.release_batch_scratch(budget);
            EXPECT_FALSE(chunks->_decompress_release_pending);
        }
        ASSERT_TRUE(read(page_rows - 2 * batch_rows, nullptr, true).ok());
        ASSERT_TRUE(read(2, std::array<uint8_t, 2> {0, 1}.data(), false).ok());
        ++kept;
        ASSERT_GT(chunks->_active_decompress_bytes, budget);
        reader.release_batch_scratch(budget);
        EXPECT_FALSE(chunks->_decompress_release_pending);
        ASSERT_TRUE(read(large_rows - 2, nullptr, true).ok());
    }
    for (size_t check = 0; check < sparse_checks.size(); ++check) {
        const bool sparse = sparse_checks[check];
        ASSERT_TRUE(read(batch_rows, sparse ? mask.data() : one_survivor.data(), false).ok());
        EXPECT_EQ(chunks->dictionary_decoder()->active_scratch_bytes(),
                  sparse ? 0 : (batch_rows - 2) * sizeof(uint32_t));
        kept += sparse ? batch_rows / 128 : 1;
        reader.release_batch_scratch(budget);
        EXPECT_EQ(chunks->_decompress_release_pending, check == sparse_checks.size() - 1);
        EXPECT_EQ(chunks->_decompress_buf_size, 2 * budget);
    }
    ASSERT_TRUE(read(page_rows - 3 * batch_rows, nullptr, true).ok());
    EXPECT_EQ(chunks->_decompress_buf_size, 0);
    ASSERT_TRUE(read(1, nullptr, false).ok());
    EXPECT_EQ(chunks->_decompress_buf_size, budget);
    const auto& values = assert_cast<const ColumnInt32&>(*output);
    ASSERT_EQ(values.size(), 2 + kept);
    EXPECT_EQ(values.get_element(0), 10);
    EXPECT_EQ(values.get_element(values.size() - 1), 10);
    for (size_t i = 1; i + 1 < values.size(); ++i) {
        EXPECT_EQ(values.get_element(i), 20);
    }
}

TEST(ParquetV2NativeDecoderTest, SparseDictionaryAllowsOversizedDecompressionBufferToAge) {
    check_sparse_dictionary_decompression_aging({true, true, true});
}

TEST(ParquetV2NativeDecoderTest, MixedDictionaryBatchesAgeOversizedDecompressionBuffer) {
    for (bool sparse_first : {false, true}) {
        SCOPED_TRACE(sparse_first);
        check_sparse_dictionary_decompression_aging({sparse_first, !sparse_first, sparse_first});
    }
}

TEST(ParquetV2NativeDecoderTest, LargePageRestartsDictionaryDecompressionAging) {
    check_sparse_dictionary_decompression_aging({true, true, true}, true);
}

TEST(ParquetV2NativeDecoderTest, NullableDictionaryChecksLaterWindowBeforeCommittingRows) {
    constexpr size_t rows = 32768;
    faststring levels;
    RleEncoder<uint32_t> encoder(&levels, 1);
    std::vector<uint8_t> mask(rows, 0);
    for (size_t i = 0; i < rows; ++i) {
        encoder.Put(i % 2 == 0);
    }
    // Keep a value and its neighboring NULL. Select ID 0 in window one and ID 1 in window two.
    for (size_t i = 0; i < rows; i += 256) {
        const size_t first = i < rows / 2 ? i : i + 2;
        mask[first] = mask[first + 1] = 1;
    }
    encoder.Flush();
    for (bool corrupt : {false, true}) {
        SCOPED_TRACE(corrupt);
        std::vector<uint8_t> page(4);
        encode_fixed32_le(page.data(), cast_set<uint32_t>(levels.size()));
        page.insert(page.end(), levels.data(), levels.data() + levels.size());
        auto ids = make_sparse_dictionary_ids(rows / 2, corrupt, 8209);
        page.insert(page.end(), ids.begin(), ids.end());
        tparquet::ColumnChunk chunk;
        auto file = make_test_dictionary_chunk({page}, rows, &chunk, {10, 20});
        NativeFieldSchema field;
        field.physical_type = tparquet::Type::INT32;
        field.definition_level = 1;
        field.data_type = make_nullable(std::make_shared<DataTypeInt32>());
        field.parquet_schema.__set_type(tparquet::Type::INT32);
        field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::OPTIONAL);
        const auto ranges = RowRanges::create_single(0, rows);
        ScalarColumnReader<false, false> reader(ranges, rows, chunk, nullptr, nullptr, nullptr);
        ASSERT_TRUE(reader.init(file, &field,
                                ColumnReaderOptions {.max_buf_size = file->size(),
                                                     .page_cache_file_key = {},
                                                     .enable_strict_mode = true})
                            .ok());
        FilterMap filter;
        ASSERT_TRUE(filter.init(mask.data(), mask.size(), false).ok());
        auto prefix = field.data_type->create_column();
        prefix->insert_default();
        ColumnPtr output = std::move(prefix);
        size_t read = 0;
        bool eof = false;
        auto status = reader.read_column_data(output, field.data_type, nullptr, filter, rows, &read,
                                              &eof, false);
        const auto& column = assert_cast<const ColumnNullable&>(*output);
        const auto& values = assert_cast<const ColumnInt32&>(column.get_nested_column());
        const auto& stats = reader._chunk_reader->chunk_statistics();
        EXPECT_EQ(stats.hybrid_selection_batches, 1);
        EXPECT_EQ(stats.hybrid_selection_ranges, 128);
        EXPECT_EQ(stats.hybrid_selection_null_fallback_batches, 0);
        if (corrupt) {
            ASSERT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
            // ID 8209 is in a filtered gap, in the second 8192-ID window.
            EXPECT_NE(status.to_string().find("row 16418 "), std::string::npos) << status;
            EXPECT_EQ(values.size(), 1);
            EXPECT_EQ(column.get_null_map_data().size(), 1);
            EXPECT_TRUE(column.is_null_at(0));
        } else {
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(read, rows);
            ASSERT_EQ(values.size(), 257);
            ASSERT_EQ(column.get_null_map_data().size(), 257);
            EXPECT_TRUE(column.is_null_at(0));
            for (size_t i = 1; i < values.size(); i += 2) {
                EXPECT_EQ(values.get_element(i), i <= 128 ? 10 : 20);
                EXPECT_FALSE(column.is_null_at(i));
                EXPECT_TRUE(column.is_null_at(i + 1));
            }
        }
    }
}

TEST(ParquetV2NativeDecoderTest, FragmentedDictionaryCarriesRangesAndValidatesEmptyWindows) {
    int32_t length = 0;
    auto dictionary = make_byte_array_dictionary({"a", "b"}, &length);
    ByteArrayDictDecoder decoder;
    ASSERT_TRUE(decoder.set_dict(dictionary, length, 2).ok());
    constexpr size_t count = 3 * 8192 + 1;
    ParquetSelection selection {.total_values = count, .selected_values = 0, .ranges = {}};
    std::vector<uint32_t> expected;
    for (size_t row = 1; row < 8188; row += 63) {
        selection.ranges.push_back({.first = row, .count = 1});
        expected.push_back(row % 2);
    }
    selection.ranges.push_back({.first = 8188, .count = 8});
    for (size_t row = 8188; row < 8196; ++row) {
        expected.push_back(row % 2);
    }
    selection.ranges.push_back({.first = count - 1, .count = 1});
    expected.push_back(0);
    selection.selected_values = expected.size();
    // Exercise the second half of a crossing range, an entirely rejected window and success.
    for (size_t bad_row : {size_t {8193}, size_t {16401}, count}) {
        SCOPED_TRACE(bad_row);
        auto payload = make_sparse_dictionary_ids(count, bad_row < count, bad_row);
        Slice data(payload.data(), payload.size());
        ASSERT_TRUE(decoder.set_data(&data).ok());
        CaptureDictionaryConsumer consumer;
        auto status = decoder.decode_selected_dictionary_values(selection, consumer);
        ASSERT_TRUE(decoder.set_data(&data).ok());
        std::vector<uint32_t> ids(expected.size());
        auto index_status = decoder.decode_selected_dictionary_indices_into(selection, ids, 7);
        EXPECT_LE(decoder.retained_scratch_bytes(), 8192 * sizeof(uint32_t));
        if (bad_row < count) {
            ASSERT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
            ASSERT_TRUE(index_status.is<ErrorCode::CORRUPTION>()) << index_status;
            EXPECT_EQ(consumer.consume_calls, 0);
            EXPECT_NE(status.to_string().find("row " + std::to_string(bad_row) + " "),
                      std::string::npos)
                    << status;
            EXPECT_NE(index_status.to_string().find("row " + std::to_string(bad_row + 7) + " "),
                      std::string::npos)
                    << index_status;
        } else {
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_TRUE(index_status.ok()) << index_status;
            EXPECT_EQ(consumer.consume_calls, 1);
            EXPECT_EQ(consumer.indices, expected);
            EXPECT_EQ(ids, expected);
        }
    }
}

TEST(ParquetV2NativeDecoderTest, ByteArrayDictionaryBoundsEntryCountBeforeReserve) {
    auto dictionary = make_unique_buffer<uint8_t>(1);
    dictionary.get()[0] = 0;
    ByteArrayDictDecoder decoder;
    EXPECT_TRUE(decoder.set_dict(dictionary, 1, std::numeric_limits<int32_t>::max())
                        .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, LegacyConvertedTimestampsRemainUtcAdjusted) {
    TimezoneUtils::load_timezones_to_cache();
    for (const auto converted_type :
         {tparquet::ConvertedType::TIMESTAMP_MILLIS, tparquet::ConvertedType::TIMESTAMP_MICROS}) {
        NativeFieldSchema field;
        field.physical_type = tparquet::Type::INT64;
        field.parquet_schema.__set_converted_type(converted_type);
        ParquetDecodeContext context;
        ASSERT_TRUE(init_decode_context_for_test(field, nullptr, &context).ok());
        EXPECT_EQ(context.logical_type, ParquetLogicalType::TIMESTAMP);
        EXPECT_TRUE(context.timestamp_is_adjusted_to_utc);

        cctz::time_zone shanghai;
        ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone("Asia/Shanghai", shanghai));
        ASSERT_TRUE(init_decode_context_for_test(field, &shanghai, &context).ok());
        int64_t epoch = 0;
        Slice epoch_slice(reinterpret_cast<uint8_t*>(&epoch), sizeof(epoch));
        std::unique_ptr<Decoder> decoder;
        ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::INT64, tparquet::Encoding::PLAIN, decoder)
                            .ok());
        decoder->set_type_length(sizeof(epoch));
        ASSERT_TRUE(decoder->set_data(&epoch_slice).ok());
        ParquetMaterializationState state;
        DataTypeDateTimeV2 type(0);
        auto column = type.create_column();
        ASSERT_TRUE(type.get_serde()
                            ->read_column_from_parquet(*column, *decoder, context, 1, state)
                            .ok());
        EXPECT_EQ(type.to_string(*column, 0), "1970-01-01 08:00:00");
    }
}

TEST(ParquetV2NativeDecoderTest, GeospatialByteArrayAnnotationsDecodeAsRawBytes) {
    const std::string wkb(
            "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@", 21);
    for (const bool geometry : {true, false}) {
        tparquet::LogicalType logical;
        if (geometry) {
            logical.__set_GEOMETRY(tparquet::GeometryType());
        } else {
            logical.__set_GEOGRAPHY(tparquet::GeographyType());
        }

        NativeFieldSchema field;
        field.name = geometry ? "geometry" : "geography";
        field.physical_type = tparquet::Type::BYTE_ARRAY;
        field.parquet_schema.__set_logicalType(logical);
        ParquetDecodeContext context;
        ASSERT_TRUE(init_decode_context_for_test(field, nullptr, &context).ok());
        EXPECT_EQ(context.physical_type, ParquetPhysicalType::BYTE_ARRAY);
        EXPECT_EQ(context.logical_type, ParquetLogicalType::NONE);

        DataTypeSpatial type(geometry ? TYPE_GEOMETRY : TYPE_GEOGRAPHY);
        auto plain_column = type.create_column();
        auto encoded = encode_plain_byte_arrays({wkb});
        Slice plain_slice(encoded.data(), encoded.size());
        std::unique_ptr<Decoder> plain_decoder;
        ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY, tparquet::Encoding::PLAIN,
                                         plain_decoder)
                            .ok());
        ASSERT_TRUE(plain_decoder->set_data(&plain_slice).ok());
        ParquetMaterializationState plain_state;
        ASSERT_TRUE(type.get_serde()
                            ->read_column_from_parquet(*plain_column, *plain_decoder, context, 1,
                                                       plain_state)
                            .ok());
        ASSERT_EQ(plain_column->size(), 1);
        EXPECT_EQ(plain_column->get_data_at(0).to_string_view(), wkb);

        int32_t dictionary_length = 0;
        auto dictionary = make_byte_array_dictionary({wkb, "unused"}, &dictionary_length);
        ByteArrayDictDecoder dictionary_decoder;
        ASSERT_TRUE(dictionary_decoder.set_dict(dictionary, dictionary_length, 2).ok());
        char dictionary_index[] = {1, 2, 0};
        Slice dictionary_slice(dictionary_index, sizeof(dictionary_index));
        ASSERT_TRUE(dictionary_decoder.set_data(&dictionary_slice).ok());
        context.encoding = ParquetValueEncoding::DICTIONARY;
        auto dictionary_column = type.create_column();
        ParquetMaterializationState dictionary_state;
        ASSERT_TRUE(type.get_serde()
                            ->read_column_from_parquet(*dictionary_column, dictionary_decoder,
                                                       context, 1, dictionary_state)
                            .ok());
        ASSERT_EQ(dictionary_column->size(), 1);
        EXPECT_EQ(dictionary_column->get_data_at(0).to_string_view(), wkb);

        field.physical_type = tparquet::Type::INT32;
        EXPECT_TRUE(
                init_decode_context_for_test(field, nullptr, &context).is<ErrorCode::CORRUPTION>());
    }
}

TEST(ParquetV2NativeDecoderTest, GeospatialMaterializationRejectsInvalidSelectedWkb) {
    for (const auto primitive : {TYPE_GEOMETRY, TYPE_GEOGRAPHY}) {
        tparquet::LogicalType logical;
        if (primitive == TYPE_GEOMETRY) {
            logical.__set_GEOMETRY(tparquet::GeometryType());
        } else {
            logical.__set_GEOGRAPHY(tparquet::GeographyType());
        }
        NativeFieldSchema field;
        field.name = "spatial";
        field.physical_type = tparquet::Type::BYTE_ARRAY;
        field.parquet_schema.__set_logicalType(logical);
        ParquetDecodeContext context;
        ASSERT_TRUE(init_decode_context_for_test(field, nullptr, &context).ok());
        DataTypeSpatial type(primitive);
        auto column = type.create_column();
        auto encoded = encode_plain_byte_arrays({"broken"});
        Slice slice(encoded.data(), encoded.size());
        std::unique_ptr<Decoder> decoder;
        ASSERT_TRUE(
                Decoder::get_decoder(tparquet::Type::BYTE_ARRAY, tparquet::Encoding::PLAIN, decoder)
                        .ok());
        ASSERT_TRUE(decoder->set_data(&slice).ok());
        ParquetMaterializationState state;
        const auto status =
                type.get_serde()->read_column_from_parquet(*column, *decoder, context, 1, state);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Invalid WKB"), std::string::npos);
    }
}

TEST(ParquetV2NativeDecoderTest, GeospatialDictionaryRejectsSelectedInvalidWkb) {
    NativeFieldSchema field;
    field.name = "geometry";
    field.physical_type = tparquet::Type::BYTE_ARRAY;
    tparquet::LogicalType logical;
    logical.__set_GEOMETRY(tparquet::GeometryType());
    field.parquet_schema.__set_logicalType(logical);
    ParquetDecodeContext context;
    ASSERT_TRUE(init_decode_context_for_test(field, nullptr, &context).ok());
    context.encoding = ParquetValueEncoding::DICTIONARY;
    int32_t dictionary_length = 0;
    auto dictionary = make_byte_array_dictionary({"unused", "broken"}, &dictionary_length);
    ByteArrayDictDecoder decoder;
    ASSERT_TRUE(decoder.set_dict(dictionary, dictionary_length, 2).ok());
    char index[] = {1, 2, 1};
    Slice slice(index, sizeof(index));
    ASSERT_TRUE(decoder.set_data(&slice).ok());
    DataTypeSpatial type(TYPE_GEOMETRY);
    auto column = type.create_column();
    ParquetMaterializationState state;
    const auto status =
            type.get_serde()->read_column_from_parquet(*column, decoder, context, 1, state);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Invalid WKB"), std::string::npos);
}

TEST(ParquetV2NativeDecoderTest, InvalidLogicalPhysicalPairsFailBeforeDecode) {
    auto invalid = [](tparquet::Type::type physical, const tparquet::LogicalType& logical) {
        NativeFieldSchema field;
        field.name = "bad";
        field.physical_type = physical;
        field.parquet_schema.__set_logicalType(logical);
        ParquetDecodeContext context;
        return init_decode_context_for_test(field, nullptr, &context);
    };

    tparquet::LogicalType date;
    date.__set_DATE(tparquet::DateType());
    EXPECT_FALSE(invalid(tparquet::Type::BOOLEAN, date).ok());

    tparquet::LogicalType timestamp;
    timestamp.__set_TIMESTAMP(tparquet::TimestampType());
    timestamp.TIMESTAMP.__set_unit(tparquet::TimeUnit());
    timestamp.TIMESTAMP.unit.__set_MICROS(tparquet::MicroSeconds());
    EXPECT_FALSE(invalid(tparquet::Type::INT32, timestamp).ok());

    tparquet::LogicalType integer;
    integer.__set_INTEGER(tparquet::IntType());
    integer.INTEGER.__set_bitWidth(64);
    integer.INTEGER.__set_isSigned(true);
    EXPECT_FALSE(invalid(tparquet::Type::INT32, integer).ok());

    tparquet::LogicalType string;
    string.__set_STRING(tparquet::StringType());
    EXPECT_FALSE(invalid(tparquet::Type::INT32, string).ok());

    tparquet::LogicalType uuid;
    uuid.__set_UUID(tparquet::UUIDType());
    EXPECT_FALSE(invalid(tparquet::Type::BYTE_ARRAY, uuid).ok());

    auto invalid_converted = [](tparquet::Type::type physical,
                                tparquet::ConvertedType::type converted, int type_length = -1,
                                int precision = -1, int scale = -1) {
        NativeFieldSchema field;
        field.name = "bad";
        field.physical_type = physical;
        field.parquet_schema.__set_converted_type(converted);
        if (type_length >= 0) {
            field.parquet_schema.__set_type_length(type_length);
        }
        if (precision >= 0) {
            field.parquet_schema.__set_precision(precision);
        }
        if (scale >= 0) {
            field.parquet_schema.__set_scale(scale);
        }
        ParquetDecodeContext context;
        return init_decode_context_for_test(field, nullptr, &context);
    };
    EXPECT_FALSE(invalid_converted(tparquet::Type::INT32, tparquet::ConvertedType::UTF8).ok());
    EXPECT_FALSE(
            invalid_converted(tparquet::Type::INT32, tparquet::ConvertedType::TIME_MICROS).ok());
    EXPECT_FALSE(invalid_converted(tparquet::Type::INT32, tparquet::ConvertedType::UINT_64).ok());
    EXPECT_FALSE(invalid_converted(tparquet::Type::FIXED_LEN_BYTE_ARRAY,
                                   tparquet::ConvertedType::INTERVAL, 8)
                         .ok());
    EXPECT_FALSE(
            invalid_converted(tparquet::Type::INT32, tparquet::ConvertedType::DECIMAL, -1, 10, 2)
                    .ok());

    NativeFieldSchema fixed;
    fixed.name = "fixed";
    fixed.physical_type = tparquet::Type::FIXED_LEN_BYTE_ARRAY;
    ParquetDecodeContext context;
    EXPECT_FALSE(init_decode_context_for_test(fixed, nullptr, &context).ok());
    fixed.parquet_schema.__set_type_length(4);
    EXPECT_TRUE(init_decode_context_for_test(fixed, nullptr, &context).ok());
}

TEST(ParquetV2NativeDecoderTest, NonStrictLegacyTimestampsKeepDefaultOnOverflow) {
    DataTypePtr datetime_type = make_nullable(std::make_shared<DataTypeDateTimeV2>(6));
    NativeFieldSchema int96_field;
    int96_field.physical_type = tparquet::Type::INT96;
    EXPECT_TRUE(preserves_timestamp_conversion_default_for_test(int96_field, datetime_type, false));
    EXPECT_FALSE(preserves_timestamp_conversion_default_for_test(int96_field, datetime_type, true));

    NativeFieldSchema utc_field;
    utc_field.physical_type = tparquet::Type::INT64;
    utc_field.parquet_schema.__set_logicalType(tparquet::LogicalType());
    utc_field.parquet_schema.logicalType.__set_TIMESTAMP(tparquet::TimestampType());
    utc_field.parquet_schema.logicalType.TIMESTAMP.__set_isAdjustedToUTC(true);
    EXPECT_TRUE(preserves_timestamp_conversion_default_for_test(utc_field, datetime_type, false));

    NativeFieldSchema converted_utc_field;
    converted_utc_field.physical_type = tparquet::Type::INT64;
    converted_utc_field.parquet_schema.__set_converted_type(
            tparquet::ConvertedType::TIMESTAMP_MICROS);
    EXPECT_TRUE(preserves_timestamp_conversion_default_for_test(converted_utc_field, datetime_type,
                                                                false));

    NativeFieldSchema local_field = utc_field;
    local_field.parquet_schema.logicalType.TIMESTAMP.__set_isAdjustedToUTC(false);
    EXPECT_FALSE(
            preserves_timestamp_conversion_default_for_test(local_field, datetime_type, false));

    NativeFieldSchema integer_field;
    integer_field.physical_type = tparquet::Type::INT64;
    EXPECT_FALSE(preserves_timestamp_conversion_default_for_test(
            integer_field, make_nullable(std::make_shared<DataTypeInt64>()), false));
}

TEST(ParquetV2NativeDecoderTest, FastInt96NormalizesLegacyOutOfDayNanos) {
    EXPECT_TRUE(materialize_plain_int96({{-1, 2440588}}).ok());
    EXPECT_TRUE(materialize_plain_int96({{86400000000000LL, 2440588}}).ok());
    EXPECT_TRUE(materialize_plain_int96({{0, 2440588}, {-1, 2440588}}, {0, 1}).ok());
}

TEST(ParquetV2NativeDecoderTest, NonStrictLocalTimestampDefaultsBecomeNull) {
    DataTypePtr datetime_type = make_nullable(std::make_shared<DataTypeDateTimeV2>(6));
    NativeFieldSchema local_field;
    local_field.physical_type = tparquet::Type::INT64;
    local_field.parquet_schema.__set_logicalType(tparquet::LogicalType());
    local_field.parquet_schema.logicalType.__set_TIMESTAMP(tparquet::TimestampType());
    local_field.parquet_schema.logicalType.TIMESTAMP.__set_isAdjustedToUTC(false);

    DataTypeDateTimeV2 type(6);
    auto column = type.create_column();
    const uint64_t invalid_datetime = 0;
    column->insert_data(reinterpret_cast<const char*>(&invalid_datetime), sizeof(invalid_datetime));
    IColumn::Filter null_map;
    null_map.resize_fill(1, 0);
    mark_local_timestamp_defaults_for_test(local_field, datetime_type, false, *column, &null_map,
                                           0);
    EXPECT_EQ(null_map[0], 1);

    null_map[0] = 0;
    local_field.parquet_schema.logicalType.TIMESTAMP.__set_isAdjustedToUTC(true);
    mark_local_timestamp_defaults_for_test(local_field, datetime_type, false, *column, &null_map,
                                           0);
    EXPECT_EQ(null_map[0], 0);
}

TEST(ParquetV2NativeDecoderTest, SparsePlainAndBooleanDecodeOnceAndPreserveCursor) {
    const ParquetSelection selection {
            .total_values = 7,
            .selected_values = 3,
            .ranges = {{.first = 1, .count = 2}, {.first = 6, .count = 1}}};

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::PLAIN, decoder).ok());
    decoder->set_type_length(sizeof(int32_t));
    std::vector<int32_t> integers {10, 11, 12, 13, 14, 15, 16, 17};
    Slice integer_slice(reinterpret_cast<const uint8_t*>(integers.data()),
                        integers.size() * sizeof(int32_t));
    ASSERT_TRUE(decoder->set_data(&integer_slice).ok());
    CaptureFixedConsumer selected_integers;
    ASSERT_TRUE(decoder->decode_selected_fixed_values(selection, selected_integers).ok());
    EXPECT_EQ(selected_integers.values<int32_t>(), std::vector<int32_t>({11, 12, 16}));
    CaptureFixedConsumer trailing_integer;
    ASSERT_TRUE(decoder->decode_fixed_values(1, trailing_integer).ok());
    EXPECT_EQ(trailing_integer.values<int32_t>(), std::vector<int32_t>({17}));

    const std::vector<std::string> strings {"zero", "one",  "two", "three",
                                            "four", "five", "six", "seven"};
    auto encoded_strings = encode_plain_byte_arrays(strings);
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY, tparquet::Encoding::PLAIN, decoder)
                        .ok());
    Slice string_slice(encoded_strings.data(), encoded_strings.size());
    ASSERT_TRUE(decoder->set_data(&string_slice).ok());
    CaptureBinaryConsumer selected_strings;
    ASSERT_TRUE(decoder->decode_selected_binary_values(selection, selected_strings).ok());
    ASSERT_EQ(selected_strings.refs.size(), 3);
    EXPECT_EQ(selected_strings.refs[0].to_string_view(), "one");
    EXPECT_EQ(selected_strings.refs[1].to_string_view(), "two");
    EXPECT_EQ(selected_strings.refs[2].to_string_view(), "six");
    CaptureBinaryConsumer trailing_string;
    ASSERT_TRUE(decoder->decode_binary_values(1, trailing_string).ok());
    ASSERT_EQ(trailing_string.refs.size(), 1);
    EXPECT_EQ(trailing_string.refs[0].to_string_view(), "seven");

    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::BOOLEAN, tparquet::Encoding::PLAIN, decoder).ok());
    char booleans[] = {static_cast<char>(0b10001101)};
    Slice boolean_slice(booleans, sizeof(booleans));
    ASSERT_TRUE(decoder->set_data(&boolean_slice).ok());
    CaptureFixedConsumer selected_booleans;
    ASSERT_TRUE(decoder->decode_selected_fixed_values(selection, selected_booleans).ok());
    EXPECT_EQ(selected_booleans.values<uint8_t>(), std::vector<uint8_t>({0, 1, 0}));
    CaptureFixedConsumer trailing_boolean;
    ASSERT_TRUE(decoder->decode_fixed_values(1, trailing_boolean).ok());
    EXPECT_EQ(trailing_boolean.values<uint8_t>(), std::vector<uint8_t>({1}));

    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::BOOLEAN, tparquet::Encoding::RLE, decoder).ok());
    char rle_booleans[] = {0x02, 0x00, 0x00, 0x00, 0x03, static_cast<char>(0x8D)};
    Slice rle_boolean_slice(rle_booleans, sizeof(rle_booleans));
    ASSERT_TRUE(decoder->set_data(&rle_boolean_slice).ok());
    CaptureFixedConsumer selected_rle_booleans;
    ASSERT_TRUE(decoder->decode_selected_fixed_values(selection, selected_rle_booleans).ok());
    EXPECT_EQ(selected_rle_booleans.values<uint8_t>(), std::vector<uint8_t>({0, 1, 0}));
    CaptureFixedConsumer trailing_rle_boolean;
    ASSERT_TRUE(decoder->decode_fixed_values(1, trailing_rle_boolean).ok());
    EXPECT_EQ(trailing_rle_boolean.values<uint8_t>(), std::vector<uint8_t>({1}));
}

TEST(ParquetV2NativeDecoderTest, PlainByteArrayPublishesOffsetsAndCoalescedSelectionSpans) {
    const std::vector<std::string> strings {"zero", "one",  "two", "three",
                                            "four", "five", "six", "seven"};
    auto encoded = encode_plain_byte_arrays(strings);
    Slice slice(encoded.data(), encoded.size());
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY, tparquet::Encoding::PLAIN, decoder)
                        .ok());
    ASSERT_TRUE(decoder->set_data(&slice).ok());

    const ParquetSelection selection {
            .total_values = 7,
            .selected_values = 4,
            .ranges = {{.first = 1, .count = 2}, {.first = 5, .count = 2}}};
    CapturePlainBinaryLayoutConsumer consumer;
    ASSERT_TRUE(decoder->decode_selected_binary_values(selection, consumer).ok());
    EXPECT_FALSE(consumer.legacy_consume_called);
    EXPECT_EQ(consumer.output_offsets, std::vector<uint32_t>({0, 3, 6, 10, 13}));
    ASSERT_EQ(consumer.source_offsets.size(), selection.selected_values);
    EXPECT_EQ(std::string_view(consumer.base + consumer.source_offsets[0], 3), "one");
    EXPECT_EQ(std::string_view(consumer.base + consumer.source_offsets[1], 3), "two");
    EXPECT_EQ(std::string_view(consumer.base + consumer.source_offsets[2], 4), "five");
    EXPECT_EQ(std::string_view(consumer.base + consumer.source_offsets[3], 3), "six");
    ASSERT_EQ(consumer.spans.size(), 2);
    EXPECT_EQ(consumer.spans[0].first, 0);
    EXPECT_EQ(consumer.spans[0].count, 2);
    EXPECT_EQ(consumer.spans[1].first, 2);
    EXPECT_EQ(consumer.spans[1].count, 2);

    CaptureBinaryConsumer trailing;
    ASSERT_TRUE(decoder->decode_binary_values(1, trailing).ok());
    ASSERT_EQ(trailing.refs.size(), 1);
    EXPECT_EQ(trailing.refs[0].to_string_view(), "seven");
}

TEST(ParquetV2NativeDecoderTest, SparsePlainFixedDecodeDoesNotRetainGatherBuffer) {
    constexpr size_t value_count = 1UL << 18;
    std::vector<int32_t> integers(value_count);
    std::iota(integers.begin(), integers.end(), 0);
    Slice integer_slice(reinterpret_cast<const uint8_t*>(integers.data()),
                        integers.size() * sizeof(int32_t));

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::PLAIN, decoder).ok());
    decoder->set_type_length(sizeof(int32_t));
    ASSERT_TRUE(decoder->set_data(&integer_slice).ok());
    const ParquetSelection selection {
            .total_values = value_count,
            .selected_values = 2,
            .ranges = {{.first = 1, .count = 1}, {.first = value_count - 1, .count = 1}}};
    CaptureFixedConsumer selected_integers;
    ASSERT_TRUE(decoder->decode_selected_fixed_values(selection, selected_integers).ok());
    EXPECT_EQ(selected_integers.values<int32_t>(),
              std::vector<int32_t>({1, static_cast<int32_t>(value_count - 1)}));
    // Sparse PLAIN spans can be consumed directly from the encoded page. Retaining a gather buffer
    // makes a highly selective batch allocate in proportion to its selected width for no benefit.
    EXPECT_EQ(decoder->retained_scratch_bytes(), 0);
}

TEST(ParquetV2NativeDecoderTest, FixedPlainLargeSkipCannotWrapPageOffset) {
    std::vector<int64_t> values {11, 22};
    Slice slice(reinterpret_cast<const uint8_t*>(values.data()), values.size() * sizeof(int64_t));
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::INT64, tparquet::Encoding::PLAIN, decoder).ok());
    decoder->set_type_length(sizeof(int64_t));
    ASSERT_TRUE(decoder->set_data(&slice).ok());
    EXPECT_FALSE(decoder->skip_values(536870913).ok());
    CaptureFixedConsumer consumer;
    ASSERT_TRUE(decoder->decode_fixed_values(1, consumer).ok());
    EXPECT_EQ(consumer.values<int64_t>(), std::vector<int64_t>({11}));
}

TEST(ParquetV2NativeDecoderTest, PlainAndBooleanRleExposeRawValuesAndPreserveCursor) {
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::PLAIN, decoder).ok());
    decoder->set_type_length(sizeof(int32_t));
    std::vector<int32_t> integers {11, 22, 33};
    Slice integer_slice(reinterpret_cast<const uint8_t*>(integers.data()),
                        integers.size() * sizeof(int32_t));
    ASSERT_TRUE(decoder->set_data(&integer_slice).ok());
    ASSERT_TRUE(decoder->skip_values(1).ok());
    CaptureFixedConsumer integer_consumer;
    ASSERT_TRUE(decoder->decode_fixed_values(2, integer_consumer).ok());
    EXPECT_EQ(integer_consumer.values<int32_t>(), std::vector<int32_t>({22, 33}));

    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::BOOLEAN, tparquet::Encoding::PLAIN, decoder).ok());
    char plain_boolean[] = {static_cast<char>(0b10001101)};
    Slice plain_boolean_slice(plain_boolean, sizeof(plain_boolean));
    ASSERT_TRUE(decoder->set_data(&plain_boolean_slice).ok());
    CaptureFixedConsumer plain_boolean_consumer;
    ASSERT_TRUE(decoder->decode_fixed_values(8, plain_boolean_consumer).ok());
    EXPECT_EQ(plain_boolean_consumer.values<uint8_t>(),
              std::vector<uint8_t>({1, 0, 1, 1, 0, 0, 0, 1}));

    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::BOOLEAN, tparquet::Encoding::RLE, decoder).ok());
    char rle_boolean[] = {0x02, 0x00, 0x00, 0x00, 0x03, static_cast<char>(0x8D)};
    Slice rle_boolean_slice(rle_boolean, sizeof(rle_boolean));
    ASSERT_TRUE(decoder->set_data(&rle_boolean_slice).ok());
    ASSERT_TRUE(decoder->skip_values(3).ok());
    CaptureFixedConsumer rle_boolean_consumer;
    ASSERT_TRUE(decoder->decode_fixed_values(5, rle_boolean_consumer).ok());
    EXPECT_EQ(rle_boolean_consumer.values<uint8_t>(), std::vector<uint8_t>({1, 0, 0, 0, 1}));
}

TEST(ParquetV2NativeDecoderTest, DeltaEncodingsExposeValuesAfterSkip) {
    const std::vector<int32_t> integers {100, 101, 99, 1000};
    auto int_descriptor = descriptor(::parquet::Type::INT32);
    auto int_encoder = ::parquet::MakeTypedEncoder<::parquet::Int32Type>(
            ::parquet::Encoding::DELTA_BINARY_PACKED, false, int_descriptor.get());
    int_encoder->Put(integers.data(), static_cast<int>(integers.size()));
    auto int_buffer = int_encoder->FlushValues();

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::DELTA_BINARY_PACKED,
                                     decoder)
                        .ok());
    decoder->set_type_length(sizeof(int32_t));
    Slice int_slice(int_buffer->data(), int_buffer->size());
    ASSERT_TRUE(decoder->set_data(&int_slice).ok());
    CaptureFixedConsumer first_integer;
    ASSERT_TRUE(decoder->decode_fixed_values(1, first_integer).ok());
    ASSERT_TRUE(decoder->skip_values(1).ok());
    CaptureFixedConsumer remaining_integers;
    ASSERT_TRUE(decoder->decode_fixed_values(2, remaining_integers).ok());
    EXPECT_EQ(first_integer.values<int32_t>(), std::vector<int32_t>({100}));
    EXPECT_EQ(remaining_integers.values<int32_t>(), std::vector<int32_t>({99, 1000}));

    const std::vector<std::string> strings {"prefix-a", "prefix-b", "other", "other-tail"};
    std::vector<::parquet::ByteArray> byte_arrays;
    byte_arrays.reserve(strings.size());
    for (const auto& value : strings) {
        byte_arrays.emplace_back(static_cast<uint32_t>(value.size()),
                                 reinterpret_cast<const uint8_t*>(value.data()));
    }
    auto byte_descriptor = descriptor(::parquet::Type::BYTE_ARRAY);
    for (const auto encoding :
         {::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY, ::parquet::Encoding::DELTA_BYTE_ARRAY}) {
        auto encoder = ::parquet::MakeTypedEncoder<::parquet::ByteArrayType>(encoding, false,
                                                                             byte_descriptor.get());
        encoder->Put(byte_arrays.data(), static_cast<int>(byte_arrays.size()));
        auto buffer = encoder->FlushValues();
        ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY,
                                         encoding == ::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY
                                                 ? tparquet::Encoding::DELTA_LENGTH_BYTE_ARRAY
                                                 : tparquet::Encoding::DELTA_BYTE_ARRAY,
                                         decoder)
                            .ok());
        Slice slice(buffer->data(), buffer->size());
        ASSERT_TRUE(decoder->set_data(&slice).ok());
        ASSERT_TRUE(decoder->skip_values(1).ok());
        CaptureBinaryConsumer consumer;
        ASSERT_TRUE(decoder->decode_binary_values(3, consumer).ok());
        ASSERT_EQ(consumer.refs.size(), 3);
        EXPECT_EQ(consumer.refs[0].to_string_view(), "prefix-b");
        EXPECT_EQ(consumer.refs[1].to_string_view(), "other");
        EXPECT_EQ(consumer.refs[2].to_string_view(), "other-tail");
    }
}

TEST(ParquetV2NativeDecoderTest, DeltaBinaryPackedRejectsNonIntegralBlockGeometry) {
    std::vector<uint8_t> encoded(32);
    uint8_t* cursor = encoded.data();
    cursor = encode_varint32(cursor, 3200);
    cursor = encode_varint32(cursor, 33);
    cursor = encode_varint32(cursor, 1);
    cursor = encode_varint32(cursor, 0);
    encoded.resize(cursor - encoded.data());

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::DELTA_BINARY_PACKED,
                                     decoder)
                        .ok());
    decoder->set_expected_values(1);
    Slice slice(encoded.data(), encoded.size());
    EXPECT_FALSE(decoder->set_data(&slice).ok());
}

TEST(ParquetV2NativeDecoderTest, SparseStatefulEncodingsBatchDecodeAndCompact) {
    const ParquetSelection selection {
            .total_values = 3,
            .selected_values = 2,
            .ranges = {{.first = 0, .count = 1}, {.first = 2, .count = 1}}};
    const std::vector<int32_t> integers {100, 101, 99, 1000};
    auto int_descriptor = descriptor(::parquet::Type::INT32);
    auto int_encoder = ::parquet::MakeTypedEncoder<::parquet::Int32Type>(
            ::parquet::Encoding::DELTA_BINARY_PACKED, false, int_descriptor.get());
    int_encoder->Put(integers.data(), static_cast<int>(integers.size()));
    auto int_buffer = int_encoder->FlushValues();

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::DELTA_BINARY_PACKED,
                                     decoder)
                        .ok());
    decoder->set_type_length(sizeof(int32_t));
    Slice int_slice(int_buffer->data(), int_buffer->size());
    ASSERT_TRUE(decoder->set_data(&int_slice).ok());
    CaptureFixedConsumer selected_integers;
    ASSERT_TRUE(decoder->decode_selected_fixed_values(selection, selected_integers).ok());
    EXPECT_EQ(selected_integers.values<int32_t>(), std::vector<int32_t>({100, 99}));
    CaptureFixedConsumer trailing_integer;
    ASSERT_TRUE(decoder->decode_fixed_values(1, trailing_integer).ok());
    EXPECT_EQ(trailing_integer.values<int32_t>(), std::vector<int32_t>({1000}));

    const std::vector<std::string> strings {"prefix-a", "prefix-b", "other", "other-tail"};
    std::vector<::parquet::ByteArray> byte_arrays;
    byte_arrays.reserve(strings.size());
    for (const auto& value : strings) {
        byte_arrays.emplace_back(static_cast<uint32_t>(value.size()),
                                 reinterpret_cast<const uint8_t*>(value.data()));
    }
    auto byte_descriptor = descriptor(::parquet::Type::BYTE_ARRAY);
    for (const auto encoding :
         {::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY, ::parquet::Encoding::DELTA_BYTE_ARRAY}) {
        auto encoder = ::parquet::MakeTypedEncoder<::parquet::ByteArrayType>(encoding, false,
                                                                             byte_descriptor.get());
        encoder->Put(byte_arrays.data(), static_cast<int>(byte_arrays.size()));
        auto buffer = encoder->FlushValues();
        ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY,
                                         encoding == ::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY
                                                 ? tparquet::Encoding::DELTA_LENGTH_BYTE_ARRAY
                                                 : tparquet::Encoding::DELTA_BYTE_ARRAY,
                                         decoder)
                            .ok());
        Slice slice(buffer->data(), buffer->size());
        ASSERT_TRUE(decoder->set_data(&slice).ok());
        CaptureBinaryConsumer selected_strings;
        ASSERT_TRUE(decoder->decode_selected_binary_values(selection, selected_strings).ok());
        ASSERT_EQ(selected_strings.refs.size(), 2);
        EXPECT_EQ(selected_strings.refs[0].to_string_view(), "prefix-a");
        EXPECT_EQ(selected_strings.refs[1].to_string_view(), "other");
        CaptureBinaryConsumer trailing_string;
        ASSERT_TRUE(decoder->decode_binary_values(1, trailing_string).ok());
        ASSERT_EQ(trailing_string.refs.size(), 1);
        EXPECT_EQ(trailing_string.refs[0].to_string_view(), "other-tail");
    }

    const std::vector<float> floats {1.0F, -2.5F, 3.25F, 9.5F};
    std::vector<uint8_t> encoded_floats(floats.size() * sizeof(float));
    for (size_t row = 0; row < floats.size(); ++row) {
        const auto* bytes = reinterpret_cast<const uint8_t*>(&floats[row]);
        for (size_t byte = 0; byte < sizeof(float); ++byte) {
            encoded_floats[byte * floats.size() + row] = bytes[byte];
        }
    }
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::FLOAT, tparquet::Encoding::BYTE_STREAM_SPLIT,
                                     decoder)
                        .ok());
    decoder->set_type_length(sizeof(float));
    Slice float_slice(encoded_floats.data(), encoded_floats.size());
    ASSERT_TRUE(decoder->set_data(&float_slice).ok());
    CaptureFixedConsumer selected_floats;
    ASSERT_TRUE(decoder->decode_selected_fixed_values(selection, selected_floats).ok());
    EXPECT_EQ(selected_floats.values<float>(), std::vector<float>({1.0F, 3.25F}));
    CaptureFixedConsumer trailing_float;
    ASSERT_TRUE(decoder->decode_fixed_values(1, trailing_float).ok());
    EXPECT_EQ(trailing_float.values<float>(), std::vector<float>({9.5F}));
}

// ColumnNullable::insert_many_strings reads a null data pointer as NULL, so a
// selected empty string must keep a non-null pointer.
TEST(ParquetV2NativeDecoderTest, SparseDeltaEncodingsKeepEmptyStringsNonNull) {
    auto byte_descriptor = descriptor(::parquet::Type::BYTE_ARRAY);
    for (const auto& strings : {std::vector<std::string> {"", "a", "ab", "", "b", "zz"},
                                std::vector<std::string> {"", "", "", "", "", ""}}) {
        std::vector<::parquet::ByteArray> byte_arrays;
        byte_arrays.reserve(strings.size());
        for (const auto& value : strings) {
            byte_arrays.emplace_back(static_cast<uint32_t>(value.size()),
                                     reinterpret_cast<const uint8_t*>(value.data()));
        }
        const ParquetSelection selection {
                .total_values = strings.size(),
                .selected_values = 4,
                .ranges = {{.first = 0, .count = 2}, {.first = 3, .count = 2}}};
        for (const auto encoding : {::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY,
                                    ::parquet::Encoding::DELTA_BYTE_ARRAY}) {
            auto encoder = ::parquet::MakeTypedEncoder<::parquet::ByteArrayType>(
                    encoding, false, byte_descriptor.get());
            encoder->Put(byte_arrays.data(), static_cast<int>(byte_arrays.size()));
            auto buffer = encoder->FlushValues();
            std::unique_ptr<Decoder> decoder;
            ASSERT_TRUE(
                    Decoder::get_decoder(tparquet::Type::BYTE_ARRAY,
                                         encoding == ::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY
                                                 ? tparquet::Encoding::DELTA_LENGTH_BYTE_ARRAY
                                                 : tparquet::Encoding::DELTA_BYTE_ARRAY,
                                         decoder)
                            .ok());
            Slice slice(buffer->data(), buffer->size());
            ASSERT_TRUE(decoder->set_data(&slice).ok());
            CaptureBinaryConsumer selected_strings;
            ASSERT_TRUE(decoder->decode_selected_binary_values(selection, selected_strings).ok());
            ASSERT_EQ(selected_strings.refs.size(), 4);
            const std::vector<size_t> rows {0, 1, 3, 4};
            for (size_t output = 0; output < rows.size(); ++output) {
                EXPECT_NE(selected_strings.refs[output].data, nullptr);
                EXPECT_EQ(selected_strings.refs[output].to_string_view(), strings[rows[output]]);
            }
        }
    }
}

TEST(ParquetV2NativeDecoderTest, ByteStreamSplitRestoresFixedWidthRows) {
    const std::vector<float> values {1.0F, -2.5F, 3.25F};
    std::vector<uint8_t> encoded(values.size() * sizeof(float));
    for (size_t row = 0; row < values.size(); ++row) {
        const auto* bytes = reinterpret_cast<const uint8_t*>(&values[row]);
        for (size_t byte = 0; byte < sizeof(float); ++byte) {
            encoded[byte * values.size() + row] = bytes[byte];
        }
    }

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::FLOAT, tparquet::Encoding::BYTE_STREAM_SPLIT,
                                     decoder)
                        .ok());
    decoder->set_type_length(sizeof(float));
    Slice slice(encoded.data(), encoded.size());
    ASSERT_TRUE(decoder->set_data(&slice).ok());
    ASSERT_TRUE(decoder->skip_values(1).ok());
    CaptureFixedConsumer consumer;
    ASSERT_TRUE(decoder->decode_fixed_values(2, consumer).ok());
    EXPECT_EQ(consumer.values<float>(), std::vector<float>({-2.5F, 3.25F}));
}

template <typename T>
static void check_delta_batch_widths() {
    using U = std::make_unsigned_t<T>;
    std::mt19937_64 random(1234);
    for (unsigned width = 0; width <= sizeof(T) * 8; ++width) {
        SCOPED_TRACE(width);
        // One block of 128 deltas, first value zero and minimum delta -1.
        std::vector<uint8_t> page {128, 1, 1, 129, 1, 0, 1, static_cast<uint8_t>(width)};
        const size_t header = page.size();
        page.resize(header + 16 * width);
        std::vector<T> expected {0};
        U last = 0;
        const U mask = width == 8 * sizeof(T) ? ~U(0) : (U(1) << width) - 1;
        for (size_t i = 0; i < 128; ++i) {
            const U delta = static_cast<U>(random()) & mask;
            for (unsigned j = 0; j < width; ++j) {
                const size_t bit = i * width + j;
                page[header + bit / 8] |= ((delta >> j) & 1) << (bit % 8);
            }
            last += delta - 1;
            expected.push_back(std::bit_cast<T>(last));
        }
        for (uint32_t batch : {1, 7, 32, 33, 64, 127, 129}) {
            SCOPED_TRACE(batch);
            DeltaBitPackDecoder<T> decoder;
            Slice input(page.data(), page.size());
            decoder.set_expected_values(expected.size());
            ASSERT_TRUE(decoder.set_data(&input).ok());
            std::vector<T> actual;
            std::vector<T> buffer(batch + 1, 42);
            while (actual.size() < expected.size()) {
                uint32_t count = 0;
                ASSERT_TRUE(decoder.decode(buffer.data(), batch, &count).ok());
                ASSERT_GT(count, 0);
                ASSERT_LE(count, batch);
                ASSERT_EQ(buffer.back(), 42);
                actual.insert(actual.end(), buffer.begin(), buffer.begin() + count);
            }
            EXPECT_EQ(actual, expected);
        }
    }
}

TEST(ParquetV2NativeDecoderTest, DeltaPackedBatchesMatchScalarValuesAtEveryBitWidth) {
    check_delta_batch_widths<int32_t>();
    check_delta_batch_widths<int64_t>();
}

TEST(ParquetV2NativeDecoderTest, DeltaShortBatchIsRejectedBeforeUnpacking) {
    // One complete initial value followed by only one byte of a one-bit miniblock.
    std::array<uint8_t, 9> page {128, 1, 1, 129, 1, 0, 0, 1, 0};
    Slice input(page.data(), page.size());
    DeltaBitPackDecoder<int32_t> decoder;
    decoder.set_expected_values(129);
    ASSERT_TRUE(decoder.set_data(&input).ok());
    int32_t first = -1;
    uint32_t count = 0;
    ASSERT_TRUE(decoder.decode(&first, 1, &count).ok());
    ASSERT_EQ(count, 1);
    ASSERT_EQ(first, 0);
    std::array<int32_t, 32> output;
    output.fill(-1);
    EXPECT_FALSE(decoder.decode(output.data(), output.size(), &count).ok());
    EXPECT_TRUE(
            std::all_of(output.begin(), output.end(), [](int32_t value) { return value == -1; }));
}

TEST(ParquetV2NativeDecoderTest, FlatNullsHandleLiteralLookaheadAndRewind) {
    std::array<char, 6> encoded {3, 0x66, 10, 1, 6, 0};
    Slice slice(encoded.data(), encoded.size());
    LevelDecoder decoder;
    ASSERT_TRUE(decoder.init_v2(slice, 1, 16).ok());
    level_t level = -1;
    ASSERT_EQ(decoder.get_next_run(&level, 6), 1);
    ASSERT_EQ(level, 0);
    auto expect_nulls = [&](const std::vector<uint8_t>& expected) {
        std::vector<uint8_t> actual(expected.size());
        size_t count = 0;
        ASSERT_TRUE(decoder.read_flat_nulls(actual.data(), actual.size(), &count).ok());
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(count, std::count(expected.begin(), expected.end(), 1));
    };
    expect_nulls({0, 0, 1, 1});
    ASSERT_EQ(decoder.get_next(), 1);
    decoder.rewind_one();
    expect_nulls({0, 0, 1, 0, 0, 0, 0, 0, 1, 1, 1});
    EXPECT_FALSE(decoder.has_levels());

    char packed = 0x66;
    Slice bits(&packed, 1);
    ASSERT_TRUE(decoder.init(&bits, tparquet::Encoding::BIT_PACKED, 1, 8).ok());
    expect_nulls({1, 0, 0, 1, 1, 0, 0, 1});
}

TEST(ParquetV2NativeDecoderTest, FlatNullsRejectTruncationBadLevelsAndPageOverrun) {
    std::array<uint8_t, 9> out;
    size_t count = 0;
    LevelDecoder decoder;
    for (const auto& invalid : {std::string("\x10\x07", 2), std::string("\x03", 1)}) {
        ASSERT_TRUE(decoder.init_v2(Slice(invalid), 1, 8).ok());
        EXPECT_FALSE(decoder.read_flat_nulls(out.data(), 8, &count).ok());
    }
    const std::string valid("\x10\x01", 2);
    ASSERT_TRUE(decoder.init_v2(Slice(valid), 1, 8).ok());
    EXPECT_FALSE(decoder.read_flat_nulls(out.data(), 9, &count).ok());
}

TEST(ParquetV2NativeDecoderTest, BitPackedLevelCursorOperationsPreservePosition) {
    char encoded[] = {static_cast<char>(0b00001101)};
    Slice levels(encoded, sizeof(encoded));
    LevelDecoder decoder;
    ASSERT_TRUE(decoder.init(&levels, tparquet::Encoding::BIT_PACKED, 1, 4).ok());

    level_t value = -1;
    EXPECT_EQ(decoder.get_next_run(&value, 4), 1);
    EXPECT_EQ(value, 1);
    EXPECT_EQ(decoder.get_next(), 0);
    decoder.rewind_one();
    EXPECT_EQ(decoder.get_next(), 0);
    level_t tail[2] = {-1, -1};
    EXPECT_EQ(decoder.get_levels(tail, 2), 2);
    EXPECT_EQ(tail[0], 1);
    EXPECT_EQ(tail[1], 1);

    char truncated_rle[] = {0x01, 0x00, 0x00, 0x00, 0x03};
    Slice truncated_levels(truncated_rle, sizeof(truncated_rle));
    LevelDecoder rle_decoder;
    ASSERT_TRUE(rle_decoder.init(&truncated_levels, tparquet::Encoding::RLE, 1, 1).ok());
    level_t truncated_value = -1;
    EXPECT_EQ(rle_decoder.get_levels(&truncated_value, 1), 0);
}

TEST(ParquetV2NativeDecoderTest, BitPackedLevelByteCountDoesNotWrapAtLargeCounts) {
    char placeholder[8] = {};
    constexpr uint32_t num_levels = 1'500'000'000;
    constexpr size_t expected_bytes = 562'500'000;
    Slice levels(placeholder, expected_bytes);
    LevelDecoder decoder;

    ASSERT_TRUE(decoder.init(&levels, tparquet::Encoding::BIT_PACKED, 4, num_levels).ok());
    EXPECT_EQ(levels.size, 0);
}

TEST(ParquetV2NativeDecoderTest, RejectsLevelsAboveSchemaMaximumOnEveryDecodePath) {
    auto make_decoder = [](tparquet::Encoding::type encoding) {
        static char encoded[] = {0x03}; // width=2 value=3, while the schema maximum is 2.
        static char rle_encoded[] = {0x02, 0x00, 0x00, 0x00, 0x02, 0x03};
        Slice levels = encoding == tparquet::Encoding::BIT_PACKED
                               ? Slice(encoded, sizeof(encoded))
                               : Slice(rle_encoded, sizeof(rle_encoded));
        LevelDecoder decoder;
        EXPECT_TRUE(decoder.init(&levels, encoding, 2, 1).ok());
        return decoder;
    };

    for (auto encoding : {tparquet::Encoding::BIT_PACKED, tparquet::Encoding::RLE}) {
        {
            auto decoder = make_decoder(encoding);
            level_t value = -1;
            EXPECT_EQ(decoder.get_levels(&value, 1), 0);
        }
        {
            auto decoder = make_decoder(encoding);
            level_t value = -1;
            EXPECT_EQ(decoder.get_next_run(&value, 1), 0);
        }
        {
            auto decoder = make_decoder(encoding);
            EXPECT_EQ(decoder.get_next(), -1);
        }
    }
}

TEST(ParquetV2NativeDecoderTest, NestedReadersRejectRleAndBitPackedLevelsAboveMaximum) {
    for (auto encoding : {tparquet::Encoding::RLE, tparquet::Encoding::BIT_PACKED}) {
        const std::vector<uint8_t> payload = encoding == tparquet::Encoding::RLE
                                                     ? std::vector<uint8_t> {2, 0, 0, 0, 2, 3}
                                                     : std::vector<uint8_t> {3};
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE;
        header.__set_compressed_page_size(payload.size());
        header.__set_uncompressed_page_size(payload.size());
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(1);
        header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
        header.data_page_header.__set_repetition_level_encoding(encoding);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);

        EXPECT_TRUE(load_malformed_nested_page(header, payload, 1, 2).is<ErrorCode::CORRUPTION>());
    }
}

TEST(ParquetV2NativeDecoderTest, PlainBooleanDenseBatchesKeepUnreadBits) {
    std::vector<uint8_t> packed(33);
    for (size_t i = 0; i < packed.size(); ++i) {
        packed[i] = static_cast<uint8_t>(37 * i + 21);
    }
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::BOOLEAN, tparquet::Encoding::PLAIN, decoder).ok());
    Slice data(reinterpret_cast<char*>(packed.data()), packed.size());
    ASSERT_TRUE(decoder->set_data(&data).ok());

    CaptureFixedConsumer consumer;
    for (size_t batch : {137, 5, 115}) {
        ASSERT_TRUE(decoder->decode_fixed_values(batch, consumer).ok());
    }
    const auto values = consumer.values<uint8_t>();
    ASSERT_EQ(values.size(), 257);
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_EQ(values[i], (packed[i / 8] >> (i % 8)) & 1) << "index " << i;
    }
    CaptureFixedConsumer truncated;
    EXPECT_FALSE(decoder->decode_fixed_values(8, truncated).ok());
    EXPECT_TRUE(truncated.bytes.empty());
}

TEST(ParquetV2NativeDecoderTest, TruncatedBooleanStreamsFailWhileSkipping) {
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::BOOLEAN, tparquet::Encoding::PLAIN, decoder).ok());
    char plain_boolean[] = {static_cast<char>(0xFF)};
    Slice plain_slice(plain_boolean, sizeof(plain_boolean));
    ASSERT_TRUE(decoder->set_data(&plain_slice).ok());
    EXPECT_FALSE(decoder->skip_values(9).ok());

    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::BOOLEAN, tparquet::Encoding::RLE, decoder).ok());
    // A bit-packed run header for eight values without its required payload byte.
    char truncated_rle[] = {0x01, 0x00, 0x00, 0x00, 0x03};
    Slice rle_slice(truncated_rle, sizeof(truncated_rle));
    ASSERT_TRUE(decoder->set_data(&rle_slice).ok());
    EXPECT_FALSE(decoder->skip_values(1).ok());

    // The first literal group is complete but the second has only its header. Exact-count checks
    // must reject both dense and selected decodes instead of exposing the retained vector tail.
    char partially_truncated_rle[] = {0x03, 0x00, 0x00, 0x00, 0x03, static_cast<char>(0xFF), 0x03};
    Slice partially_truncated_slice(partially_truncated_rle, sizeof(partially_truncated_rle));
    ASSERT_TRUE(decoder->set_data(&partially_truncated_slice).ok());
    CaptureFixedConsumer dense_consumer;
    EXPECT_FALSE(decoder->decode_fixed_values(9, dense_consumer).ok());
    ASSERT_TRUE(decoder->set_data(&partially_truncated_slice).ok());
    CaptureFixedConsumer selected_consumer;
    const ParquetSelection select_tail {
            .total_values = 9, .selected_values = 1, .ranges = {{.first = 8, .count = 1}}};
    EXPECT_FALSE(decoder->decode_selected_fixed_values(select_tail, selected_consumer).ok());
}

TEST(ParquetV2NativeDecoderTest, CompactRleSkipsKeepScratchBounded) {
    constexpr uint32_t value_count = 1U << 20;
    uint8_t header[16];
    uint8_t* header_end = encode_varint32(header, value_count << 1);

    int32_t dictionary_length = 0;
    auto dictionary = make_byte_array_dictionary({"only"}, &dictionary_length);
    ByteArrayDictDecoder dictionary_decoder;
    ASSERT_TRUE(dictionary_decoder.set_dict(dictionary, dictionary_length, 1).ok());
    std::vector<char> dictionary_indices {0};
    dictionary_indices.insert(dictionary_indices.end(), reinterpret_cast<char*>(header),
                              reinterpret_cast<char*>(header_end));
    Slice dictionary_slice(dictionary_indices.data(), dictionary_indices.size());
    ASSERT_TRUE(dictionary_decoder.set_data(&dictionary_slice).ok());
    ParquetDecodeSource& dictionary_source = dictionary_decoder;
    ASSERT_TRUE(dictionary_source.skip_values(value_count).ok());
    EXPECT_LE(dictionary_decoder.retained_scratch_bytes(), 4096 * sizeof(uint32_t));

    std::vector<char> boolean_payload(reinterpret_cast<char*>(header),
                                      reinterpret_cast<char*>(header_end));
    boolean_payload.push_back(0);
    std::vector<char> boolean_page(sizeof(uint32_t) + boolean_payload.size());
    encode_fixed32_le(reinterpret_cast<uint8_t*>(boolean_page.data()), boolean_payload.size());
    memcpy(boolean_page.data() + sizeof(uint32_t), boolean_payload.data(), boolean_payload.size());
    Slice boolean_slice(boolean_page.data(), boolean_page.size());
    std::unique_ptr<Decoder> boolean_decoder;
    ASSERT_TRUE(
            Decoder::get_decoder(tparquet::Type::BOOLEAN, tparquet::Encoding::RLE, boolean_decoder)
                    .ok());
    ASSERT_TRUE(boolean_decoder->set_data(&boolean_slice).ok());
    ASSERT_TRUE(boolean_decoder->skip_values(value_count).ok());
    EXPECT_LE(boolean_decoder->retained_scratch_bytes(), 4096);
}

TEST(ParquetV2NativeDecoderTest, CompactDeltaSkipKeepsScratchBounded) {
    constexpr uint32_t delta_count = 1U << 20;
    std::vector<uint8_t> encoded(64);
    uint8_t* cursor = encoded.data();
    cursor = encode_varint32(cursor, delta_count);
    cursor = encode_varint32(cursor, 1);
    cursor = encode_varint32(cursor, delta_count + 1);
    cursor = encode_varint32(cursor, 0); // first value, zig-zag encoded
    cursor = encode_varint32(cursor, 0); // minimum delta
    *cursor++ = 0;                       // zero-width miniblock
    encoded.resize(cursor - encoded.data());

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::DELTA_BINARY_PACKED,
                                     decoder)
                        .ok());
    decoder->set_expected_values(delta_count + 1);
    Slice slice(encoded.data(), encoded.size());
    ASSERT_TRUE(decoder->set_data(&slice).ok());
    ASSERT_TRUE(decoder->skip_values(delta_count + 1).ok());
    EXPECT_LE(decoder->retained_scratch_bytes(), 4096 * sizeof(int32_t) + 1);
}

TEST(ParquetV2NativeDecoderTest, DeltaBitCountIsWidenedForPayloadAndPadding) {
    constexpr auto max_count = std::numeric_limits<uint32_t>::max();
    EXPECT_EQ(detail::delta_bit_count(64, max_count), 64LL * max_count);
    EXPECT_EQ(detail::delta_bit_count(0, max_count), 0);
}

TEST(ParquetV2NativeDecoderTest, DeltaByteArraySkipsKeepScratchBounded) {
    constexpr size_t value_count = 1U << 16;
    std::vector<::parquet::ByteArray> values(value_count);
    auto byte_descriptor = descriptor(::parquet::Type::BYTE_ARRAY);
    for (const auto encoding :
         {::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY, ::parquet::Encoding::DELTA_BYTE_ARRAY}) {
        auto encoder = ::parquet::MakeTypedEncoder<::parquet::ByteArrayType>(encoding, false,
                                                                             byte_descriptor.get());
        encoder->Put(values.data(), static_cast<int>(values.size()));
        auto encoded = encoder->FlushValues();

        std::unique_ptr<Decoder> decoder;
        ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY,
                                         static_cast<tparquet::Encoding::type>(encoding), decoder)
                            .ok());
        decoder->set_expected_values(value_count);
        Slice slice(encoded->data(), encoded->size());
        ASSERT_TRUE(decoder->set_data(&slice).ok());
        ASSERT_TRUE(decoder->skip_values(value_count).ok());
        EXPECT_LT(decoder->retained_scratch_bytes(), 1UL << 20);
    }
}

TEST(ParquetV2NativeDecoderTest, DeltaByteArrayLongPrefixSparseWorkIsByteBounded) {
    constexpr size_t value_count = 128;
    const std::string repeated_value(256UL << 10, 'x');
    std::vector<::parquet::ByteArray> values(
            value_count,
            ::parquet::ByteArray(static_cast<uint32_t>(repeated_value.size()),
                                 reinterpret_cast<const uint8_t*>(repeated_value.data())));
    auto byte_descriptor = descriptor(::parquet::Type::BYTE_ARRAY);
    auto encoder = ::parquet::MakeTypedEncoder<::parquet::ByteArrayType>(
            ::parquet::Encoding::DELTA_BYTE_ARRAY, false, byte_descriptor.get());
    encoder->Put(values.data(), static_cast<int>(values.size()));
    auto encoded = encoder->FlushValues();

    auto make_decoder = [&]() {
        std::unique_ptr<Decoder> decoder;
        EXPECT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY,
                                         tparquet::Encoding::DELTA_BYTE_ARRAY, decoder)
                            .ok());
        decoder->set_expected_values(value_count);
        Slice slice(encoded->data(), encoded->size());
        EXPECT_TRUE(decoder->set_data(&slice).ok());
        return decoder;
    };

    auto skipped = make_decoder();
    ASSERT_TRUE(skipped->skip_values(value_count).ok());
    EXPECT_LT(skipped->retained_scratch_bytes(), 8UL << 20);

    auto sparse = make_decoder();
    CaptureBinaryConsumer consumer;
    const ParquetSelection selection {
            .total_values = value_count,
            .selected_values = 1,
            .ranges = {{.first = value_count - 1, .count = 1}},
    };
    ASSERT_TRUE(sparse->decode_selected_binary_values(selection, consumer).ok());
    ASSERT_EQ(consumer.refs.size(), 1);
    EXPECT_EQ(consumer.refs[0].to_string_view(), repeated_value);
    EXPECT_LT(sparse->retained_scratch_bytes(), 8UL << 20);
}

TEST(ParquetV2NativeDecoderTest, DeltaFixedWidthValidatesFilteredAndSkippedValues) {
    const std::vector<std::string> values {"good", "bad"};
    std::vector<::parquet::ByteArray> byte_arrays;
    for (const auto& value : values) {
        byte_arrays.emplace_back(static_cast<uint32_t>(value.size()),
                                 reinterpret_cast<const uint8_t*>(value.data()));
    }
    auto byte_descriptor = descriptor(::parquet::Type::BYTE_ARRAY);
    auto encoder = ::parquet::MakeTypedEncoder<::parquet::ByteArrayType>(
            ::parquet::Encoding::DELTA_BYTE_ARRAY, false, byte_descriptor.get());
    encoder->Put(byte_arrays.data(), static_cast<int>(byte_arrays.size()));
    auto buffer = encoder->FlushValues();

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::FIXED_LEN_BYTE_ARRAY,
                                     tparquet::Encoding::DELTA_BYTE_ARRAY, decoder)
                        .ok());
    decoder->set_type_length(4);
    Slice slice(buffer->data(), buffer->size());
    ASSERT_TRUE(decoder->set_data(&slice).ok());
    CaptureFixedConsumer selected_consumer;
    const ParquetSelection select_good {
            .total_values = 2, .selected_values = 1, .ranges = {{.first = 0, .count = 1}}};
    EXPECT_TRUE(decoder->decode_selected_fixed_values(select_good, selected_consumer)
                        .is<ErrorCode::CORRUPTION>());

    ASSERT_TRUE(decoder->set_data(&slice).ok());
    EXPECT_TRUE(decoder->skip_values(2).is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, TruncatedFixedWidthPlainKeepsPublicErrorKeyword) {
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::FIXED_LEN_BYTE_ARRAY,
                                     tparquet::Encoding::PLAIN, decoder)
                        .ok());
    decoder->set_type_length(4);
    char truncated[] = {'a', 'b', 'c'};
    Slice slice(truncated, sizeof(truncated));
    ASSERT_TRUE(decoder->set_data(&slice).ok());
    CaptureFixedConsumer consumer;
    const auto status = decoder->decode_fixed_values(1, consumer);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Unexpected end of stream"), std::string::npos);
}

TEST(ParquetV2NativeDecoderTest, DeltaSkipRequiresTheRequestedValueCount) {
    const std::vector<int32_t> integers {7};
    auto int_descriptor = descriptor(::parquet::Type::INT32);
    auto encoder = ::parquet::MakeTypedEncoder<::parquet::Int32Type>(
            ::parquet::Encoding::DELTA_BINARY_PACKED, false, int_descriptor.get());
    encoder->Put(integers.data(), static_cast<int>(integers.size()));
    auto buffer = encoder->FlushValues();

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::DELTA_BINARY_PACKED,
                                     decoder)
                        .ok());
    Slice slice(buffer->data(), buffer->size());
    ASSERT_TRUE(decoder->set_data(&slice).ok());
    EXPECT_FALSE(decoder->skip_values(2).ok());
}

TEST(ParquetV2NativeDecoderTest, DeltaHeadersAndLengthsAreBoundedBeforeAllocation) {
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::DELTA_BINARY_PACKED,
                                     decoder)
                        .ok());
    decoder->set_expected_values(1);
    // block_size=128, miniblocks=4, total_values=INT_MAX, first_value=0.
    char oversized_count[] = {static_cast<char>(0x80),
                              0x01,
                              0x04,
                              static_cast<char>(0xFF),
                              static_cast<char>(0xFF),
                              static_cast<char>(0xFF),
                              static_cast<char>(0xFF),
                              0x07,
                              0x00};
    Slice oversized_count_slice(oversized_count, sizeof(oversized_count));
    EXPECT_TRUE(decoder->set_data(&oversized_count_slice).is<ErrorCode::CORRUPTION>());

    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY,
                                     tparquet::Encoding::DELTA_LENGTH_BYTE_ARRAY, decoder)
                        .ok());
    decoder->set_expected_values(1);
    // A single decoded length of 1 GiB with no following payload bytes must fail before the
    // decoder resizes its backing data buffer.
    char oversized_length[] = {static_cast<char>(0x80),
                               0x01,
                               0x04,
                               0x01,
                               static_cast<char>(0x80),
                               static_cast<char>(0x80),
                               static_cast<char>(0x80),
                               static_cast<char>(0x80),
                               0x08};
    Slice oversized_length_slice(oversized_length, sizeof(oversized_length));
    CaptureBinaryConsumer consumer;
    EXPECT_TRUE(decoder->set_data(&oversized_length_slice).is<ErrorCode::CORRUPTION>());
    EXPECT_TRUE(consumer.refs.empty());

    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY,
                                     tparquet::Encoding::DELTA_BYTE_ARRAY, decoder)
                        .ok());
    decoder->set_expected_values(1);
    std::vector<uint8_t> huge_prefix(64);
    uint8_t* cursor = huge_prefix.data();
    cursor = encode_varint32(cursor, 128);
    cursor = encode_varint32(cursor, 4);
    cursor = encode_varint32(cursor, 1);
    cursor = encode_varint32(cursor, std::numeric_limits<uint32_t>::max() - 1);
    cursor = encode_varint32(cursor, 128);
    cursor = encode_varint32(cursor, 4);
    cursor = encode_varint32(cursor, 1);
    cursor = encode_varint32(cursor, 0); // one empty suffix
    huge_prefix.resize(cursor - huge_prefix.data());
    Slice huge_prefix_slice(huge_prefix.data(), huge_prefix.size());
    ASSERT_TRUE(decoder->set_data(&huge_prefix_slice).ok());
    EXPECT_TRUE(decoder->decode_binary_values(1, consumer).is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_LT(decoder->retained_scratch_bytes(), 1UL << 20);
}

TEST(ParquetV2NativeDecoderTest, EmptyDeltaLengthPageResetsDecoderState) {
    const std::vector<std::string> strings {"old", "state"};
    std::vector<::parquet::ByteArray> byte_arrays;
    for (const auto& value : strings) {
        byte_arrays.emplace_back(static_cast<uint32_t>(value.size()),
                                 reinterpret_cast<const uint8_t*>(value.data()));
    }
    auto byte_descriptor = descriptor(::parquet::Type::BYTE_ARRAY);
    auto encoder = ::parquet::MakeTypedEncoder<::parquet::ByteArrayType>(
            ::parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY, false, byte_descriptor.get());
    encoder->Put(byte_arrays.data(), static_cast<int>(byte_arrays.size()));
    auto buffer = encoder->FlushValues();

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY,
                                     tparquet::Encoding::DELTA_LENGTH_BYTE_ARRAY, decoder)
                        .ok());
    Slice valid(buffer->data(), buffer->size());
    ASSERT_TRUE(decoder->set_data(&valid).ok());
    Slice empty;
    EXPECT_TRUE(decoder->set_data(&empty).is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, ByteStreamSplitRejectsPartialRowsAtPageBoundary) {
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::FLOAT, tparquet::Encoding::BYTE_STREAM_SPLIT,
                                     decoder)
                        .ok());
    decoder->set_type_length(sizeof(float));
    char partial_row[] = {0, 1, 2, 3, 4};
    Slice slice(partial_row, sizeof(partial_row));
    EXPECT_TRUE(decoder->set_data(&slice).is<ErrorCode::CORRUPTION>());
}

Status read_scripted_map(const DataTypePtr& key_type, size_t key_rows, size_t value_rows,
                         size_t key_values, size_t value_values,
                         std::vector<level_t> key_rep_levels, std::vector<level_t> value_rep_levels,
                         bool value_eof, std::vector<level_t> key_def_levels = {},
                         std::vector<level_t> value_def_levels = {}) {
    auto value_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto map_type = std::make_shared<DataTypeMap>(key_type, value_type);
    ColumnPtr column = map_type->create_column();
    NativeFieldSchema field;
    field.name = "m";
    field.data_type = map_type;
    field.definition_level = 1;
    field.repetition_level = 1;
    field.repeated_parent_def_level = 0;

    if (key_def_levels.empty()) {
        key_def_levels.assign(key_rep_levels.size(), 1);
    }
    if (value_def_levels.empty()) {
        value_def_levels.assign(value_rep_levels.size(), 1);
    }
    auto key_reader = std::make_unique<ScriptedColumnReader>(
            key_rows, key_values, true, std::move(key_rep_levels), std::move(key_def_levels));
    auto value_reader = std::make_unique<ScriptedColumnReader>(value_rows, value_values, value_eof,
                                                               std::move(value_rep_levels),
                                                               std::move(value_def_levels));
    MapColumnReader reader(scripted_row_ranges(), key_rows, nullptr, nullptr);
    RETURN_IF_ERROR(reader.init(std::move(key_reader), std::move(value_reader), &field));

    auto root = std::make_shared<NativeMapSchemaNode>(std::make_shared<NativeScalarSchemaNode>(),
                                                      std::make_shared<NativeScalarSchemaNode>());
    FilterMap filter;
    size_t read_rows = 0;
    bool eof = false;
    return reader.read_column_data(column, map_type, root, filter, key_rows, &read_rows, &eof,
                                   false);
}

TEST(ParquetV2NativeDecoderTest, MapReaderUsesKeyShapeForNestedValues) {
    auto int_type = std::make_shared<DataTypeInt32>();
    EXPECT_TRUE(read_scripted_map(int_type, 1, 1, 2, 2, {0, 1}, {0, 2, 1}, true).ok());
}

TEST(ParquetV2NativeDecoderTest, MapReaderRejectsShiftedEntryDistribution) {
    auto int_type = std::make_shared<DataTypeInt32>();
    EXPECT_TRUE(read_scripted_map(int_type, 2, 2, 4, 4, {0, 1, 0, 1}, {0, 1, 1, 0}, true)
                        .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, MapReaderRejectsShiftedEntryPresence) {
    auto int_type = std::make_shared<DataTypeInt32>();
    EXPECT_TRUE(read_scripted_map(int_type, 2, 2, 2, 2, {0, 0}, {0, 0}, true, {0, 1}, {1, 0})
                        .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, ComplexReadersRejectMalformedSiblingCounts) {
    auto int_type = std::make_shared<DataTypeInt32>();
    EXPECT_TRUE(
            read_scripted_map(int_type, 2, 1, 2, 1, {0, 0}, {0}, true).is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, MapReaderPreservesNullableKeysWrittenByDoris) {
    auto nullable_key = make_nullable(std::make_shared<DataTypeInt32>());
    EXPECT_TRUE(read_scripted_map(nullable_key, 1, 1, 1, 1, {0}, {0}, true).ok());
}

TEST(ParquetV2NativeDecoderTest, StructReaderRejectsShortSibling) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, int_type}, Strings {"a", "b"});
    ColumnPtr column = struct_type->create_column();
    NativeFieldSchema field;
    field.name = "s";
    field.data_type = struct_type;
    field.children.resize(2);
    field.children[0].name = "a";
    field.children[1].name = "b";

    std::unordered_map<std::string, std::unique_ptr<ColumnReader>> children;
    children["a"] = std::make_unique<ScriptedColumnReader>(2, 2, true, std::vector<level_t> {0, 0},
                                                           std::vector<level_t> {0, 0});
    children["b"] = std::make_unique<ScriptedColumnReader>(1, 1, true, std::vector<level_t> {0},
                                                           std::vector<level_t> {0});
    StructColumnReader reader(scripted_row_ranges(), 2, nullptr, nullptr);
    ASSERT_TRUE(reader.init(std::move(children), &field).ok());
    auto root = std::make_shared<NativeStructSchemaNode>();
    root->add_child("a", "a", std::make_shared<NativeScalarSchemaNode>());
    root->add_child("b", "b", std::make_shared<NativeScalarSchemaNode>());
    FilterMap filter;
    size_t read_rows = 0;
    bool eof = false;
    EXPECT_TRUE(
            reader.read_column_data(column, struct_type, root, filter, 2, &read_rows, &eof, false)
                    .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, StructReaderRejectsShiftedRepeatedParentShape) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, int_type}, Strings {"a", "b"});
    ColumnPtr column = struct_type->create_column();
    NativeFieldSchema field;
    field.name = "s";
    field.repetition_level = 1;
    field.children.resize(2);
    field.children[0].name = "a";
    field.children[1].name = "b";

    std::unordered_map<std::string, std::unique_ptr<ColumnReader>> children;
    children["a"] = std::make_unique<ScriptedColumnReader>(
            2, 3, true, std::vector<level_t> {0, 1, 0}, std::vector<level_t> {0, 0, 0});
    children["b"] = std::make_unique<ScriptedColumnReader>(
            2, 3, true, std::vector<level_t> {0, 0, 1}, std::vector<level_t> {0, 0, 0});
    StructColumnReader reader(scripted_row_ranges(), 2, nullptr, nullptr);
    ASSERT_TRUE(reader.init(std::move(children), &field).ok());
    auto root = std::make_shared<NativeStructSchemaNode>();
    root->add_child("a", "a", std::make_shared<NativeScalarSchemaNode>());
    root->add_child("b", "b", std::make_shared<NativeScalarSchemaNode>());
    FilterMap filter;
    size_t read_rows = 0;
    bool eof = false;
    EXPECT_TRUE(
            reader.read_column_data(column, struct_type, root, filter, 2, &read_rows, &eof, false)
                    .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, StructReaderRejectsShiftedOptionalParentPresence) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, int_type}, Strings {"a", "b"});
    ColumnPtr column = struct_type->create_column();
    NativeFieldSchema field;
    field.name = "s";
    field.data_type = struct_type;
    field.definition_level = 1;
    field.children.resize(2);
    field.children[0].name = "a";
    field.children[1].name = "b";

    std::unordered_map<std::string, std::unique_ptr<ColumnReader>> children;
    children["a"] = std::make_unique<ScriptedColumnReader>(2, 2, true, std::vector<level_t> {0, 0},
                                                           std::vector<level_t> {0, 1});
    children["b"] = std::make_unique<ScriptedColumnReader>(2, 2, true, std::vector<level_t> {0, 0},
                                                           std::vector<level_t> {1, 0});
    StructColumnReader reader(scripted_row_ranges(), 2, nullptr, nullptr);
    ASSERT_TRUE(reader.init(std::move(children), &field).ok());
    auto root = std::make_shared<NativeStructSchemaNode>();
    root->add_child("a", "a", std::make_shared<NativeScalarSchemaNode>());
    root->add_child("b", "b", std::make_shared<NativeScalarSchemaNode>());
    FilterMap filter;
    size_t read_rows = 0;
    bool eof = false;
    EXPECT_TRUE(
            reader.read_column_data(column, struct_type, root, filter, 2, &read_rows, &eof, false)
                    .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, DecoderOwnedHighWaterScratchIsReleased) {
    constexpr size_t value_count = 1UL << 20;
    std::vector<uint8_t> encoded(value_count * sizeof(float), 0);
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::FLOAT, tparquet::Encoding::BYTE_STREAM_SPLIT,
                                     decoder)
                        .ok());
    decoder->set_type_length(sizeof(float));
    Slice slice(encoded.data(), encoded.size());
    ASSERT_TRUE(decoder->set_data(&slice).ok());
    CaptureFixedConsumer consumer;
    ASSERT_TRUE(decoder->decode_fixed_values(value_count, consumer).ok());
    ASSERT_GT(decoder->retained_scratch_bytes(), 1UL << 20);
    EXPECT_EQ(decoder->active_scratch_bytes(), value_count * sizeof(float));

    std::vector<uint8_t> ordinary_encoded(sizeof(float), 0);
    Slice ordinary_slice(ordinary_encoded.data(), ordinary_encoded.size());
    ASSERT_TRUE(decoder->set_data(&ordinary_slice).ok());
    ASSERT_TRUE(decoder->decode_fixed_values(1, consumer).ok());
    // Capacity records the high-water allocation while size records this batch. The reader needs
    // both to distinguish stable large batches from a one-off outlier before releasing capacity.
    EXPECT_EQ(decoder->active_scratch_bytes(), sizeof(float));
    ASSERT_GT(decoder->retained_scratch_bytes(), 1UL << 20);
    decoder->release_scratch(64UL << 10);
    EXPECT_LE(decoder->retained_scratch_bytes(), 64UL << 10);
}

TEST(ParquetV2NativeDecoderTest, DecompressionScratchStaysActiveUntilPageExhaustion) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::SNAPPY, &codec).ok());
    auto compressed_page = [&](uint32_t value_count) {
        std::vector<uint8_t> encoded_levels(8);
        uint8_t* level_end = encode_varint32(encoded_levels.data(), value_count << 1);
        *level_end++ = 1;
        encoded_levels.resize(level_end - encoded_levels.data());
        std::vector<uint8_t> payload(sizeof(uint32_t));
        encode_fixed32_le(payload.data(), encoded_levels.size());
        payload.insert(payload.end(), encoded_levels.begin(), encoded_levels.end());
        payload.resize(payload.size() + static_cast<size_t>(value_count) * sizeof(int32_t));

        faststring compressed;
        DORIS_CHECK(codec->compress(Slice(payload.data(), payload.size()), &compressed).ok());
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE;
        header.__set_compressed_page_size(compressed.size());
        header.__set_uncompressed_page_size(payload.size());
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(value_count);
        header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        return serialize_page(header, std::vector<uint8_t>(compressed.data(),
                                                           compressed.data() + compressed.size()));
    };

    constexpr uint32_t LARGE_VALUE_COUNT = 1U << 20;
    auto bytes = compressed_page(LARGE_VALUE_COUNT);
    const auto ordinary_page = compressed_page(1);
    bytes.insert(bytes.end(), ordinary_page.begin(), ordinary_page.end());
    MemoryBufferedReader stream(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::SNAPPY);
    chunk.meta_data.__set_num_values(static_cast<int64_t>(LARGE_VALUE_COUNT) + 1);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.definition_level = 1;
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::OPTIONAL);
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<false, false> reader(&stream, &chunk, &field, nullptr,
                                           static_cast<size_t>(LARGE_VALUE_COUNT) + 1, nullptr,
                                           context);
    ASSERT_TRUE(reader.init().ok());
    ASSERT_TRUE(reader.parse_page_header().ok());
    ASSERT_TRUE(reader.load_page_data().ok());
    ASSERT_GT(reader.active_decoder_scratch_bytes(), 1UL << 20);
    ASSERT_TRUE(reader.skip_values(LARGE_VALUE_COUNT).ok());
    ASSERT_TRUE(reader.next_page().ok());
    ASSERT_TRUE(reader.parse_page_header().ok());
    ASSERT_TRUE(reader.load_page_data().ok());
    EXPECT_LT(reader.active_decoder_scratch_bytes(), 64UL << 10);
    const size_t retained_while_active = reader.retained_decoder_scratch_bytes();
    ASSERT_GT(retained_while_active, 1UL << 20);
    reader.release_decoder_scratch(64UL << 10);
    EXPECT_EQ(reader.retained_decoder_scratch_bytes(), retained_while_active);

    ASSERT_TRUE(reader.skip_values(1).ok());
    ASSERT_TRUE(reader.next_page().ok());
    // A release requested while a decoder points into the buffer must execute at the next safe
    // page boundary; otherwise periodic probes can never age out a previous large-page capacity.
    EXPECT_LE(reader.retained_decoder_scratch_bytes(), 64UL << 10);
}

TEST(ParquetV2NativeDecoderTest, DeltaByteArrayScratchReleasePreservesPrefixState) {
    const std::vector<std::string> values {std::string(4096, 'x'), "shared-prefix-a",
                                           "shared-prefix-b", "shared-prefix-c"};
    std::vector<::parquet::ByteArray> byte_arrays;
    for (const auto& value : values) {
        byte_arrays.emplace_back(static_cast<uint32_t>(value.size()),
                                 reinterpret_cast<const uint8_t*>(value.data()));
    }
    auto byte_descriptor = descriptor(::parquet::Type::BYTE_ARRAY);
    auto encoder = ::parquet::MakeTypedEncoder<::parquet::ByteArrayType>(
            ::parquet::Encoding::DELTA_BYTE_ARRAY, false, byte_descriptor.get());
    encoder->Put(byte_arrays.data(), static_cast<int>(byte_arrays.size()));
    auto encoded = encoder->FlushValues();

    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::BYTE_ARRAY,
                                     tparquet::Encoding::DELTA_BYTE_ARRAY, decoder)
                        .ok());
    decoder->set_expected_values(values.size());
    Slice slice(encoded->data(), encoded->size());
    ASSERT_TRUE(decoder->set_data(&slice).ok());
    CaptureBinaryConsumer consumer;
    ASSERT_TRUE(decoder->decode_binary_values(1, consumer).ok());
    ASSERT_TRUE(decoder->decode_binary_values(1, consumer).ok());
    decoder->release_scratch(64);
    ASSERT_TRUE(decoder->decode_binary_values(2, consumer).ok());
    ASSERT_EQ(consumer.refs.size(), 2);
    EXPECT_EQ(consumer.refs[0].to_string_view(), values[2]);
    EXPECT_EQ(consumer.refs[1].to_string_view(), values[3]);
}

TEST(ParquetV2NativeDecoderTest, DeltaBitPackScratchReleasePreservesMiniblockState) {
    std::unique_ptr<Decoder> decoder;
    ASSERT_TRUE(Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::DELTA_BINARY_PACKED,
                                     decoder)
                        .ok());

    std::vector<uint8_t> outlier_header(64);
    uint8_t* cursor = outlier_header.data();
    cursor = encode_varint32(cursor, 512); // values per block
    cursor = encode_varint32(cursor, 16);  // miniblocks per block
    cursor = encode_varint32(cursor, 2);   // total values
    cursor = encode_varint32(cursor, 0);   // first value, zig-zag encoded
    cursor = encode_varint32(cursor, 0);   // minimum delta, zig-zag encoded
    memset(cursor, 0, 16);                 // one zero bit width per miniblock
    cursor += 16;
    outlier_header.resize(cursor - outlier_header.data());
    decoder->set_expected_values(2);
    Slice outlier_slice(outlier_header.data(), outlier_header.size());
    ASSERT_TRUE(decoder->set_data(&outlier_slice).ok());
    CaptureFixedConsumer consumer;
    ASSERT_TRUE(decoder->decode_fixed_values(1, consumer).ok());

    std::vector<int32_t> values(40);
    std::iota(values.begin(), values.end(), 0);
    auto int_descriptor = descriptor(::parquet::Type::INT32);
    auto encoder = ::parquet::MakeTypedEncoder<::parquet::Int32Type>(
            ::parquet::Encoding::DELTA_BINARY_PACKED, false, int_descriptor.get());
    encoder->Put(values.data(), static_cast<int>(values.size()));
    auto encoded = encoder->FlushValues();
    decoder->set_expected_values(values.size());
    Slice slice(encoded->data(), encoded->size());
    ASSERT_TRUE(decoder->set_data(&slice).ok());
    ASSERT_TRUE(decoder->decode_fixed_values(1, consumer).ok());
    decoder->release_scratch(8);
    ASSERT_TRUE(decoder->decode_fixed_values(values.size() - 1, consumer).ok());
    EXPECT_EQ(consumer.values<int32_t>().size(), values.size() + 1);
}

TEST(ParquetV2NativeDecoderTest, PageHeaderRejectsSignedAndV2LevelSizeCorruption) {
    auto parse_header = [](tparquet::PageHeader header) {
        std::vector<uint8_t> bytes;
        ThriftSerializer serializer(/*compact=*/true, 128);
        DORIS_CHECK(serializer.serialize(&header, &bytes).ok());
        if (header.compressed_page_size > 0) {
            bytes.resize(bytes.size() + header.compressed_page_size);
        }
        MemoryBufferedReader reader(bytes);
        tparquet::ColumnMetaData metadata;
        ParquetPageReadContext context(false, "");
        PageReader<false, false> page_reader(&reader, nullptr, 0, bytes.size(), 1, metadata,
                                             context);
        return page_reader.parse_page_header();
    };

    tparquet::PageHeader negative;
    negative.type = tparquet::PageType::DATA_PAGE;
    negative.__set_compressed_page_size(-1);
    negative.__set_uncompressed_page_size(1);
    negative.__isset.data_page_header = true;
    negative.data_page_header.__set_num_values(1);
    EXPECT_TRUE(parse_header(negative).is<ErrorCode::CORRUPTION>());

    tparquet::PageHeader oversized_levels;
    oversized_levels.type = tparquet::PageType::DATA_PAGE_V2;
    oversized_levels.__set_compressed_page_size(1);
    oversized_levels.__set_uncompressed_page_size(1);
    oversized_levels.__isset.data_page_header_v2 = true;
    oversized_levels.data_page_header_v2.__set_num_values(1);
    oversized_levels.data_page_header_v2.__set_num_rows(1);
    oversized_levels.data_page_header_v2.__set_repetition_levels_byte_length(2);
    oversized_levels.data_page_header_v2.__set_definition_levels_byte_length(0);
    EXPECT_TRUE(parse_header(oversized_levels).is<ErrorCode::CORRUPTION>());

    tparquet::PageHeader impossible_counts = oversized_levels;
    impossible_counts.__set_compressed_page_size(0);
    impossible_counts.__set_uncompressed_page_size(0);
    impossible_counts.data_page_header_v2.__set_repetition_levels_byte_length(0);
    impossible_counts.data_page_header_v2.__set_num_nulls(2);
    EXPECT_TRUE(parse_header(impossible_counts).is<ErrorCode::CORRUPTION>());

    tparquet::PageHeader missing_layout;
    missing_layout.type = tparquet::PageType::DATA_PAGE;
    missing_layout.__set_compressed_page_size(0);
    missing_layout.__set_uncompressed_page_size(0);
    EXPECT_TRUE(parse_header(missing_layout).is<ErrorCode::CORRUPTION>());

    auto swapped_layout = oversized_levels;
    swapped_layout.type = tparquet::PageType::DATA_PAGE;
    EXPECT_TRUE(parse_header(swapped_layout).is<ErrorCode::CORRUPTION>());

    auto competing_layouts = negative;
    competing_layouts.__set_compressed_page_size(0);
    competing_layouts.__set_uncompressed_page_size(0);
    competing_layouts.__isset.data_page_header_v2 = true;
    competing_layouts.data_page_header_v2.__set_num_values(0);
    competing_layouts.data_page_header_v2.__set_num_rows(0);
    competing_layouts.data_page_header_v2.__set_num_nulls(0);
    competing_layouts.data_page_header_v2.__set_repetition_levels_byte_length(0);
    competing_layouts.data_page_header_v2.__set_definition_levels_byte_length(0);
    EXPECT_TRUE(parse_header(competing_layouts).is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, CachedHeaderKeepsValidOffsetIndexRectangle) {
    const auto first_page = serialize_plain_int32_page({10});
    const auto second_page = serialize_plain_int32_page({20});
    std::vector<uint8_t> bytes = first_page;
    bytes.insert(bytes.end(), second_page.begin(), second_page.end());
    tparquet::OffsetIndex offset_index;
    std::vector<tparquet::PageLocation> locations(2);
    locations[0].__set_offset(0);
    locations[0].__set_compressed_page_size(first_page.size());
    locations[0].__set_first_row_index(0);
    locations[1].__set_offset(first_page.size());
    locations[1].__set_compressed_page_size(second_page.size());
    locations[1].__set_first_row_index(1);
    offset_index.__set_page_locations(locations);
    const std::string cache_key = "valid-index-cached-header-disk-size";
    auto* page = new DataPage(first_page.size(), true, segment_v2::DATA_PAGE);
    memcpy(page->data(), first_page.data(), first_page.size());
    page->reset_size(first_page.size());
    PageCacheHandle handle;
    StoragePageCache::instance()->insert(StoragePageCache::CacheKey(cache_key, bytes.size(), 0),
                                         page, &handle, segment_v2::DATA_PAGE);
    tparquet::ColumnMetaData metadata;
    metadata.__set_type(tparquet::Type::INT32);
    metadata.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    metadata.__set_num_values(2);
    metadata.__set_total_compressed_size(bytes.size());
    metadata.__set_data_page_offset(0);
    MemoryBufferedReader stream(std::move(bytes));
    PageReader<false, true> reader(&stream, nullptr, 0, metadata.total_compressed_size, 2, metadata,
                                   ParquetPageReadContext(true, cache_key), &offset_index);
    ASSERT_TRUE(reader.parse_page_header().ok());
    EXPECT_EQ(reader._page_statistics.page_cache_hit_counter, 1);
    EXPECT_EQ(reader._offset_index, &offset_index);
    reader.skip_page_data();
    ASSERT_TRUE(reader.next_page().ok());
    EXPECT_FALSE(reader.has_page_cache_handle());
    ASSERT_TRUE(reader.parse_page_header().ok());
    EXPECT_EQ(reader._offset_index, &offset_index);
}

TEST(ParquetV2NativeDecoderTest, ShiftedOffsetIndexFallsBackToSequentialPages) {
    auto data_page = [](int32_t value) {
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE;
        header.__set_compressed_page_size(sizeof(value));
        header.__set_uncompressed_page_size(sizeof(value));
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(1);
        header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        std::vector<uint8_t> payload(sizeof(value));
        memcpy(payload.data(), &value, sizeof(value));
        return serialize_page(header, payload);
    };
    auto verify_fallback = [&](bool cache_hit) {
        const auto first_page = data_page(10);
        const auto second_page = data_page(20);
        std::vector<uint8_t> bytes = first_page;
        bytes.insert(bytes.end(), second_page.begin(), second_page.end());
        bytes.push_back(0);

        tparquet::OffsetIndex offset_index;
        tparquet::PageLocation first_location;
        first_location.__set_offset(0);
        first_location.__set_compressed_page_size(cast_set<int32_t>(first_page.size() + 1));
        first_location.__set_first_row_index(0);
        tparquet::PageLocation second_location;
        second_location.__set_offset(cast_set<int64_t>(first_page.size() + 1));
        second_location.__set_compressed_page_size(cast_set<int32_t>(second_page.size()));
        second_location.__set_first_row_index(1);
        offset_index.__set_page_locations({first_location, second_location});
        EXPECT_TRUE(
                validate_offset_index(offset_index, {.offset = 0, .length = bytes.size()}, 0, 2));

        const std::string cache_key = cache_hit ? "shifted-index-cache-hit" : "";
        if (cache_hit) {
            auto* page = new DataPage(first_page.size(), true, segment_v2::DATA_PAGE);
            memcpy(page->data(), first_page.data(), first_page.size());
            page->reset_size(first_page.size());
            PageCacheHandle handle;
            StoragePageCache::instance()->insert(
                    StoragePageCache::CacheKey(cache_key, bytes.size(), 0), page, &handle,
                    segment_v2::DATA_PAGE);
        }

        tparquet::ColumnMetaData metadata;
        metadata.__set_type(tparquet::Type::INT32);
        metadata.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
        metadata.__set_num_values(2);
        metadata.__set_total_compressed_size(bytes.size());
        metadata.__set_data_page_offset(0);
        MemoryBufferedReader stream(std::move(bytes));
        PageReader<false, true> reader(&stream, nullptr, 0, metadata.total_compressed_size, 2,
                                       metadata, ParquetPageReadContext(cache_hit, cache_key),
                                       &offset_index);

        ASSERT_TRUE(reader.parse_page_header().ok());
        reader.skip_page_data();
        ASSERT_TRUE(reader.next_page().ok());
        // The rectangles above are non-overlapping but shifted one byte from the serialized pages.
        // Discarding the optional index must continue from the first page's real payload end.
        ASSERT_TRUE(reader.parse_page_header().ok());
        const tparquet::PageHeader* parsed = nullptr;
        ASSERT_TRUE(reader.get_page_header(&parsed).ok());
        EXPECT_EQ(parsed->data_page_header.num_values, 1);
    };
    verify_fallback(false);
    verify_fallback(true);
}

TEST(ParquetV2NativeDecoderTest, LazyFlatIndexedSkipValidatesFirstPageCardinality) {
    const auto first_page = serialize_plain_int32_page({10});
    const auto second_page = serialize_plain_int32_page({20, 21});
    const auto third_page = serialize_plain_int32_page({30});
    const auto fourth_page = serialize_plain_int32_page({40, 41});
    std::vector<uint8_t> bytes = first_page;
    const size_t second_offset = bytes.size();
    bytes.insert(bytes.end(), second_page.begin(), second_page.end());
    const size_t third_offset = bytes.size();
    bytes.insert(bytes.end(), third_page.begin(), third_page.end());
    const size_t fourth_offset = bytes.size();
    bytes.insert(bytes.end(), fourth_page.begin(), fourth_page.end());

    tparquet::OffsetIndex offset_index;
    std::vector<tparquet::PageLocation> locations(4);
    locations[0].__set_offset(0);
    locations[0].__set_compressed_page_size(first_page.size());
    locations[0].__set_first_row_index(0);
    locations[1].__set_offset(second_offset);
    locations[1].__set_compressed_page_size(second_page.size());
    locations[1].__set_first_row_index(2);
    locations[2].__set_offset(third_offset);
    locations[2].__set_compressed_page_size(third_page.size());
    locations[2].__set_first_row_index(4);
    locations[3].__set_offset(fourth_offset);
    locations[3].__set_compressed_page_size(fourth_page.size());
    locations[3].__set_first_row_index(5);
    offset_index.__set_page_locations(locations);

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(6);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
    const auto row_ranges = segment_v2::RowRanges::create_single(2, 4);
    ScalarColumnReader<false, true> reader(row_ranges, 6, chunk, &offset_index, nullptr, nullptr);
    ASSERT_TRUE(reader.init(file, &field,
                            ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                 .page_cache_file_key = {},
                                                 .enable_strict_mode = true})
                        .ok());

    FilterMap filter;
    ASSERT_TRUE(filter.init(nullptr, 2, false).ok());
    ColumnPtr values = ColumnInt32::create();
    size_t rows = 0;
    bool eof = false;
    const auto status = reader.read_column_data(values, field.data_type, nullptr, filter, 2, &rows,
                                                &eof, false);
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
}

TEST(ParquetV2NativeDecoderTest, LazyFixedWidthFilterUsesReconciledFirstPageRange) {
    const auto first_page = serialize_plain_int32_page({10, 11});
    const auto second_page = serialize_plain_int32_page({20});
    std::vector<uint8_t> bytes = first_page;
    bytes.insert(bytes.end(), second_page.begin(), second_page.end());
    bytes.push_back(0);

    tparquet::OffsetIndex offset_index;
    tparquet::PageLocation first_location;
    first_location.__set_offset(0);
    first_location.__set_compressed_page_size(first_page.size() + 1);
    first_location.__set_first_row_index(0);
    tparquet::PageLocation second_location;
    second_location.__set_offset(first_page.size() + 1);
    second_location.__set_compressed_page_size(second_page.size());
    second_location.__set_first_row_index(1);
    offset_index.__set_page_locations({first_location, second_location});

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(3);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    chunk.meta_data.__set_encodings({tparquet::Encoding::PLAIN});
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
    const auto row_ranges = segment_v2::RowRanges::create_single(0, 2);
    ScalarColumnReader<false, true> reader(row_ranges, 3, chunk, &offset_index, nullptr, nullptr);
    ASSERT_TRUE(reader.init(file, &field,
                            ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                 .page_cache_file_key = {},
                                                 .enable_strict_mode = true})
                        .ok());

    FilterMap filter;
    ASSERT_TRUE(filter.init(nullptr, 2, false).ok());
    IColumn::Filter row_filter;
    size_t rows = 0;
    bool eof = false;
    bool used_filter = false;
    DirectPredicateExecutionKind execution_kind = DirectPredicateExecutionKind::NONE;
    const auto status = reader.read_fixed_width_filter(
            {create_int32_raw_comparison(0, "ge", TExprOpcode::GE, 0)}, 0, filter, 2, nullptr,
            &row_filter, &rows, &eof, &used_filter, &execution_kind);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(used_filter);
    EXPECT_EQ(rows, 2);
    EXPECT_EQ(row_filter, (IColumn::Filter {1, 1}));
}

// Exercise the adapter and native reader together: an empty fragment must not change the
// predicate domain, and an index fallback must still refresh every subsequent page's row bounds.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): Keep the adapter fixture and oracle together.
void check_fixed_width_filter_across_pages(bool shifted_index) {
    const std::vector<std::vector<uint8_t>> pages {serialize_plain_int32_page({10, 11}),
                                                   serialize_plain_int32_page({20, 21}),
                                                   serialize_plain_int32_page({30, 31})};
    std::vector<uint8_t> bytes;
    tparquet::OffsetIndex offset_index;
    for (size_t page = 0; page < pages.size(); ++page) {
        tparquet::PageLocation location;
        location.__set_offset(bytes.size() + (shifted_index && page > 0 ? 1 : 0));
        location.__set_compressed_page_size(pages[page].size() +
                                            (shifted_index && page == 0 ? 1 : 0));
        location.__set_first_row_index(page * 2);
        offset_index.page_locations.push_back(location);
        bytes.insert(bytes.end(), pages[page].begin(), pages[page].end());
    }
    bytes.push_back(0);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(6);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    chunk.meta_data.__set_encodings({tparquet::Encoding::PLAIN});
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    auto ranges = segment_v2::RowRanges::create_single(0, shifted_index ? 6 : 2);
    if (!shifted_index) {
        ranges.add({4, 6});
    }
    auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
    auto native = std::make_unique<ScalarColumnReader<false, true>>(ranges, 6, chunk, &offset_index,
                                                                    nullptr, nullptr);
    ASSERT_TRUE(native->init(file, &field,
                             ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                  .enable_page_cache = true,
                                                  .page_cache_file_key = "",
                                                  .enable_strict_mode = true})
                        .ok());
    ParquetColumnSchema schema;
    schema.name = "value";
    schema.type = field.data_type;
    NativeColumnReader reader(schema, schema.type, schema.type, nullptr, {});
    reader._native_reader = std::move(native);
    reader._row_group_rows = 6;
    auto projected = ColumnInt32::create();
    IColumn::Filter row_filter;
    int64_t rows = 0;
    bool used_filter = false;
    DirectPredicateExecutionKind kind = DirectPredicateExecutionKind::NONE;
    const auto status = reader.read_with_fixed_width_filter(
            ranges.count(), nullptr, false,
            {create_int32_raw_comparison(0, "gt", TExprOpcode::GT, 10)}, 0, projected.get(),
            &row_filter, &rows, &used_filter, &kind);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(used_filter);
    EXPECT_EQ(rows, ranges.count());
    EXPECT_EQ(kind, DirectPredicateExecutionKind::CONVERTED_FIXED);
    if (shifted_index) {
        EXPECT_EQ(row_filter, (IColumn::Filter {0, 1, 1, 1, 1, 1}));
        EXPECT_EQ(projected->get_data(), (ColumnInt32::Container {11, 20, 21, 30, 31}));
    } else {
        EXPECT_EQ(row_filter, (IColumn::Filter {0, 1, 1, 1}));
        EXPECT_EQ(projected->get_data(), (ColumnInt32::Container {11, 30, 31}));
    }
}

TEST(ParquetV2NativeDecoderTest, FilteredPagesCheckCountsBeforeAdvancing) {
    // The first predicate selected only row five. Row four of this column must
    // never shift into row five if adjacent page counts happen to cancel out.
    for (bool malformed : {false, true}) {
        auto bytes = serialize_plain_int32_page({0, 0, 0, 0}, false, malformed ? 5 : 4);
        auto middle = serialize_plain_int32_page({9, 0, 0, 0});
        auto last = serialize_plain_int32_page({0, 0, 0, 0}, false, malformed ? 3 : 4);
        bytes.insert(bytes.end(), middle.begin(), middle.end());
        bytes.insert(bytes.end(), last.begin(), last.end());
        tparquet::ColumnChunk chunk;
        chunk.meta_data.__set_type(tparquet::Type::INT32);
        chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
        chunk.meta_data.__set_num_values(12);
        chunk.meta_data.__set_total_compressed_size(bytes.size());
        chunk.meta_data.__set_data_page_offset(0);
        chunk.meta_data.__set_encodings({tparquet::Encoding::PLAIN});
        NativeFieldSchema field;
        field.physical_type = tparquet::Type::INT32;
        field.data_type = std::make_shared<DataTypeInt32>();
        field.parquet_schema.__set_type(tparquet::Type::INT32);
        field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
        auto ranges = segment_v2::RowRanges::create_single(0, 12);
        auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
        auto native = std::make_unique<ScalarColumnReader<false, false>>(ranges, 12, chunk, nullptr,
                                                                         nullptr, nullptr);
        ASSERT_TRUE(native->init(file, &field,
                                 ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                      .page_cache_file_key = {},
                                                      .enable_strict_mode = true})
                            .ok());
        ParquetColumnSchema schema;
        schema.name = "value";
        schema.type = field.data_type;
        NativeColumnReader reader(schema, schema.type, schema.type, nullptr, {});
        reader._native_reader = std::move(native);
        reader._row_group_rows = 12;
        auto projected = ColumnInt32::create();
        IColumn::Filter row_filter;
        int64_t rows = 0;
        bool used = false;
        DirectPredicateExecutionKind kind = DirectPredicateExecutionKind::NONE;
        std::array<uint8_t, 12> mask {};
        mask[5] = 1;
        const auto status = reader.read_with_fixed_width_filter(
                12, mask.data(), false, {create_int32_raw_comparison(0, "gt", TExprOpcode::GT, 0)},
                0, projected.get(), &row_filter, &rows, &used, &kind);
        if (malformed) {
            EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
            EXPECT_TRUE(projected->empty());
        } else {
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_TRUE(used);
            EXPECT_EQ(rows, 12);
            EXPECT_EQ(row_filter, (IColumn::Filter {0}));
            EXPECT_TRUE(projected->empty());
        }
    }
}

TEST(ParquetV2NativeDecoderTest, SparseLeafTracksPhysicalRowsAndNullRuns) {
    constexpr size_t rows = 65535;
    std::vector<uint8_t> mask(rows, 0);
    for (size_t i = 12; i < rows; i += 2048) mask[i] = 1;
    FilterMap filter;
    ASSERT_TRUE(filter.init(mask.data(), rows, false).ok());
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "sparse-leaf");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto charged = [&] {
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        return tracker->consumption();
    };
    const auto start = charged();
    {
        tparquet::ColumnChunk chunk;
        auto ranges = segment_v2::RowRanges::create_single(0, rows);
        ScalarColumnReader<false, false> reader(ranges, rows, chunk, nullptr, nullptr, nullptr);
        auto& runs = reader._null_run_lengths;
        auto& selection = reader._select_vector;
        const auto before = charged();
        runs.assign(rows, 1);
        EXPECT_EQ(charged() - before, runs.capacity() * sizeof(uint16_t));
        const auto after_runs = charged();
        for (int i = 0; i < 2; ++i) {
            ASSERT_TRUE(selection.init(runs, rows, nullptr, &filter, 0).ok());
            EXPECT_EQ(selection.num_filtered(), rows - 32);
            EXPECT_EQ(charged() - after_runs,
                      selection._data_map.capacity() * sizeof(ColumnSelectVector::DataReadType));
        }
    }
    EXPECT_EQ(charged(), start);
}

TEST(ParquetV2NativeDecoderTest, FixedWidthFilterSkipsEmptyPageFragments) {
    check_fixed_width_filter_across_pages(false);
}

TEST(ParquetV2NativeDecoderTest, FixedWidthFilterContinuesAfterOffsetIndexFallback) {
    check_fixed_width_filter_across_pages(true);
}

TEST(ParquetV2NativeDecoderTest, SparseNonNullFilterAcrossPageFragmentsPreservesCursor) {
    constexpr size_t page_rows = 40;
    constexpr size_t first_read = 72;
    std::vector<int32_t> values(page_rows);
    std::iota(values.begin(), values.end(), 0);
    auto bytes = serialize_plain_int32_page(values);
    std::iota(values.begin(), values.end(), page_rows);
    const auto second_page = serialize_plain_int32_page(values);
    bytes.insert(bytes.end(), second_page.begin(), second_page.end());

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(2 * page_rows);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    chunk.meta_data.__set_encodings({tparquet::Encoding::PLAIN});
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
    const auto ranges = segment_v2::RowRanges::create_single(0, 2 * page_rows);
    auto native = std::make_unique<ScalarColumnReader<false, false>>(ranges, 2 * page_rows, chunk,
                                                                     nullptr, nullptr, nullptr);
    ASSERT_TRUE(native->init(file, &field,
                             ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                  .page_cache_file_key = {},
                                                  .enable_strict_mode = true})
                        .ok());
    ParquetColumnSchema schema;
    schema.name = "value";
    schema.type = field.data_type;
    NativeColumnReader reader(schema, schema.type, schema.type, nullptr, {});
    reader._native_reader = std::move(native);
    reader._row_group_rows = 2 * page_rows;

    const VExprSPtrs predicates {create_int32_raw_comparison(0, "ge", TExprOpcode::GE, 39)};
    std::array<uint8_t, first_read> sparse {};
    for (const size_t row : {1, 31, 39, 40, 42, 71}) {
        sparse[row] = 1;
    }
    auto projected = ColumnInt32::create();
    IColumn::Filter row_filter;
    int64_t rows = 0;
    bool used_filter = false;
    DirectPredicateExecutionKind kind = DirectPredicateExecutionKind::NONE;
    auto read = [&](size_t count, const uint8_t* mask) {
        return reader.read_with_fixed_width_filter(count, mask, false, predicates, 0,
                                                   projected.get(), &row_filter, &rows,
                                                   &used_filter, &kind);
    };

    ASSERT_TRUE(read(sparse.size(), sparse.data()).ok());
    EXPECT_TRUE(used_filter);
    EXPECT_EQ(rows, first_read);
    EXPECT_EQ(row_filter, (IColumn::Filter {0, 0, 1, 1, 1, 1}));
    EXPECT_EQ(projected->get_data(), (ColumnInt32::Container {39, 40, 42, 71}));

    // The second request starts at the unread tail of the second page.
    const std::array<uint8_t, 2 * page_rows - first_read> tail {1, 0, 0, 0, 0, 0, 0, 1};
    ASSERT_TRUE(read(tail.size(), tail.data()).ok());
    EXPECT_TRUE(used_filter);
    EXPECT_EQ(rows, tail.size());
    EXPECT_EQ(row_filter, (IColumn::Filter {1, 1}));
    EXPECT_EQ(projected->get_data(), (ColumnInt32::Container {39, 40, 42, 71, 72, 79}));
}

TEST(ParquetV2NativeDecoderTest, LazyFlatIndexedFallbackUsesReconciledFirstPageRange) {
    const auto first_page = serialize_plain_int32_page({10, 11});
    const auto second_page = serialize_plain_int32_page({20});
    std::vector<uint8_t> bytes = first_page;
    bytes.insert(bytes.end(), second_page.begin(), second_page.end());
    bytes.push_back(0);

    tparquet::OffsetIndex offset_index;
    tparquet::PageLocation first_location;
    first_location.__set_offset(0);
    first_location.__set_compressed_page_size(first_page.size() + 1);
    first_location.__set_first_row_index(0);
    tparquet::PageLocation second_location;
    second_location.__set_offset(first_page.size() + 1);
    second_location.__set_compressed_page_size(second_page.size());
    second_location.__set_first_row_index(1);
    offset_index.__set_page_locations({first_location, second_location});

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(3);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
    const auto row_ranges = segment_v2::RowRanges::create_single(0, 3);
    ScalarColumnReader<false, true> reader(row_ranges, 3, chunk, &offset_index, nullptr, nullptr);
    ASSERT_TRUE(reader.init(file, &field,
                            ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                 .page_cache_file_key = {},
                                                 .enable_strict_mode = true})
                        .ok());

    FilterMap filter;
    ASSERT_TRUE(filter.init(nullptr, 2, false).ok());
    ColumnPtr values = ColumnInt32::create();
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(
            reader.read_column_data(values, field.data_type, nullptr, filter, 2, &rows, &eof, false)
                    .ok());
    ASSERT_EQ(rows, 2);
    EXPECT_EQ(assert_cast<const ColumnInt32&>(*values).get_data(),
              (ColumnInt32::Container {10, 11}));
    values = ColumnInt32::create();
    ASSERT_TRUE(
            reader.read_column_data(values, field.data_type, nullptr, filter, 1, &rows, &eof, false)
                    .ok());
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(assert_cast<const ColumnInt32&>(*values).get_data(), (ColumnInt32::Container {20}));
}

TEST(ParquetV2NativeDecoderTest, LazyNestedV2SeekValidatesFirstPageRowRange) {
    auto make_page = [](int32_t value) {
        const std::vector<uint8_t> repetition_levels {2, 0};
        std::vector<uint8_t> payload = repetition_levels;
        const auto* value_bytes = reinterpret_cast<const uint8_t*>(&value);
        payload.insert(payload.end(), value_bytes, value_bytes + sizeof(value));
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE_V2;
        header.__set_compressed_page_size(payload.size());
        header.__set_uncompressed_page_size(payload.size());
        header.__isset.data_page_header_v2 = true;
        header.data_page_header_v2.__set_num_values(1);
        header.data_page_header_v2.__set_num_rows(1);
        header.data_page_header_v2.__set_num_nulls(0);
        header.data_page_header_v2.__set_encoding(tparquet::Encoding::PLAIN);
        header.data_page_header_v2.__set_repetition_levels_byte_length(repetition_levels.size());
        header.data_page_header_v2.__set_definition_levels_byte_length(0);
        header.data_page_header_v2.__set_is_compressed(false);
        return serialize_page(header, payload);
    };
    const auto first_page = make_page(10);
    const auto second_page = make_page(20);
    std::vector<uint8_t> bytes = first_page;
    const size_t second_offset = bytes.size();
    bytes.insert(bytes.end(), second_page.begin(), second_page.end());

    tparquet::OffsetIndex offset_index;
    tparquet::PageLocation first_location;
    first_location.__set_offset(0);
    first_location.__set_compressed_page_size(first_page.size());
    first_location.__set_first_row_index(0);
    tparquet::PageLocation second_location;
    second_location.__set_offset(second_offset);
    second_location.__set_compressed_page_size(second_page.size());
    second_location.__set_first_row_index(2);
    offset_index.__set_page_locations({first_location, second_location});

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(2);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.repetition_level = 1;
    ParquetPageReadContext context(false, "");
    MemoryBufferedReader stream(bytes);
    ColumnChunkReader<true, true> reader(&stream, &chunk, &field, &offset_index, 3, nullptr,
                                         context);

    ASSERT_TRUE(reader.init().ok());
    EXPECT_EQ(stream.read_count(), 0);
    const auto status = reader.seek_to_nested_row(2);
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Compare all read modes with one fixture.
TEST(ParquetV2NativeDecoderTest, SelectedLaterPageReconcilesRangesAfterIndexFallback) {
    for (const bool shrinking : {false, true}) {
        for (const int mode : {0, 1, 2}) {
            for (const size_t batch_size : {1, 2, 3}) {
                for (const bool cache_hit : {false, true}) {
                    SCOPED_TRACE(testing::Message()
                                 << "mode=" << mode << ", batch=" << batch_size
                                 << ", cache=" << cache_hit << ", shrinking=" << shrinking);
                    const std::vector<std::vector<int32_t>> values {
                            {10, 11}, {20, 21, 22}, {30, 31}};
                    std::vector<uint8_t> bytes(1, 0);
                    auto dictionary = ColumnInt32::create();
                    dictionary->get_data() = {10, 11, 20, 21, 22, 30, 31};
                    if (mode == 2) {
                        std::vector<uint8_t> payload(dictionary->size() * sizeof(int32_t));
                        memcpy(payload.data(), dictionary->get_data().data(), payload.size());
                        tparquet::PageHeader header;
                        header.__set_type(tparquet::PageType::DICTIONARY_PAGE);
                        header.__set_compressed_page_size(payload.size());
                        header.__set_uncompressed_page_size(payload.size());
                        tparquet::DictionaryPageHeader data;
                        data.__set_num_values(dictionary->size());
                        data.__set_encoding(tparquet::Encoding::PLAIN);
                        header.__set_dictionary_page_header(data);
                        auto page = serialize_page(header, payload);
                        bytes.insert(bytes.end(), page.begin(), page.end());
                    }
                    const size_t data_offset = bytes.size();
                    tparquet::OffsetIndex index;
                    std::vector<std::vector<uint8_t>> pages;
                    uint32_t next_id = 0;
                    for (size_t i = 0; i < values.size(); ++i) {
                        if (mode == 2) {
                            faststring ids;
                            RleEncoder<uint32_t> encoder(&ids, 3);
                            for (size_t j = 0; j < values[i].size(); ++j) {
                                encoder.Put(next_id++);
                            }
                            for (size_t j = values[i].size(); j < 8; ++j) {
                                encoder.Put(0);
                            }
                            encoder.Flush();
                            std::vector<uint8_t> payload(ids.size() + 1, 3);
                            memcpy(payload.data() + 1, ids.data(), ids.size());
                            tparquet::PageHeader header;
                            header.__set_type(tparquet::PageType::DATA_PAGE);
                            header.__set_compressed_page_size(payload.size());
                            header.__set_uncompressed_page_size(payload.size());
                            tparquet::DataPageHeader data;
                            data.__set_num_values(values[i].size());
                            data.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
                            data.__set_definition_level_encoding(tparquet::Encoding::RLE);
                            data.__set_repetition_level_encoding(tparquet::Encoding::RLE);
                            header.__set_data_page_header(data);
                            pages.push_back(serialize_page(header, payload));
                        } else {
                            pages.push_back(serialize_plain_int32_page(values[i]));
                        }
                        tparquet::PageLocation location;
                        location.__set_offset(bytes.size());
                        location.__set_compressed_page_size(pages.back().size() - (i == 1 ? 1 : 0));
                        // Reconciliation can expand a selected range or remove it entirely.
                        // Neither case may advance using the stale indexed page boundary.
                        location.__set_first_row_index(shrinking && i == 2 ? 6 : i * 2);
                        index.page_locations.push_back(location);
                        bytes.insert(bytes.end(), pages.back().begin(), pages.back().end());
                    }
                    const std::string cache_key =
                            fmt::format("selected-late-{}-{}-{}", mode, batch_size, shrinking);
                    if (cache_hit) {
                        auto* page = new DataPage(pages[1].size(), true, segment_v2::DATA_PAGE);
                        memcpy(page->data(), pages[1].data(), pages[1].size());
                        page->reset_size(pages[1].size());
                        PageCacheHandle handle;
                        StoragePageCache::instance()->insert(
                                StoragePageCache::CacheKey(cache_key, bytes.size(),
                                                           index.page_locations[1].offset),
                                page, &handle, segment_v2::DATA_PAGE);
                    }
                    tparquet::ColumnChunk chunk;
                    chunk.meta_data.__set_type(tparquet::Type::INT32);
                    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
                    chunk.meta_data.__set_num_values(7);
                    chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
                    chunk.meta_data.__set_data_page_offset(data_offset);
                    chunk.meta_data.__set_encodings({tparquet::Encoding::PLAIN});
                    if (mode == 2) {
                        chunk.meta_data.__set_dictionary_page_offset(1);
                        chunk.meta_data.__set_encodings(
                                {tparquet::Encoding::PLAIN, tparquet::Encoding::RLE_DICTIONARY});
                    }
                    NativeFieldSchema field;
                    field.physical_type = tparquet::Type::INT32;
                    field.data_type = std::make_shared<DataTypeInt32>();
                    field.parquet_schema.__set_type(tparquet::Type::INT32);
                    field.parquet_schema.__set_repetition_type(
                            tparquet::FieldRepetitionType::REQUIRED);
                    const auto ranges = segment_v2::RowRanges::create_single(shrinking ? 5 : 2,
                                                                             shrinking ? 6 : 5);
                    const size_t expected_rows = shrinking ? 1 : 3;
                    auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
                    ScalarColumnReader<false, true> reader(ranges, 7, chunk, &index, nullptr,
                                                           nullptr);
                    ASSERT_TRUE(reader.init(file, &field,
                                            ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                                 .enable_page_cache = true,
                                                                 .page_cache_file_key =
                                                                         cache_hit ? cache_key : "",
                                                                 .enable_strict_mode = true})
                                        .ok());
                    FilterMap filter;
                    ASSERT_TRUE(filter.init(nullptr, expected_rows, false).ok());
                    ColumnPtr ordinary = ColumnInt32::create();
                    auto projected = ColumnInt32::create();
                    size_t consumed = 0;
                    bool eof = false;
                    for (size_t call = 0; consumed < expected_rows && !eof; ++call) {
                        ASSERT_LT(call, 8);
                        size_t rows = 0;
                        Status status;
                        IColumn::Filter row_filter;
                        bool used = false;
                        const size_t count = std::min(batch_size, expected_rows - consumed);
                        if (mode == 0) {
                            status = reader.read_column_data(ordinary, field.data_type, nullptr,
                                                             filter, count, &rows, &eof, false);
                        } else if (mode == 1) {
                            DirectPredicateExecutionKind kind = DirectPredicateExecutionKind::NONE;
                            status = reader.read_fixed_width_filter(
                                    {create_int32_raw_comparison(0, "gt", TExprOpcode::GT, 0)}, 0,
                                    filter, count, projected.get(), &row_filter, &rows, &eof, &used,
                                    &kind);
                        } else {
                            size_t survivors = 0;
                            bool direct = false;
                            status = reader.read_dictionary_filter(
                                    IColumn::Filter(7, 1), filter, count, dictionary.get(),
                                    projected.get(), nullptr, &row_filter, &survivors, &rows, &eof,
                                    &direct, &used);
                            EXPECT_EQ(survivors, rows);
                        }
                        ASSERT_TRUE(status.ok()) << status;
                        if (mode != 0) {
                            EXPECT_TRUE(used);
                            EXPECT_EQ(row_filter, IColumn::Filter(rows, 1));
                        }
                        consumed += rows;
                    }
                    EXPECT_EQ(consumed, expected_rows);
                    const auto& actual =
                            mode == 0 ? assert_cast<const ColumnInt32&>(*ordinary) : *projected;
                    EXPECT_EQ(actual.get_data(), (shrinking ? ColumnInt32::Container {30}
                                                            : ColumnInt32::Container {20, 21, 22}));
                    EXPECT_EQ(reader.column_statistics().page_cache_hit_counter > 0, cache_hit);
                }
            }
        }
    }
}

// Serialize independent page versions and row shapes so navigation tests do not inherit a writer's
// fixed page layout. Expected values are derived from the physical row sequence, never the index.
struct NestedNavigationFile {
    std::vector<uint8_t> bytes {0};
    tparquet::ColumnChunk chunk;
    tparquet::OffsetIndex index;
    NativeFieldSchema field;
    size_t rows = 0;
    std::vector<bool> page_versions;
    std::vector<std::vector<int32_t>> row_values;
    std::vector<std::vector<uint8_t>> pages;

    // Keep page serialization and the independent physical-row oracle in one fixture constructor.
    // NOLINTNEXTLINE(readability-function-cognitive-complexity,readability-function-size)
    NestedNavigationFile(const std::vector<bool>& v2, const std::vector<size_t>& page_rows,
                         bool repeated = false, bool dictionary = false, bool nullable = false,
                         bool nested = true)
            : page_versions(v2) {
        field.physical_type = tparquet::Type::INT32;
        field.data_type = std::make_shared<DataTypeInt32>();
        field.repetition_level = nested ? 1 : 0;
        field.definition_level = nullable ? 1 : 0;
        if (nullable) {
            field.data_type = make_nullable(field.data_type);
        }
        field.parquet_schema.__set_type(tparquet::Type::INT32);
        field.parquet_schema.__set_repetition_type(
                nullable ? tparquet::FieldRepetitionType::OPTIONAL
                         : tparquet::FieldRepetitionType::REQUIRED);
        const size_t row_count = std::accumulate(page_rows.begin(), page_rows.end(), size_t {0});
        const size_t value_count = row_count * (repeated ? 2 : 1);
        if (dictionary) {
            std::vector<int32_t> dictionary_values(value_count);
            std::iota(dictionary_values.begin(), dictionary_values.end(), 100);
            std::vector<uint8_t> payload(value_count * sizeof(int32_t));
            memcpy(payload.data(), dictionary_values.data(), payload.size());
            tparquet::PageHeader header;
            header.__set_type(tparquet::PageType::DICTIONARY_PAGE);
            header.__set_compressed_page_size(payload.size());
            header.__set_uncompressed_page_size(payload.size());
            tparquet::DictionaryPageHeader data;
            data.__set_num_values(value_count);
            data.__set_encoding(tparquet::Encoding::PLAIN);
            header.__set_dictionary_page_header(data);
            const auto page = serialize_page(header, payload);
            bytes.insert(bytes.end(), page.begin(), page.end());
            chunk.meta_data.__set_dictionary_page_offset(1);
        }
        chunk.meta_data.__set_data_page_offset(bytes.size());
        size_t value_index = 0;
        for (size_t i = 0; i < v2.size(); ++i) {
            std::vector<int32_t> values;
            std::vector<uint32_t> levels;
            std::vector<uint32_t> definitions;
            for (size_t row = 0; row < page_rows[i]; ++row) {
                row_values.emplace_back();
                for (size_t element = 0; element < (repeated ? size_t {2} : size_t {1});
                     ++element) {
                    levels.push_back(element == 0 ? 0 : 1);
                    const bool is_null = nullable && value_index % 3 == 1;
                    const int32_t value = 100 + value_index++;
                    definitions.push_back(is_null ? 0 : 1);
                    if (!is_null) {
                        values.push_back(value);
                    }
                    row_values.back().push_back(is_null ? std::numeric_limits<int32_t>::min()
                                                        : value);
                }
            }
            faststring encoded_levels;
            std::vector<uint8_t> payload;
            if (nested) {
                RleEncoder<uint32_t> level_encoder(&encoded_levels, 1);
                for (const auto level : levels) {
                    level_encoder.Put(level);
                }
                for (size_t padding = levels.size(); padding % 8 != 0; ++padding) {
                    level_encoder.Put(0);
                }
                level_encoder.Flush();
                if (!v2[i]) {
                    const uint32_t size = encoded_levels.size();
                    const auto* raw = reinterpret_cast<const uint8_t*>(&size);
                    payload.insert(payload.end(), raw, raw + sizeof(size));
                }
                payload.insert(payload.end(), encoded_levels.data(),
                               encoded_levels.data() + encoded_levels.size());
            }
            faststring encoded_definitions;
            if (nullable) {
                RleEncoder<uint32_t> def_encoder(&encoded_definitions, 1);
                for (const auto level : definitions) {
                    def_encoder.Put(level);
                }
                for (size_t padding = definitions.size(); padding % 8 != 0; ++padding) {
                    def_encoder.Put(0);
                }
                def_encoder.Flush();
                if (!v2[i]) {
                    const uint32_t size = encoded_definitions.size();
                    const auto* raw = reinterpret_cast<const uint8_t*>(&size);
                    payload.insert(payload.end(), raw, raw + sizeof(size));
                }
                payload.insert(payload.end(), encoded_definitions.data(),
                               encoded_definitions.data() + encoded_definitions.size());
            }
            if (dictionary) {
                faststring ids;
                RleEncoder<uint32_t> encoder(&ids, 8);
                for (const auto value : values) {
                    encoder.Put(value - 100);
                }
                for (size_t padding = values.size(); padding % 8 != 0; ++padding) {
                    encoder.Put(0);
                }
                encoder.Flush();
                payload.push_back(8);
                payload.insert(payload.end(), ids.data(), ids.data() + ids.size());
            } else {
                const auto* raw = reinterpret_cast<const uint8_t*>(values.data());
                payload.insert(payload.end(), raw, raw + values.size() * sizeof(int32_t));
            }
            const auto encoding =
                    dictionary ? tparquet::Encoding::RLE_DICTIONARY : tparquet::Encoding::PLAIN;
            tparquet::PageHeader header;
            header.__set_type(v2[i] ? tparquet::PageType::DATA_PAGE_V2
                                    : tparquet::PageType::DATA_PAGE);
            header.__set_compressed_page_size(payload.size());
            header.__set_uncompressed_page_size(payload.size());
            if (v2[i]) {
                tparquet::DataPageHeaderV2 data;
                data.__set_num_values(levels.size());
                data.__set_num_rows(page_rows[i]);
                data.__set_num_nulls(levels.size() - values.size());
                data.__set_encoding(encoding);
                data.__set_repetition_levels_byte_length(encoded_levels.size());
                data.__set_definition_levels_byte_length(encoded_definitions.size());
                data.__set_is_compressed(false);
                header.__set_data_page_header_v2(data);
            } else {
                tparquet::DataPageHeader data;
                data.__set_num_values(levels.size());
                data.__set_encoding(encoding);
                data.__set_repetition_level_encoding(tparquet::Encoding::RLE);
                data.__set_definition_level_encoding(tparquet::Encoding::RLE);
                header.__set_data_page_header(data);
            }
            pages.push_back(serialize_page(header, payload));
            tparquet::PageLocation location;
            location.__set_offset(bytes.size());
            location.__set_compressed_page_size(pages.back().size());
            location.__set_first_row_index(rows);
            index.page_locations.push_back(location);
            rows += page_rows[i];
            bytes.insert(bytes.end(), pages.back().begin(), pages.back().end());
        }
        chunk.meta_data.__set_type(tparquet::Type::INT32);
        chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
        chunk.meta_data.__set_num_values(value_count);
        chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
        chunk.meta_data.__set_encodings(
                dictionary
                        ? std::vector<tparquet::Encoding::type> {tparquet::Encoding::PLAIN,
                                                                 tparquet::Encoding::RLE_DICTIONARY}
                        : std::vector<tparquet::Encoding::type> {tparquet::Encoding::PLAIN});
    }

    // Keep every reader mode on the same fixture and EOF/progress checks.
    // NOLINTNEXTLINE(readability-function-cognitive-complexity,readability-function-size)
    Status read(const RowRanges& ranges, size_t batch_size, bool indexed, bool cache,
                std::vector<int32_t>* actual, bool levels_only = false, int flat_mode = 0,
                int64_t* parsed_headers = nullptr) {
        static size_t cache_id = 0;
        const std::string cache_key = cache ? fmt::format("nested-navigation-{}", ++cache_id) : "";
        if (cache) {
            for (size_t i = 0; i < pages.size(); ++i) {
                auto* page = new DataPage(pages[i].size(), true, segment_v2::DATA_PAGE);
                memcpy(page->data(), pages[i].data(), pages[i].size());
                page->reset_size(pages[i].size());
                PageCacheHandle handle;
                StoragePageCache::instance()->insert(
                        StoragePageCache::CacheKey(cache_key, bytes.size(),
                                                   index.page_locations[i].offset),
                        page, &handle, segment_v2::DATA_PAGE);
            }
        }
        auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
        // NOLINTNEXTLINE(readability-function-cognitive-complexity): Share assertions across template modes.
        auto read_with = [&]<bool NESTED, bool INDEXED>() -> Status {
            ScalarColumnReader<NESTED, INDEXED> reader(
                    ranges, rows, chunk, indexed ? &index : nullptr, nullptr, nullptr);
            RETURN_IF_ERROR(reader.init(file, &field,
                                        ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                             .enable_page_cache = true,
                                                             .page_cache_file_key = cache_key,
                                                             .enable_strict_mode = true}));
            if constexpr (NESTED) {
                reader.set_column_in_nested();
            }
            FilterMap filter;
            RETURN_IF_ERROR(filter.init(nullptr, rows, false));
            bool eof = false;
            size_t calls = 0;
            while (!eof) {
                if (++calls > rows + pages.size() + 1) {
                    return Status::InternalError("Nested navigation did not reach EOF");
                }
                ColumnPtr output = field.data_type->create_column();
                size_t read_rows = 0;
                if (levels_only) {
                    RETURN_IF_ERROR(
                            reader.read_column_levels(filter, batch_size, &read_rows, &eof));
                    actual->insert(actual->end(), read_rows, 0);
                } else if (flat_mode != 0) {
                    auto projected = ColumnInt32::create();
                    IColumn::Filter row_filter;
                    bool used = false;
                    if (flat_mode == 1) {
                        DirectPredicateExecutionKind kind = DirectPredicateExecutionKind::NONE;
                        RETURN_IF_ERROR(reader.read_fixed_width_filter(
                                {create_int32_raw_comparison(0, "gt", TExprOpcode::GT, 0)}, 0,
                                filter, batch_size, projected.get(), &row_filter, &read_rows, &eof,
                                &used, &kind));
                    } else {
                        auto dictionary = ColumnInt32::create();
                        for (int32_t i = 0; i < chunk.meta_data.num_values; ++i) {
                            dictionary->insert_value(100 + i);
                        }
                        size_t survivors = 0;
                        bool direct = false;
                        RETURN_IF_ERROR(reader.read_dictionary_filter(
                                IColumn::Filter(chunk.meta_data.num_values, 1), filter, batch_size,
                                dictionary.get(), projected.get(), nullptr, &row_filter, &survivors,
                                &read_rows, &eof, &direct, &used));
                        EXPECT_EQ(survivors, read_rows);
                    }
                    EXPECT_TRUE(used);
                    EXPECT_EQ(row_filter, IColumn::Filter(read_rows, 1));
                    actual->insert(actual->end(), projected->get_data().begin(),
                                   projected->get_data().end());
                } else {
                    RETURN_IF_ERROR(reader.read_column_data(output, field.data_type, nullptr,
                                                            filter, batch_size, &read_rows, &eof,
                                                            false));
                    if (field.data_type->is_nullable()) {
                        const auto& nullable_output = assert_cast<const ColumnNullable&>(*output);
                        const auto& values =
                                assert_cast<const ColumnInt32&>(nullable_output.get_nested_column())
                                        .get_data();
                        for (size_t i = 0; i < values.size(); ++i) {
                            actual->push_back(nullable_output.is_null_at(i)
                                                      ? std::numeric_limits<int32_t>::min()
                                                      : values[i]);
                        }
                    } else {
                        const auto& values = assert_cast<const ColumnInt32&>(*output).get_data();
                        actual->insert(actual->end(), values.begin(), values.end());
                    }
                }
            }
            if (parsed_headers != nullptr) {
                *parsed_headers = reader.column_statistics().parse_page_header_num;
            }
            return Status::OK();
        };
        if (field.repetition_level != 0) {
            return indexed ? read_with.template operator()<true, true>()
                           : read_with.template operator()<true, false>();
        }
        return indexed ? read_with.template operator()<false, true>()
                       : read_with.template operator()<false, false>();
    }

    bool rejects_fallback(const RowRanges& ranges, int stale_page) const {
        if (stale_page <= 0 || !page_versions.front()) {
            return false;
        }
        auto selected = [&](size_t row) {
            for (size_t i = 0; i < ranges.range_size(); ++i) {
                const auto logical_row = cast_set<int64_t>(row);
                if (ranges.get_range_from(i) <= logical_row &&
                    logical_row < ranges.get_range_to(i)) {
                    return true;
                }
            }
            return false;
        };
        auto page_selected = [&](int page) {
            const size_t start = index.page_locations[page].first_row_index;
            const size_t end = page + 1 == page_versions.size()
                                       ? rows
                                       : index.page_locations[page + 1].first_row_index;
            for (size_t row = start; row < end; ++row) {
                if (selected(row)) {
                    return true;
                }
            }
            return false;
        };
        if (!page_selected(stale_page)) {
            return false;
        }
        for (int page = 0; page < stale_page; ++page) {
            if (page > 0 && !page_selected(page)) {
                return true;
            }
            const size_t end = index.page_locations[page + 1].first_row_index;
            if (!page_versions[page] && !selected(end - 1)) {
                return true;
            }
        }
        return false;
    }

    std::vector<int32_t> expected(const RowRanges& ranges) const {
        std::vector<int32_t> result;
        for (size_t i = 0; i < ranges.range_size(); ++i) {
            for (int64_t row = ranges.get_range_from(i); row < ranges.get_range_to(i); ++row) {
                result.insert(result.end(), row_values[row].begin(), row_values[row].end());
            }
        }
        return result;
    }
};

TEST(ParquetV2NativeDecoderTest, IncompleteOffsetIndexCannotRelabelMixedPageRows) {
    for (const bool dictionary : {false, true}) {
        NestedNavigationFile file({true, true, false}, {1, 1, 2}, true, dictionary);
        file.index.page_locations.erase(file.index.page_locations.begin() + 1);
        file.index.page_locations.back().first_row_index = 1;
        const ColumnChunkRange range {.offset = 1, .length = file.bytes.size() - 1};
        const bool usable = validate_offset_index(file.index, range,
                                                  file.chunk.meta_data.data_page_offset, file.rows);
        EXPECT_FALSE(usable);
        const auto selection = RowRanges::create_single(1, 2);
        std::vector<int32_t> actual;
        ASSERT_TRUE(file.read(selection, 1, usable, false, &actual).ok());
        EXPECT_EQ(actual, file.expected(selection));
    }
}

TEST(ParquetV2NativeDecoderTest, IndexGapsWithAuxiliaryPagesOrPaddingRemainReadable) {
    for (const bool auxiliary : {false, true}) {
        for (const bool dictionary : {false, true}) {
            NestedNavigationFile file({true, false, true}, {1, 1, 1}, true, dictionary);
            std::vector<uint8_t> extra(16, 0);
            if (auxiliary) {
                tparquet::PageHeader header;
                header.__set_type(tparquet::PageType::INDEX_PAGE);
                header.__set_compressed_page_size(extra.size());
                header.__set_uncompressed_page_size(extra.size());
                header.__set_index_page_header(tparquet::IndexPageHeader {});
                extra = serialize_page(header, extra);
                const size_t offset = file.index.page_locations[1].offset;
                file.bytes.insert(file.bytes.begin() + offset, extra.begin(), extra.end());
                for (size_t i = 1; i < file.index.page_locations.size(); ++i) {
                    file.index.page_locations[i].offset += extra.size();
                }
            } else {
                file.bytes.insert(file.bytes.end(), extra.begin(), extra.end());
            }
            file.chunk.meta_data.total_compressed_size += extra.size();
            const bool usable = validate_offset_index(
                    file.index, {.offset = 1, .length = file.bytes.size() - 1},
                    file.chunk.meta_data.data_page_offset, file.rows);
            EXPECT_FALSE(usable);
            const auto ranges = RowRanges::create_single(0, 3);
            std::vector<int32_t> actual;
            ASSERT_TRUE(file.read(ranges, 1, usable, false, &actual).ok());
            EXPECT_EQ(actual, file.expected(ranges));
        }
    }
}

TEST(ParquetV2NativeDecoderTest, OffsetIndexRequiresCompleteDataByteCoverage) {
    const ColumnChunkRange range {.offset = 100, .length = 100};
    tparquet::OffsetIndex index;
    for (int i = 0; i < 3; ++i) {
        tparquet::PageLocation location;
        location.__set_offset(110 + i * 30);
        location.__set_compressed_page_size(30);
        location.__set_first_row_index(i);
        index.page_locations.push_back(location);
    }
    // The prefix belongs to a dictionary; the complete data-page suffix is still indexed.
    ASSERT_TRUE(validate_offset_index(index, range, 110, 3));
    for (size_t omitted = 0; omitted < 3; ++omitted) {
        auto incomplete = index;
        incomplete.page_locations.erase(incomplete.page_locations.begin() + omitted);
        EXPECT_FALSE(validate_offset_index(incomplete, range, 110, 3)) << omitted;
    }
    auto gap = index;
    --gap.page_locations[0].compressed_page_size;
    EXPECT_FALSE(validate_offset_index(gap, range, 110, 3));
    // Unclassified trailing bytes could be padding, an auxiliary page, or an omitted data page.
    // Decline the optional index instead of interpreting those bytes as harmless padding.
    EXPECT_FALSE(validate_offset_index(index, {.offset = 100, .length = 101}, 110, 3));
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Share sparse-I/O assertions across modes.
TEST(ParquetV2NativeDecoderTest, SparseIndexedReadsKeepUnselectedPagesLazy) {
    for (int versions = 0; versions < 16; ++versions) {
        for (const bool nested : {false, true}) {
            for (const bool cache : {false, true}) {
                for (int mode = 0; mode < 3; ++mode) {
                    SCOPED_TRACE(testing::Message()
                                 << "versions=" << versions << ", nested=" << nested
                                 << ", cache=" << cache << ", mode=" << mode);
                    NestedNavigationFile file({bool(versions & 1), bool(versions & 2),
                                               bool(versions & 4), bool(versions & 8)},
                                              {1, 3, 1, 2}, nested, mode == 2, nested, nested);
                    const auto ranges = RowRanges::create_single(5, 6);
                    std::vector<int32_t> actual;
                    const bool levels_only = nested && mode == 1;
                    int64_t headers = 0;
                    const auto status = file.read(ranges, 1, true, cache, &actual, levels_only,
                                                  nested ? 0 : mode, &headers);
                    ASSERT_TRUE(status.ok()) << status;
                    EXPECT_EQ(actual,
                              levels_only ? std::vector<int32_t>(1, 0) : file.expected(ranges));
                    // A first nested V1 page retains the existing sequential policy. Otherwise
                    // only the first and selected data headers (plus a dictionary) are needed.
                    EXPECT_EQ(headers, (nested && !(versions & 1) ? 4 : 2) + (mode == 2));
                }
            }
        }
    }
}

TEST(ParquetV2NativeDecoderTest, PartialNestedPageRejectsUnsafeFallback) {
    for (const bool cache : {false, true}) {
        for (const bool levels_only : {false, true}) {
            NestedNavigationFile file({true, false, false}, {1, 3, 2}, true);
            --file.index.page_locations.back().compressed_page_size;
            auto ranges = RowRanges::create_single(1, 2);
            ranges.add({4, 5});
            std::vector<int32_t> actual;
            const auto status = file.read(ranges, 1, true, cache, &actual, levels_only);
            EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
            EXPECT_EQ(actual, levels_only ? std::vector<int32_t>(1, 0) : file.row_values[1]);
        }
    }
}

TEST(ParquetV2NativeDecoderTest, FinalNestedFallbackPreservesColumnValueCount) {
    for (const bool repeated : {false, true}) {
        for (const bool cache : {false, true}) {
            NestedNavigationFile file({true, false}, {1, 1}, repeated);
            --file.index.page_locations.back().compressed_page_size;
            const auto ranges = RowRanges::create_single(0, 2);
            std::vector<int32_t> actual;
            const auto status = file.read(ranges, 1, true, cache, &actual);
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(actual, file.expected(ranges));
        }
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Check page-version combinations with one oracle.
TEST(ParquetV2NativeDecoderTest, NestedNavigationPreservesRowsAcrossPageVersionTransitions) {
    for (int versions = 0; versions < 8; ++versions) {
        for (const bool indexed : {false, true}) {
            for (const bool dictionary : {false, true}) {
                for (const bool nullable : {false, true}) {
                    for (const bool cache : {false, true}) {
                        for (const size_t batch : {1, 2, 7}) {
                            for (int selection = 0; selection < 3; ++selection) {
                                SCOPED_TRACE(testing::Message()
                                             << "versions=" << versions << ", indexed=" << indexed
                                             << ", dictionary=" << dictionary
                                             << ", nullable=" << nullable << ", cache=" << cache
                                             << ", batch=" << batch << ", selection=" << selection);
                                NestedNavigationFile file({bool(versions & 1), bool(versions & 2),
                                                           bool(versions & 4)},
                                                          {2, 3, 2}, true, dictionary, nullable);
                                auto ranges = RowRanges::create_single(0, 7);
                                if (selection == 1) {
                                    ranges = RowRanges::create_single(1, 2);
                                    ranges.add({3, 4});
                                    ranges.add({6, 7});
                                } else if (selection == 2) {
                                    ranges = RowRanges::create_single(6, 7);
                                }
                                for (const bool levels_only : {false, true}) {
                                    std::vector<int32_t> actual;
                                    const auto status = file.read(ranges, batch, indexed, cache,
                                                                  &actual, levels_only);
                                    ASSERT_TRUE(status.ok()) << status;
                                    EXPECT_EQ(actual,
                                              levels_only ? std::vector<int32_t>(ranges.count(), 0)
                                                          : file.expected(ranges));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Share fallback expectations across modes.
TEST(ParquetV2NativeDecoderTest, NestedNavigationFallbackMatrix) {
    for (int versions = 0; versions < 8; ++versions) {
        for (int stale_page = 0; stale_page < 3; ++stale_page) {
            for (const bool cache : {false, true}) {
                for (const bool dictionary : {false, true}) {
                    for (const size_t batch : {1, 2, 7}) {
                        for (int selection = 0; selection < 3; ++selection) {
                            SCOPED_TRACE(testing::Message()
                                         << "versions=" << versions << ", stale=" << stale_page
                                         << ", cache=" << cache << ", dictionary=" << dictionary
                                         << ", batch=" << batch << ", selection=" << selection);
                            NestedNavigationFile file(
                                    {bool(versions & 1), bool(versions & 2), bool(versions & 4)},
                                    {2, 3, 2}, true, dictionary, true);
                            --file.index.page_locations[stale_page].compressed_page_size;
                            auto ranges = RowRanges::create_single(0, 7);
                            if (selection == 1) {
                                ranges = RowRanges::create_single(1, 2);
                                ranges.add({3, 4});
                                ranges.add({6, 7});
                            } else if (selection == 2) {
                                ranges = RowRanges::create_single(6, 7);
                            }
                            for (const bool levels_only : {false, true}) {
                                std::vector<int32_t> actual;
                                const auto status =
                                        file.read(ranges, batch, true, cache, &actual, levels_only);
                                if (file.rejects_fallback(ranges, stale_page)) {
                                    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
                                    continue;
                                }
                                ASSERT_TRUE(status.ok()) << status;
                                EXPECT_EQ(actual, levels_only
                                                          ? std::vector<int32_t>(ranges.count(), 0)
                                                          : file.expected(ranges));
                            }
                        }
                    }
                }
            }
        }
    }
}

TEST(ParquetV2NativeDecoderTest, NestedFallbackReevaluatesSelectedPageRange) {
    NestedNavigationFile file({true, true, false}, {2, 1, 3}, true);
    file.index.page_locations[2].first_row_index = 4;
    --file.index.page_locations[1].compressed_page_size;
    const auto ranges = RowRanges::create_single(3, 4);
    std::vector<int32_t> actual;
    const auto status = file.read(ranges, 1, true, false, &actual);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(actual, file.expected(ranges));
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Exhaust row selections against one oracle.
TEST(ParquetV2NativeDecoderTest, NestedNavigationAllRowSelections) {
    for (int versions = 0; versions < 8; ++versions) {
        for (unsigned mask = 1; mask < 128; ++mask) {
            RowRanges ranges;
            for (int64_t row = 0; row < 7; ++row) {
                if (mask & (1U << row)) {
                    ranges.add({row, row + 1});
                }
            }
            // Every nonempty row subset is checked against physical values. Vary encoding, nulls
            // and cache independently of the navigation policy, including partial and whole skips.
            for (int index_mode = -2; index_mode < 3; ++index_mode) {
                NestedNavigationFile file(
                        {bool(versions & 1), bool(versions & 2), bool(versions & 4)}, {2, 3, 2},
                        true, mask & 1, mask & 2);
                if (index_mode >= 0) {
                    --file.index.page_locations[index_mode].compressed_page_size;
                }
                for (const size_t batch : {1, 2, 7}) {
                    for (const bool levels_only : {false, true}) {
                        SCOPED_TRACE(testing::Message()
                                     << "versions=" << versions << ", mask=" << mask
                                     << ", index_mode=" << index_mode << ", batch=" << batch
                                     << ", levels_only=" << levels_only);
                        std::vector<int32_t> actual;
                        const auto status = file.read(ranges, batch, index_mode != -2, mask & 4,
                                                      &actual, levels_only);
                        if (file.rejects_fallback(ranges, index_mode)) {
                            EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
                            continue;
                        }
                        ASSERT_TRUE(status.ok()) << status;
                        EXPECT_EQ(actual, levels_only ? std::vector<int32_t>(ranges.count(), 0)
                                                      : file.expected(ranges));
                    }
                }
            }
        }
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Compare complete and partial V1 spans together.
TEST(ParquetV2NativeDecoderTest, IndexedNestedFallbackRequiresCompleteV1RowSpan) {
    for (const bool middle_v2 : {false, true}) {
        for (const bool partial : {false, true}) {
            NestedNavigationFile file({true, middle_v2, false}, {1, 3, 2}, true);
            --file.index.page_locations.back().compressed_page_size;
            MemoryBufferedReader stream(file.bytes);
            ColumnChunkReader<true, true> reader(&stream, &file.chunk, &file.field, &file.index,
                                                 file.rows, nullptr, ParquetPageReadContext());
            ASSERT_TRUE(reader.init().ok());
            ASSERT_TRUE(reader.parse_page_header().ok());
            ASSERT_TRUE(reader.next_page().ok());
            ASSERT_TRUE(reader.parse_page_header().ok());
            ASSERT_TRUE(reader.parse_page_header().ok());
            ASSERT_TRUE(reader.load_page_data().ok());
            std::vector<level_t> levels;
            size_t rows = 0;
            bool cross_page = false;
            ASSERT_TRUE(
                    reader.load_page_nested_rows(levels, partial ? 1 : 3, &rows, &cross_page).ok());
            ASSERT_TRUE(reader.next_page().ok());
            const auto status = reader.parse_page_header();
            if (partial && !middle_v2) {
                EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
            } else {
                ASSERT_TRUE(status.ok()) << status;
                EXPECT_EQ(reader.page_start_row(), 4);
                EXPECT_EQ(reader._chunk_parsed_values, file.chunk.meta_data.num_values);
            }
        }
    }
}

TEST(ParquetV2NativeDecoderTest, IndexedNestedNavigationSkipsHeadersAndPayloads) {
    for (const bool middle_v2 : {false, true}) {
        for (const size_t page_count : {3, 64}) {
            std::vector<bool> versions(page_count, middle_v2);
            versions.front() = true;
            versions.back() = false;
            NestedNavigationFile file(versions, std::vector<size_t>(page_count, 3), true);
            MemoryBufferedReader stream(file.bytes);
            ColumnChunkReader<true, true> reader(&stream, &file.chunk, &file.field, &file.index,
                                                 file.rows, nullptr, ParquetPageReadContext());
            ASSERT_TRUE(reader.init().ok());
            ASSERT_TRUE(reader.seek_to_nested_row(file.rows - 1).ok());
            const auto& statistics = reader.chunk_statistics();
            EXPECT_EQ(statistics.parse_page_header_num, 2);
            EXPECT_EQ(statistics.skip_page_header_num, page_count - 2);
            // Only the first and selected headers and the selected payload need reading, regardless
            // of the skipped page count. Skipping V1 pages must not load their repetition levels.
            EXPECT_EQ(stream.read_count(), 3);
        }
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Keep partial-page state and I/O checks together.
TEST(ParquetV2NativeDecoderTest, IndexedNestedPartialPageAdvanceDoesNotDrainLevels) {
    for (const bool partial : {false, true}) {
        NestedNavigationFile file({true, false, true}, {1, 3, 2}, true);
        MemoryBufferedReader stream(file.bytes);
        ColumnChunkReader<true, true> reader(&stream, &file.chunk, &file.field, &file.index,
                                             file.rows, nullptr, ParquetPageReadContext());
        ASSERT_TRUE(reader.init().ok());
        ASSERT_TRUE(reader.parse_page_header().ok());
        ASSERT_TRUE(reader.next_page().ok());
        ASSERT_TRUE(reader.parse_page_header().ok());
        if (partial) {
            ASSERT_TRUE(reader.load_page_data().ok());
            std::vector<level_t> levels;
            size_t rows = 0;
            bool cross_page = false;
            ASSERT_TRUE(reader.load_page_nested_rows(levels, 1, &rows, &cross_page).ok());
            ASSERT_EQ(rows, 1);
        }
        const auto reads = stream.read_count();
        const auto remaining = reader._remaining_rep_nums;
        ASSERT_GT(remaining, 0);
        ASSERT_TRUE(reader.next_page().ok());
        EXPECT_EQ(stream.read_count(), reads);
        EXPECT_EQ(reader._remaining_rep_nums, remaining);
        EXPECT_EQ(reader.page_start_row(), 4);
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Check mixed-page seeks with one row oracle.
TEST(ParquetV2NativeDecoderTest, IndexedNestedSeekReadsMixedPageVersions) {
    for (const bool bad_span : {false, true}) {
        for (const bool with_index : {false, true}) {
            for (const bool continuation : {false, true}) {
                if ((!with_index && (continuation || bad_span)) || (continuation && bad_span)) {
                    continue;
                }
                SCOPED_TRACE(testing::Message() << "index=" << with_index << ", continuation="
                                                << continuation << ", bad_span=" << bad_span);
                std::vector<uint8_t> bytes;
                tparquet::OffsetIndex index;
                for (int32_t i = 0; i < 3; ++i) {
                    const bool v1 = i == 2;
                    std::vector<uint8_t> payload;
                    if (v1) {
                        payload = {2, 0, 0, 0};
                    }
                    payload.push_back(2);
                    payload.push_back(v1 && continuation ? 1 : 0);
                    const int32_t value = (i + 1) * 10;
                    const auto* raw = reinterpret_cast<const uint8_t*>(&value);
                    payload.insert(payload.end(), raw, raw + sizeof(value));
                    tparquet::PageHeader header;
                    header.__set_type(v1 ? tparquet::PageType::DATA_PAGE
                                         : tparquet::PageType::DATA_PAGE_V2);
                    header.__set_compressed_page_size(payload.size());
                    header.__set_uncompressed_page_size(payload.size());
                    if (v1) {
                        tparquet::DataPageHeader data;
                        data.__set_num_values(1);
                        data.__set_encoding(tparquet::Encoding::PLAIN);
                        data.__set_repetition_level_encoding(tparquet::Encoding::RLE);
                        data.__set_definition_level_encoding(tparquet::Encoding::RLE);
                        header.__set_data_page_header(data);
                    } else {
                        tparquet::DataPageHeaderV2 data;
                        data.__set_num_values(1);
                        data.__set_num_rows(1);
                        data.__set_num_nulls(0);
                        data.__set_encoding(tparquet::Encoding::PLAIN);
                        data.__set_repetition_levels_byte_length(2);
                        data.__set_definition_levels_byte_length(0);
                        data.__set_is_compressed(false);
                        header.__set_data_page_header_v2(data);
                    }
                    const auto page = serialize_page(header, payload);
                    tparquet::PageLocation location;
                    location.__set_offset(bytes.size());
                    location.__set_compressed_page_size(page.size());
                    location.__set_first_row_index(i);
                    index.page_locations.push_back(location);
                    bytes.insert(bytes.end(), page.begin(), page.end());
                }
                tparquet::ColumnChunk chunk;
                chunk.meta_data.__set_type(tparquet::Type::INT32);
                chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
                chunk.meta_data.__set_num_values(3);
                chunk.meta_data.__set_total_compressed_size(bytes.size());
                chunk.meta_data.__set_data_page_offset(0);
                NativeFieldSchema field;
                field.physical_type = tparquet::Type::INT32;
                field.repetition_level = 1;
                MemoryBufferedReader stream(bytes);
                ColumnChunkReader<true, true> reader(
                        &stream, &chunk, &field, with_index ? &index : nullptr, bad_span ? 4 : 3,
                        nullptr, ParquetPageReadContext(false, ""));
                ASSERT_TRUE(reader.init().ok());
                auto status = reader.seek_to_nested_row(2);
                if (continuation) {
                    // An indexed page must start a row; accepting a continuation would relabel it.
                    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
                    continue;
                }
                ASSERT_TRUE(status.ok()) << status;
                std::vector<level_t> reps;
                size_t rows = 0;
                bool cross_page = false;
                status = reader.load_page_nested_rows(reps, 1, &rows, &cross_page);
                if (bad_span) {
                    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
                    continue;
                }
                ASSERT_TRUE(status.ok()) << status;
                EXPECT_EQ(rows, 1);
                EXPECT_EQ(reps, (std::vector<level_t> {0}));
                EXPECT_FALSE(cross_page);
                EXPECT_FALSE(reader.has_next_page());
                std::vector<level_t> defs;
                ASSERT_TRUE(reader.fill_def(defs).ok());
                DataTypeInt32 type;
                auto output = type.create_column();
                ParquetDecodeContext context;
                context.physical_type = ParquetPhysicalType::INT32;
                ParquetMaterializationState state;
                FilterMap filter;
                ASSERT_TRUE(filter.init(nullptr, 1, false).ok());
                ColumnSelectVector selection;
                const std::vector<uint16_t> null_runs {1};
                ASSERT_TRUE(selection.init(null_runs, 1, nullptr, &filter, 0).ok());
                ASSERT_TRUE(reader.materialize_values(output, *type.get_serde(), context, state,
                                                      selection)
                                    .ok());
                EXPECT_EQ(assert_cast<const ColumnInt32&>(*output).get_data(),
                          (ColumnInt32::Container {30}));
            }
        }
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Share the verified-prefix oracle across modes.
TEST(ParquetV2NativeDecoderTest, LateOffsetIndexFallbackRequiresVerifiedRowCoordinates) {
    // NOLINTNEXTLINE(readability-function-cognitive-complexity): Keep fallback setup and assertions together.
    auto check = []<bool NESTED>(bool skip_middle, bool stale_size, bool cache_hit) {
        SCOPED_TRACE(testing::Message() << "nested=" << NESTED << ", skip=" << skip_middle
                                        << ", stale=" << stale_size << ", cache=" << cache_hit);
        const bool reject = skip_middle && stale_size;
        const std::vector<std::vector<int32_t>> values {{10}, {20}, {30, 31}};
        std::vector<uint8_t> bytes;
        std::vector<std::vector<uint8_t>> pages;
        tparquet::OffsetIndex index;
        for (size_t page = 0; page < values.size(); ++page) {
            std::vector<uint8_t> payload;
            if constexpr (NESTED) {
                payload = {cast_set<uint8_t>(values[page].size() * 2), 0};
            }
            const size_t level_bytes = payload.size();
            const auto* raw = reinterpret_cast<const uint8_t*>(values[page].data());
            payload.insert(payload.end(), raw, raw + values[page].size() * sizeof(int32_t));
            tparquet::PageHeader header;
            header.__set_type(tparquet::PageType::DATA_PAGE_V2);
            header.__set_compressed_page_size(payload.size());
            header.__set_uncompressed_page_size(payload.size());
            header.__isset.data_page_header_v2 = true;
            auto& data = header.data_page_header_v2;
            data.__set_num_values(values[page].size());
            data.__set_num_rows(values[page].size());
            data.__set_num_nulls(0);
            data.__set_encoding(tparquet::Encoding::PLAIN);
            data.__set_repetition_levels_byte_length(level_bytes);
            data.__set_definition_levels_byte_length(0);
            data.__set_is_compressed(false);
            pages.push_back(serialize_page(header, payload));
            tparquet::PageLocation location;
            location.__set_offset(bytes.size());
            location.__set_compressed_page_size(pages.back().size() -
                                                (stale_size && page == 2 ? 1 : 0));
            // A skipped middle page hides the extra indexed row; fallback must not label physical
            // row 2 as row 3 merely because the last page's own header is internally consistent.
            location.__set_first_row_index(page == 2 && reject ? 3 : page);
            index.page_locations.push_back(location);
            bytes.insert(bytes.end(), pages.back().begin(), pages.back().end());
        }
        // Production loaders discard the short-size index early. Inject it directly here to
        // retain coverage of the reader's defensive header reconciliation as well.
        EXPECT_EQ(validate_offset_index(index, {.offset = 0, .length = bytes.size()}, 0, 4),
                  !stale_size);
        const std::string cache_key =
                fmt::format("late-index-{}-{}-{}", NESTED, skip_middle, stale_size);
        if (cache_hit) {
            auto* cached = new DataPage(pages.back().size(), true, segment_v2::DATA_PAGE);
            memcpy(cached->data(), pages.back().data(), pages.back().size());
            cached->reset_size(pages.back().size());
            PageCacheHandle handle;
            StoragePageCache::instance()->insert(
                    StoragePageCache::CacheKey(cache_key, bytes.size(),
                                               index.page_locations.back().offset),
                    cached, &handle, segment_v2::DATA_PAGE);
        }
        tparquet::ColumnChunk chunk;
        chunk.meta_data.__set_type(tparquet::Type::INT32);
        chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
        chunk.meta_data.__set_num_values(4);
        chunk.meta_data.__set_total_compressed_size(bytes.size());
        chunk.meta_data.__set_data_page_offset(0);
        chunk.meta_data.__set_encodings({tparquet::Encoding::PLAIN});
        NativeFieldSchema field;
        field.physical_type = tparquet::Type::INT32;
        field.data_type = std::make_shared<DataTypeInt32>();
        field.repetition_level = NESTED ? 1 : 0;
        field.parquet_schema.__set_type(tparquet::Type::INT32);
        field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
        const ParquetPageReadContext context(cache_hit, cache_key);
        Status status;
        if constexpr (NESTED) {
            MemoryBufferedReader stream(bytes);
            ColumnChunkReader<true, true> reader(&stream, &chunk, &field, &index, 4, nullptr,
                                                 context);
            ASSERT_TRUE(reader.init().ok());
            if (!skip_middle) {
                ASSERT_TRUE(reader.seek_to_nested_row(1).ok());
            }
            status = reader.seek_to_nested_row(3);
            EXPECT_EQ(reader.chunk_statistics().page_cache_hit_counter > 0, cache_hit);
        } else {
            auto ranges = segment_v2::RowRanges::create_single(skip_middle ? 3 : 0, 4);
            auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
            ScalarColumnReader<false, true> reader(ranges, 4, chunk, &index, nullptr, nullptr);
            ASSERT_TRUE(reader.init(file, &field,
                                    ColumnReaderOptions {
                                            .max_buf_size = bytes.size(),
                                            .enable_page_cache = true,
                                            .page_cache_file_key = cache_hit ? cache_key : "",
                                            .enable_strict_mode = true})
                                .ok());
            FilterMap filter;
            ASSERT_TRUE(filter.init(nullptr, ranges.count(), false).ok());
            ColumnPtr output = ColumnInt32::create();
            size_t consumed = 0;
            size_t calls = 0;
            bool eof = false;
            while (consumed < ranges.count() && !eof) {
                ASSERT_LE(++calls, pages.size());
                size_t rows = 0;
                status = reader.read_column_data(output, field.data_type, nullptr, filter,
                                                 ranges.count() - consumed, &rows, &eof, false);
                if (!status.ok()) {
                    break;
                }
                consumed += rows;
            }
            EXPECT_EQ(reader.column_statistics().page_cache_hit_counter > 0, cache_hit);
            if (!reject) {
                EXPECT_EQ(assert_cast<const ColumnInt32&>(*output).get_data(),
                          (skip_middle ? ColumnInt32::Container {31}
                                       : ColumnInt32::Container {10, 20, 30, 31}));
            } else {
                EXPECT_EQ(output->size(), 0);
            }
        }
        if (reject) {
            EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
        } else {
            EXPECT_TRUE(status.ok()) << status;
        }
    };
    for (const bool skip_middle : {false, true}) {
        for (const bool stale_size : {false, true}) {
            for (const bool cache_hit : {false, true}) {
                // NOLINTNEXTLINE(readability-suspicious-call-argument): Matches the generic lambda declaration.
                check.template operator()<false>(skip_middle, stale_size, cache_hit);
                // NOLINTNEXTLINE(readability-suspicious-call-argument): Matches the generic lambda declaration.
                check.template operator()<true>(skip_middle, stale_size, cache_hit);
            }
        }
    }
}

TEST(ParquetV2NativeDecoderTest, FlatPagesRejectLogicalAndPhysicalCardinalityMismatch) {
    auto init_chunk = [](tparquet::PageHeader header, bool with_offset_index) {
        std::vector<uint8_t> payload(static_cast<size_t>(header.compressed_page_size), 0);
        auto bytes = serialize_page(header, payload);
        MemoryBufferedReader reader(bytes);
        tparquet::ColumnChunk chunk;
        chunk.meta_data.__set_type(tparquet::Type::INT32);
        chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
        chunk.meta_data.__set_num_values(2);
        chunk.meta_data.__set_total_compressed_size(bytes.size());
        chunk.meta_data.__set_data_page_offset(0);
        NativeFieldSchema field;
        field.physical_type = tparquet::Type::INT32;
        field.repetition_level = 0;
        field.definition_level = 0;
        ParquetPageReadContext context(false, "");
        tparquet::OffsetIndex offset_index;
        tparquet::PageLocation location;
        location.__set_offset(0);
        location.__set_compressed_page_size(bytes.size());
        location.__set_first_row_index(0);
        offset_index.__set_page_locations({location});
        if (with_offset_index) {
            ColumnChunkReader<false, true> reader_with_index(&reader, &chunk, &field, &offset_index,
                                                             1, nullptr, context);
            RETURN_IF_ERROR(reader_with_index.init());
            return reader_with_index.parse_page_header();
        }
        ColumnChunkReader<false, false> sequential_reader(&reader, &chunk, &field, nullptr, 1,
                                                          nullptr, context);
        RETURN_IF_ERROR(sequential_reader.init());
        return sequential_reader.parse_page_header();
    };

    tparquet::PageHeader v2;
    v2.type = tparquet::PageType::DATA_PAGE_V2;
    v2.__set_compressed_page_size(8);
    v2.__set_uncompressed_page_size(8);
    v2.__isset.data_page_header_v2 = true;
    v2.data_page_header_v2.__set_num_values(2);
    v2.data_page_header_v2.__set_num_rows(1);
    v2.data_page_header_v2.__set_num_nulls(0);
    v2.data_page_header_v2.__set_encoding(tparquet::Encoding::PLAIN);
    v2.data_page_header_v2.__set_repetition_levels_byte_length(0);
    v2.data_page_header_v2.__set_definition_levels_byte_length(0);
    v2.data_page_header_v2.__set_is_compressed(false);
    auto status = init_chunk(v2, false);
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
    status = init_chunk(v2, true);
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;

    tparquet::PageHeader v1;
    v1.type = tparquet::PageType::DATA_PAGE;
    v1.__set_compressed_page_size(8);
    v1.__set_uncompressed_page_size(8);
    v1.__isset.data_page_header = true;
    v1.data_page_header.__set_num_values(2);
    v1.data_page_header.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
    v1.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    v1.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    status = init_chunk(v1, true);
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
}

TEST(ParquetV2NativeDecoderTest, NestedV2PageRejectsOffsetIndexRowSpanMismatch) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE_V2;
    header.__set_compressed_page_size(8);
    header.__set_uncompressed_page_size(8);
    header.__isset.data_page_header_v2 = true;
    header.data_page_header_v2.__set_num_values(2);
    header.data_page_header_v2.__set_num_rows(1);
    header.data_page_header_v2.__set_num_nulls(0);
    header.data_page_header_v2.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header_v2.__set_repetition_levels_byte_length(0);
    header.data_page_header_v2.__set_definition_levels_byte_length(0);
    header.data_page_header_v2.__set_is_compressed(false);
    auto bytes = serialize_page(header, std::vector<uint8_t>(8));
    MemoryBufferedReader stream(bytes);

    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(2);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.repetition_level = 1;
    field.definition_level = 1;
    tparquet::OffsetIndex offset_index;
    tparquet::PageLocation location;
    location.__set_offset(0);
    location.__set_compressed_page_size(bytes.size());
    location.__set_first_row_index(0);
    offset_index.__set_page_locations({location});
    ParquetPageReadContext context(false, "");

    ColumnChunkReader<true, true> reader(&stream, &chunk, &field, &offset_index,
                                         /*total_rows=*/2, nullptr, context);
    ASSERT_TRUE(reader.init().ok());
    const auto status = reader.parse_page_header();
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
}

TEST(ParquetV2NativeDecoderTest, LevelOnlyAllNullPagesInitializeZeroValueDecoders) {
    const std::array<std::pair<tparquet::Type::type, tparquet::Encoding::type>, 3> encodings {{
            {tparquet::Type::INT32, tparquet::Encoding::RLE_DICTIONARY},
            {tparquet::Type::INT32, tparquet::Encoding::DELTA_BINARY_PACKED},
            {tparquet::Type::BOOLEAN, tparquet::Encoding::RLE},
    }};
    for (const bool data_page_v2 : {false, true}) {
        for (const auto& [physical_type, encoding] : encodings) {
            const auto status =
                    materialize_level_only_page(data_page_v2, physical_type, encoding, true);
            EXPECT_TRUE(status.ok())
                    << "v2=" << data_page_v2 << ", encoding=" << tparquet::to_string(encoding)
                    << ": " << status;
        }
    }
}

TEST(ParquetV2NativeDecoderTest, LevelOnlyPagesRejectDefinitionLevelsThatRequireValues) {
    const std::array<std::pair<tparquet::Type::type, tparquet::Encoding::type>, 3> encodings {{
            {tparquet::Type::INT32, tparquet::Encoding::RLE_DICTIONARY},
            {tparquet::Type::INT32, tparquet::Encoding::DELTA_BINARY_PACKED},
            {tparquet::Type::BOOLEAN, tparquet::Encoding::RLE},
    }};
    for (const bool data_page_v2 : {false, true}) {
        for (const auto& [physical_type, encoding] : encodings) {
            const auto status =
                    materialize_level_only_page(data_page_v2, physical_type, encoding, false);
            EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>())
                    << "v2=" << data_page_v2 << ", encoding=" << tparquet::to_string(encoding)
                    << ": " << status;
        }
    }
}

TEST(ParquetV2NativeDecoderTest, LevelOnlyReaderSkipsLeadingZeroValuePages) {
    auto page = [](bool v2, std::optional<int32_t> value) {
        std::vector<uint8_t> payload;
        if (value.has_value()) {
            const std::vector<uint8_t> definition_levels {2, 1};
            if (v2) {
                payload = definition_levels;
            } else {
                payload.resize(sizeof(uint32_t));
                encode_fixed32_le(payload.data(), definition_levels.size());
                payload.insert(payload.end(), definition_levels.begin(), definition_levels.end());
            }
            const auto* value_bytes = reinterpret_cast<const uint8_t*>(&*value);
            payload.insert(payload.end(), value_bytes, value_bytes + sizeof(*value));
        } else if (!v2) {
            // V1 prefixes its RLE definition-level stream even when that stream has no values.
            payload.resize(sizeof(uint32_t));
            encode_fixed32_le(payload.data(), 0);
        }
        tparquet::PageHeader header;
        header.type = v2 ? tparquet::PageType::DATA_PAGE_V2 : tparquet::PageType::DATA_PAGE;
        header.__set_compressed_page_size(payload.size());
        header.__set_uncompressed_page_size(payload.size());
        if (v2) {
            header.__isset.data_page_header_v2 = true;
            header.data_page_header_v2.__set_num_values(value.has_value() ? 1 : 0);
            header.data_page_header_v2.__set_num_rows(value.has_value() ? 1 : 0);
            header.data_page_header_v2.__set_num_nulls(0);
            header.data_page_header_v2.__set_encoding(tparquet::Encoding::PLAIN);
            header.data_page_header_v2.__set_definition_levels_byte_length(value.has_value() ? 2
                                                                                             : 0);
            header.data_page_header_v2.__set_repetition_levels_byte_length(0);
            header.data_page_header_v2.__set_is_compressed(false);
        } else {
            header.__isset.data_page_header = true;
            header.data_page_header.__set_num_values(value.has_value() ? 1 : 0);
            header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
            header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
            header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        }
        return serialize_page(header, payload);
    };

    static const auto utc = cctz::utc_time_zone();
    for (const bool v2 : {false, true}) {
        SCOPED_TRACE(v2 ? "v2" : "v1");
        auto bytes = page(v2, std::nullopt);
        const auto nonempty_page = page(v2, 7);
        bytes.insert(bytes.end(), nonempty_page.begin(), nonempty_page.end());
        auto file = std::make_shared<NativeDecoderMemoryFileReader>(bytes);
        tparquet::ColumnChunk chunk;
        chunk.meta_data.__set_type(tparquet::Type::INT32);
        chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
        chunk.meta_data.__set_num_values(1);
        chunk.meta_data.__set_total_compressed_size(bytes.size());
        chunk.meta_data.__set_data_page_offset(0);
        NativeFieldSchema field;
        field.physical_type = tparquet::Type::INT32;
        field.data_type = make_nullable(std::make_shared<DataTypeInt32>());
        field.definition_level = 1;
        field.parquet_schema.__set_type(tparquet::Type::INT32);
        field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::OPTIONAL);

        auto row_ranges = segment_v2::RowRanges::create_single(1);
        ScalarColumnReader<false, false> scalar_reader(row_ranges, 1, chunk, nullptr, &utc,
                                                       nullptr);
        ASSERT_TRUE(scalar_reader
                            .init(file, &field,
                                  ColumnReaderOptions {.max_buf_size = bytes.size(),
                                                       .page_cache_file_key = {},
                                                       .enable_strict_mode = true})
                            .ok());
        FilterMap filter;
        ASSERT_TRUE(filter.init(nullptr, 1, false).ok());
        ColumnPtr scalar_column = field.data_type->create_column();
        size_t scalar_rows = 0;
        bool scalar_eof = false;
        while (scalar_rows == 0 && !scalar_eof) {
            size_t read_now = 0;
            ASSERT_TRUE(scalar_reader
                                .read_column_data(scalar_column, field.data_type, nullptr, filter,
                                                  1, &read_now, &scalar_eof, false)
                                .ok());
            scalar_rows += read_now;
        }
        ASSERT_EQ(scalar_rows, 1);
        const auto& scalar_nullable = assert_cast<const ColumnNullable&>(*scalar_column);
        EXPECT_FALSE(scalar_nullable.is_null_at(0));
        EXPECT_EQ(
                assert_cast<const ColumnInt32&>(scalar_nullable.get_nested_column()).get_element(0),
                7);

        std::unique_ptr<LevelReader> reader;
        ASSERT_TRUE(LevelReader::create(file, chunk, &field, 1, bytes.size(), nullptr, false, "",
                                        ParquetReaderCompat {}, &reader)
                            .ok());

        std::vector<level_t> repetition_levels;
        std::vector<level_t> definition_levels;
        size_t rows_read = 0;
        const auto status =
                reader->read_rows(1, &repetition_levels, &definition_levels, &rows_read);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(rows_read, 1);
        EXPECT_EQ(repetition_levels, (std::vector<level_t> {0}));
        EXPECT_EQ(definition_levels, (std::vector<level_t> {1}));
    }
}

TEST(ParquetV2NativeDecoderTest, NestedV2PageRejectsMissingAdvertisedRowStarts) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE_V2;
    header.__set_compressed_page_size(12);
    header.__set_uncompressed_page_size(12);
    header.__isset.data_page_header_v2 = true;
    header.data_page_header_v2.__set_num_values(2);
    header.data_page_header_v2.__set_num_rows(2);
    header.data_page_header_v2.__set_num_nulls(0);
    header.data_page_header_v2.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header_v2.__set_repetition_levels_byte_length(4);
    header.data_page_header_v2.__set_definition_levels_byte_length(0);
    header.data_page_header_v2.__set_is_compressed(false);
    // Two values [0, 1] contain only one repetition-level zero, so they describe one row.
    EXPECT_TRUE(load_malformed_nested_page(header, {2, 0, 2, 1, 0, 0, 0, 0, 0, 0, 0, 0}, 2)
                        .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, FirstNestedV1PageRejectsOrphanContinuation) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE;
    // A two-value RLE run at repetition level 1 has no level-0 row start.
    const std::vector<uint8_t> payload {2, 0, 0, 0, 4, 1, 0, 0, 0, 0, 0, 0, 0, 0};
    header.__set_compressed_page_size(payload.size());
    header.__set_uncompressed_page_size(payload.size());
    header.__isset.data_page_header = true;
    header.data_page_header.__set_num_values(2);
    header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    EXPECT_TRUE(load_malformed_nested_page(header, payload, 2).is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, NestedV1ContinuationRemainsValidAfterFirstRowStart) {
    auto make_page = [](int values, std::vector<uint8_t> payload) {
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE;
        header.__set_compressed_page_size(payload.size());
        header.__set_uncompressed_page_size(payload.size());
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(values);
        header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
        header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        return serialize_page(header, payload);
    };
    auto first_page = make_page(2, {2, 0, 0, 0, 3, 2, 0, 0, 0, 0, 0, 0, 0, 0});
    auto second_page = make_page(1, {2, 0, 0, 0, 2, 1, 0, 0, 0, 0});
    first_page.insert(first_page.end(), second_page.begin(), second_page.end());

    MemoryBufferedReader reader(first_page);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(3);
    chunk.meta_data.__set_total_compressed_size(first_page.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.repetition_level = 1;
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<true, false> chunk_reader(&reader, &chunk, &field, nullptr, 1, nullptr,
                                                context);
    ASSERT_TRUE(chunk_reader.init().ok());
    ASSERT_TRUE(chunk_reader.parse_page_header().ok());
    ASSERT_TRUE(chunk_reader.load_page_data().ok());
    std::vector<level_t> levels;
    size_t rows = 0;
    bool cross_page = false;
    ASSERT_TRUE(chunk_reader.load_page_nested_rows(levels, 1, &rows, &cross_page).ok());
    ASSERT_TRUE(cross_page);
    ASSERT_TRUE(chunk_reader.load_cross_page_nested_row(levels, &cross_page).ok());
    EXPECT_FALSE(cross_page);
    EXPECT_EQ(levels, std::vector<level_t>({0, 1, 1}));
}

TEST(ParquetV2NativeDecoderTest, NestedV1IgnoresUnverifiableOffsetIndexRows) {
    auto make_page = [](int values, std::vector<uint8_t> payload) {
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE;
        header.__set_compressed_page_size(payload.size());
        header.__set_uncompressed_page_size(payload.size());
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(values);
        header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
        header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        return serialize_page(header, payload);
    };
    const auto first_page = make_page(2, {2, 0, 0, 0, 3, 2, 0, 0, 0, 0, 0, 0, 0, 0});
    const auto second_page = make_page(1, {2, 0, 0, 0, 2, 1, 0, 0, 0, 0});
    std::vector<uint8_t> bytes = first_page;
    bytes.insert(bytes.end(), second_page.begin(), second_page.end());

    MemoryBufferedReader stream(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(3);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.repetition_level = 1;
    tparquet::OffsetIndex offset_index;
    tparquet::PageLocation first_location;
    first_location.__set_offset(0);
    first_location.__set_compressed_page_size(first_page.size());
    first_location.__set_first_row_index(0);
    tparquet::PageLocation second_location;
    second_location.__set_offset(first_page.size());
    second_location.__set_compressed_page_size(second_page.size());
    // This V1 page continues row zero, but its index claims a new logical row. Repetition levels
    // are the only authoritative source, so indexed seeking must be disabled for this chunk.
    second_location.__set_first_row_index(1);
    offset_index.__set_page_locations({first_location, second_location});
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<true, true> chunk_reader(&stream, &chunk, &field, &offset_index, 1, nullptr,
                                               context);
    ASSERT_TRUE(chunk_reader.init().ok());
    ASSERT_TRUE(chunk_reader.parse_page_header().ok());
    ASSERT_TRUE(chunk_reader.load_page_data().ok());
    std::vector<level_t> levels;
    size_t rows = 0;
    bool cross_page = false;
    ASSERT_TRUE(chunk_reader.load_page_nested_rows(levels, 1, &rows, &cross_page).ok());
    ASSERT_TRUE(cross_page);
    ASSERT_TRUE(chunk_reader.load_cross_page_nested_row(levels, &cross_page).ok());
    EXPECT_FALSE(cross_page);
    EXPECT_EQ(levels, std::vector<level_t>({0, 1, 1}));
}

TEST(ParquetV2NativeDecoderTest, LazyNestedV1SeekDoesNotOutrunPhysicalPages) {
    auto make_page = [] {
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE;
        const std::vector<uint8_t> payload {2, 0, 0, 0, 2, 0, 0, 0, 0, 0};
        header.__set_compressed_page_size(payload.size());
        header.__set_uncompressed_page_size(payload.size());
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(1);
        header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
        header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        return serialize_page(header, payload);
    };
    const auto first_page = make_page();
    const auto second_page = make_page();
    std::vector<uint8_t> bytes = first_page;
    bytes.insert(bytes.end(), second_page.begin(), second_page.end());

    MemoryBufferedReader stream(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(2);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.repetition_level = 1;
    tparquet::OffsetIndex offset_index;
    tparquet::PageLocation first_location;
    first_location.__set_offset(0);
    first_location.__set_compressed_page_size(first_page.size());
    first_location.__set_first_row_index(0);
    tparquet::PageLocation second_location;
    second_location.__set_offset(first_page.size());
    second_location.__set_compressed_page_size(second_page.size());
    second_location.__set_first_row_index(1);
    offset_index.__set_page_locations({first_location, second_location});
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<true, true> chunk_reader(&stream, &chunk, &field, &offset_index, 2, nullptr,
                                               context);

    ASSERT_TRUE(chunk_reader.init().ok());
    EXPECT_EQ(stream.read_count(), 0);
    ASSERT_TRUE(chunk_reader.seek_to_nested_row(1).ok());
    std::vector<level_t> levels;
    size_t rows = 0;
    bool cross_page = false;
    ASSERT_TRUE(chunk_reader.load_page_nested_rows(levels, 1, &rows, &cross_page).ok());
    if (cross_page) {
        const auto status = chunk_reader.load_cross_page_nested_row(levels, &cross_page);
        ASSERT_TRUE(status.ok()) << status;
    }
    EXPECT_EQ(rows, 1);
    EXPECT_FALSE(cross_page);
}

TEST(ParquetV2NativeDecoderTest, LazyDictionaryNestedV1SeekChecksFirstDataPage) {
    tparquet::PageHeader dictionary_header;
    dictionary_header.type = tparquet::PageType::DICTIONARY_PAGE;
    dictionary_header.__set_compressed_page_size(sizeof(int32_t));
    dictionary_header.__set_uncompressed_page_size(sizeof(int32_t));
    dictionary_header.__isset.dictionary_page_header = true;
    dictionary_header.dictionary_page_header.__set_num_values(1);
    dictionary_header.dictionary_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    const int32_t dictionary_value = 7;
    const auto* dictionary_bytes = reinterpret_cast<const uint8_t*>(&dictionary_value);
    auto bytes = serialize_page(
            dictionary_header,
            std::vector<uint8_t>(dictionary_bytes, dictionary_bytes + sizeof(dictionary_value)));

    auto make_data_page = [] {
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE;
        const std::vector<uint8_t> payload {2, 0, 0, 0, 2, 0, 0, 0, 0, 0};
        header.__set_compressed_page_size(payload.size());
        header.__set_uncompressed_page_size(payload.size());
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(1);
        header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
        header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        return serialize_page(header, payload);
    };
    const auto first_page = make_data_page();
    const size_t first_page_offset = bytes.size();
    bytes.insert(bytes.end(), first_page.begin(), first_page.end());
    const auto second_page = make_data_page();
    const size_t second_page_offset = bytes.size();
    bytes.insert(bytes.end(), second_page.begin(), second_page.end());
    const size_t chunk_size = bytes.size();
    bytes.resize(chunk_size + 16, 0);

    MemoryBufferedReader stream(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(2);
    chunk.meta_data.__set_total_compressed_size(chunk_size);
    chunk.meta_data.__set_dictionary_page_offset(0);
    chunk.meta_data.__set_data_page_offset(first_page_offset);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.repetition_level = 1;
    tparquet::OffsetIndex offset_index;
    tparquet::PageLocation first_location;
    first_location.__set_offset(first_page_offset);
    first_location.__set_compressed_page_size(first_page.size());
    first_location.__set_first_row_index(0);
    tparquet::PageLocation second_location;
    second_location.__set_offset(second_page_offset);
    second_location.__set_compressed_page_size(second_page.size());
    second_location.__set_first_row_index(1);
    offset_index.__set_page_locations({first_location, second_location});
    ColumnChunkRange padded_range {.offset = 0, .length = bytes.size()};
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<true, true> chunk_reader(&stream, &chunk, &field, &offset_index, 2, nullptr,
                                               context, &padded_range);

    ASSERT_TRUE(chunk_reader.init().ok());
    EXPECT_EQ(stream.read_count(), 0);
    ASSERT_TRUE(chunk_reader.seek_to_nested_row(1).ok());
    std::vector<level_t> levels;
    size_t rows = 0;
    bool cross_page = false;
    ASSERT_TRUE(chunk_reader.load_page_nested_rows(levels, 1, &rows, &cross_page).ok());
    if (cross_page) {
        const auto status = chunk_reader.load_cross_page_nested_row(levels, &cross_page);
        ASSERT_TRUE(status.ok()) << status;
    }
    EXPECT_EQ(rows, 1);
    EXPECT_FALSE(cross_page);
}

TEST(ParquetV2NativeDecoderTest, NestedV1DiscardedOffsetIndexStopsAtLogicalChunkEnd) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE;
    const std::vector<uint8_t> payload {2, 0, 0, 0, 2, 0, 0, 0, 0, 0};
    header.__set_compressed_page_size(payload.size());
    header.__set_uncompressed_page_size(payload.size());
    header.__isset.data_page_header = true;
    header.data_page_header.__set_num_values(1);
    header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    auto bytes = serialize_page(header, payload);
    const size_t page_size = bytes.size();
    // A compatibility reader may pad the validated physical range beyond the encoded chunk.
    bytes.resize(page_size + 16, 0);

    MemoryBufferedReader stream(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(1);
    chunk.meta_data.__set_total_compressed_size(page_size);
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.repetition_level = 1;
    tparquet::OffsetIndex offset_index;
    tparquet::PageLocation location;
    location.__set_offset(0);
    location.__set_compressed_page_size(page_size);
    location.__set_first_row_index(0);
    offset_index.__set_page_locations({location});
    ColumnChunkRange padded_range {.offset = 0, .length = bytes.size()};
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<true, true> chunk_reader(&stream, &chunk, &field, &offset_index, 1, nullptr,
                                               context, &padded_range);
    ASSERT_TRUE(chunk_reader.init().ok());
    ASSERT_TRUE(chunk_reader.parse_page_header().ok());
    ASSERT_TRUE(chunk_reader.load_page_data().ok());
    std::vector<level_t> levels;
    size_t rows = 0;
    bool cross_page = false;
    ASSERT_TRUE(chunk_reader.load_page_nested_rows(levels, 1, &rows, &cross_page).ok());
    EXPECT_EQ(rows, 1);
    EXPECT_FALSE(cross_page);
    EXPECT_FALSE(chunk_reader.has_next_page());
}

TEST(ParquetV2NativeDecoderTest, HugeNestedPageCountsDoNotPreallocateFromHeaders) {
    for (auto page_type : {tparquet::PageType::DATA_PAGE, tparquet::PageType::DATA_PAGE_V2}) {
        tparquet::PageHeader header;
        header.type = page_type;
        header.__set_compressed_page_size(4);
        header.__set_uncompressed_page_size(4);
        if (page_type == tparquet::PageType::DATA_PAGE) {
            header.__isset.data_page_header = true;
            header.data_page_header.__set_num_values(std::numeric_limits<int32_t>::max());
            header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
            header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
            header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        } else {
            header.__isset.data_page_header_v2 = true;
            header.data_page_header_v2.__set_num_values(std::numeric_limits<int32_t>::max());
            header.data_page_header_v2.__set_num_rows(1);
            header.data_page_header_v2.__set_num_nulls(0);
            header.data_page_header_v2.__set_encoding(tparquet::Encoding::PLAIN);
            header.data_page_header_v2.__set_repetition_levels_byte_length(0);
            header.data_page_header_v2.__set_definition_levels_byte_length(0);
            header.data_page_header_v2.__set_is_compressed(false);
        }
        // The four-byte V1 level length (or V2 value payload) contains no advertised levels. The
        // reader must report corruption without reserving INT_MAX level slots first.
        EXPECT_TRUE(load_malformed_nested_page(header, {0, 0, 0, 0}).is<ErrorCode::CORRUPTION>());
    }
}

TEST(ParquetV2NativeDecoderTest, PageDecompressionRejectsBothSizeMismatchDirections) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::SNAPPY, &codec).ok());
    std::vector<uint8_t> input(8, 7);
    faststring compressed;
    ASSERT_TRUE(codec->compress(Slice(input.data(), input.size()), &compressed).ok());
    std::vector<uint8_t> payload(compressed.data(), compressed.data() + compressed.size());

    for (const int32_t advertised_size : {4, 12}) {
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE;
        header.__set_compressed_page_size(payload.size());
        header.__set_uncompressed_page_size(advertised_size);
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(1);
        header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
        header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
        header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
        EXPECT_FALSE(load_scripted_page(header, payload, tparquet::CompressionCodec::SNAPPY).ok());
    }
}

TEST(ParquetV2NativeDecoderTest, UncompressedDictionaryRequiresEqualPhysicalAndLogicalSizes) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DICTIONARY_PAGE;
    header.__set_compressed_page_size(8);
    header.__set_uncompressed_page_size(1);
    header.__isset.dictionary_page_header = true;
    header.dictionary_page_header.__set_num_values(1);
    header.dictionary_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    EXPECT_TRUE(load_scripted_page(header, std::vector<uint8_t>(8),
                                   tparquet::CompressionCodec::UNCOMPRESSED)
                        .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, EmptyDictionaryRejectsDeclaredPayloadBeforeAllocation) {
    tparquet::PageHeader header;
    header.__set_uncompressed_page_size(std::numeric_limits<int32_t>::max());
    header.__isset.dictionary_page_header = true;
    header.dictionary_page_header.__set_num_values(0);
    EXPECT_TRUE(validate_dictionary_page_size(header).is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, NonemptyFixedWidthDictionaryRejectsExtentBeforeAllocation) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::SNAPPY, &codec).ok());
    const std::array<uint8_t, sizeof(int32_t)> value {};
    faststring compressed;
    ASSERT_TRUE(codec->compress(Slice(value.data(), value.size()), &compressed).ok());

    tparquet::PageHeader header;
    header.type = tparquet::PageType::DICTIONARY_PAGE;
    header.__set_compressed_page_size(compressed.size());
    header.__set_uncompressed_page_size(8 << 20);
    header.__isset.dictionary_page_header = true;
    header.dictionary_page_header.__set_num_values(1);
    header.dictionary_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    EXPECT_TRUE(validate_dictionary_page_size(header, sizeof(int32_t)).is<ErrorCode::CORRUPTION>());

    const std::vector<uint8_t> payload(compressed.data(), compressed.data() + compressed.size());
    EXPECT_TRUE(load_scripted_page(header, payload, tparquet::CompressionCodec::SNAPPY)
                        .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, RequiredFixedWidthPageRejectsImpossibleExtentBeforeAllocation) {
    for (const auto encoding : {tparquet::Encoding::PLAIN, tparquet::Encoding::BYTE_STREAM_SPLIT}) {
        tparquet::PageHeader header;
        header.__set_uncompressed_page_size(std::numeric_limits<int32_t>::max());
        header.__isset.data_page_header = true;
        header.data_page_header.__set_num_values(1);
        header.data_page_header.__set_encoding(encoding);
        EXPECT_TRUE(validate_fixed_width_page_size(header, sizeof(int32_t), 0, 0)
                            .is<ErrorCode::CORRUPTION>());
        header.__set_uncompressed_page_size(sizeof(int32_t));
        EXPECT_TRUE(validate_fixed_width_page_size(header, sizeof(int32_t), 0, 0).ok());
    }
}

TEST(ParquetV2NativeDecoderTest, OptionalV2FixedWidthPageRejectsExtentBeforeAllocation) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::SNAPPY, &codec).ok());
    const std::array<uint8_t, sizeof(int32_t)> value {};
    faststring compressed;
    ASSERT_TRUE(codec->compress(Slice(value.data(), value.size()), &compressed).ok());
    const std::vector<uint8_t> levels {2, 1};

    for (const auto encoding : {tparquet::Encoding::PLAIN, tparquet::Encoding::BYTE_STREAM_SPLIT}) {
        tparquet::PageHeader header;
        header.type = tparquet::PageType::DATA_PAGE_V2;
        header.__set_compressed_page_size(levels.size() + compressed.size());
        header.__set_uncompressed_page_size((8 << 20) + levels.size());
        header.__isset.data_page_header_v2 = true;
        header.data_page_header_v2.__set_num_values(1);
        header.data_page_header_v2.__set_num_rows(1);
        header.data_page_header_v2.__set_num_nulls(0);
        header.data_page_header_v2.__set_encoding(encoding);
        header.data_page_header_v2.__set_repetition_levels_byte_length(0);
        header.data_page_header_v2.__set_definition_levels_byte_length(levels.size());
        header.data_page_header_v2.__set_is_compressed(true);
        std::vector<uint8_t> payload = levels;
        payload.insert(payload.end(), compressed.data(), compressed.data() + compressed.size());

        auto bytes = serialize_page(header, payload);
        MemoryBufferedReader stream(bytes);
        tparquet::ColumnChunk chunk;
        chunk.meta_data.__set_type(tparquet::Type::INT32);
        chunk.meta_data.__set_codec(tparquet::CompressionCodec::SNAPPY);
        chunk.meta_data.__set_num_values(1);
        chunk.meta_data.__set_total_compressed_size(bytes.size());
        chunk.meta_data.__set_data_page_offset(0);
        NativeFieldSchema field;
        field.physical_type = tparquet::Type::INT32;
        field.definition_level = 1;
        field.parquet_schema.__set_type(tparquet::Type::INT32);
        field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::OPTIONAL);
        ParquetPageReadContext context(false, "");
        ColumnChunkReader<false, false> reader(&stream, &chunk, &field, nullptr, 1, nullptr,
                                               context);
        ASSERT_TRUE(reader.init().ok());
        ASSERT_TRUE(reader.parse_page_header().ok());
        EXPECT_TRUE(reader.load_page_data().is<ErrorCode::CORRUPTION>());
        EXPECT_LT(reader.retained_decoder_scratch_bytes(), 64UL << 10);
    }
}

TEST(ParquetV2NativeDecoderTest, RepeatedV2FixedWidthPageRejectsExtentBeforeAllocation) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::SNAPPY, &codec).ok());
    const std::array<uint8_t, sizeof(int32_t)> value {};
    faststring compressed;
    ASSERT_TRUE(codec->compress(Slice(value.data(), value.size()), &compressed).ok());
    const std::vector<uint8_t> levels {2, 0, 2, 1};

    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE_V2;
    header.__set_compressed_page_size(levels.size() + compressed.size());
    header.__set_uncompressed_page_size((8 << 20) + levels.size());
    header.__isset.data_page_header_v2 = true;
    header.data_page_header_v2.__set_num_values(1);
    header.data_page_header_v2.__set_num_rows(1);
    header.data_page_header_v2.__set_num_nulls(0);
    header.data_page_header_v2.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header_v2.__set_repetition_levels_byte_length(2);
    header.data_page_header_v2.__set_definition_levels_byte_length(2);
    header.data_page_header_v2.__set_is_compressed(true);
    std::vector<uint8_t> payload = levels;
    payload.insert(payload.end(), compressed.data(), compressed.data() + compressed.size());

    auto bytes = serialize_page(header, payload);
    MemoryBufferedReader stream(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::SNAPPY);
    chunk.meta_data.__set_num_values(1);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.repetition_level = 1;
    field.definition_level = 1;
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::REPEATED);
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<true, false> reader(&stream, &chunk, &field, nullptr, 1, nullptr, context);
    ASSERT_TRUE(reader.init().ok());
    ASSERT_TRUE(reader.parse_page_header().ok());
    EXPECT_TRUE(reader.load_page_data().is<ErrorCode::CORRUPTION>());
    EXPECT_LT(reader.retained_decoder_scratch_bytes(), 64UL << 10);
}

TEST(ParquetV2NativeDecoderTest, VariableWidthDataPagePreflightsCompressedExtent) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::SNAPPY, &codec).ok());
    const std::vector<uint8_t> value {1, 0, 0, 0, 'x'};
    faststring compressed;
    ASSERT_TRUE(codec->compress(Slice(value.data(), value.size()), &compressed).ok());

    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE;
    header.__set_compressed_page_size(compressed.size());
    header.__set_uncompressed_page_size(8 << 20);
    header.__isset.data_page_header = true;
    header.data_page_header.__set_num_values(1);
    header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    const std::vector<uint8_t> payload(compressed.data(), compressed.data() + compressed.size());

    auto bytes = serialize_page(header, payload);
    MemoryBufferedReader stream(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::BYTE_ARRAY);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::SNAPPY);
    chunk.meta_data.__set_num_values(1);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::BYTE_ARRAY;
    field.definition_level = 1;
    field.parquet_schema.__set_type(tparquet::Type::BYTE_ARRAY);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::OPTIONAL);
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<false, false> reader(&stream, &chunk, &field, nullptr, 1, nullptr, context);
    ASSERT_TRUE(reader.init().ok());
    ASSERT_TRUE(reader.parse_page_header().ok());
    EXPECT_TRUE(reader.load_page_data().is<ErrorCode::CORRUPTION>());
    EXPECT_LT(reader.retained_decoder_scratch_bytes(), 64UL << 10);
    EXPECT_TRUE(load_scripted_page(header, payload, tparquet::CompressionCodec::SNAPPY, true,
                                   tparquet::Type::BYTE_ARRAY)
                        .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, VariableWidthDictionaryPreflightsCompressedExtent) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::SNAPPY, &codec).ok());
    const std::vector<uint8_t> value {1, 0, 0, 0, 'x'};
    faststring compressed;
    ASSERT_TRUE(codec->compress(Slice(value.data(), value.size()), &compressed).ok());
    const Slice payload(compressed.data(), compressed.size());

    EXPECT_TRUE(
            validate_compressed_page_size(tparquet::CompressionCodec::SNAPPY, payload, value.size())
                    .ok());
    EXPECT_TRUE(validate_compressed_page_size(tparquet::CompressionCodec::SNAPPY, payload, 8 << 20)
                        .is<ErrorCode::CORRUPTION>());

    tparquet::PageHeader header;
    header.type = tparquet::PageType::DICTIONARY_PAGE;
    header.__set_compressed_page_size(compressed.size());
    header.__set_uncompressed_page_size(8 << 20);
    header.__isset.dictionary_page_header = true;
    header.dictionary_page_header.__set_num_values(1);
    header.dictionary_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    EXPECT_TRUE(
            load_scripted_page(
                    header,
                    std::vector<uint8_t>(compressed.data(), compressed.data() + compressed.size()),
                    tparquet::CompressionCodec::SNAPPY, false, tparquet::Type::BYTE_ARRAY)
                    .is<ErrorCode::CORRUPTION>());
    EXPECT_TRUE(
            load_scripted_page(
                    header,
                    std::vector<uint8_t>(compressed.data(), compressed.data() + compressed.size()),
                    tparquet::CompressionCodec::SNAPPY, true, tparquet::Type::BYTE_ARRAY)
                    .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, UncompressedDataPagesRequireEqualPhysicalAndLogicalSizes) {
    for (const auto page_type : {tparquet::PageType::DATA_PAGE, tparquet::PageType::DATA_PAGE_V2}) {
        tparquet::PageHeader header;
        header.type = page_type;
        header.__set_compressed_page_size(8);
        header.__set_uncompressed_page_size(4);
        if (page_type == tparquet::PageType::DATA_PAGE) {
            header.__isset.data_page_header = true;
        } else {
            header.__isset.data_page_header_v2 = true;
            header.data_page_header_v2.__set_is_compressed(false);
        }
        const std::vector<uint8_t> payload(8);
        EXPECT_TRUE(load_scripted_page(header, payload, tparquet::CompressionCodec::UNCOMPRESSED)
                            .is<ErrorCode::CORRUPTION>());
        EXPECT_TRUE(
                load_scripted_page(header, payload, tparquet::CompressionCodec::UNCOMPRESSED, true)
                        .is<ErrorCode::CORRUPTION>());
    }
}

TEST(ParquetV2NativeDecoderTest, LegacyV2CompressedOverrideAllowsDifferentSizes) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE_V2;
    header.__set_compressed_page_size(8);
    header.__set_uncompressed_page_size(16);
    header.__isset.data_page_header_v2 = true;
    header.data_page_header_v2.__set_is_compressed(false);
    EXPECT_TRUE(validate_uncompressed_page_sizes(header, tparquet::CompressionCodec::SNAPPY, true)
                        .ok());
    EXPECT_TRUE(validate_uncompressed_page_sizes(header, tparquet::CompressionCodec::SNAPPY, false)
                        .is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, EmptyOffsetIndexCannotSelectIndexedPageReader) {
    MemoryBufferedReader reader(std::vector<uint8_t> {0});
    tparquet::ColumnMetaData metadata;
    tparquet::OffsetIndex empty_index;
    ParquetPageReadContext context(false, "");
    PageReader<false, true> page_reader(&reader, nullptr, 0, 1, 1, metadata, context, &empty_index);
    EXPECT_FALSE(page_reader.has_next_page());
    EXPECT_TRUE(page_reader.next_page().is<ErrorCode::CORRUPTION>());
}

TEST(ParquetV2NativeDecoderTest, ColumnChunkRangeRejectsSignedOverflowAndBoundsLegacyPadding) {
    tparquet::ColumnMetaData metadata;
    metadata.__set_data_page_offset(-1);
    metadata.__set_total_compressed_size(10);
    ColumnChunkRange range;
    EXPECT_TRUE(
            compute_column_chunk_range(metadata, 100, false, &range).is<ErrorCode::CORRUPTION>());

    metadata.__set_data_page_offset(95);
    EXPECT_TRUE(
            compute_column_chunk_range(metadata, 100, false, &range).is<ErrorCode::CORRUPTION>());

    metadata.__set_data_page_offset(10);
    metadata.__set_total_compressed_size(std::numeric_limits<int64_t>::max());
    EXPECT_TRUE(
            compute_column_chunk_range(metadata, 100, false, &range).is<ErrorCode::CORRUPTION>());

    metadata.__set_total_compressed_size(20);
    ASSERT_TRUE(compute_column_chunk_range(metadata, 35, true, &range).ok());
    EXPECT_EQ(range.offset, 10);
    EXPECT_EQ(range.length, 25);

    metadata.__set_dictionary_page_offset(0);
    ASSERT_TRUE(compute_column_chunk_range(metadata, 35, false, &range).ok());
    EXPECT_EQ(range.offset, 10);
    EXPECT_EQ(range.length, 20);

    metadata.__set_dictionary_page_offset(5);
    ASSERT_TRUE(compute_column_chunk_range(metadata, 35, false, &range).ok());
    EXPECT_EQ(range.offset, 5);
    EXPECT_EQ(range.length, 20);
}

TEST(ParquetV2NativeDecoderTest, OffsetIndexValidationRejectsBackwardAndOverlappingLocations) {
    ColumnChunkRange range {.offset = 100, .length = 100};
    tparquet::OffsetIndex index;
    tparquet::PageLocation first;
    first.__set_offset(110);
    first.__set_compressed_page_size(20);
    first.__set_first_row_index(0);
    tparquet::PageLocation second;
    second.__set_offset(120);
    second.__set_compressed_page_size(20);
    second.__set_first_row_index(10);
    index.page_locations = {first, second};
    EXPECT_FALSE(validate_offset_index(index, range, 110, 20));

    second.__set_offset(140);
    second.__set_first_row_index(0);
    index.page_locations = {first, second};
    EXPECT_FALSE(validate_offset_index(index, range, 110, 20));

    second.__set_first_row_index(10);
    second.__set_offset(130);
    second.__set_compressed_page_size(70);
    index.page_locations = {first, second};
    EXPECT_TRUE(validate_offset_index(index, range, 110, 20));

    range = {.offset = std::numeric_limits<size_t>::max(), .length = 2};
    EXPECT_FALSE(validate_offset_index(index, range, 110, 20));
}

TEST(ParquetV2NativeDecoderTest, OffsetIndexValidationRejectsShiftedFirstDataPage) {
    ColumnChunkRange range {.offset = 100, .length = 100};
    tparquet::OffsetIndex index;
    tparquet::PageLocation first;
    first.__set_offset(120);
    first.__set_compressed_page_size(20);
    first.__set_first_row_index(0);
    tparquet::PageLocation second;
    second.__set_offset(140);
    second.__set_compressed_page_size(20);
    second.__set_first_row_index(10);
    index.page_locations = {first, second};

    EXPECT_FALSE(validate_offset_index(index, range, 100, 20));
}

TEST(ParquetV2NativeDecoderTest, ColumnChunkSkipsIndexPageBeforeInitializingDataDecoder) {
    tparquet::PageHeader index_header;
    index_header.type = tparquet::PageType::INDEX_PAGE;
    index_header.__set_compressed_page_size(3);
    index_header.__set_uncompressed_page_size(3);
    index_header.__set_index_page_header(tparquet::IndexPageHeader());
    auto bytes = serialize_page(index_header, {1, 2, 3});

    tparquet::PageHeader data_header;
    data_header.type = tparquet::PageType::DATA_PAGE;
    data_header.__set_compressed_page_size(sizeof(int32_t));
    data_header.__set_uncompressed_page_size(sizeof(int32_t));
    data_header.__isset.data_page_header = true;
    data_header.data_page_header.__set_num_values(1);
    data_header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    data_header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    data_header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    const int32_t value = 42;
    auto data_bytes = serialize_page(
            data_header,
            std::vector<uint8_t>(reinterpret_cast<const uint8_t*>(&value),
                                 reinterpret_cast<const uint8_t*>(&value) + sizeof(value)));
    bytes.insert(bytes.end(), data_bytes.begin(), data_bytes.end());

    MemoryBufferedReader reader(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(1);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<false, false> chunk_reader(&reader, &chunk, &field, nullptr, 1, nullptr,
                                                 context);
    const auto init_status = chunk_reader.init();
    ASSERT_TRUE(init_status.ok()) << init_status;
    ASSERT_TRUE(chunk_reader.parse_page_header().ok());
    EXPECT_EQ(chunk_reader.remaining_num_values(), 1);
    ASSERT_TRUE(chunk_reader.load_page_data().ok());
}

TEST(ParquetV2NativeDecoderTest, ColumnChunkSkipsUnknownAuxiliaryPage) {
    tparquet::PageHeader unknown_header;
    unknown_header.type = static_cast<tparquet::PageType::type>(127);
    unknown_header.__set_compressed_page_size(3);
    unknown_header.__set_uncompressed_page_size(3);
    auto bytes = serialize_page(unknown_header, {1, 2, 3});

    tparquet::PageHeader data_header;
    data_header.type = tparquet::PageType::DATA_PAGE;
    data_header.__set_compressed_page_size(sizeof(int32_t));
    data_header.__set_uncompressed_page_size(sizeof(int32_t));
    data_header.__isset.data_page_header = true;
    data_header.data_page_header.__set_num_values(1);
    data_header.data_page_header.__set_encoding(tparquet::Encoding::PLAIN);
    data_header.data_page_header.__set_definition_level_encoding(tparquet::Encoding::RLE);
    data_header.data_page_header.__set_repetition_level_encoding(tparquet::Encoding::RLE);
    const int32_t value = 42;
    auto data_bytes = serialize_page(
            data_header,
            std::vector<uint8_t>(reinterpret_cast<const uint8_t*>(&value),
                                 reinterpret_cast<const uint8_t*>(&value) + sizeof(value)));
    bytes.insert(bytes.end(), data_bytes.begin(), data_bytes.end());

    MemoryBufferedReader reader(bytes);
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(1);
    chunk.meta_data.__set_total_compressed_size(bytes.size());
    chunk.meta_data.__set_data_page_offset(0);
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    ParquetPageReadContext context(false, "");
    ColumnChunkReader<false, false> chunk_reader(&reader, &chunk, &field, nullptr, 1, nullptr,
                                                 context);
    const auto init_status = chunk_reader.init();
    ASSERT_TRUE(init_status.ok()) << init_status;
    ASSERT_TRUE(chunk_reader.parse_page_header().ok());
    EXPECT_EQ(chunk_reader.remaining_num_values(), 1);
}

TEST(ParquetV2NativeDecoderTest, LegacyDataPageV2OverridesFalseCompressedFlag) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE_V2;
    header.__set_compressed_page_size(4);
    header.__set_uncompressed_page_size(1024);
    header.__isset.data_page_header_v2 = true;
    header.data_page_header_v2.__set_is_compressed(false);
    tparquet::ColumnMetaData metadata;
    metadata.__set_codec(tparquet::CompressionCodec::SNAPPY);
    EXPECT_TRUE(should_cache_decompressed(&header, metadata, false));
    EXPECT_FALSE(should_cache_decompressed(&header, metadata, true));

    EXPECT_TRUE(parquet_reader_compat("parquet-cpp version 1.5.0").data_page_v2_always_compressed);
    EXPECT_FALSE(parquet_reader_compat("parquet-cpp version 2.0.0").data_page_v2_always_compressed);
    EXPECT_TRUE(parquet_reader_compat("parquet-mr version 1.2.8").parquet_816_padding);
    EXPECT_FALSE(parquet_reader_compat("parquet-mr version 1.2.9").parquet_816_padding);
}

TEST(ParquetV2NativeDecoderTest, NullableNumericOverflowIsNullOnlyOutsideStrictMode) {
    const int32_t overflow = 1000;
    auto decode = [&](bool strict, MutableColumnPtr* column, IColumn::Filter* null_map) {
        std::unique_ptr<Decoder> decoder;
        RETURN_IF_ERROR(
                Decoder::get_decoder(tparquet::Type::INT32, tparquet::Encoding::PLAIN, decoder));
        decoder->set_type_length(sizeof(overflow));
        Slice slice(reinterpret_cast<const uint8_t*>(&overflow), sizeof(overflow));
        RETURN_IF_ERROR(decoder->set_data(&slice));
        ParquetDecodeContext context;
        context.physical_type = ParquetPhysicalType::INT32;
        ParquetMaterializationState state;
        state.enable_strict_mode = strict;
        state.conversion_failure_null_map = null_map;
        DataTypeInt8 type;
        *column = type.create_column();
        return type.get_serde()->read_column_from_parquet(**column, *decoder, context, 1, state);
    };

    MutableColumnPtr column;
    IColumn::Filter null_map;
    null_map.resize_fill(1, 0);
    ASSERT_TRUE(decode(false, &column, &null_map).ok());
    ASSERT_EQ(column->size(), 1);
    EXPECT_EQ(null_map[0], 1);

    null_map.clear();
    null_map.resize_fill(1, 0);
    EXPECT_FALSE(decode(true, &column, &null_map).ok());
    EXPECT_EQ(null_map[0], 0);
}

TEST(ParquetV2NativeDecoderTest, DictionaryConversionFailureIsDeferredUntilReferenced) {
    auto decode_dictionary_id = [](uint8_t dictionary_id, bool strict, IColumn::Filter* null_map,
                                   MutableColumnPtr* column) {
        const std::array<int32_t, 2> dictionary_values {1, 1000};
        auto dictionary = make_unique_buffer<uint8_t>(sizeof(dictionary_values));
        memcpy(dictionary.get(), dictionary_values.data(), sizeof(dictionary_values));
        std::unique_ptr<Decoder> decoder;
        RETURN_IF_ERROR(Decoder::get_decoder(tparquet::Type::INT32,
                                             tparquet::Encoding::RLE_DICTIONARY, decoder));
        decoder->set_type_length(sizeof(int32_t));
        RETURN_IF_ERROR(
                decoder->set_dict(dictionary, sizeof(dictionary_values), dictionary_values.size()));
        char encoded_id[] = {1, 2, static_cast<char>(dictionary_id)};
        Slice id_slice(encoded_id, sizeof(encoded_id));
        RETURN_IF_ERROR(decoder->set_data(&id_slice));

        ParquetDecodeContext context;
        context.physical_type = ParquetPhysicalType::INT32;
        context.encoding = ParquetValueEncoding::DICTIONARY;
        ParquetMaterializationState state;
        state.enable_strict_mode = strict;
        state.conversion_failure_null_map = null_map;
        DataTypeInt8 type;
        *column = type.create_column();
        return type.get_serde()->read_column_from_parquet(**column, *decoder, context, 1, state);
    };

    for (const bool strict : {false, true}) {
        IColumn::Filter null_map;
        IColumn::Filter* output_null_map = nullptr;
        if (strict) {
            null_map.resize_fill(1, 0);
            output_null_map = &null_map;
        }

        MutableColumnPtr column;
        const auto unused_bad = decode_dictionary_id(0, strict, output_null_map, &column);
        ASSERT_TRUE(unused_bad.ok()) << unused_bad;
        ASSERT_EQ(column->size(), 1);
        EXPECT_EQ(assert_cast<const ColumnInt8&>(*column).get_element(0), 1);

        const auto referenced_bad = decode_dictionary_id(1, strict, output_null_map, &column);
        EXPECT_TRUE(referenced_bad.is<ErrorCode::DATA_QUALITY_ERROR>()) << referenced_bad;
        EXPECT_TRUE(column->empty());
        if (output_null_map != nullptr) {
            EXPECT_EQ((*output_null_map)[0], 0);
        }
    }
}

TEST(ParquetV2NativeDecoderTest, FixedLengthStringsAppendAsOneContiguousSpan) {
    ColumnString column;
    const std::string values = "aaabbbccc";
    column.insert_many_fixed_length_data(values.data(), 3, 3);
    ASSERT_EQ(column.size(), 3);
    EXPECT_EQ(column.get_data_at(0).to_string_view(), "aaa");
    EXPECT_EQ(column.get_data_at(1).to_string_view(), "bbb");
    EXPECT_EQ(column.get_data_at(2).to_string_view(), "ccc");
}

TEST(ParquetV2NativeDecoderTest, DictionaryStringGatherAppendsCompactSurvivors) {
    ColumnString dictionary;
    dictionary.insert_data("alpha", 5);
    dictionary.insert_data("bravo", 5);
    dictionary.insert_data("charlie", 7);
    dictionary.insert_data("delta", 5);
    ColumnString destination;
    destination.insert_data("prefix", 6);
    const std::array<uint32_t, 3> indices {3, 1, 2};

    ASSERT_TRUE(try_simd_insert_parquet_dictionary_indices(destination, dictionary, indices.data(),
                                                           indices.size()));
    ASSERT_EQ(destination.size(), 4);
    EXPECT_EQ(destination.get_data_at(0).to_string_view(), "prefix");
    EXPECT_EQ(destination.get_data_at(1).to_string_view(), "delta");
    EXPECT_EQ(destination.get_data_at(2).to_string_view(), "bravo");
    EXPECT_EQ(destination.get_data_at(3).to_string_view(), "charlie");
}

TEST(ParquetV2NativeDecoderTest, DictionaryDecimalGatherAppendsCompactSurvivors) {
    const std::array<uint32_t, 8> indices {3, 1, 2, 0, 0, 2, 1, 3};
    const auto verify = [&]<typename ColumnType>() {
        using ValueType = typename ColumnType::value_type;
        auto dictionary = ColumnType::create(0, 2);
        auto& dictionary_data = dictionary->get_data();
        dictionary_data.resize(4);
        for (size_t row = 0; row < dictionary_data.size(); ++row) {
            dictionary_data[row].value = static_cast<decltype(ValueType::value)>(100 * (row + 1));
        }
        auto destination = ColumnType::create(0, 2);
        destination->get_data().push_back(ValueType {50});

        ASSERT_TRUE(try_simd_insert_parquet_dictionary_indices(*destination, *dictionary,
                                                               indices.data(), indices.size()));
        ASSERT_EQ(destination->size(), indices.size() + 1);
        EXPECT_EQ(destination->get_data()[0].value, 50);
        for (size_t row = 0; row < indices.size(); ++row) {
            EXPECT_EQ(destination->get_data()[row + 1].value, dictionary_data[indices[row]].value);
        }
    };
    verify.template operator()<ColumnDecimal32>();
    verify.template operator()<ColumnDecimal64>();
}

template <PrimitiveType Type>
void expect_fixed_width_dictionary_gather() {
    using ColumnType = ColumnVector<Type>;
    using ValueType = typename ColumnType::value_type;
    static_assert(sizeof(ValueType) == 4 || sizeof(ValueType) == 8);

    auto dictionary = ColumnType::create();
    auto& dictionary_data = dictionary->get_data();
    dictionary_data.resize(4);
    for (size_t row = 0; row < dictionary_data.size(); ++row) {
        const uint64_t bits = 0x0102030405060708ULL + row;
        memcpy(&dictionary_data[row], &bits, sizeof(ValueType));
    }
    auto destination = ColumnType::create();
    destination->get_data().push_back(dictionary_data[0]);
    const std::array<uint32_t, 8> indices {3, 1, 2, 0, 0, 2, 1, 3};

    ASSERT_TRUE(try_simd_insert_parquet_dictionary_indices(*destination, *dictionary,
                                                           indices.data(), indices.size()));
    ASSERT_EQ(destination->size(), indices.size() + 1);
    for (size_t row = 0; row < indices.size(); ++row) {
        EXPECT_EQ(0, memcmp(&destination->get_data()[row + 1], &dictionary_data[indices[row]],
                            sizeof(ValueType)));
    }
}

TEST(ParquetV2NativeDecoderTest, DictionaryGatherSupportsEverySimdFixedWidthColumn) {
    expect_fixed_width_dictionary_gather<TYPE_INT>();
    expect_fixed_width_dictionary_gather<TYPE_BIGINT>();
    expect_fixed_width_dictionary_gather<TYPE_FLOAT>();
    expect_fixed_width_dictionary_gather<TYPE_DOUBLE>();
    expect_fixed_width_dictionary_gather<TYPE_DATE>();
    expect_fixed_width_dictionary_gather<TYPE_DATETIME>();
    expect_fixed_width_dictionary_gather<TYPE_DATEV2>();
    expect_fixed_width_dictionary_gather<TYPE_DATETIMEV2>();
    expect_fixed_width_dictionary_gather<TYPE_TIMESTAMPTZ>();
    expect_fixed_width_dictionary_gather<TYPE_IPV4>();
    expect_fixed_width_dictionary_gather<TYPE_TIMEV2>();
    expect_fixed_width_dictionary_gather<TYPE_UINT32>();
    expect_fixed_width_dictionary_gather<TYPE_UINT64>();
}

TEST(ParquetV2NativeDecoderTest, ComplexPageStatisticsPreservePerLeafCrossings) {
    ColumnChunkReaderStatistics first_chunk;
    first_chunk.page_read_counter = 1;
    first_chunk.data_page_read_counter = 1;
    ColumnChunkReaderStatistics second_chunk;
    second_chunk.page_read_counter = 1;
    second_chunk.data_page_read_counter = 1;
    ColumnReader::ColumnStatistics combined;
    ColumnReader::ColumnStatistics first(first_chunk, 0);
    ColumnReader::ColumnStatistics second(second_chunk, 0);
    combined.merge(first);
    combined.merge(second);

    EXPECT_EQ(combined.page_read_counter, 2);
    ASSERT_EQ(combined.leaf_page_read_counters.size(), 2);
    EXPECT_EQ(combined.leaf_page_read_counters[0], 1);
    EXPECT_EQ(combined.leaf_page_read_counters[1], 1);
}

TEST(ParquetV2NativeDecoderTest, NativePageCacheUsesStableFileDescriptionIdentity) {
    ParquetPageCacheKeyBuilder first;
    ParquetPageCacheKeyBuilder replaced;
    first.init("s3://bucket/object::etag-v1::1234");
    replaced.init("s3://bucket/object::etag-v2::1234");
    EXPECT_EQ(first.make_key(4096, 128).fname, "s3://bucket/object::etag-v1::1234");
    EXPECT_NE(first.make_key(4096, 128).encode(), replaced.make_key(4096, 128).encode());
}

TEST(ParquetV2NativeDecoderTest, UncompressedV2PageCachePayloadIsAlwaysDecompressed) {
    tparquet::PageHeader header;
    header.type = tparquet::PageType::DATA_PAGE_V2;
    header.__set_compressed_page_size(100);
    header.__set_uncompressed_page_size(1000);
    header.__isset.data_page_header_v2 = true;
    header.data_page_header_v2.__set_is_compressed(false);
    tparquet::ColumnMetaData metadata;
    metadata.__set_codec(tparquet::CompressionCodec::SNAPPY);

    // The representation is explicit in V2; a codec and compression ratio cannot override it on
    // a warm cache hit.
    EXPECT_TRUE(should_cache_decompressed(&header, metadata));
}

TEST(ParquetV2NativeDecoderTest, CacheDisabledPagesDoNotPrepareCopiedPayload) {
    EXPECT_FALSE(can_prepare_page_cache_payload(false, false, true, true));
    EXPECT_FALSE(can_prepare_page_cache_payload(true, true, true, true));
    EXPECT_FALSE(can_prepare_page_cache_payload(true, false, false, true));
    EXPECT_FALSE(can_prepare_page_cache_payload(true, false, true, false));
    EXPECT_TRUE(can_prepare_page_cache_payload(true, false, true, true));
}

TEST(ParquetV2NativeDecoderTest, OversizedNestedBatchScratchUsesIdleBatchHysteresis) {
    segment_v2::RowRanges row_ranges;
    tparquet::ColumnChunk chunk;
    ScalarColumnReader<true, false> reader(row_ranges, 1, chunk, nullptr, nullptr, nullptr);

    constexpr size_t max_retained_bytes = 64UL << 10;
    reader.reserve_batch_scratch_for_test(1UL << 16);
    const size_t oversized_bytes = reader.retained_batch_scratch_bytes_for_test();
    ASSERT_GT(oversized_bytes, max_retained_bytes);

    reader.release_batch_scratch(max_retained_bytes);
    EXPECT_EQ(reader.retained_batch_scratch_bytes_for_test(), oversized_bytes);
    reader.release_batch_scratch(max_retained_bytes);
    EXPECT_EQ(reader.retained_batch_scratch_bytes_for_test(), oversized_bytes);
    reader.release_batch_scratch(max_retained_bytes);
    const size_t released_bytes = reader.retained_batch_scratch_bytes_for_test();
    EXPECT_LT(released_bytes, oversized_bytes);
    EXPECT_LE(released_bytes, max_retained_bytes + sizeof(void*));
}

TEST(ParquetV2NativeDecoderTest, NestedLevelScratchAgesAfterFragmentedDictionaryGather) {
    constexpr size_t pairs = 32;
    constexpr size_t batch_rows = 2 * pairs;
    constexpr size_t outlier_length = 1023;
    constexpr size_t ordinary_length = 17;
    std::array<int32_t, 2> dictionary {10, 20};
    tparquet::DictionaryPageHeader dict_page;
    dict_page.__set_num_values(dictionary.size());
    dict_page.__set_encoding(tparquet::Encoding::PLAIN);
    tparquet::PageHeader dict_header;
    dict_header.__set_type(tparquet::PageType::DICTIONARY_PAGE);
    dict_header.__set_dictionary_page_header(dict_page);
    dict_header.__set_compressed_page_size(sizeof(dictionary));
    dict_header.__set_uncompressed_page_size(sizeof(dictionary));
    const auto* raw = reinterpret_cast<const uint8_t*>(dictionary.data());
    auto bytes = serialize_page(dict_header, std::vector<uint8_t>(raw, raw + sizeof(dictionary)));
    bytes.insert(bytes.begin(), 0);
    const size_t data_offset = bytes.size();
    size_t total_values = 0;
    auto append_page = [&](size_t long_row_length) {
        const size_t values = pairs * (long_row_length + 1);
        faststring rep;
        faststring def;
        RleEncoder<uint32_t> rep_encoder(&rep, 1);
        RleEncoder<uint32_t> def_encoder(&def, 1);
        for (size_t pair = 0; pair < pairs; ++pair) {
            for (size_t element = 0; element < long_row_length; ++element) {
                rep_encoder.Put(element != 0);
                def_encoder.Put(1);
            }
            rep_encoder.Put(0);
            def_encoder.Put(1);
        }
        rep_encoder.Flush();
        def_encoder.Flush();
        std::vector<uint8_t> payload(rep.data(), rep.data() + rep.size());
        payload.insert(payload.end(), def.data(), def.data() + def.size());
        auto ids = make_sparse_dictionary_ids(values, false);
        payload.insert(payload.end(), ids.begin(), ids.end());
        tparquet::DataPageHeaderV2 page;
        page.__set_num_values(values);
        page.__set_num_nulls(0);
        page.__set_num_rows(batch_rows);
        page.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
        page.__set_repetition_levels_byte_length(rep.size());
        page.__set_definition_levels_byte_length(def.size());
        page.__set_is_compressed(false);
        tparquet::PageHeader header;
        header.__set_type(tparquet::PageType::DATA_PAGE_V2);
        header.__set_data_page_header_v2(page);
        header.__set_compressed_page_size(payload.size());
        header.__set_uncompressed_page_size(payload.size());
        auto serialized = serialize_page(header, payload);
        bytes.insert(bytes.end(), serialized.begin(), serialized.end());
        total_values += values;
    };
    append_page(outlier_length);
    for (int check = 0; check < 3; ++check) {
        append_page(ordinary_length);
    }
    const size_t rows = 4 * batch_rows;
    tparquet::ColumnChunk chunk;
    chunk.meta_data.__set_type(tparquet::Type::INT32);
    chunk.meta_data.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    chunk.meta_data.__set_num_values(total_values);
    chunk.meta_data.__set_total_compressed_size(bytes.size() - 1);
    chunk.meta_data.__set_dictionary_page_offset(1);
    chunk.meta_data.__set_data_page_offset(data_offset);
    chunk.meta_data.__set_encodings(
            {tparquet::Encoding::PLAIN, tparquet::Encoding::RLE_DICTIONARY});
    NativeFieldSchema field;
    field.physical_type = tparquet::Type::INT32;
    field.data_type = std::make_shared<DataTypeInt32>();
    field.repetition_level = 1;
    field.definition_level = 1;
    field.parquet_schema.__set_type(tparquet::Type::INT32);
    field.parquet_schema.__set_repetition_type(tparquet::FieldRepetitionType::OPTIONAL);
    auto file = std::make_shared<NativeDecoderMemoryFileReader>(std::move(bytes));
    const auto ranges = RowRanges::create_single(0, rows);
    ScalarColumnReader<true, false> reader(ranges, rows, chunk, nullptr, nullptr, nullptr);
    ASSERT_TRUE(reader.init(file, &field,
                            ColumnReaderOptions {.max_buf_size = file->size(),
                                                 .page_cache_file_key = {},
                                                 .enable_strict_mode = true})
                        .ok());
    reader.set_column_in_nested();
    std::array<uint8_t, batch_rows> mask {};
    for (size_t row = 1; row < batch_rows; row += 2) {
        mask[row] = 1;
    }
    size_t capacity = 0;
    size_t budget = 0;
    for (size_t batch = 0; batch < 4; ++batch) {
        reader.reset_filter_map_index();
        FilterMap filter;
        ASSERT_TRUE(filter.init(mask.data(), mask.size(), false).ok());
        ColumnPtr output = field.data_type->create_column();
        size_t read_rows = 0;
        bool eof = false;
        const auto status = reader.read_column_data(output, field.data_type, nullptr, filter,
                                                    batch_rows, &read_rows, &eof, false);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(read_rows, batch_rows);
        ASSERT_EQ(output->size(), pairs);
        EXPECT_EQ(assert_cast<const ColumnInt32&>(*output).get_element(0), 20);
        if (batch == 0) {
            capacity = reader.retained_batch_scratch_bytes_for_test();
            continue;
        }
        if (batch == 1) {
            // Choose a threshold immediately above the ordinary non-ID working set, as in the
            // original 4 MiB boundary case, without building multi-million-element pages.
            budget = reader.active_batch_scratch_bytes() -
                     reader._chunk_reader->dictionary_decoder()->active_scratch_bytes();
            ASSERT_GT(budget, 0);
            ASSERT_GT(capacity, budget);
        }
        reader.release_batch_scratch(budget);
        if (batch < 3) {
            EXPECT_EQ(reader.retained_batch_scratch_bytes_for_test(), capacity);
        }
    }
    EXPECT_LE(reader.retained_batch_scratch_bytes_for_test(), budget);
}

TEST(ParquetV2NativeDecoderTest, NestedBatchScratchEnforcesAggregateRetentionLimit) {
    segment_v2::RowRanges row_ranges;
    tparquet::ColumnChunk chunk;
    ScalarColumnReader<true, false> reader(row_ranges, 1, chunk, nullptr, nullptr, nullptr);

    constexpr size_t max_retained_bytes = 64UL << 10;
    constexpr size_t elements_per_level_buffer = 24UL << 10;
    reader.reserve_level_scratch_for_test(elements_per_level_buffer);
    const size_t aggregate_bytes = reader.retained_batch_scratch_bytes_for_test();
    ASSERT_GT(aggregate_bytes, max_retained_bytes);
    ASSERT_LT(elements_per_level_buffer * sizeof(level_t), max_retained_bytes);

    reader.release_batch_scratch(max_retained_bytes);
    reader.release_batch_scratch(max_retained_bytes);
    reader.release_batch_scratch(max_retained_bytes);
    EXPECT_LE(reader.retained_batch_scratch_bytes_for_test(), max_retained_bytes);
}

TEST(ParquetV2NativeDecoderTest, AggregateScratchKeepsLivePageAtRetentionLimit) {
    segment_v2::RowRanges ranges;
    tparquet::ColumnChunk chunk;
    chunk.meta_data.codec = tparquet::CompressionCodec::UNCOMPRESSED;
    NativeFieldSchema field;
    MemoryBufferedReader stream(std::vector<uint8_t> {});
    ScalarColumnReader<false, false> reader(ranges, 1, chunk, nullptr, nullptr, nullptr);
    reader._chunk_reader = std::make_unique<ColumnChunkReader<false, false>>(
            &stream, &chunk, &field, nullptr, 1, nullptr, ParquetPageReadContext(false, ""));
    ASSERT_TRUE(reader._chunk_reader->init().ok());

    constexpr size_t budget = 4UL << 20;
    constexpr size_t payload_size = 4186116;
    reader._chunk_reader->_reserve_decompress_buf(payload_size);
    reader._chunk_reader->_page_uses_decompress_buf = true;
    reader._chunk_reader->_active_decompress_bytes = payload_size;
    // Decoder-owned idle scratch is released at the final aggregate-budget check.
    reader._chunk_reader->_selected_dictionary_indices.reserve(4096);
    ASSERT_EQ(reader._chunk_reader->_decompress_buf_size, budget);
    ASSERT_GT(reader.retained_batch_scratch_bytes_for_test(), budget);

    for (int batch = 0; batch < 3; ++batch) {
        reader.release_batch_scratch(budget);
    }
    EXPECT_EQ(reader._chunk_reader->_selected_dictionary_indices.capacity(), 0);
    EXPECT_EQ(reader.retained_batch_scratch_bytes_for_test(), budget);
    EXPECT_FALSE(reader._chunk_reader->_decompress_release_pending);
}

TEST(ParquetV2NativeDecoderTest, IndexedNestedPartialReadRejectsUnderstatedV1RowSpan) {
    for (const bool cache : {false, true}) {
        for (const bool levels_only : {false, true}) {
            SCOPED_TRACE(testing::Message() << "cache=" << cache << ", levels=" << levels_only);
            NestedNavigationFile file({true, false, false}, {1, 2, 2}, true);
            // The middle page has two physical rows, but its indexed span claims only one.
            file.index.page_locations[2].__set_first_row_index(2);
            const auto ranges = RowRanges::create_single(0, 3);
            std::vector<int32_t> sequential;
            ASSERT_TRUE(file.read(ranges, 1, false, cache, &sequential, levels_only).ok());
            EXPECT_EQ(sequential, levels_only ? std::vector<int32_t>(3, 0) : file.expected(ranges));
            std::vector<int32_t> indexed;
            const auto status = file.read(ranges, 1, true, cache, &indexed, levels_only);
            EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
        }
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Share the lazy-skip and fallback oracle.
void check_runtime_filtered_indexed_pages(bool stale_last_page) {
    NestedNavigationFile file({true, true, true}, {2, 2, 2}, false, false, false, false);
    if (stale_last_page) {
        // Keep complete byte coverage while the final location includes one unclassified byte.
        // Only its selected header can invalidate the map after the runtime-filtered middle skip.
        file.bytes.push_back(0);
        ++file.chunk.meta_data.total_compressed_size;
        ++file.index.page_locations.back().compressed_page_size;
    }
    const auto ranges = RowRanges::create_single(0, 6);
    ScalarColumnReader<false, true> reader(ranges, file.rows, file.chunk, &file.index, nullptr,
                                           nullptr);
    auto input = std::make_shared<NativeDecoderMemoryFileReader>(file.bytes);
    ASSERT_TRUE(reader.init(input, &file.field,
                            ColumnReaderOptions {.max_buf_size = file.bytes.size(),
                                                 .enable_page_cache = true,
                                                 .page_cache_file_key = "",
                                                 .enable_strict_mode = true})
                        .ok());
    const std::vector<uint8_t> filter_bytes {0, 0, 0, 0, 1, 1};
    FilterMap filter;
    ASSERT_TRUE(filter.init(filter_bytes.data(), filter_bytes.size(), false).ok());
    ColumnPtr output = ColumnInt32::create();
    size_t total = 0;
    bool eof = false;
    auto status = Status::OK();
    for (size_t call = 0; call < 4 && !eof; ++call) {
        size_t rows = 0;
        status = reader.read_column_data(output, file.field.data_type, nullptr, filter, 2, &rows,
                                         &eof, false);
        if (!status.ok()) {
            break;
        }
        total += rows;
    }
    if (stale_last_page) {
        EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
        EXPECT_TRUE(output->empty());
        EXPECT_EQ(total, 4);
    } else {
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_TRUE(eof);
        EXPECT_EQ(total, 6);
        EXPECT_EQ(assert_cast<const ColumnInt32&>(*output).get_data(),
                  (ColumnInt32::Container {104, 105}));
        // The required first and selected last headers suffice; the middle page stays unread.
        EXPECT_EQ(reader.column_statistics().parse_page_header_num, 2);
    }
}

TEST(ParquetV2NativeDecoderTest, RuntimeFilteredIndexedPagesKeepHeadersLazy) {
    check_runtime_filtered_indexed_pages(false);
}

TEST(ParquetV2NativeDecoderTest, RuntimeFilteredIndexedSkipRejectsLateFallback) {
    check_runtime_filtered_indexed_pages(true);
}

} // namespace
} // namespace doris::format::parquet::native
