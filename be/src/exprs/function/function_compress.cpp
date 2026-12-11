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
#include <gen_cpp/segment_v2.pb.h>
#include <glog/logging.h>
#include <zlib.h>

#include <array>
#include <cctype>
#include <cstddef>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <utility>

#include "common/cast_set.h"
#include "common/exception.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "core/types.h"
#include "cpp/sync_point.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/function/function.h"
#include "exprs/function/simple_function_factory.h"
#include "util/block_compression.h"
#include "util/defer_op.h"
#include "util/faststring.h"

namespace doris {
class FunctionContext;
} // namespace doris

namespace doris {
static constexpr int COMPRESS_STR_LENGTH = 4;

class FunctionCompress : public IFunction {
public:
    static constexpr auto name = "compress";
    static FunctionPtr create() { return std::make_shared<FunctionCompress>(); }

    String get_name() const override { return name; }

    size_t get_number_of_arguments() const override { return 1; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        return std::make_shared<DataTypeString>();
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        // Get the compression algorithm object
        BlockCompressionCodec* compression_codec;
        RETURN_IF_ERROR(get_block_compression_codec(segment_v2::CompressionTypePB::ZLIB,
                                                    &compression_codec));

        const auto& arg_column =
                assert_cast<const ColumnString&>(*block.get_by_position(arguments[0]).column);
        auto result_column = ColumnString::create();

        auto& arg_data = arg_column.get_chars();
        auto& arg_offset = arg_column.get_offsets();
        const char* arg_begin = reinterpret_cast<const char*>(arg_data.data());

        auto& col_data = result_column->get_chars();
        auto& col_offset = result_column->get_offsets();
        col_offset.resize(input_rows_count);

        faststring compressed_str;
        Slice data;

        // When the original string is large, the result is roughly this value
        size_t total = arg_offset[input_rows_count - 1];
        col_data.reserve(total / 1000);

        for (size_t row = 0; row < input_rows_count; row++) {
            uint32_t length = arg_offset[row] - arg_offset[row - 1];
            data = Slice(arg_begin + arg_offset[row - 1], length);

            size_t idx = col_data.size();
            if (!length) { // data is ''
                col_offset[row] = col_offset[row - 1];
                continue;
            }

            // Z_MEM_ERROR and Z_BUF_ERROR are already handled in compress, making sure st is always Z_OK
            RETURN_IF_ERROR(compression_codec->compress(data, &compressed_str));
            col_data.resize(col_data.size() + COMPRESS_STR_LENGTH + compressed_str.size());

            std::memcpy(col_data.data() + idx, &length, sizeof(length));
            idx += COMPRESS_STR_LENGTH;

            // The length of compress_str is not known in advance, so it cannot be compressed directly into col_data
            unsigned char* src = compressed_str.data();
            for (size_t i = 0; i < compressed_str.size(); idx++, i++, src++) {
                col_data[idx] = *src;
            }
            col_offset[row] =
                    col_offset[row - 1] + COMPRESS_STR_LENGTH + (int)compressed_str.size();
        }

        block.replace_by_position(result, std::move(result_column));
        return Status::OK();
    }
};

class FunctionUncompress : public IFunction {
public:
    static constexpr auto name = "uncompress";
    static FunctionPtr create() { return std::make_shared<FunctionUncompress>(); }

    String get_name() const override { return name; }

    size_t get_number_of_arguments() const override { return 1; }

    bool use_default_implementation_for_nulls() const override { return false; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        return make_nullable(std::make_shared<DataTypeString>());
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        const auto& argument = block.get_by_position(arguments[0]);
        auto null_column = ColumnUInt8::create(input_rows_count, 0);
        auto& null_map = null_column->get_data();
        NullableColumnInfo nullable_info;
        // IF can leave nonempty bytes under a logical NULL. Preserve its null map
        // so those bytes never reach header parsing or decompression.
        if (argument.type->is_nullable()) {
            nullable_info = argument.get_nullable_column_info();
            // The default constant wrapper has already unwrapped this unary argument.
            DCHECK(!nullable_info.is_const);
            // A NULL literal can have a Nothing nested column instead of String.
            if (nullable_info.only_null) {
                auto& result_column = block.get_by_position(result);
                result_column.column =
                        result_column.type->create_column_const(input_rows_count, Field());
                return Status::OK();
            }
            null_map.assign(argument.get_nullable_null_map_column()->get_data());
        }

        const auto nested_argument = argument.unnest_nullable(nullable_info, false);
        const auto& arg_column = assert_cast<const ColumnString&>(*nested_argument.column);

        auto& arg_data = arg_column.get_chars();
        auto& arg_offset = arg_column.get_offsets();
        const char* arg_begin = reinterpret_cast<const char*>(arg_data.data());

        auto result_column = ColumnString::create();
        auto& col_data = result_column->get_chars();
        auto& col_offset = result_column->get_offsets();
        col_offset.resize(input_rows_count);

        Slice data;

        for (size_t row = 0; row < input_rows_count; row++) {
            // A NULL row contributes no bytes, regardless of its nested payload.
            if (null_map[row]) {
                col_offset[row] = col_offset[row - 1];
                continue;
            }
            data = Slice(arg_begin + arg_offset[row - 1], arg_offset[row] - arg_offset[row - 1]);
            size_t data_length = arg_offset[row] - arg_offset[row - 1];

            if (data_length == 0) { // The original data is ''
                col_offset[row] = col_offset[row - 1];
                continue;
            }

            // A nonempty input needs both the four-byte length and a compressed stream.
            // Short inputs must not read past the row or underflow the compressed size.
            if (data_length <= COMPRESS_STR_LENGTH) {
                col_offset[row] = col_offset[row - 1];
                null_map[row] = true;
                continue;
            }

            size_t idx = col_data.size();
            // Keep the four-byte COMPRESS header, but ignore its declared length.
            // For example, a prefix of 0 or 1 followed by zlib("aa") must return "aa".
            Slice compressed_data(data.data + COMPRESS_STR_LENGTH, data.size - COMPRESS_STR_LENGTH);
            auto st = decompress(compressed_data, col_data, row, input_rows_count);

            if (!st.ok()) { // is not a legal compressed string
                col_data.resize(idx);
                col_offset[row] = col_offset[row - 1];
                null_map[row] = true;
                continue;
            }
            col_offset[row] = cast_set<UInt32>(col_data.size());
        }

        block.replace_by_position(
                result, ColumnNullable::create(std::move(result_column), std::move(null_column)));
        return Status::OK();
    }

private:
    static Status decompress(const Slice& input, ColumnString::Chars& output, size_t row,
                             size_t rows) {
        size_t output_size = output.size();
        constexpr size_t max_output_size = std::numeric_limits<UInt32>::max();
        z_stream stream {};
        int zres = inflateInit(&stream);
        // Initialization can fail when zlib cannot allocate its stream state.
        if (zres == Z_OK) {
            Defer end_stream {[&] { (void)inflateEnd(&stream); }};
            stream.next_in = reinterpret_cast<Bytef*>(input.data);
            stream.avail_in = cast_set<uInt>(input.size);

            std::array<Bytef, 4096> buffer;
            do {
                stream.next_out = buffer.data();
                stream.avail_out = cast_set<uInt>(buffer.size());
                zres = inflate(&stream, Z_NO_FLUSH);
                // Corrupt or truncated streams must not return partial results.
                // The caller discards partial output and returns NULL.
                if (zres != Z_OK && zres != Z_STREAM_END) {
                    break;
                }
                const auto produced = buffer.size() - stream.avail_out;
                // Keep the first size above the column limit and stop appending.
                // For example, a 4096-byte chunk can exceed 4095 remaining bytes
                // before a later step finds a bad checksum. Finish validation so
                // that row still returns NULL instead of a column-size exception.
                // Empty streams and trailer-only steps have nothing to append.
                if (produced != 0 && output_size <= max_output_size) {
                    output_size += produced;
                    TEST_SYNC_POINT_CALLBACK("FunctionUncompress::decompress:output_size",
                                             &output_size);
                    // Do not allocate the chunk that would exceed the limit.
                    if (output_size <= max_output_size) {
                        const auto offset = output.size();
                        // resize rounds once after adding padding; insert rounds
                        // the element count first and can double the allocation.
                        output.resize(output_size);
                        std::memcpy(output.data() + offset, buffer.data(), produced);
                    }
                }
            } while (zres == Z_OK);
        }
        // Allocation failure is a query error, not an invalid-input NULL.
        if (zres == Z_MEM_ERROR) {
            throw Exception(Status::MemoryLimitExceeded("Fail to do ZLib decompress, error={}",
                                                        zError(zres)));
        }
        // Only a complete zlib stream is a valid result, including its checksum.
        if (zres != Z_STREAM_END) {
            return Status::InvalidArgument("Fail to do ZLib decompress, error={}", zError(zres));
        }
        // Only a valid, complete stream can make the result column too large.
        ColumnString::check_chars_length(output_size, row + 1, rows);
        return Status::OK();
    }
};

void register_function_compress(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionCompress>();
    factory.register_function<FunctionUncompress>();
}
} // namespace doris
