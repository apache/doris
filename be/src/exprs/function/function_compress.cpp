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
#include <exception>
#include <functional>
#include <memory>
#include <string>
#include <utility>

#include "common/cast_set.h"
#include "common/status.h"
#include "core/allocator.h"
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
#include "core/string_ref.h"
#include "core/types.h"
#include "cpp/sync_point.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/function/function.h"
#include "exprs/function/simple_function_factory.h"
#include "runtime/thread_context.h"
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
        NullableColumnInfo nullable_info;
        if (argument.type->is_nullable()) {
            nullable_info = argument.get_nullable_column_info();
            // The default constant wrapper has already unwrapped this unary argument.
            DCHECK(!nullable_info.is_const);
            // Return the single physical NULL before allocating any per-row storage.
            // A NULL literal can also have a Nothing nested column instead of String.
            if (nullable_info.only_null) {
                auto& result_column = block.get_by_position(result);
                result_column.column =
                        result_column.type->create_column_const(input_rows_count, Field());
                return Status::OK();
            }
        }

        auto null_column = ColumnUInt8::create();
        auto& null_map = null_column->get_data();
        if (nullable_info.has_null) {
            null_map.assign(argument.get_nullable_null_map_column()->get_data());
        } else {
            null_map.resize_fill(input_rows_count, 0);
        }
        const auto nested_argument = argument.unnest_nullable(nullable_info, false);
        const auto& arg_column = assert_cast<const ColumnString&>(*nested_argument.column);
        auto result_column = ColumnString::create();
        auto& offsets = result_column->get_offsets();
        offsets.resize(input_rows_count);

        // Measure the whole block first. Growing a populated column charges both
        // the old and new buffers to the query until reallocation finishes.
        Inflater inflater;
        size_t total = 0;
        for (size_t row = 0; row < input_rows_count; ++row) {
            offsets[row] = offsets[row - 1];
            // IF can leave nonempty bytes under a logical NULL.
            if (null_map[row]) {
                continue;
            }
            const auto input = arg_column.get_data_at(row);
            // COMPRESS represents the empty string with no header or stream.
            if (input.size == 0) {
                continue;
            }
            if (input.size <= COMPRESS_STR_LENGTH || !inflater.measure(input, total)) {
                null_map[row] = true;
                continue;
            }
            // Only a complete, valid stream can overflow the column.
            ColumnString::check_chars_length(total, row + 1, input_rows_count);
            offsets[row] = cast_set<UInt32>(total);
        }

        auto& data = result_column->get_chars();
        data.resize(total);
        if (const auto* buffered = inflater.buffered(); buffered && total != 0) {
            std::memcpy(data.data(), buffered, total);
        } else if (total != 0) {
            for (size_t row = 0; row < input_rows_count; ++row) {
                const auto start = offsets[row - 1];
                const auto size = offsets[row] - start;
                // NULL, invalid and empty rows all occupy zero bytes.
                if (size != 0) {
                    inflater.write(arg_column.get_data_at(row), data.data() + start, size);
                }
            }
        }
        block.replace_by_position(
                result, ColumnNullable::create(std::move(result_column), std::move(null_column)));
        return Status::OK();
    }

private:
    // Reuse one zlib state and its optional history window for the entire block.
    class Inflater {
    public:
        Inflater() {
            _stream.zalloc = allocate;
            _stream.zfree = release;
            _stream.opaque = &_allocation_error;
        }

        Inflater(const Inflater&) = delete;
        Inflater& operator=(const Inflater&) = delete;

        ~Inflater() {
            if (_stream.state != nullptr) {
                (void)inflateEnd(&_stream);
            }
        }

        const Bytef* buffered() const { return _buffered ? _buffer.data() : nullptr; }

        bool measure(StringRef input, size_t& total) {
            start(input);
            size_t output_size = total;
            for (;;) {
                // Keep small blocks in the scratch buffer to avoid a second decode.
                // Once it is full, reuse it only for counting and validation.
                if (output_size >= _buffer.size()) {
                    _buffered = false;
                }
                const auto offset = _buffered ? output_size : 0;
                const auto capacity = cast_set<uInt>(_buffer.size() - offset);
                const int rc = decode(_buffer.data() + offset, capacity);
                output_size += capacity - _stream.avail_out;
                TEST_SYNC_POINT_CALLBACK("FunctionUncompress::decompress:output_size",
                                         &output_size);
                if (rc == Z_STREAM_END) {
                    total = output_size;
                    return true;
                }
                // With Z_FINISH and all input available, only a full output
                // buffer can require another step. Discard incomplete rows.
                if (rc != Z_BUF_ERROR || _stream.avail_out != 0) {
                    return false;
                }
            }
        }

        void write(StringRef input, Bytef* output, uInt size) {
            start(input);
            const int rc = decode(output, size);
            // The same immutable input was validated and measured above.
            DORIS_CHECK(rc == Z_STREAM_END && _stream.avail_out == 0);
        }

    private:
        void start(StringRef input) {
            const int rc =
                    _stream.state == nullptr ? inflateInit(&_stream) : inflateReset(&_stream);
            check_allocation();
            DORIS_CHECK(rc == Z_OK);
            // Skip the four-byte COMPRESS header. Its value is not a size hint.
            auto payload = input.to_slice();
            payload.remove_prefix(COMPRESS_STR_LENGTH);
            _stream.next_in = reinterpret_cast<Bytef*>(payload.data);
            _stream.avail_in = cast_set<uInt>(payload.size);
        }

        int decode(Bytef* output, uInt size) {
            _stream.next_out = output;
            _stream.avail_out = size;
            // Z_FINISH avoids a history window when the stream fits in one call.
            const int rc = inflate(&_stream, Z_FINISH);
            check_allocation();
            return rc;
        }

        // zfree receives only a pointer. Preserve the allocation size and alignment
        // so the query tracker releases exactly what the Doris allocator charged.
        struct alignas(std::max_align_t) Allocation {
            size_t bytes;
        };

        static voidpf allocate(voidpf opaque, uInt items, uInt size) noexcept {
            const auto bytes = sizeof(Allocation) + static_cast<size_t>(items) * size;
            try {
                auto* block = static_cast<Allocation*>(Allocator<false>().alloc(bytes));
                block->bytes = bytes;
                // A short-lived window can be smaller than the accounting batch.
                thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
                return block + 1;
            } catch (...) {
                // Propagate the original query error outside the zlib C callback.
                *static_cast<std::exception_ptr*>(opaque) = std::current_exception();
                return Z_NULL;
            }
        }

        static void release(voidpf, voidpf address) noexcept {
            auto* block = static_cast<Allocation*>(address) - 1;
            Allocator<false>().free(block, block->bytes);
            thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        }

        void check_allocation() const {
            if (_allocation_error) {
                std::rethrow_exception(_allocation_error);
            }
        }

        z_stream _stream {};
        std::exception_ptr _allocation_error;
        std::array<Bytef, 4096> _buffer;
        bool _buffered = true;
    };
};

void register_function_compress(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionCompress>();
    factory.register_function<FunctionUncompress>();
}
} // namespace doris
