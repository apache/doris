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

#include "util/block_compression.h"

#include <gen_cpp/segment_v2.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <stdlib.h>

#include <memory>
#include <string>

#include "common/config.h"
#include "gtest/gtest_pred_impl.h"
#include "util/decompressor.h"
#include "util/defer_op.h"
#include "util/faststring.h"

namespace doris {
class BlockCompressionTest : public testing::Test {
public:
    BlockCompressionTest() {}
    virtual ~BlockCompressionTest() {}
};

static std::string generate_str(size_t len) {
    static char charset[] =
            "0123456789"
            "abcdefghijklmnopqrstuvwxyz"
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    std::string result;
    result.resize(len);
    for (int i = 0; i < len; ++i) {
        result[i] = charset[rand() % sizeof(charset)];
    }
    return result;
}

void test_single_slice(segment_v2::CompressionTypePB type) {
    BlockCompressionCodec* codec;
    auto st = get_block_compression_codec(type, &codec);
    EXPECT_TRUE(st.ok());

    size_t test_sizes[] = {0, 1, 10, 1000, 1000000};
    for (auto size : test_sizes) {
        auto orig = generate_str(size);
        faststring compressed_str;
        {
            st = codec->compress(orig, &compressed_str);
            EXPECT_TRUE(st.ok());

            Slice compressed_slice(compressed_str);
            std::string uncompressed;
            uncompressed.resize(size);
            {
                Slice uncompressed_slice(uncompressed);
                st = codec->decompress(compressed_slice, &uncompressed_slice);
                EXPECT_TRUE(st.ok());

                EXPECT_STREQ(orig.c_str(), uncompressed.c_str());
            }
            // buffer not enough for decompress
            // snappy has no return value if given buffer is not enough
            // NOTE: For ZLIB, we even get OK with a insufficient output
            // when uncompressed size is 1
            if ((type == segment_v2::CompressionTypePB::ZLIB && uncompressed.size() > 1) &&
                type != segment_v2::CompressionTypePB::SNAPPY && uncompressed.size() > 0) {
                Slice uncompressed_slice(uncompressed);
                uncompressed_slice.size -= 1;
                st = codec->decompress(compressed_slice, &uncompressed_slice);
                EXPECT_FALSE(st.ok());
            }
            // corrupt compressed data
            if (type != segment_v2::CompressionTypePB::SNAPPY) {
                Slice uncompressed_slice(uncompressed);
                compressed_slice.size -= 1;
                st = codec->decompress(compressed_slice, &uncompressed_slice);
                EXPECT_FALSE(st.ok());
                compressed_slice.size += 1;
            }
        }
    }
}

TEST_F(BlockCompressionTest, parquet_lz4_reports_decoded_size) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::LZ4, &codec).ok());
    const std::string original(8192, 'l');
    faststring compressed;
    ASSERT_TRUE(codec->compress(Slice(original), &compressed).ok());
    for (size_t extra : {0, 32}) {
        std::string buffer(original.size() + extra, '?');
        Slice output(buffer);
        ASSERT_TRUE(codec->decompress(Slice(compressed), &output).ok());
        EXPECT_EQ(original.size(), output.size);
        EXPECT_EQ(original, buffer.substr(0, output.size));
    }
}

TEST_F(BlockCompressionTest, parquet_lzo_reports_total_decoded_size) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::LZO, &codec).ok());
    // One Hadoop LZO block with a literal run of three bytes and the LZO end marker.
    const std::string block(
            "\x00\x00\x00\x03\x00\x00\x00\x07\x14"
            "abc\x11\x00\x00",
            15);
    for (const auto& input : {std::string(), block, block + block}) {
        std::string buffer(16, '?');
        Slice output(buffer);
        ASSERT_TRUE(codec->decompress(Slice(input), &output).ok());
        const auto expected = std::string("abcabc").substr(0, 3 * (input.size() / block.size()));
        EXPECT_EQ(expected.size(), output.size);
        EXPECT_EQ(expected, buffer.substr(0, output.size));
    }
}

TEST_F(BlockCompressionTest, single) {
    test_single_slice(segment_v2::CompressionTypePB::SNAPPY);
    test_single_slice(segment_v2::CompressionTypePB::ZLIB);
    test_single_slice(segment_v2::CompressionTypePB::LZ4);
    test_single_slice(segment_v2::CompressionTypePB::LZ4F);
    test_single_slice(segment_v2::CompressionTypePB::LZ4HC);
    test_single_slice(segment_v2::CompressionTypePB::ZSTD);
}

void test_multi_slices(segment_v2::CompressionTypePB type) {
    BlockCompressionCodec* codec;
    auto st = get_block_compression_codec(type, &codec);
    EXPECT_TRUE(st.ok());

    size_t test_sizes[] = {0, 1, 10, 1000, 1000000};
    std::vector<std::string> orig_strs;
    for (auto size : test_sizes) {
        orig_strs.emplace_back(generate_str(size));
    }
    std::vector<Slice> orig_slices;
    std::string orig;
    for (auto& str : orig_strs) {
        orig_slices.emplace_back(str);
        orig.append(str);
    }

    size_t total_size = orig.size();
    faststring compressed;
    {
        st = codec->compress(orig_slices, total_size, &compressed);
        EXPECT_TRUE(st.ok());

        Slice compressed_slice(compressed);
        std::string uncompressed;
        uncompressed.resize(total_size);
        // normal case
        {
            Slice uncompressed_slice(uncompressed);
            st = codec->decompress(compressed_slice, &uncompressed_slice);
            EXPECT_TRUE(st.ok());

            EXPECT_STREQ(orig.c_str(), uncompressed.c_str());
        }
    }
}

TEST_F(BlockCompressionTest, multi) {
    test_multi_slices(segment_v2::CompressionTypePB::SNAPPY);
    test_multi_slices(segment_v2::CompressionTypePB::ZLIB);
    test_multi_slices(segment_v2::CompressionTypePB::LZ4);
    test_multi_slices(segment_v2::CompressionTypePB::LZ4F);
    test_multi_slices(segment_v2::CompressionTypePB::LZ4HC);
    test_multi_slices(segment_v2::CompressionTypePB::ZSTD);
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity) -- GTest expands each assertion.
TEST_F(BlockCompressionTest, HadoopBlockDecompressesMultipleChunks) {
    const auto old_lz4_size = config::lz4_compression_block_size;
    const auto old_snappy_size = config::snappy_compression_block_size;
    Defer restore_config {[&] {
        config::lz4_compression_block_size = old_lz4_size;
        config::snappy_compression_block_size = old_snappy_size;
    }};
    config::lz4_compression_block_size = 1024;
    config::snappy_compression_block_size = 1024;

    const std::string original = generate_str(4096);
    for (auto type : {TFileCompressType::LZ4BLOCK, TFileCompressType::SNAPPYBLOCK}) {
        SCOPED_TRACE(static_cast<int>(type));
        BlockCompressionCodec* codec = nullptr;
        ASSERT_TRUE(get_block_compression_codec(type, &codec).ok());
        faststring compressed;
        ASSERT_TRUE(codec->compress(original, &compressed).ok());

        std::unique_ptr<Decompressor> decoder;
        ASSERT_TRUE(Decompressor::create_decompressor(type, &decoder).ok());
        std::string output(original.size(), '\0');
        auto* dst = reinterpret_cast<uint8_t*>(output.data());
        const auto input_size = static_cast<uint32_t>(compressed.size());
        const auto output_size = static_cast<uint32_t>(output.size());
        size_t consumed = 0;
        size_t produced = 0;
        size_t more_input = 0;
        size_t more_output = 0;
        bool stream_end = false;

        // A valid frame that does not fit is retried from its beginning.
        ASSERT_TRUE(decoder->decompress(compressed.data(), input_size, &consumed, dst,
                                        output_size - 1, &produced, &stream_end, &more_input,
                                        &more_output)
                            .ok());
        EXPECT_EQ(consumed, 0);
        EXPECT_EQ(produced, 0);
        EXPECT_EQ(more_input, 0);
        EXPECT_EQ(more_output, 1);
        EXPECT_FALSE(stream_end);

        more_output = 0;
        ASSERT_TRUE(decoder->decompress(compressed.data(), input_size, &consumed, dst, output_size,
                                        &produced, &stream_end, &more_input, &more_output)
                            .ok());
        EXPECT_EQ(consumed, compressed.size());
        EXPECT_EQ(produced, original.size());
        EXPECT_EQ(more_input, 0);
        EXPECT_EQ(more_output, 0);
        EXPECT_TRUE(stream_end);
        EXPECT_EQ(output, original);
    }
}

} // namespace doris
