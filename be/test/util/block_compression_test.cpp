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
#include <zstd.h>

#include <barrier>
#include <cstdint>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "common/config.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "util/debug_points.h"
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

                EXPECT_EQ(orig, uncompressed);
            }
            // buffer not enough for decompress
            // Snappy's capacity validation is covered in snappy_invalid_input.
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

            EXPECT_EQ(orig, uncompressed);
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

// Parquet GZIP pages are decoded by libdeflate on every architecture, so check it
// against the zlib gzip codec and on the malformed inputs a data file can contain.
TEST_F(BlockCompressionTest, parquet_gzip) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::GZIP, &codec).ok());
    BlockCompressionCodec* zlib_codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(TFileCompressType::GZ, &zlib_codec).ok());

    std::string empty_output;
    Slice empty_slice(empty_output);
    EXPECT_TRUE(codec->decompress(Slice(), &empty_slice).ok());
    EXPECT_EQ(0, empty_slice.size);

    // An empty page must not satisfy a header that declares uncompressed bytes.
    std::string dict_output(4, '\0');
    Slice dict_slice(dict_output);
    EXPECT_FALSE(codec->decompress(Slice(), &dict_slice).ok());

    for (size_t size : {1, 10, 1000, 65536, 1000000, 8 * 1024 * 1024}) {
        SCOPED_TRACE(size);
        // Repeat a short random string so that both literals and matches are exercised.
        std::string orig = generate_str(std::min<size_t>(size, 4096));
        while (orig.size() < size) {
            orig.append(orig, 0, std::min(orig.size(), size - orig.size()));
        }
        faststring compressed;
        ASSERT_TRUE(zlib_codec->compress(orig, &compressed).ok());

        std::string restored(size, '\0');
        Slice output(restored);
        ASSERT_TRUE(codec->decompress(Slice(compressed), &output).ok());
        EXPECT_EQ(orig, restored);

        Slice short_output(restored.data(), size - 1);
        EXPECT_FALSE(codec->decompress(Slice(compressed), &short_output).ok());

        // The page expands to fewer bytes than the header declares.
        std::string larger(size + 1, '\0');
        Slice long_output(larger);
        EXPECT_FALSE(codec->decompress(Slice(compressed), &long_output).ok());

        for (size_t len : {size_t {1}, size_t {10}, compressed.size() / 2, compressed.size() - 4,
                           compressed.size() - 1}) {
            output = Slice(restored);
            EXPECT_FALSE(codec->decompress(Slice(compressed.data(), len), &output).ok());
        }

        // Corrupt the gzip magic, a deflate byte and the CRC32 in the trailer.
        for (size_t pos : {size_t {0}, compressed.size() / 2, compressed.size() - 8}) {
            faststring corrupted;
            corrupted.assign_copy(compressed.data(), compressed.size());
            corrupted.data()[pos] ^= 0x55;
            output = Slice(restored);
            EXPECT_FALSE(codec->decompress(Slice(corrupted), &output).ok());
        }
    }

    std::string restored(16, '\0');
    Slice output(restored);
    EXPECT_FALSE(codec->decompress(Slice("not a gzip stream"), &output).ok());
}

static void check_concatenated_gzip_decompression(BlockCompressionCodec* codec,
                                                  const std::string& compressed,
                                                  const std::string& original) {
    std::string restored(original.size(), '\0');
    Slice output(restored);
    auto status = codec->decompress(Slice(compressed), &output);
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(original, restored);
    EXPECT_EQ(original.size(), output.size);

    if (!original.empty()) {
        Slice short_output(restored.data(), original.size() - 1);
        EXPECT_FALSE(codec->decompress(Slice(compressed), &short_output).ok());
    }
    std::string larger(original.size() + 1, '\0');
    Slice long_output(larger);
    EXPECT_FALSE(codec->decompress(Slice(compressed), &long_output).ok());

    // Validate the final member even when previous members already filled the output.
    EXPECT_FALSE(codec->decompress(Slice(compressed.data(), compressed.size() - 1), &output).ok());
    std::string corrupted = compressed;
    corrupted[corrupted.size() - 8] ^= 1;
    EXPECT_FALSE(codec->decompress(Slice(corrupted), &output).ok());
    std::string trailing = compressed + "trailing junk";
    EXPECT_FALSE(codec->decompress(Slice(trailing), &output).ok());
}

TEST_F(BlockCompressionTest, parquet_gzip_concatenated_members) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(tparquet::CompressionCodec::GZIP, &codec).ok());
    BlockCompressionCodec* zlib_codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(TFileCompressType::GZ, &zlib_codec).ok());

    // A Parquet page's uncompressed size covers all members, including empty members.
    for (const std::vector<std::string>& members :
         {std::vector<std::string> {"first", std::string(4099, 'x')},
          std::vector<std::string> {"", "first", "", std::string(4099, 'x'), ""},
          std::vector<std::string> {"", ""}}) {
        std::string compressed;
        std::string original;
        for (const auto& member : members) {
            faststring encoded;
            ASSERT_TRUE(zlib_codec->compress(Slice(member), &encoded).ok());
            compressed.append(reinterpret_cast<const char*>(encoded.data()), encoded.size());
            original.append(member);
        }
        SCOPED_TRACE(original.size());
        check_concatenated_gzip_decompression(codec, compressed, original);
    }
}

static void check_snappy_decompression(BlockCompressionCodec* codec, const faststring& compressed,
                                       const std::string& original) {
    std::string restored(original.size(), '\0');
    Slice output(restored);
    ASSERT_TRUE(codec->decompress(Slice(compressed), &output).ok());
    EXPECT_EQ(original.size(), output.size);
    EXPECT_EQ(original, restored);
}

TEST_F(BlockCompressionTest, snappy_binary_and_block_boundaries) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(segment_v2::CompressionTypePB::SNAPPY, &codec).ok());
    std::mt19937 random(0);
    // Snappy compresses in 64 KiB blocks. Exercise both sides of that boundary,
    // including binary data whose embedded NULs must not truncate comparisons.
    for (size_t size : {0, 1, 63, 64, 65, 65535, 65536, 65537, 1048576}) {
        SCOPED_TRACE(size);
        for (bool compressible : {false, true}) {
            SCOPED_TRACE(compressible);
            std::string original(size, '\0');
            for (size_t i = 0; i < size; ++i) {
                original[i] = static_cast<char>(compressible ? i % 8 : random() & 0xff);
            }
            faststring compressed;
            ASSERT_TRUE(codec->compress(original, &compressed).ok());
            check_snappy_decompression(codec, compressed, original);

            // Empty slices at every position and uneven boundaries force the
            // Source adapter to advance across slices within a Snappy block.
            size_t split = size / 3;
            std::vector<Slice> slices = {Slice(), Slice(original.data(), split), Slice(),
                                         Slice(original.data() + split, size - split), Slice()};
            ASSERT_TRUE(codec->compress(slices, size, &compressed).ok());
            check_snappy_decompression(codec, compressed, original);
        }
    }
}

TEST_F(BlockCompressionTest, snappy_invalid_input) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(segment_v2::CompressionTypePB::SNAPPY, &codec).ok());
    const std::string original = "snappy block compression";
    faststring compressed;
    ASSERT_TRUE(codec->compress(original, &compressed).ok());
    std::string restored(original.size(), '\0');
    for (size_t size = 0; size < compressed.size(); ++size) {
        SCOPED_TRACE(size);
        Slice output(restored);
        EXPECT_FALSE(codec->decompress(Slice(compressed.data(), size), &output).ok());
    }
    restored.assign(original.size(), '\0');
    Slice output(restored.data(), restored.size() - 1);
    EXPECT_FALSE(codec->decompress(Slice(compressed), &output).ok());
    EXPECT_EQ(std::string(original.size(), '\0'), restored);

    // An unterminated length varint and a copy with no preceding literal.
    for (const auto& invalid : {std::string("\x80", 1), std::string("\x04\x01\x01", 3)}) {
        output = Slice(restored);
        EXPECT_FALSE(codec->decompress(invalid, &output).ok());
    }
}

TEST_F(BlockCompressionTest, snappy_1_1_10_compatibility) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(segment_v2::CompressionTypePB::SNAPPY, &codec).ok());
    // Frozen output of Snappy 1.1.10 RawCompress, including a literal containing
    // NUL and 0xff, and a copy tag. Do not regenerate with the linked library.
    const char compressed[] =
            "\x41\x30\x73\x6e\x61\x70\x70\x79\x00\x62\x6c\x6f\x63\x6b"
            "\xff\xce\x0d\x00";
    std::string expected;
    for (int i = 0; i < 5; ++i) {
        expected.append("snappy\0block\xff", 13);
    }
    std::string restored(expected.size() + 16, '\0');
    Slice output(restored);
    ASSERT_TRUE(codec->decompress(Slice(compressed, sizeof(compressed) - 1), &output).ok());
    EXPECT_EQ(expected.size(), output.size);
    EXPECT_EQ(expected, restored.substr(0, output.size));
}

TEST_F(BlockCompressionTest, GetCodecWithLevelDefaultReturnsSingleton) {
    for (auto type : {segment_v2::ZSTD, segment_v2::LZ4HC}) {
        BlockCompressionCodec* codec = nullptr;
        ASSERT_TRUE(get_block_compression_codec(type, 0, &codec).ok());
        ASSERT_NE(codec, nullptr);
        BlockCompressionCodec* singleton = nullptr;
        ASSERT_TRUE(get_block_compression_codec(type, &singleton).ok());
        ASSERT_EQ(codec, singleton);
    }
}

TEST_F(BlockCompressionTest, GetCodecWithZstdLevelReturnsSharedInstance) {
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(segment_v2::ZSTD, 9, &codec).ok());
    ASSERT_NE(codec, nullptr);
    BlockCompressionCodec* singleton = nullptr;
    ASSERT_TRUE(get_block_compression_codec(segment_v2::ZSTD, &singleton).ok());
    ASSERT_NE(codec, singleton); // leveled instance, not the type-only singleton
    // round-trip compress/decompress works at this level
    std::string in(4096, 'x');
    for (size_t i = 0; i < in.size(); ++i) in[i] = static_cast<char>(i % 251);
    faststring compressed;
    ASSERT_TRUE(codec->compress(Slice(in), &compressed).ok());
    std::string out(in.size(), '\0');
    Slice out_slice(out);
    ASSERT_TRUE(codec->decompress(Slice(compressed.data(), compressed.size()), &out_slice).ok());
    ASSERT_EQ(std::string(out_slice.data, out_slice.size), in);
}

// The observable effect of compression level is the compressed byte stream: two
// distinct levels of the same codec must produce DIFFERENT output on data that
// is neither trivially nor maximally compressible. If the writer/codec dropped
// the requested level, every level would collapse to the codec default and the
// outputs would be byte-identical. This is the real guard for the level fix in
// block_compression.cpp (ZSTD_c_compressionLevel / LZ4_resetStreamHC_fast); a
// lossless round-trip cannot detect a dropped level because decompression is
// level-independent. (Note: higher level does NOT guarantee smaller output --
// ZSTD level is search effort, not a monotonic size bound -- so we assert
// difference + valid round-trip, not an ordering.)
static std::string compress_at_level(segment_v2::CompressionTypePB type, int level,
                                     const std::string& in) {
    BlockCompressionCodec* codec = nullptr;
    EXPECT_TRUE(get_block_compression_codec(type, level, &codec).ok());
    EXPECT_NE(codec, nullptr);
    faststring compressed;
    EXPECT_TRUE(codec->compress(Slice(in), &compressed).ok());
    // every level must still decompress losslessly
    std::string out(in.size(), '\0');
    Slice out_slice(out);
    EXPECT_TRUE(codec->decompress(Slice(compressed.data(), compressed.size()), &out_slice).ok());
    EXPECT_EQ(std::string(out_slice.data, out_slice.size), in);
    return std::string(reinterpret_cast<const char*>(compressed.data()), compressed.size());
}

TEST_F(BlockCompressionTest, DowngradeLegacyCodecReadsLeveledData) {
    std::string in;
    in.reserve(64 * 1024);
    for (int i = 0; in.size() < 64 * 1024; ++i) {
        in += "apache doris column compression ";
        in += std::to_string(i % 1024);
    }

    struct Case {
        segment_v2::CompressionTypePB type;
        int level;
    };
    for (auto c : {Case {segment_v2::ZSTD, 9}, Case {segment_v2::LZ4HC, 9}}) {
        std::string compressed = compress_at_level(c.type, c.level, in);

        BlockCompressionCodec* legacy_codec = nullptr;
        ASSERT_TRUE(get_block_compression_codec(c.type, &legacy_codec).ok());
        ASSERT_NE(legacy_codec, nullptr);
        std::string out(in.size(), '\0');
        Slice out_slice(out);
        ASSERT_TRUE(legacy_codec->decompress(Slice(compressed), &out_slice).ok());
        EXPECT_EQ(std::string(out_slice.data, out_slice.size), in);
    }
}

TEST_F(BlockCompressionTest, DifferentLevelsProduceDifferentOutput) {
    // Moderately compressible data: enough redundancy that the level changes the
    // encoder's choices, but not so uniform that every level saturates to the
    // same output.
    std::string in;
    in.reserve(256 * 1024);
    const char* words[] = {"apache", "doris",      "compression", "column",  "segment",
                           "rowset", "vectorized", "pipeline",    "storage", "codec"};
    for (int i = 0; in.size() < 256 * 1024; ++i) {
        in += words[(i * 7) % 10];
        in += words[(i * 13) % 10];
        in += std::to_string(i % 512);
        in.push_back(' ');
    }

    // ZSTD: a low level and the max level must yield different byte streams.
    std::string zstd_low = compress_at_level(segment_v2::ZSTD, 1, in);
    std::string zstd_high = compress_at_level(segment_v2::ZSTD, 22, in);
    EXPECT_NE(zstd_low, zstd_high)
            << "ZSTD level 1 and level 22 produced identical output (level likely ignored)";

    // LZ4HC: likewise across its level range.
    std::string lz4hc_low = compress_at_level(segment_v2::LZ4HC, 1, in);
    std::string lz4hc_high = compress_at_level(segment_v2::LZ4HC, 12, in);
    EXPECT_NE(lz4hc_low, lz4hc_high)
            << "LZ4HC level 1 and level 12 produced identical output (level likely ignored)";
}

// A wide schema opens many column writers at the same codec+level. They must all
// share a single pooled codec instance (rather than one heavyweight context pool
// per column), and repeatedly acquiring them must not accumulate memory on the
// block-compression tracker once the shared context pool is warm.
TEST_F(BlockCompressionTest, WideSchemaSharesLeveledInstanceAndTrackerIsBalanced) {
    clear_leveled_compression_codec_pool_for_test();

    constexpr int kColumns = 128;
    auto tracker = ExecEnv::GetInstance()->block_compression_mem_tracker();

    struct Case {
        segment_v2::CompressionTypePB type;
        int level;
    };
    for (auto c : {Case {segment_v2::ZSTD, 9}, Case {segment_v2::LZ4HC, 9}}) {
        // Every column asking for the same (type, level) gets the same instance.
        BlockCompressionCodec* first = nullptr;
        ASSERT_TRUE(get_block_compression_codec(c.type, c.level, &first).ok());
        ASSERT_NE(first, nullptr);
        for (int i = 0; i < kColumns; ++i) {
            BlockCompressionCodec* codec = nullptr;
            ASSERT_TRUE(get_block_compression_codec(c.type, c.level, &codec).ok());
            ASSERT_EQ(codec, first) << "wide schema must share one leveled codec instance";
        }

        // A different level yields a distinct instance (keyed by codec+level).
        BlockCompressionCodec* other_level = nullptr;
        ASSERT_TRUE(get_block_compression_codec(c.type, c.level + 1, &other_level).ok());
        ASSERT_NE(other_level, first);

        // Drive many serial compressions across the shared instance; after the
        // pool is warm the tracker must not keep growing (contexts are reused,
        // and reusable buffers are released back, not retained per column).
        std::string in(64 * 1024, '\0');
        for (size_t i = 0; i < in.size(); ++i) in[i] = static_cast<char>((i * 7) % 251);

        auto compress_once = [&]() {
            faststring compressed;
            ASSERT_TRUE(first->compress(Slice(in), &compressed).ok());
        };
        compress_once(); // warm up: lazily allocates the single shared context
        int64_t warm = tracker->consumption();
        for (int i = 0; i < kColumns; ++i) {
            compress_once();
        }
        int64_t after = tracker->consumption();
        EXPECT_EQ(after, warm) << "shared pool must not grow per column on the compression tracker";
    }
}

TEST_F(BlockCompressionTest, ZstdPledgedSourceSizeBoundsContextMemoryAndIsCompatible) {
    clear_leveled_compression_codec_pool_for_test();
    Defer cleanup {[&]() { clear_leveled_compression_codec_pool_for_test(); }};

    std::string input(64 * 1024, '\0');
    uint32_t state = 1;
    for (char& value : input) {
        state = state * 1664525 + 1013904223;
        value = static_cast<char>(state >> 24);
    }
    std::vector<Slice> inputs = {Slice(input.data(), input.size() / 2),
                                 Slice(input.data() + input.size() / 2, input.size() / 2)};

    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(segment_v2::ZSTD, 22, &codec).ok());
    auto tracker = ExecEnv::GetInstance()->block_compression_mem_tracker();
    int64_t before = tracker->consumption();
    faststring compressed;
    ASSERT_TRUE(codec->compress(inputs, input.size(), &compressed).ok());
    int64_t retained = tracker->consumption() - before;

    EXPECT_EQ(ZSTD_getFrameContentSize(compressed.data(), compressed.size()), input.size());
    EXPECT_LT(retained, 8 * 1024 * 1024)
            << "64 KiB at ZSTD level 22 must not retain an unbounded streaming workspace";

    BlockCompressionCodec* legacy_codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(segment_v2::ZSTD, &legacy_codec).ok());
    std::string output(input.size(), '\0');
    Slice output_slice(output);
    ASSERT_TRUE(legacy_codec->decompress(Slice(compressed.data(), compressed.size()), &output_slice)
                        .ok());
    EXPECT_EQ(std::string(output_slice.data, output_slice.size), input);

    ZSTD_CCtx* legacy_context = ZSTD_createCCtx();
    ASSERT_NE(legacy_context, nullptr);
    Defer free_legacy_context {[&]() { ZSTD_freeCCtx(legacy_context); }};
    size_t ret = ZSTD_CCtx_setParameter(legacy_context, ZSTD_c_compressionLevel, 3);
    ASSERT_FALSE(ZSTD_isError(ret));
    ret = ZSTD_CCtx_setParameter(legacy_context, ZSTD_c_checksumFlag, 1);
    ASSERT_FALSE(ZSTD_isError(ret));

    std::string legacy_compressed(ZSTD_compressBound(input.size()), '\0');
    ZSTD_outBuffer legacy_output = {legacy_compressed.data(), legacy_compressed.size(), 0};
    for (size_t i = 0; i < inputs.size(); ++i) {
        ZSTD_inBuffer legacy_input = {inputs[i].data, inputs[i].size, 0};
        const bool last_input = i == inputs.size() - 1;
        const ZSTD_EndDirective mode = last_input ? ZSTD_e_end : ZSTD_e_continue;
        do {
            ret = ZSTD_compressStream2(legacy_context, &legacy_output, &legacy_input, mode);
            ASSERT_FALSE(ZSTD_isError(ret));
        } while (last_input ? ret != 0 : legacy_input.pos != legacy_input.size);
    }
    legacy_compressed.resize(legacy_output.pos);
    EXPECT_EQ(ZSTD_getFrameContentSize(legacy_compressed.data(), legacy_compressed.size()),
              ZSTD_CONTENTSIZE_UNKNOWN);

    output_slice = Slice(output);
    ASSERT_TRUE(codec->decompress(Slice(legacy_compressed), &output_slice).ok());
    EXPECT_EQ(std::string(output_slice.data, output_slice.size), input);
}

TEST_F(BlockCompressionTest, LeveledIdleContextsAreBoundedAcrossLevels) {
    clear_leveled_compression_codec_pool_for_test();
    ASSERT_EQ(leveled_compression_idle_context_count_for_test(), 0);

    constexpr size_t kThreadsPerLevel = 4;
    constexpr size_t kLevelCount = 6;
    constexpr size_t kThreadCount = kThreadsPerLevel * kLevelCount;
    const std::vector<std::pair<segment_v2::CompressionTypePB, int>> levels = {
            {segment_v2::ZSTD, 1},  {segment_v2::ZSTD, 9},  {segment_v2::ZSTD, 22},
            {segment_v2::LZ4HC, 1}, {segment_v2::LZ4HC, 6}, {segment_v2::LZ4HC, 12}};
    ASSERT_EQ(levels.size(), kLevelCount);
    std::vector<BlockCompressionCodec*> codecs(levels.size());
    for (size_t level_index = 0; level_index < levels.size(); ++level_index) {
        ASSERT_TRUE(get_block_compression_codec(levels[level_index].first,
                                                levels[level_index].second, &codecs[level_index])
                            .ok());
    }

    const bool original_enable_debug_points = config::enable_debug_points;
    config::enable_debug_points = true;
    Defer cleanup {[&]() {
        DebugPoints::instance()->remove("BlockCompressionCodec.compress.after_acquire_context");
        config::enable_debug_points = original_enable_debug_points;
        clear_leveled_compression_codec_pool_for_test();
    }};

    std::barrier acquired_contexts(static_cast<std::ptrdiff_t>(kThreadCount));
    DebugPoints::instance()->add_with_callback(
            "BlockCompressionCodec.compress.after_acquire_context",
            std::function<void()>([&]() { acquired_contexts.arrive_and_wait(); }));

    auto tracker = ExecEnv::GetInstance()->block_compression_mem_tracker();
    const int64_t before = tracker->consumption();
    std::string input(64 * 1024, 'a');
    std::vector<Status> statuses(kThreadCount);
    std::vector<std::thread> threads;
    threads.reserve(kThreadCount);
    for (size_t level_index = 0; level_index < levels.size(); ++level_index) {
        for (size_t thread_index = 0; thread_index < kThreadsPerLevel; ++thread_index) {
            const size_t result_index = level_index * kThreadsPerLevel + thread_index;
            threads.emplace_back([&, level_index, result_index]() {
                faststring compressed;
                statuses[result_index] = codecs[level_index]->compress(Slice(input), &compressed);
            });
        }
    }
    for (auto& thread : threads) {
        thread.join();
    }
    for (const auto& status : statuses) {
        ASSERT_TRUE(status.ok()) << status;
    }

    const size_t idle_context_limit = leveled_compression_idle_context_limit_for_test();
    EXPECT_EQ(leveled_compression_idle_context_count_for_test(), idle_context_limit);
    EXPECT_LT(tracker->consumption() - before,
              static_cast<int64_t>(idle_context_limit) * 8 * 1024 * 1024);

    clear_leveled_compression_codec_pool_for_test();
    EXPECT_EQ(leveled_compression_idle_context_count_for_test(), 0);
    EXPECT_EQ(tracker->consumption(), before);
}

} // namespace doris
