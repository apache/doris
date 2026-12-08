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

#include "format/table/iceberg_delete_file_reader_helper.h"

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>
#include <parquet/arrow/writer.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <optional>
#include <orc/OrcFile.hh>
#include <orc/Vector.hh>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "cloud/config.h"
#include "common/config.h"
#include "exec/common/endian.h"
#include "format/format_common.h"
#include "format/table/deletion_vector_reader.h"
#include "format_v2/avro/avro_encryption_test_util.h"
#include "io/fs/file_meta_cache.h"
#include "io/hdfs_util.h"
#include "roaring/roaring64map.hh"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/hash_util.hpp"

#if __has_include(<parquet/encryption/encryption_internal.h>)
#include <parquet/encryption/encryption_internal.h>
#endif

namespace doris {

namespace {

constexpr const char* kMixedPositionDeleteFile =
        "./be/test/exec/test_data/iceberg_mixed_position_delete_parquet/"
        "mixed_encoding_position_delete.parquet";
constexpr const char* kTargetDataFilePath =
        "s3://warehouse/wh/test_db/000_target_data_file.parquet";

class CloudFileCacheConfigGuard {
public:
    CloudFileCacheConfigGuard()
            : _cloud_unique_id(config::cloud_unique_id),
              _enable_file_cache(config::enable_file_cache) {}

    ~CloudFileCacheConfigGuard() {
        test::set_config(config::cloud_unique_id, _cloud_unique_id);
        test::set_config(config::enable_file_cache, _enable_file_cache);
    }

private:
    std::string _cloud_unique_id;
    bool _enable_file_cache;
};

TUniqueId make_query_id() {
    TUniqueId query_id;
    query_id.hi = 300;
    query_id.lo = 400;
    return query_id;
}

TNetworkAddress make_fe_addr() {
    TNetworkAddress fe_addr;
    fe_addr.hostname = "127.0.0.1";
    fe_addr.port = 9030;
    return fe_addr;
}

struct DeleteLocationCase {
    std::string path;
    TFileType::type fallback;
    TFileType::type type;
    std::string fs_name;
    std::string resolved_path;
};

std::vector<DeleteLocationCase> delete_location_cases() {
    return {
            {.path = "hdfs://delete-ns/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_HDFS,
             .fs_name = "hdfs://delete-ns",
             .resolved_path = ""},
            {.path = "s3://bucket/deletes/rows.puffin",
             .fallback = TFileType::FILE_HDFS,
             .type = TFileType::FILE_S3,
             .fs_name = "",
             .resolved_path = ""},
            {.path = "jfs://delete-volume/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_HDFS,
             .fs_name = "jfs://delete-volume",
             .resolved_path = ""},
            {.path = "JFS://delete-volume/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_HDFS,
             .fs_name = "JFS://delete-volume",
             .resolved_path = ""},
            {.path = "abfs://workspace@onelake.dfs.fabric.microsoft.com/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_HDFS,
             .fs_name = "abfs://workspace@onelake.dfs.fabric.microsoft.com",
             .resolved_path = ""},
            {.path = "abfss://workspace@region.dfs.fabric.microsoft.com/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_HDFS,
             .fs_name = "abfss://workspace@region.dfs.fabric.microsoft.com",
             .resolved_path = ""},
            {.path = "ABFSS://workspace@REGION.DFS.FABRIC.MICROSOFT.COM/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_HDFS,
             .fs_name = "ABFSS://workspace@REGION.DFS.FABRIC.MICROSOFT.COM",
             .resolved_path = ""},
            {.path = "oss://bucket.cn-shanghai.oss-dls.aliyuncs.com/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_HDFS,
             .fs_name = "oss://bucket.cn-shanghai.oss-dls.aliyuncs.com",
             .resolved_path = ""},
            {.path = "viewfs:///deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_HDFS,
             .fs_name = "viewfs:///",
             .resolved_path = ""},
            {.path = "viewfs:/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_HDFS,
             .fs_name = "viewfs:///",
             .resolved_path = "viewfs:///deletes/rows.puffin"},
            {.path = "file:/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_LOCAL,
             .fs_name = "",
             .resolved_path = ""},
            {.path = "file:///deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_LOCAL,
             .fs_name = "",
             .resolved_path = ""},
            {.path = "file://localhost/deletes/rows.puffin",
             .fallback = TFileType::FILE_S3,
             .type = TFileType::FILE_LOCAL,
             .fs_name = "",
             .resolved_path = ""},
    };
}

TEST(IcebergDeleteFileReaderHelperTest, RetainedResourceSchemesSelectFileSystems) {
    for (const auto& location : delete_location_cases()) {
        SCOPED_TRACE(location.path);
        const auto range = build_iceberg_delete_file_range(location.path, 64, location.fallback,
                                                           "hdfs://data-ns");
        EXPECT_EQ(range.file_type, location.type);
        EXPECT_EQ(range.fs_name, location.fs_name);
        EXPECT_EQ(range.path,
                  location.resolved_path.empty() ? location.path : location.resolved_path);
        if (location.type == TFileType::FILE_HDFS) {
            EXPECT_EQ(io::convert_path(range.path, range.fs_name), "/deletes/rows.puffin");
        }
    }
}

TEST(IcebergDeleteFileReaderHelperTest, DeleteRangeUsesItsOwnUriAndAuthority) {
    const auto range = build_iceberg_delete_file_range("hdfs://delete-ns/deletes/rows.avro", 64);
    EXPECT_TRUE(range.__isset.file_type);
    EXPECT_EQ(range.file_type, TFileType::FILE_HDFS);
    EXPECT_EQ(range.fs_name, "hdfs://delete-ns");
    const auto root = build_iceberg_delete_file_range("hdfs://delete-ns", 64);
    EXPECT_EQ(root.fs_name, "hdfs://delete-ns");
}

TEST(IcebergDeleteFileReaderHelperTest, DeleteLocationPreservesDelegatedAndAmbiguousFallbacks) {
    const auto broker = build_iceberg_delete_file_range("hdfs://delete-ns/deletes/rows.avro", 64,
                                                        TFileType::FILE_BROKER, "broker-routing");
    EXPECT_EQ(broker.file_type, TFileType::FILE_BROKER);
    EXPECT_EQ(broker.fs_name, "broker-routing");
    for (const auto* path :
         {"https://endpoint/bucket/rows.avro", "http://endpoint/bucket/rows.avro",
          "deletes/rows.avro", "/warehouse/deletes/rows.avro",
          "abfs://container@account.dfs.core.windows.net/deletes/rows.avro",
          "oss://bucket/deletes/oss-dls.aliyuncs.com/rows.avro", "viewfs:relative.avro"}) {
        for (const auto type : {TFileType::FILE_S3, TFileType::FILE_HDFS, TFileType::FILE_LOCAL}) {
            const auto range = build_iceberg_delete_file_range(path, 64, type, "legacy-namespace");
            EXPECT_EQ(range.file_type, type);
            EXPECT_EQ(range.fs_name, "legacy-namespace");
        }
    }
    const auto view = build_iceberg_delete_file_range("viewfs://view-ns/deletes/rows.avro", 64,
                                                      TFileType::FILE_S3, "hdfs://data-ns");
    EXPECT_EQ(view.file_type, TFileType::FILE_HDFS);
    EXPECT_EQ(view.fs_name, "viewfs://view-ns");
    const auto object = build_iceberg_delete_file_range("s3://bucket/deletes/rows.avro", 64,
                                                        TFileType::FILE_HDFS, "hdfs://data-ns");
    EXPECT_EQ(object.file_type, TFileType::FILE_S3);
    EXPECT_TRUE(object.fs_name.empty());
}

TEST(IcebergDeleteFileReaderHelperTest, RewriteParamsRetainHdfsCredentialsWithS3Output) {
    const auto params = build_iceberg_delete_scan_range_params(
            {{"hadoop.setting", "hdfs"}, {"storage.setting", "object-store"}}, TFileType::FILE_S3,
            {});
    EXPECT_EQ(params.file_type, TFileType::FILE_S3);
    EXPECT_EQ(params.properties.at("storage.setting"), "object-store");
    ASSERT_TRUE(params.__isset.hdfs_params);
    EXPECT_TRUE(std::ranges::any_of(params.hdfs_params.hdfs_conf, [](const auto& conf) {
        return conf.key == "hadoop.setting" && conf.value == "hdfs";
    }));
}

void check_deletion_vector_location(const DeleteLocationCase& location, bool from_range) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("deletion-vector");
    TFileScanRangeParams params;
    params.__set_file_type(location.fallback);
    params.__set_properties({{"storage.setting", "object-store"}});
    THdfsParams hadoop;
    hadoop.__set_fs_name("hdfs://fallback-ns");
    params.__set_hdfs_params(hadoop);
    DeleteFileDesc desc;
    desc.path = location.path;
    desc.fs_name = "hdfs://data-ns";
    desc.size = 64;
    desc.file_size = 128;
    desc.format = DeleteFileDesc::Format::ICEBERG;
    TFileRangeDesc range;
    range.__set_path(desc.path);
    range.__set_fs_name(desc.fs_name);
    range.__set_file_type(location.type);
    range.__set_start_offset(0);
    range.__set_size(desc.size);
    range.__set_file_size(desc.file_size);
    io::IOContext context;
    context.should_stop = true;
    auto reader = from_range ? std::make_unique<DeletionVectorReader>(&state, &profile, params,
                                                                      range, &context)
                             : std::make_unique<DeletionVectorReader>(&state, &profile, params,
                                                                      desc, &context);
    const auto status = reader->open();
    ASSERT_TRUE(status.is<ErrorCode::END_OF_FILE>()) << status;
    EXPECT_EQ(reader->_system_properties.system_type, location.type);
    EXPECT_EQ(reader->_file_description.fs_name, location.fs_name);
    EXPECT_EQ(reader->_file_description.path,
              location.resolved_path.empty() ? location.path : location.resolved_path);
    EXPECT_EQ(reader->_system_properties.properties.at("storage.setting"), "object-store");
    EXPECT_EQ(params.hdfs_params.fs_name, "hdfs://fallback-ns");
}

TEST(IcebergDeleteFileReaderHelperTest, DeletionVectorConstructorsResolveTheirOwnTransport) {
    for (const auto& location : delete_location_cases()) {
        SCOPED_TRACE(location.path);
        for (const bool from_range : {false, true}) {
            check_deletion_vector_location(location, from_range);
        }
    }
}

class CollectPositionDeleteVisitor final : public IcebergPositionDeleteVisitor {
public:
    Status visit(const std::string& file_path, int64_t pos) override {
        delete_rows[file_path].push_back(pos);
        ++total_rows;
        return Status::OK();
    }

    std::unordered_map<std::string, std::vector<int64_t>> delete_rows;
    size_t total_rows = 0;
};

TFileScanRangeParams make_local_parquet_scan_params() {
    TFileScanRangeParams scan_params;
    scan_params.__set_file_type(TFileType::FILE_LOCAL);
    scan_params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    return scan_params;
}

TIcebergDeleteFileDesc make_iceberg_deletion_vector(const std::string& path, int64_t offset,
                                                    int64_t size) {
    TIcebergDeleteFileDesc delete_file;
    delete_file.__set_content(3);
    delete_file.__set_path(path);
    delete_file.__set_content_offset(offset);
    delete_file.__set_content_size_in_bytes(size);
    return delete_file;
}

std::vector<char> build_iceberg_deletion_vector_blob(
        const std::vector<uint64_t>& deleted_positions) {
    roaring::Roaring64Map rows;
    for (const auto position : deleted_positions) {
        rows.add(position);
    }

    const size_t bitmap_size = rows.getSizeInBytes();
    std::vector<char> blob(4 + 4 + bitmap_size + 4);
    rows.write(blob.data() + 8);

    const uint32_t total_length = static_cast<uint32_t>(4 + bitmap_size);
    BigEndian::Store32(blob.data(), total_length);
    constexpr char DV_MAGIC[] = {'\xD1', '\xD3', '\x39', '\x64'};
    memcpy(blob.data() + 4, DV_MAGIC, 4);
    const uint32_t crc = HashUtil::zlib_crc_hash(blob.data() + 4, total_length, 0);
    BigEndian::Store32(blob.data() + 8 + bitmap_size, crc);
    return blob;
}

int64_t write_iceberg_deletion_vector_file(const std::string& file_path,
                                           const std::vector<uint64_t>& deleted_positions) {
    const auto blob = build_iceberg_deletion_vector_blob(deleted_positions);

    std::ofstream output(file_path, std::ios::binary);
    EXPECT_TRUE(output.is_open());
    output.write(blob.data(), static_cast<std::streamsize>(blob.size()));
    EXPECT_TRUE(output.good());
    return static_cast<int64_t>(blob.size());
}

#if __has_include(<parquet/encryption/encryption_internal.h>)
void write_encrypted_deletion_vector_file(const std::string& path, const std::string& plaintext,
                                          const TFileEncryptionInfo& key) {
    constexpr size_t block_size = 1U << 20;
    std::ofstream output(path, std::ios::binary);
    const char header[] = {'A', 'G', 'S', '1', 0, 0, 16, 0};
    output.write(header, sizeof(header));
    ::parquet::encryption::AesEncryptor encryptor(::parquet::ParquetCipher::AES_GCM_V1,
                                                  static_cast<int32_t>(key.key.size()), true,
                                                  false);
    for (size_t offset = 0, index = 0; offset < plaintext.size(); offset += block_size, ++index) {
        const size_t size = std::min(block_size, plaintext.size() - offset);
        std::vector<uint8_t> encrypted(encryptor.CiphertextLength(size));
        std::string aad = key.aad_prefix;
        for (int byte = 0; byte < 4; ++byte) {
            aad.push_back(static_cast<char>((index >> (byte * 8)) & 255));
        }
        const int32_t written = encryptor.Encrypt(
                {reinterpret_cast<const uint8_t*>(plaintext.data() + offset), size},
                {reinterpret_cast<const uint8_t*>(key.key.data()), key.key.size()},
                {reinterpret_cast<const uint8_t*>(aad.data()), aad.size()}, encrypted);
        EXPECT_EQ(written, encrypted.size());
        output.write(reinterpret_cast<const char*>(encrypted.data()), written);
    }
    EXPECT_TRUE(output.good());
}

struct SdkAgsReference {
    size_t key_bytes;
    std::string_view ciphertext;
    size_t plaintext_bytes;
};

void verify_sdk_ags_reference(const SdkAgsReference& reference, bool corrupt,
                              const test::ScopedTempDirectory& directory) {
    RuntimeProfile profile("sdk_ags");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto params = make_local_parquet_scan_params();
    SCOPED_TRACE(fmt::format("key bytes {}, plaintext bytes {}", reference.key_bytes,
                             reference.plaintext_bytes));
    TFileEncryptionInfo key;
    key.__set_version(2);
    key.__set_key(std::string(reference.key_bytes, '\0'));
    for (size_t index = 0; index < reference.key_bytes; ++index) {
        key.key[index] = static_cast<char>(index);
    }
    key.__set_aad_prefix(std::string("\x00\x01\x7f\x80\xff\x41\x47\x53\x00\x10", 10));
    const auto path = (directory.path() / fmt::format("{}-{}-{}.ags", reference.key_bytes,
                                                      reference.plaintext_bytes, corrupt))
                              .string();
    std::string ciphertext(reference.ciphertext);
    if (corrupt) {
        ciphertext.back() ^= 1;
    }
    {
        std::ofstream output(path, std::ios::binary);
        output.write(ciphertext.data(), static_cast<std::streamsize>(ciphertext.size()));
        ASSERT_TRUE(output.good());
    }
    DeleteFileDesc descriptor;
    descriptor.path = path;
    descriptor.file_size = static_cast<int64_t>(ciphertext.size());
    descriptor.start_offset = 0;
    descriptor.size = static_cast<int64_t>(reference.plaintext_bytes);
    descriptor.format = DeleteFileDesc::Format::ICEBERG;
    descriptor.encryption_info = &key;
    IcebergDeleteFileIOContext context(&state);
    DeletionVectorReader reader(&state, &profile, params, descriptor, &context.io_ctx);
    auto opened = reader.open();
    if (corrupt && reference.plaintext_bytes == 0) {
        EXPECT_FALSE(opened.ok());
        return;
    }
    ASSERT_TRUE(opened.ok()) << opened;
    std::string actual(reference.plaintext_bytes, '\0');
    auto status = reader.read_at(0, {actual.data(), actual.size()});
    if (corrupt) {
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(actual, std::string(reference.plaintext_bytes, '\0'));
        return;
    }
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(actual, std::string(reference.plaintext_bytes, '\xa5'));
    if (reference.plaintext_bytes != 0) {
        context.io_ctx.should_stop = true;
        EXPECT_FALSE(reader.read_at(0, {actual.data(), actual.size()}).ok());
    }
}

TEST(IcebergDeleteFileReaderHelperTest, SdkAgsKeysAndEmptyStreamsAuthenticate) {
    // Iceberg 1.12.0 AesGcmOutputFile references use public keys key[i]=i and binary AAD.
    // Empty streams still carry a tag: a zero-byte range must not skip its authentication.
    const SdkAgsReference references[] = {
            {.key_bytes = 16,
             .ciphertext = {"\x41\x47\x53\x31\x00\x00\x10\x00\xee\x2b\xc8\x4a\x97\xdb\x95\x90"
                            "\x27\xcc\x03\xe2\x90\x0a\x38\x82\xaa\x1f\xb0\xc4\x4a\x41\x08\xf1"
                            "\xef\xdb\xf3\xe7",
                            36},
             .plaintext_bytes = 0},
            {.key_bytes = 24,
             .ciphertext = {"\x41\x47\x53\x31\x00\x00\x10\x00\xd5\x0e\x97\x0d\x5f\x62\x83\x1e"
                            "\xc0\xb1\x80\xc1\xec\x56\xbf\x6a\x6a\xad\x43\xb1\xd1\x04\x04\x7e"
                            "\x91\x75\x2c\x5a",
                            36},
             .plaintext_bytes = 0},
            {.key_bytes = 32,
             .ciphertext = {"\x41\x47\x53\x31\x00\x00\x10\x00\x04\xf2\xcf\xd9\xc6\x78\xf0\x05"
                            "\xcb\xe7\x91\x95\x95\x1a\xfb\xf8\x6e\x15\xb3\x8a\x79\x5b\x8a\xd7"
                            "\x8e\x6c\x68\x3b",
                            36},
             .plaintext_bytes = 0},
            {.key_bytes = 16,
             .ciphertext = {"\x41\x47\x53\x31\x00\x00\x10\x00\x11\x8d\x4f\x35\x63\x25\x25\x47"
                            "\x03\xb2\xf0\x03\xad\x5c\x44\x77\xfc\x9e\x8a\xe5\x47\xd3\x14\x73"
                            "\xeb\x33\x45\x43\x78",
                            37},
             .plaintext_bytes = 1},
            {.key_bytes = 24,
             .ciphertext = {"\x41\x47\x53\x31\x00\x00\x10\x00\xfc\x14\x05\x27\x3a\x73\xc0\xbc"
                            "\x09\x51\x16\xfa\xd1\x1a\xee\x4e\xa9\x2f\x39\xed\xb6\x19\x39\x29"
                            "\x7f\xc1\x1d\xe4\x0a",
                            37},
             .plaintext_bytes = 1},
            {.key_bytes = 32,
             .ciphertext = {"\x41\x47\x53\x31\x00\x00\x10\x00\xed\x4a\xf9\x8e\x0d\xbc\x78\x94"
                            "\xc8\x05\x12\xb7\xd2\x94\xd9\xfa\x3a\x3a\x1a\x04\xf1\xf8\x36\x8d"
                            "\xfe\x4a\xd4\xc8\x31",
                            37},
             .plaintext_bytes = 1}};
    const test::ScopedTempDirectory directory("sdk-ags-key-sizes");
    for (const auto& reference : references) {
        verify_sdk_ags_reference(reference, false, directory);
        verify_sdk_ags_reference(reference, true, directory);
    }
}

// Keep failure, recovery and eviction in one cache lifetime; assertion macros inflate complexity.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST(IcebergDeleteFileReaderHelperTest, EncryptedVectorsShareOnlyAuthenticatedQueryBlocks) {
    const test::ScopedTempDirectory directory("encrypted-dv-query-blocks");
    const std::string path = (directory.path() / "deletes.puffin").string();
    std::string plaintext(1U << 20, 'x');
    std::vector<std::pair<size_t, size_t>> vectors;
    size_t offset = 32;
    for (uint64_t vector = 0; vector < 1000; ++vector) {
        auto blob = build_iceberg_deletion_vector_blob({vector, vector + 1000});
        ASSERT_LE(offset + blob.size(), plaintext.size());
        memcpy(plaintext.data() + offset, blob.data(), blob.size());
        vectors.emplace_back(offset, blob.size());
        offset += blob.size();
    }
    TFileEncryptionInfo key;
    key.__set_version(2);
    key.__set_key(std::string(16, 'k'));
    key.__set_aad_prefix("query-block-fixture");
    write_encrypted_deletion_vector_file(path, plaintext, key);
    auto descriptor =
            make_iceberg_deletion_vector(path, vectors.front().first, vectors.front().second);
    descriptor.__set_file_size(std::filesystem::file_size(path));
    descriptor.__set_encryption_info(key);
    RuntimeProfile profile("query_blocks");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto params = make_local_parquet_scan_params();
    IcebergDeleteFileIOContext io_context(&state);
    ShardedKVCache cache(1);
    IcebergDeleteFileReaderOptions options;
    options.state = &state;
    options.profile = &profile;
    options.scan_params = &params;
    options.io_ctx = &io_context.io_ctx;
    options.cache = &cache;
    const bool previous_debug_points = config::enable_debug_points;
    constexpr const char* index_failure =
            "DeletionVectorReader.block_cache.index_allocation_failure";
    Defer restore_debug_points {[&] {
        DebugPoints::instance()->remove(index_failure);
        test::set_config(config::enable_debug_points, previous_debug_points);
    }};
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add(index_failure);
    DeletionVector allocation_failure;
    EXPECT_FALSE(read_iceberg_deletion_vector(descriptor, options, &allocation_failure).ok());
    EXPECT_EQ(allocation_failure.cardinality(), 0);
    DebugPoints::instance()->remove(index_failure);
    test::set_config(config::enable_debug_points, previous_debug_points);
    for (int vector = 0; vector < 1000; ++vector) {
        descriptor.__set_content_offset(vectors[vector].first);
        descriptor.__set_content_size_in_bytes(vectors[vector].second);
        DeletionVector rows;
        ASSERT_TRUE(read_iceberg_deletion_vector(descriptor, options, &rows).ok());
        ASSERT_EQ(rows.cardinality(), 2);
        ASSERT_TRUE(rows.contains(static_cast<uint64_t>(vector)));
        ASSERT_TRUE(rows.contains(static_cast<uint64_t>(vector + 1000)));
    }
    auto* reads = profile.get_counter("EncryptedDeletionVectorBlocksRead");
    ASSERT_NE(reads, nullptr);
    EXPECT_EQ(reads->value(), 2);
    for (bool wrong_key : {false, true}) {
        auto invalid = descriptor;
        if (wrong_key) {
            invalid.encryption_info.__set_key(std::string(16, 'z'));
        } else {
            invalid.encryption_info.__set_aad_prefix("different-object");
        }
        for (int attempt = 0; attempt < 2; ++attempt) {
            DeletionVector rejected;
            EXPECT_FALSE(read_iceberg_deletion_vector(invalid, options, &rejected).ok());
            EXPECT_EQ(rejected.cardinality(), 0);
        }
    }
    EXPECT_EQ(reads->value(), 6);
    DeletionVector retried;
    ASSERT_TRUE(read_iceberg_deletion_vector(descriptor, options, &retried).ok());
    EXPECT_EQ(reads->value(), 6);
    // More than eight distinct objects evicts the first block instead of retaining one MB per file.
    for (int file = 0; file < 8; ++file) {
        std::string other =
                (directory.path() / ("other-" + std::to_string(file) + ".puffin")).string();
        std::filesystem::copy_file(path, other);
        auto distinct = descriptor;
        distinct.__set_path(other);
        DeletionVector rows;
        ASSERT_TRUE(read_iceberg_deletion_vector(distinct, options, &rows).ok());
    }
    EXPECT_EQ(reads->value(), 14);
    auto first_other = descriptor;
    first_other.__set_path((directory.path() / "other-0.puffin").string());
    DeletionVector touched;
    ASSERT_TRUE(read_iceberg_deletion_vector(first_other, options, &touched).ok());
    EXPECT_EQ(reads->value(), 14);
    DeletionVector evicted;
    ASSERT_TRUE(read_iceberg_deletion_vector(descriptor, options, &evicted).ok());
    EXPECT_EQ(reads->value(), 15);
    auto least_recent = descriptor;
    least_recent.__set_path((directory.path() / "other-1.puffin").string());
    DeletionVector reloaded;
    ASSERT_TRUE(read_iceberg_deletion_vector(least_recent, options, &reloaded).ok());
    // An orphan from the injected allocation failure would bypass eviction and avoid this read.
    EXPECT_EQ(reads->value(), 16);
    // A fresh query's cache has no right to reuse another query's authenticated plaintext.
    ShardedKVCache other_query(1);
    options.cache = &other_query;
    DeletionVector fresh;
    ASSERT_TRUE(read_iceberg_deletion_vector(descriptor, options, &fresh).ok());
    EXPECT_EQ(reads->value(), 17);
}

TEST(IcebergDeleteFileReaderHelperTest, EncryptedDeletionVectorUsesLogicalCrossBlockRange) {
    const test::ScopedTempDirectory directory("encrypted-dv-logical-range");
    const std::string path = (directory.path() / "deletes.puffin").string();
    const auto blob = build_iceberg_deletion_vector_blob({1, 6});
    // Puffin offsets address decrypted bytes; this bitmap crosses the AGS1 block boundary.
    const size_t offset = (1U << 20) - 8;
    std::string plaintext(offset, 'x');
    plaintext.append(blob.data(), blob.size());
    TFileEncryptionInfo key;
    key.__set_version(2);
    key.__set_key(std::string(16, 'k'));
    key.__set_aad_prefix(std::string("fixture\0aad", 11));
    write_encrypted_deletion_vector_file(path, plaintext, key);
    auto descriptor = make_iceberg_deletion_vector(path, offset, blob.size());
    descriptor.__set_file_size(std::filesystem::file_size(path));
    descriptor.__set_encryption_info(key);
    RuntimeProfile profile("encrypted_dv");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto params = make_local_parquet_scan_params();
    IcebergDeleteFileIOContext io_context(&state);
    IcebergDeleteFileReaderOptions options;
    options.state = &state;
    options.profile = &profile;
    options.scan_params = &params;
    options.io_ctx = &io_context.io_ctx;
    DeletionVector rows;
    auto status = read_iceberg_deletion_vector(descriptor, options, &rows);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(rows.cardinality(), 2);
    EXPECT_TRUE(rows.contains(uint64_t {1}));
    EXPECT_TRUE(rows.contains(uint64_t {6}));
    for (bool wrong_key : {false, true}) {
        auto invalid = descriptor;
        if (wrong_key) {
            invalid.encryption_info.__set_key(std::string(16, 'z'));
        } else {
            invalid.encryption_info.__set_aad_prefix("other-file");
        }
        DeletionVector rejected;
        EXPECT_FALSE(read_iceberg_deletion_vector(invalid, options, &rejected).ok());
        EXPECT_EQ(rejected.cardinality(), 0);
    }
}
#endif

std::string temp_parquet_path(const std::string& filename) {
    static const doris::test::ScopedTempDirectory temp_dir("iceberg_delete_file_reader");
    return (temp_dir.path() / filename).string();
}

void write_position_delete_parquet(const std::string& path,
                                   const std::vector<std::optional<std::string>>& file_paths,
                                   const std::vector<std::optional<int64_t>>& positions,
                                   int64_t row_group_size = 1024) {
    ASSERT_EQ(file_paths.size(), positions.size());

    arrow::StringBuilder path_builder;
    arrow::Int64Builder pos_builder;
    for (size_t i = 0; i < file_paths.size(); ++i) {
        if (file_paths[i].has_value()) {
            ASSERT_TRUE(path_builder.Append(*file_paths[i]).ok());
        } else {
            ASSERT_TRUE(path_builder.AppendNull().ok());
        }
        if (positions[i].has_value()) {
            ASSERT_TRUE(pos_builder.Append(*positions[i]).ok());
        } else {
            ASSERT_TRUE(pos_builder.AppendNull().ok());
        }
    }

    std::shared_ptr<arrow::Array> path_array;
    std::shared_ptr<arrow::Array> pos_array;
    ASSERT_TRUE(path_builder.Finish(&path_array).ok());
    ASSERT_TRUE(pos_builder.Finish(&pos_array).ok());

    auto schema = arrow::schema({arrow::field("file_path", arrow::utf8(), true),
                                 arrow::field("pos", arrow::int64(), true)});
    auto table = arrow::Table::Make(schema, {path_array, pos_array});

    std::shared_ptr<arrow::io::FileOutputStream> output;
    ASSERT_TRUE(arrow::io::FileOutputStream::Open(path).Value(&output).ok());
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), output,
                                                      row_group_size));
}

IcebergDeleteFileReaderOptions make_delete_file_reader_options(
        RuntimeState* state, RuntimeProfile* profile, const TFileScanRangeParams* scan_params,
        io::IOContext* io_ctx) {
    return {
            .state = state,
            .profile = profile,
            .scan_params = scan_params,
            .io_ctx = io_ctx,
    };
}

IcebergDeleteFileReaderOptions delete_reader_options(RuntimeState* runtime_state,
                                                     RuntimeProfile* profile,
                                                     TFileScanRangeParams* scan_params,
                                                     IcebergDeleteFileIOContext* io_context,
                                                     FileMetaCache* meta_cache) {
    IcebergDeleteFileReaderOptions options;
    options.state = runtime_state;
    options.profile = profile;
    options.scan_params = scan_params;
    options.io_ctx = &io_context->io_ctx;
    options.meta_cache = meta_cache;
    options.batch_size = 1024;
    return options;
}

} // namespace

TEST(IcebergDeleteFileReaderHelperTest, BuildDeleteFileRange) {
    auto range = build_iceberg_delete_file_range("s3://bucket/delete.parquet", -1);
    EXPECT_EQ(range.path, "s3://bucket/delete.parquet");
    EXPECT_EQ(range.start_offset, 0);
    EXPECT_EQ(range.size, -1);
    EXPECT_EQ(range.file_size, -1);

    auto range2 = build_iceberg_delete_file_range("s3://bucket/delete.parquet", 1024);
    EXPECT_EQ(range2.file_size, 1024);
}

TEST(IcebergDeleteFileReaderHelperTest, IsDeletionVector) {
    TIcebergDeleteFileDesc delete_file;
    delete_file.__set_content(3);
    delete_file.__isset.content = true;
    EXPECT_TRUE(is_iceberg_deletion_vector(delete_file));
}

TEST(IcebergDeleteFileReaderHelperTest, IsNotDeletionVectorWhenContentMissing) {
    TIcebergDeleteFileDesc delete_file;
    EXPECT_FALSE(is_iceberg_deletion_vector(delete_file));
}

TEST(IcebergDeleteFileReaderHelperTest, DeletionVectorCacheKeyIncludesLocationAndRange) {
    // Scenario: one Puffin file can hold several DV blobs. The cache key must isolate both the
    // data file and the blob range so a scanner never reuses another file's DV.
    TIcebergDeleteFileDesc first_delete_file;
    first_delete_file.__set_path("s3://bucket/shared/delete.puffin");
    first_delete_file.__set_content_offset(128);
    first_delete_file.__set_content_size_in_bytes(64);

    TIcebergDeleteFileDesc different_offset = first_delete_file;
    different_offset.__set_content_offset(256);

    TIcebergDeleteFileDesc different_length = first_delete_file;
    different_length.__set_content_size_in_bytes(96);

    TIcebergDeleteFileDesc different_delete_file = first_delete_file;
    different_delete_file.__set_path("s3://bucket/shared/other-delete.puffin");

    const std::string data_file_path = "s3://bucket/table/data-00001.parquet";
    const auto first_key =
            build_iceberg_deletion_vector_cache_key(data_file_path, first_delete_file);

    EXPECT_NE(first_key, build_iceberg_deletion_vector_cache_key(data_file_path, different_offset));
    EXPECT_NE(first_key, build_iceberg_deletion_vector_cache_key(data_file_path, different_length));
    EXPECT_NE(first_key,
              build_iceberg_deletion_vector_cache_key(data_file_path, different_delete_file));
    EXPECT_NE(first_key,
              build_iceberg_deletion_vector_cache_key(
                      "s3://bucket/table/snapshot-branch/data-00001.parquet", first_delete_file));
}

TEST(IcebergDeleteFileReaderHelperTest, DeletionVectorCacheKeyEscapesPathBoundaries) {
    TIcebergDeleteFileDesc first_delete_file;
    first_delete_file.__set_path("middle#right#tail.puffin");
    first_delete_file.__set_content_offset(1);
    first_delete_file.__set_content_size_in_bytes(2);

    TIcebergDeleteFileDesc second_delete_file = first_delete_file;
    second_delete_file.__set_path("right#tail.puffin");

    const std::string first_data_file_path = "s3://bucket/table/data#left";
    const std::string second_data_file_path = "s3://bucket/table/data#left#middle";
    ASSERT_EQ(first_data_file_path + "#" + first_delete_file.path,
              second_data_file_path + "#" + second_delete_file.path);

    EXPECT_NE(build_iceberg_deletion_vector_cache_key(first_data_file_path, first_delete_file),
              build_iceberg_deletion_vector_cache_key(second_data_file_path, second_delete_file));
}

TEST(IcebergDeleteFileReaderHelperTest, ValidateDeletionVectorDescriptor) {
    size_t bytes_read = 0;

    TIcebergDeleteFileDesc missing_path;
    missing_path.__set_content_offset(0);
    missing_path.__set_content_size_in_bytes(12);
    EXPECT_FALSE(validate_iceberg_deletion_vector_descriptor(missing_path, bytes_read).ok());

    EXPECT_FALSE(validate_iceberg_deletion_vector_descriptor(
                         make_iceberg_deletion_vector("dv.puffin", -1, 12), bytes_read)
                         .ok());
    EXPECT_FALSE(validate_iceberg_deletion_vector_descriptor(
                         make_iceberg_deletion_vector("dv.puffin", 0, 11), bytes_read)
                         .ok());
    EXPECT_TRUE(
            validate_iceberg_deletion_vector_descriptor(
                    make_iceberg_deletion_vector("dv.puffin", 0, MAX_ICEBERG_DELETION_VECTOR_BYTES),
                    bytes_read)
                    .ok());
    EXPECT_EQ(static_cast<size_t>(MAX_ICEBERG_DELETION_VECTOR_BYTES), bytes_read);
    const auto unsupported_status = validate_iceberg_deletion_vector_descriptor(
            make_iceberg_deletion_vector("dv.puffin", 0, MAX_ICEBERG_DELETION_VECTOR_BYTES + 1),
            bytes_read);
    EXPECT_TRUE(unsupported_status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << unsupported_status;
    EXPECT_FALSE(validate_iceberg_deletion_vector_descriptor(
                         make_iceberg_deletion_vector("dv.puffin",
                                                      std::numeric_limits<int64_t>::max() - 10, 12),
                         bytes_read)
                         .ok());

    EXPECT_TRUE(validate_iceberg_deletion_vector_descriptor(
                        make_iceberg_deletion_vector("dv.puffin", 7, 12), bytes_read)
                        .ok());
    EXPECT_EQ(bytes_read, 12);
}

TEST(IcebergDeleteFileReaderHelperTest, ReadDeletionVectorReportsMissingFile) {
    const doris::test::ScopedTempDirectory scoped_test_dir(
            "iceberg_delete_file_reader_helper_test");
    const auto test_dir = scoped_test_dir.path() / "doris_iceberg_deletion_vector_missing_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto missing_path = (test_dir / "missing-delete-vector.bin").string();

    RuntimeProfile profile("test_profile");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto scan_params = make_local_parquet_scan_params();
    IcebergDeleteFileIOContext io_context(&state);
    roaring::Roaring64Map rows_to_delete;
    auto options =
            make_delete_file_reader_options(&state, &profile, &scan_params, &io_context.io_ctx);

    auto status = read_iceberg_deletion_vector(make_iceberg_deletion_vector(missing_path, 0, 16),
                                               options, &rows_to_delete);

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find(missing_path), std::string::npos);
    EXPECT_EQ(rows_to_delete.cardinality(), 0);
    std::filesystem::remove_all(test_dir);
}

TEST(IcebergDeleteFileReaderHelperTest, ReadDeletionVectorRejectsRangePastFile) {
    const doris::test::ScopedTempDirectory scoped_test_dir(
            "iceberg_delete_file_reader_helper_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_iceberg_deletion_vector_range_past_file_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto dv_path = (test_dir / "delete-vector.bin").string();
    const auto dv_size = write_iceberg_deletion_vector_file(dv_path, {1, 3});

    RuntimeProfile profile("test_profile");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto scan_params = make_local_parquet_scan_params();
    IcebergDeleteFileIOContext io_context(&state);
    roaring::Roaring64Map rows_to_delete;
    auto options =
            make_delete_file_reader_options(&state, &profile, &scan_params, &io_context.io_ctx);

    auto status = read_iceberg_deletion_vector(
            make_iceberg_deletion_vector(dv_path, 0, dv_size + 1), options, &rows_to_delete);

    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
    EXPECT_NE(status.to_string().find("range exceeds file size"), std::string::npos);
    EXPECT_NE(status.to_string().find(dv_path), std::string::npos);
    EXPECT_EQ(rows_to_delete.cardinality(), 0);
    std::filesystem::remove_all(test_dir);
}

TEST(IcebergDeleteFileReaderHelperTest, DeletionVectorReaderValidatesOpenedFileRange) {
    const doris::test::ScopedTempDirectory scoped_test_dir(
            "iceberg_delete_file_reader_helper_test");
    const auto test_dir = scoped_test_dir.path() / "doris_deletion_vector_opened_file_range_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto dv_path = (test_dir / "delete-vector.bin").string();
    const auto dv_size = write_iceberg_deletion_vector_file(dv_path, {1, 3});

    RuntimeProfile profile("test_profile");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto scan_params = make_local_parquet_scan_params();
    IcebergDeleteFileIOContext io_context(&state);

    {
        TFileRangeDesc exact_range = build_iceberg_delete_file_range(dv_path, -1);
        exact_range.start_offset = 4;
        exact_range.size = dv_size - exact_range.start_offset;
        DeletionVectorReader exact_reader(&state, &profile, scan_params, exact_range,
                                          &io_context.io_ctx);
        const auto exact_status = exact_reader.open();
        EXPECT_TRUE(exact_status.ok()) << exact_status;

        // Manifest-style range: exact file_size provided by the FE instead of -1.
        TFileRangeDesc manifest_range = build_iceberg_delete_file_range(dv_path, dv_size);
        manifest_range.start_offset = 4;
        manifest_range.size = dv_size - manifest_range.start_offset;
        DeletionVectorReader manifest_reader(&state, &profile, scan_params, manifest_range,
                                             &io_context.io_ctx);
        const auto manifest_status = manifest_reader.open();
        EXPECT_TRUE(manifest_status.ok()) << manifest_status;

        TFileRangeDesc oversized_range = exact_range;
        oversized_range.size = MAX_ICEBERG_DELETION_VECTOR_BYTES;
        DeletionVectorReader oversized_reader(&state, &profile, scan_params, oversized_range,
                                              &io_context.io_ctx);
        const auto oversized_status = oversized_reader.open();
        EXPECT_TRUE(oversized_status.is<ErrorCode::DATA_QUALITY_ERROR>()) << oversized_status;
        EXPECT_NE(oversized_status.to_string().find("range exceeds file size"), std::string::npos);
        EXPECT_NE(oversized_status.to_string().find(dv_path), std::string::npos);
    }

    std::filesystem::remove_all(test_dir);
}

TEST(IcebergDeleteFileReaderHelperTest, ReadDeletionVectorStopsWhenIoContextStops) {
    const doris::test::ScopedTempDirectory scoped_test_dir(
            "iceberg_delete_file_reader_helper_test");
    const auto test_dir = scoped_test_dir.path() / "doris_iceberg_deletion_vector_stop_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto dv_path = (test_dir / "delete-vector.bin").string();
    const auto dv_size = write_iceberg_deletion_vector_file(dv_path, {0});

    RuntimeProfile profile("test_profile");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto scan_params = make_local_parquet_scan_params();
    IcebergDeleteFileIOContext io_context(&state);
    io_context.io_ctx.should_stop = true;
    roaring::Roaring64Map rows_to_delete;
    auto options =
            make_delete_file_reader_options(&state, &profile, &scan_params, &io_context.io_ctx);

    auto status = read_iceberg_deletion_vector(make_iceberg_deletion_vector(dv_path, 0, dv_size),
                                               options, &rows_to_delete);

    EXPECT_TRUE(status.is<ErrorCode::END_OF_FILE>());
    EXPECT_NE(status.to_string().find("stop read"), std::string::npos);
    EXPECT_EQ(rows_to_delete.cardinality(), 0);
    std::filesystem::remove_all(test_dir);
}

TEST(IcebergDeleteFileReaderHelperTest, DecodeDeletionVectorRejectsCorruptPayload) {
    std::vector<char> corrupted(12, 0);
    BigEndian::Store32(corrupted.data(), 4);
    memcpy(corrupted.data() + 4, "BAD!", 4);

    roaring::Roaring64Map rows_to_delete;
    auto status = decode_iceberg_deletion_vector_buffer(corrupted.data(), corrupted.size(),
                                                        &rows_to_delete);

    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>());
    EXPECT_NE(status.to_string().find("magic number mismatch"), std::string::npos);
    EXPECT_EQ(rows_to_delete.cardinality(), 0);
}

TEST(IcebergDeleteFileReaderHelperTest, DecodeDeletionVectorRejectsCrcMismatch) {
    auto corrupted = build_iceberg_deletion_vector_blob({1, 3});
    corrupted.back() ^= 1;

    roaring::Roaring64Map rows_to_delete;
    auto status = decode_iceberg_deletion_vector_buffer(corrupted.data(), corrupted.size(),
                                                        &rows_to_delete);

    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>());
    EXPECT_NE(status.to_string().find("CRC32 mismatch"), std::string::npos);
    EXPECT_EQ(rows_to_delete.cardinality(), 0);
}

TEST(IcebergDeleteFileReaderHelperTest, ReadDeletionVectorReadsMillionDeletePositions) {
    const doris::test::ScopedTempDirectory scoped_test_dir(
            "iceberg_delete_file_reader_helper_test");
    const auto test_dir = scoped_test_dir.path() / "doris_iceberg_deletion_vector_large_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    constexpr uint64_t delete_position_count = 1'000'000;
    std::vector<uint64_t> deleted_positions;
    deleted_positions.reserve(delete_position_count);
    for (uint64_t position = 0; position < delete_position_count; ++position) {
        deleted_positions.push_back(position * 2);
    }

    const auto dv_path = (test_dir / "delete-vector.bin").string();
    const auto dv_size = write_iceberg_deletion_vector_file(dv_path, deleted_positions);

    RuntimeProfile profile("test_profile");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto scan_params = make_local_parquet_scan_params();
    IcebergDeleteFileIOContext io_context(&state);
    roaring::Roaring64Map rows_to_delete;
    auto options =
            make_delete_file_reader_options(&state, &profile, &scan_params, &io_context.io_ctx);

    ASSERT_TRUE(read_iceberg_deletion_vector(make_iceberg_deletion_vector(dv_path, 0, dv_size),
                                             options, &rows_to_delete)
                        .ok());

    EXPECT_EQ(rows_to_delete.cardinality(), delete_position_count);
    EXPECT_TRUE(rows_to_delete.contains(static_cast<uint64_t>(0)));
    EXPECT_TRUE(rows_to_delete.contains(static_cast<uint64_t>(999'998)));
    EXPECT_TRUE(rows_to_delete.contains(static_cast<uint64_t>(1'999'998)));
    EXPECT_FALSE(rows_to_delete.contains(static_cast<uint64_t>(1'999'999)));
    std::filesystem::remove_all(test_dir);
}

TEST(IcebergDeleteFileReaderHelperTest, ReadDeletionVectorConcurrentReadsAreStable) {
    const doris::test::ScopedTempDirectory scoped_test_dir(
            "iceberg_delete_file_reader_helper_test");
    const auto test_dir = scoped_test_dir.path() / "doris_iceberg_deletion_vector_concurrent_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto first_dv_path = (test_dir / "delete-vector-first.bin").string();
    const auto second_dv_path = (test_dir / "delete-vector-second.bin").string();
    const auto first_dv_size = write_iceberg_deletion_vector_file(first_dv_path, {0, 2, 4});
    const auto second_dv_size = write_iceberg_deletion_vector_file(second_dv_path, {1, 3, 5});

    auto read_and_verify = [](const std::string& path, int64_t size,
                              const std::vector<uint64_t>& expected_positions) -> Status {
        RuntimeProfile profile("test_profile");
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        auto scan_params = make_local_parquet_scan_params();
        IcebergDeleteFileIOContext io_context(&state);
        roaring::Roaring64Map rows_to_delete;
        auto options =
                make_delete_file_reader_options(&state, &profile, &scan_params, &io_context.io_ctx);
        RETURN_IF_ERROR(read_iceberg_deletion_vector(make_iceberg_deletion_vector(path, 0, size),
                                                     options, &rows_to_delete));
        if (rows_to_delete.cardinality() != expected_positions.size()) {
            return Status::InternalError("unexpected deletion vector cardinality");
        }
        for (const auto position : expected_positions) {
            if (!rows_to_delete.contains(position)) {
                return Status::InternalError("missing deletion vector position {}", position);
            }
        }
        return Status::OK();
    };

    std::vector<std::thread> workers;
    std::vector<Status> statuses(16);
    for (size_t idx = 0; idx < statuses.size(); ++idx) {
        workers.emplace_back([&, idx]() {
            SCOPED_INIT_THREAD_CONTEXT();
            if (idx % 2 == 0) {
                statuses[idx] = read_and_verify(first_dv_path, first_dv_size, {0, 2, 4});
            } else {
                statuses[idx] = read_and_verify(second_dv_path, second_dv_size, {1, 3, 5});
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    for (const auto& status : statuses) {
        EXPECT_TRUE(status.ok()) << status;
    }
    std::filesystem::remove_all(test_dir);
}

TEST(IcebergDeleteFileReaderHelperTest, IoContextPropagatesQueryLimiterForSelect) {
    CloudFileCacheConfigGuard config_guard;
    test::set_config(config::cloud_unique_id, "iceberg_delete_file_io_context_ut");
    test::set_config(config::enable_file_cache, true);

    TQueryOptions query_options;
    query_options.__set_query_type(TQueryType::SELECT);
    query_options.__set_file_cache_query_limit_bytes(0);

    const auto query_id = make_query_id();
    const auto fe_addr = make_fe_addr();
    auto query_ctx = MockQueryContext::create(query_id, ExecEnv::GetInstance(), query_options,
                                              fe_addr, true, fe_addr);
    ASSERT_NE(query_ctx->remote_scan_cache_write_limiter(), nullptr);

    MockRuntimeState state;
    state._query_id = query_id;
    state.set_query_options(query_options);
    state._query_ctx_uptr = query_ctx;
    state._query_ctx = query_ctx.get();

    IcebergDeleteFileIOContext io_context(&state);

    EXPECT_EQ(io_context.io_ctx.query_id, &state.query_id());
    EXPECT_EQ(io_context.io_ctx.reader_type, ReaderType::READER_QUERY);
    EXPECT_EQ(io_context.io_ctx.file_cache_stats, &io_context.file_cache_stats);
    EXPECT_EQ(io_context.io_ctx.file_reader_stats, &io_context.file_reader_stats);
    EXPECT_EQ(io_context.io_ctx.remote_scan_cache_write_limiter,
              query_ctx->remote_scan_cache_write_limiter());
}

TEST(IcebergDeleteFileReaderHelperTest, IoContextDoesNotMarkLoadAsQueryReader) {
    TQueryOptions query_options;
    query_options.__set_query_type(TQueryType::LOAD);
    query_options.__set_file_cache_query_limit_bytes(0);

    MockRuntimeState state;
    state._query_id = make_query_id();
    state.set_query_options(query_options);
    state._query_ctx = nullptr;

    IcebergDeleteFileIOContext io_context(&state);

    EXPECT_EQ(io_context.io_ctx.query_id, &state.query_id());
    EXPECT_EQ(io_context.io_ctx.reader_type, ReaderType::UNKNOWN);
    EXPECT_EQ(io_context.io_ctx.file_cache_stats, &io_context.file_cache_stats);
    EXPECT_EQ(io_context.io_ctx.file_reader_stats, &io_context.file_reader_stats);
    EXPECT_EQ(io_context.io_ctx.remote_scan_cache_write_limiter, nullptr);
}

TEST(IcebergDeleteFileReaderHelperTest, ReadMixedEncodingParquetPositionDeleteFile) {
    RuntimeProfile profile("test_profile");
    RuntimeState runtime_state((TQueryOptions()), TQueryGlobals());
    FileMetaCache meta_cache(1024);
    IcebergDeleteFileIOContext io_context(&runtime_state);

    TFileScanRangeParams scan_params;
    scan_params.file_type = TFileType::FILE_LOCAL;
    scan_params.format_type = TFileFormatType::FORMAT_PARQUET;

    TIcebergDeleteFileDesc delete_file;
    delete_file.path = kMixedPositionDeleteFile;
    delete_file.file_format = TFileFormatType::FORMAT_PARQUET;
    delete_file.__isset.file_format = true;

    IcebergDeleteFileReaderOptions options;
    options.state = &runtime_state;
    options.profile = &profile;
    options.scan_params = &scan_params;
    options.io_ctx = &io_context.io_ctx;
    options.meta_cache = &meta_cache;
    options.batch_size = 1024;

    CollectPositionDeleteVisitor visitor;
    auto st = read_iceberg_position_delete_file(delete_file, options, &visitor);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(visitor.total_rows, 216);

    const auto it = visitor.delete_rows.find(kTargetDataFilePath);
    ASSERT_NE(it, visitor.delete_rows.end());

    const std::vector<int64_t> expected_positions = {0,  2,  4,  6,  8,  10, 12, 14,
                                                     16, 18, 20, 22, 24, 26, 28, 30};
    EXPECT_EQ(it->second, expected_positions);
}

TEST(IcebergDeleteFileReaderHelperTest, ReadOptionalParquetPositionDeleteColumnsWithoutNulls) {
    const auto delete_file_path =
            temp_parquet_path("iceberg_optional_position_delete_without_nulls.parquet");
    write_position_delete_parquet(delete_file_path,
                                  {std::string(kTargetDataFilePath),
                                   std::string(kTargetDataFilePath), "s3://other/file.parquet"},
                                  {3, 9, 11});

    RuntimeProfile profile("test_profile");
    RuntimeState runtime_state((TQueryOptions()), TQueryGlobals());
    FileMetaCache meta_cache(1024);
    IcebergDeleteFileIOContext io_context(&runtime_state);

    TFileScanRangeParams scan_params;
    scan_params.file_type = TFileType::FILE_LOCAL;
    scan_params.format_type = TFileFormatType::FORMAT_PARQUET;

    TIcebergDeleteFileDesc delete_file;
    delete_file.path = delete_file_path;
    delete_file.file_format = TFileFormatType::FORMAT_PARQUET;
    delete_file.__isset.file_format = true;

    CollectPositionDeleteVisitor visitor;
    auto options =
            delete_reader_options(&runtime_state, &profile, &scan_params, &io_context, &meta_cache);
    auto st = read_iceberg_position_delete_file(delete_file, options, &visitor);

    std::filesystem::remove(delete_file_path);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(visitor.total_rows, 3);
    EXPECT_EQ(visitor.delete_rows[kTargetDataFilePath], std::vector<int64_t>({3, 9}));
}

TEST(IcebergDeleteFileReaderHelperTest, ReadsLargePositionDeleteRowGroupWithProductionBatchSize) {
    doris::test::ScopedTempDirectory temp("iceberg_large_position_deletes");
    const auto path = (temp.path() / "deletes.parquet").string();
    constexpr int64_t row_count = 102401;
    std::vector<std::optional<std::string>> files(row_count, kTargetDataFilePath);
    std::vector<std::optional<int64_t>> positions;
    positions.reserve(row_count);
    for (int64_t row = 0; row < row_count; ++row) {
        positions.emplace_back(row);
    }
    write_position_delete_parquet(path, files, positions, row_count);
    RuntimeProfile profile("large_position_deletes");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    IcebergDeleteFileIOContext io_context(&state);
    TFileScanRangeParams params;
    params.file_type = TFileType::FILE_LOCAL;
    TIcebergDeleteFileDesc file;
    file.path = path;
    file.__set_file_format(TFileFormatType::FORMAT_PARQUET);
    auto options = make_delete_file_reader_options(&state, &profile, &params, &io_context.io_ctx);
    options.batch_size = 102400;
    CollectPositionDeleteVisitor visitor;
    ASSERT_TRUE(read_iceberg_position_delete_file(file, options, &visitor).ok());
    ASSERT_EQ(visitor.total_rows, row_count);
    const auto& actual = visitor.delete_rows.at(kTargetDataFilePath);
    ASSERT_EQ(actual.size(), row_count);
    for (int64_t row = 0; row < row_count; ++row) {
        ASSERT_EQ(actual[row], row);
    }
}

TEST(IcebergDeleteFileReaderHelperTest, RejectParquetPositionDeleteColumnsWithActualNulls) {
    const auto delete_file_path = temp_parquet_path("iceberg_position_delete_with_nulls.parquet");
    write_position_delete_parquet(delete_file_path,
                                  {std::string(kTargetDataFilePath), std::nullopt}, {3, 9});

    RuntimeProfile profile("test_profile");
    RuntimeState runtime_state((TQueryOptions()), TQueryGlobals());
    FileMetaCache meta_cache(1024);
    IcebergDeleteFileIOContext io_context(&runtime_state);

    TFileScanRangeParams scan_params;
    scan_params.file_type = TFileType::FILE_LOCAL;
    scan_params.format_type = TFileFormatType::FORMAT_PARQUET;

    TIcebergDeleteFileDesc delete_file;
    delete_file.path = delete_file_path;
    delete_file.file_format = TFileFormatType::FORMAT_PARQUET;
    delete_file.__isset.file_format = true;

    CollectPositionDeleteVisitor visitor;
    auto options =
            delete_reader_options(&runtime_state, &profile, &scan_params, &io_context, &meta_cache);
    auto st = read_iceberg_position_delete_file(delete_file, options, &visitor);

    std::filesystem::remove(delete_file_path);
    ASSERT_FALSE(st.ok());
    EXPECT_NE(st.to_string().find("file_path contains null values"), std::string::npos)
            << st.to_string();
}

TEST(IcebergDeleteFileReaderHelperTest, OrcPositionDeletesPreserveRowsAndRejectNulls) {
    doris::test::ScopedTempDirectory temp("iceberg_orc_position_deletes");
    for (int null_column : {-1, 0, 1}) {
        const auto path = (temp.path() / "deletes.orc").string();
        auto schema = ::orc::Type::buildTypeFromString("struct<file_path:string,pos:bigint>");
        auto output = ::orc::writeLocalFile(path);
        auto writer = ::orc::createWriter(*schema, output.get(), ::orc::WriterOptions());
        auto batch = writer->createRowBatch(2);
        auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& paths = dynamic_cast<::orc::StringVectorBatch&>(*root.fields[0]);
        auto& positions = dynamic_cast<::orc::LongVectorBatch&>(*root.fields[1]);
        root.numElements = paths.numElements = positions.numElements = 2;
        std::string data_path = "s3://bucket/data.parquet";
        for (size_t row = 0; row < 2; ++row) {
            paths.data[row] = data_path.data();
            paths.length[row] = data_path.size();
            positions.data[row] = 3 + row;
        }
        if (null_column >= 0) {
            auto& column = *root.fields[null_column];
            column.hasNulls = true;
            column.notNull[0] = true;
            column.notNull[1] = false;
        }
        writer->add(*batch);
        writer->close();
        output->close();

        RuntimeProfile profile("orc_delete_reader");
        RuntimeState state((TQueryOptions()), TQueryGlobals());
        IcebergDeleteFileIOContext io_context(&state);
        auto params = make_local_parquet_scan_params();
        TIcebergDeleteFileDesc delete_file;
        delete_file.__set_path(path);
        delete_file.__set_file_format(TFileFormatType::FORMAT_ORC);
        auto options = delete_reader_options(&state, &profile, &params, &io_context, nullptr);
        options.batch_size = 1;
        CollectPositionDeleteVisitor visitor;
        const auto status = read_iceberg_position_delete_file(delete_file, options, &visitor);
        if (null_column < 0) {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(visitor.delete_rows[data_path], (std::vector<int64_t> {3, 4}));
        } else {
            EXPECT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("contains null values"), std::string::npos) << status;
        }
    }
}

TEST(IcebergDeleteFileReaderHelperTest, LocalUriPositionDeletesOpenWithS3OutputParams) {
    const auto path = std::filesystem::absolute(
                              "./be/test/format_v2/avro/test_data/iceberg_timestamps/"
                              "iceberg_position_deletes.avro")
                              .string();
    for (const auto* prefix : {"file:", "file://", "file://localhost"}) {
        RuntimeProfile profile("local_uri_deletes");
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        IcebergDeleteFileIOContext context(&state);
        TFileScanRangeParams params;
        params.__set_file_type(TFileType::FILE_S3);
        TIcebergDeleteFileDesc file;
        file.__set_path(std::string(prefix) + path);
        file.__set_file_format(TFileFormatType::FORMAT_AVRO);
        auto options = delete_reader_options(&state, &profile, &params, &context, nullptr);
        CollectPositionDeleteVisitor visitor;
        const auto status = read_iceberg_position_delete_file(file, options, &visitor);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(visitor.total_rows, 2);
        EXPECT_EQ(visitor.delete_rows["data.avro"], (std::vector<int64_t> {0, 2}));
    }
}

TEST(IcebergDeleteFileReaderHelperTest, CooperativeStopDoesNotCompleteAnAvroDeleteRewrite) {
    RuntimeProfile profile("stopped_avro_rewrite");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    IcebergDeleteFileIOContext context(&state);
    auto token = std::make_shared<std::atomic_bool>(false);
    context.io_ctx.scan_stop_token = token;
    TFileScanRangeParams params;
    params.__set_file_type(TFileType::FILE_LOCAL);
    TIcebergDeleteFileDesc file;
    file.__set_path(
            "./be/test/format_v2/avro/test_data/iceberg_timestamps/iceberg_position_deletes.avro");
    file.__set_file_format(TFileFormatType::FORMAT_AVRO);
    auto options = delete_reader_options(&state, &profile, &params, &context, nullptr);
    options.batch_size = 1;
    class StopAfterFirstPosition : public IcebergPositionDeleteVisitor {
    public:
        explicit StopAfterFirstPosition(std::atomic_bool& stopped) : token(stopped) {}
        Status visit(const std::string&, int64_t) override {
            ++rows;
            token.store(true);
            return Status::OK();
        }
        std::atomic_bool& token;
        size_t rows = 0;
    } visitor(*token);
    const auto status = read_iceberg_position_delete_file(file, options, &visitor);
    EXPECT_TRUE(status.is<ErrorCode::END_OF_FILE>()) << status;
    EXPECT_EQ(visitor.rows, 1);
}

TEST(IcebergDeleteFileReaderHelperTest, IcebergAvroUnprojectedCivilNanosRowPreservesPositions) {
    RuntimeProfile profile("iceberg_avro_positions");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("Asia/Shanghai");
    IcebergDeleteFileIOContext io_context(&state);
    TFileScanRangeParams params;
    params.__set_file_type(TFileType::FILE_LOCAL);
    params.__set_format_type(TFileFormatType::FORMAT_AVRO);
    TIcebergDeleteFileDesc file;
    file.__set_path(
            "./be/test/format_v2/avro/test_data/iceberg_timestamps/iceberg_position_deletes.avro");
    file.__set_file_format(TFileFormatType::FORMAT_AVRO);
    IcebergDeleteFileReaderOptions options;
    options.state = &state;
    options.profile = &profile;
    options.scan_params = &params;
    options.io_ctx = &io_context.io_ctx;
    options.batch_size = 1;
    CollectPositionDeleteVisitor visitor;
    const auto status = read_iceberg_position_delete_file(file, options, &visitor);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(visitor.total_rows, 2);
    EXPECT_EQ(visitor.delete_rows["data.avro"], (std::vector<int64_t> {0, 2}));
}
TEST(IcebergDeleteFileReaderHelperTest, EncryptedRewriteRejectsUnsupportedFormatBeforeIo) {
    for (const auto format : {TFileFormatType::FORMAT_ORC}) {
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        RuntimeProfile profile("encrypted_rewrite");
        IcebergDeleteFileIOContext context(&state);
        TFileScanRangeParams params;
        params.__set_file_type(TFileType::FILE_LOCAL);
        TIcebergDeleteFileDesc file;
        file.__set_path("missing-encrypted-delete");
        file.__set_file_format(format);
        file.__set_encryption_info(TFileEncryptionInfo {});
        auto options = delete_reader_options(&state, &profile, &params, &context, nullptr);
        CollectPositionDeleteVisitor visitor;
        const auto status = read_iceberg_position_delete_file(file, options, &visitor);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("UNSUPPORTED_FILE_FORMAT"), std::string::npos) << status;
        EXPECT_EQ(visitor.total_rows, 0);
    }
}
TEST(IcebergDeleteFileReaderHelperTest, EncryptedDeletionVectorRewriteRejectsMalformedDescriptor) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("encrypted_vector_rewrite");
    IcebergDeleteFileIOContext context(&state);
    TFileScanRangeParams params;
    params.__set_file_type(TFileType::FILE_LOCAL);
    auto file = make_iceberg_deletion_vector(
            std::string(test::AVRO_ENCRYPTION_FIXTURES) + "data.avro", 4, 16);
    file.__set_file_size(std::filesystem::file_size(file.path));
    file.__set_encryption_info(TFileEncryptionInfo {});
    auto options = delete_reader_options(&state, &profile, &params, &context, nullptr);
    DeletionVector rows;
    const auto status = read_iceberg_deletion_vector(file, options, &rows);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("INVALID_DESCRIPTOR"), std::string::npos) << status;
}
TEST(IcebergDeleteFileReaderHelperTest, EncryptedAvroRewriteUsesIndependentKeyAndTrustedLength) {
    const std::string path = std::string(test::AVRO_ENCRYPTION_FIXTURES) + "position.avro";
    for (const bool wrong_key : {false, true}) {
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        RuntimeProfile profile("encrypted_avro_rewrite");
        IcebergDeleteFileIOContext context(&state);
        TFileScanRangeParams params;
        params.__set_file_type(TFileType::FILE_LOCAL);
        TIcebergDeleteFileDesc file;
        file.__set_path(path);
        file.__set_file_format(TFileFormatType::FORMAT_AVRO);
        file.__set_file_size(std::filesystem::file_size(path));
        auto key = test::avro_encryption_key(24, 16, "avro-position");
        if (wrong_key) {
            key.key[0] ^= 1;
        }
        file.__set_encryption_info(key);
        auto options = delete_reader_options(&state, &profile, &params, &context, nullptr);
        options.batch_size = 1;
        CollectPositionDeleteVisitor visitor;
        const auto status = read_iceberg_position_delete_file(file, options, &visitor);
        if (wrong_key) {
            EXPECT_FALSE(status.ok());
            EXPECT_EQ(visitor.total_rows, 0);
        } else {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(visitor.total_rows, 2);
            EXPECT_EQ(visitor.delete_rows["data.avro"], (std::vector<int64_t> {1, 2}));
        }
    }
}

} // namespace doris
