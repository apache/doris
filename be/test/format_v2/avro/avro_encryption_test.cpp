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

#include <filesystem>
#include <fstream>
#include <memory>
#include <vector>

#include "core/block/block.h"
#include "core/field.h"
#include "format/format_common.h"
#include "format_v2/avro/avro_encryption_test_util.h"
#include "format_v2/column_mapper.h"
#include "format_v2/file_reader_factory.h"
#include "runtime/runtime_state.h"
#include "testutil/scoped_temp_dir.h"

namespace doris::format {
namespace {
class AvroEncryptionTest : public testing::Test {
protected:
    Status read(const std::string& path, const std::optional<TFileEncryptionInfo>& key,
                std::vector<int32_t>* ids, std::vector<int64_t>* positions, int64_t begin = 0,
                int64_t length = -1, int64_t trusted_size = -1) {
        FileReadResource resource;
        resource.properties = std::make_shared<io::FileSystemProperties>();
        resource.properties->system_type = TFileType::FILE_LOCAL;
        resource.file.path = path;
        resource.file.file_size = trusted_size < 0
                                          ? cast_set<int64_t>(std::filesystem::file_size(path))
                                          : trusted_size;
        resource.file.range_start_offset = begin;
        resource.file.range_size = length;
        resource.file.is_immutable = true;
        resource.encryption = key;
        std::unique_ptr<FileReader> reader;
        RETURN_IF_ERROR(FileReaderFactory::create(
                FileFormat::AVRO, resource, FileReadSemantics::iceberg(),
                {.io_ctx = io_ctx, .profile = selected_profile, .encrypted_file_cache = &cache}, {},
                {}, &reader));
        RETURN_IF_ERROR(reader->init(&state));
        std::vector<ColumnDefinition> schema;
        RETURN_IF_ERROR(reader->get_schema(&schema));
        Block block;
        auto request = std::make_shared<FileScanRequest>();
        for (size_t index = 0; index < schema.size(); ++index) {
            const auto& field = schema[index];
            const LocalColumnId id(field.file_local_id());
            request->non_predicate_columns.push_back(LocalColumnIndex::top_level(id));
            request->local_positions.emplace(id, LocalIndex(index));
            block.insert({field.type->create_column(), field.type, field.name});
        }
        const auto position = row_position_column_definition();
        request->non_predicate_columns.push_back(
                LocalColumnIndex::top_level(LocalColumnId(ROW_POSITION_COLUMN_ID)));
        request->local_positions.emplace(LocalColumnId(ROW_POSITION_COLUMN_ID),
                                         LocalIndex(schema.size()));
        block.insert({position.type->create_column(), position.type, position.name});
        RETURN_IF_ERROR(reader->open(request));
        reader->set_batch_size(1);
        bool eof = false;
        while (!eof) {
            block.clear_column_data();
            size_t rows = 0;
            RETURN_IF_ERROR(reader->get_block(&block, &rows, &eof));
            for (size_t row = 0; row < rows; ++row) {
                const auto id =
                        cast_set<int32_t>((*block.get_by_position(0).column)[row].get<TYPE_INT>());
                ids->push_back(id);
                positions->push_back((*block.get_by_position(2).column)[row].get<TYPE_BIGINT>());
                const auto payload = block.get_by_position(1).column->get_data_at(row);
                if (payload.size != 384 * 1024 || payload.data[0] != 'A' + id - 1) {
                    return Status::InternalError("SDK fixture payload changed");
                }
            }
        }
        return reader->close();
    }

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile {"encrypted_avro"};
    RuntimeProfile* selected_profile = &profile;
    std::shared_ptr<io::IOContext> io_ctx = std::make_shared<io::IOContext>();
    ShardedKVCache cache {1};
};

TEST_F(AvroEncryptionTest, PlainSdkFixtureRemainsReadable) {
    std::vector<int32_t> ids;
    std::vector<int64_t> positions;
    const auto status = read(std::string(test::AVRO_ENCRYPTION_FIXTURES) + "plain.avro",
                             std::nullopt, &ids, &positions);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(ids, (std::vector<int32_t> {1, 2, 3, 4}));
    EXPECT_EQ(positions, (std::vector<int64_t> {0, 1, 2, 3}));
}

TEST_F(AvroEncryptionTest, SdkEncryptedDataSpansAuthenticatedBlocksAndLogicalSplits) {
    const auto path = std::string(test::AVRO_ENCRYPTION_FIXTURES) + "data.avro";
    const auto key = test::avro_encryption_key(16, 0, "avro-data");
    std::vector<int32_t> ids;
    std::vector<int64_t> positions;
    auto status = read(path, key, &ids, &positions);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(ids, (std::vector<int32_t> {1, 2, 3, 4}));
    EXPECT_EQ(positions, (std::vector<int64_t> {0, 1, 2, 3}));
    ids.clear();
    positions.clear();
    // SDK split offsets address OCF plaintext, while the descriptor retains trusted ciphertext length.
    constexpr int64_t boundary = 1 << 20;
    status = read(path, key, &ids, &positions, 0, boundary);
    ASSERT_TRUE(status.ok()) << status;
    status = read(path, key, &ids, &positions, boundary,
                  cast_set<int64_t>(std::filesystem::file_size(path)) - boundary);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(ids, (std::vector<int32_t> {1, 2, 3, 4}));
    EXPECT_EQ(positions, (std::vector<int64_t> {0, 1, 2, 3}));
}

TEST_F(AvroEncryptionTest, KeysAadTagsAndTrustedLengthCannotBeBypassed) {
    const auto path = std::string(test::AVRO_ENCRYPTION_FIXTURES) + "data.avro";
    auto key = test::avro_encryption_key(16, 0, "avro-data");
    for (const bool change_key : {false, true}) {
        auto wrong = key;
        if (change_key) {
            wrong.key[0] ^= 1;
        } else {
            wrong.aad_prefix += "-wrong";
        }
        std::vector<int32_t> ids;
        std::vector<int64_t> positions;
        const auto status = read(path, wrong, &ids, &positions);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("AGS1_DECRYPTION_FAILED"), std::string::npos) << status;
        EXPECT_TRUE(ids.empty());
    }
    test::ScopedTempDirectory directory("corrupt_encrypted_avro");
    const auto corrupt = (directory.path() / "data.avro").string();
    std::filesystem::copy_file(path, corrupt);
    {
        std::fstream bytes(corrupt, std::ios::binary | std::ios::in | std::ios::out);
        bytes.seekg(-1, std::ios::end);
        char last = 0;
        bytes.get(last);
        last ^= 1;
        bytes.seekp(-1, std::ios::end);
        bytes.put(last);
    }
    std::vector<int32_t> ids;
    std::vector<int64_t> positions;
    auto status = read(corrupt, key, &ids, &positions);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("AGS1_DECRYPTION_FAILED"), std::string::npos) << status;
    ids.clear();
    positions.clear();
    status = read(path, key, &ids, &positions, 0, -1,
                  cast_set<int64_t>(std::filesystem::file_size(path)) - 1);
    EXPECT_FALSE(status.ok());
    // A failed tail may follow authenticated prefix rows; a retry owns a fresh result buffer.
    ids.clear();
    positions.clear();
    status = read(path, key, &ids, &positions);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(ids, (std::vector<int32_t> {1, 2, 3, 4}));
}

TEST_F(AvroEncryptionTest, EncryptedRowsAndSchemaDoNotRequireProfiling) {
    selected_profile = nullptr;
    for (const bool encrypted : {false, true}) {
        const auto path = std::string(test::AVRO_ENCRYPTION_FIXTURES) +
                          (encrypted ? "data.avro" : "plain.avro");
        const auto key = encrypted ? std::optional(test::avro_encryption_key(16, 0, "avro-data"))
                                   : std::nullopt;
        std::vector<int32_t> ids;
        std::vector<int64_t> positions;
        const auto status = read(path, key, &ids, &positions);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(ids, (std::vector<int32_t> {1, 2, 3, 4}));
        EXPECT_EQ(positions, (std::vector<int64_t> {0, 1, 2, 3}));
    }
}

TEST_F(AvroEncryptionTest, StoppedAndCancelledReadsCannotUseAuthenticatedCacheHits) {
    const auto path = std::string(test::AVRO_ENCRYPTION_FIXTURES) + "data.avro";
    const auto key = test::avro_encryption_key(16, 0, "avro-data");
    std::vector<int32_t> ids;
    std::vector<int64_t> positions;
    auto status = read(path, key, &ids, &positions);
    ASSERT_TRUE(status.ok()) << status;
    auto stopped = std::make_shared<std::atomic_bool>(true);
    io_ctx->scan_stop_token = stopped;
    ids.clear();
    positions.clear();
    status = read(path, key, &ids, &positions);
    EXPECT_TRUE(status.is<ErrorCode::END_OF_FILE>()) << status;
    EXPECT_TRUE(ids.empty());
    // Query cancellation keeps its original error even when LIMIT has already requested a stop.
    state.cancel(Status::Cancelled("injected encrypted Avro cancellation"));
    status = read(path, key, &ids, &positions);
    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>()) << status;
    EXPECT_TRUE(ids.empty());
}

TEST_F(AvroEncryptionTest, MalformedAgs1DescriptorsCannotBecomePlaintext) {
    const auto path = std::string(test::AVRO_ENCRYPTION_FIXTURES) + "data.avro";
    for (int failure = 0; failure < 8; ++failure) {
        auto key = test::avro_encryption_key(16, 0, "avro-data");
        switch (failure) {
        case 0:
            key.__isset.version = false;
            break;
        case 1:
            key.__set_version(1);
            break;
        case 2:
            key.__set_version(3);
            break;
        case 3:
            key.__isset.key = false;
            break;
        case 4:
            key.__set_key(std::string(15, 'x'));
            break;
        case 5:
            key.__isset.aad_prefix = false;
            break;
        case 6:
            key.__set_aad_prefix(std::string(65537, 'x'));
            break;
        case 7:
            key.__set_column_keys({{0, std::string(16, 'x')}});
            break;
        }
        std::vector<int32_t> ids;
        std::vector<int64_t> positions;
        const auto status = read(path, key, &ids, &positions);
        EXPECT_NE(status.to_string().find("INVALID_DESCRIPTOR"), std::string::npos) << status;
        EXPECT_TRUE(ids.empty());
    }
}

} // namespace
} // namespace doris::format
