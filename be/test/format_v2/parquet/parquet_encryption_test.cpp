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

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <gtest/gtest.h>
#include <parquet/api/writer.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <parquet/encryption/encryption.h>
#if __has_include(<parquet/encryption/encryption_internal.h>)
#include <parquet/encryption/encryption_internal.h>
#endif
#include <thrift/protocol/TCompactProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <memory>
#include <set>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "exec/partitioner/external/paimon_fixed_bucket_partition_function.h"
#include "exprs/expr_zonemap_filter.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format/format_common.h"
#include "format_v2/parquet/authenticated_footer_cache.h"
#include "format_v2/parquet/parquet_column_schema.h"
#include "format_v2/parquet/parquet_crypto.h"
#include "format_v2/parquet/parquet_file_context.h"
#include "format_v2/parquet/parquet_reader.h"
#include "format_v2/parquet/parquet_statistics.h"
#include "format_v2/parquet/reader/count_column_reader.h"
#include "format_v2/parquet/reader/native_column_reader.h"
#include "gen_cpp/PlanNodes_types.h"
#include "io/file_factory.h"
#include "io/fs/file_meta_cache.h"
#include "io/io_common.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/memory/thread_mem_tracker_mgr.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "storage/index/zone_map/zonemap_eval_context.h"
#include "storage/segment/condition_cache.h"
#include "testutil/mock/mock_slot_ref.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/coding.h"
#include "util/defer_op.h"
#include "util/mem_info.h"
#include "util/thrift_util.h"

namespace doris::format::parquet {
namespace {

const std::string KEY = "synthetic-key123";
const std::string AAD = "synthetic-file-aad";

#if __has_include(<parquet/encryption/encryption_internal.h>)
std::vector<uint8_t> correct_plaintext_ctr_fixture(std::vector<uint8_t> bytes,
                                                   const std::string& key) {
    const uint32_t footer_size = decode_fixed32_le(bytes.data() + bytes.size() - 8);
    const size_t footer_start = bytes.size() - 8 - footer_size;
    tparquet::FileMetaData metadata;
    uint32_t consumed = 0;
    DORIS_CHECK(deserialize_crypto_metadata(std::span(bytes).subspan(footer_start, footer_size),
                                            &consumed, &metadata)
                        .ok());
    const auto aes = metadata.encryption_algorithm.AES_GCM_V1;
    tparquet::AesGcmCtrV1 ctr;
    ctr.__set_aad_file_unique(aes.aad_file_unique);
    ctr.__set_aad_prefix(aes.aad_prefix);
    ctr.__set_supply_aad_prefix(aes.supply_aad_prefix);
    tparquet::EncryptionAlgorithm algorithm;
    algorithm.__set_AES_GCM_CTR_V1(ctr);
    metadata.__set_encryption_algorithm(algorithm);
    ThriftSerializer serializer(true, 1024);
    std::vector<uint8_t> encoded;
    DORIS_CHECK(serializer.serialize(&metadata, &encoded).ok());
    const std::string aad = ::parquet::encryption::CreateFooterAad(AAD + aes.aad_file_unique);
    ::parquet::encryption::AesEncryptor signer(::parquet::ParquetCipher::AES_GCM_V1,
                                               static_cast<int32_t>(key.size()), true, false);
    std::vector<uint8_t> signed_footer(encoded.size() + 28);
    const auto written = signer.Encrypt(
            encoded, {reinterpret_cast<const uint8_t*>(key.data()), key.size()},
            {reinterpret_cast<const uint8_t*>(aad.data()), aad.size()}, signed_footer);
    DORIS_CHECK(written == signed_footer.size());
    bytes.resize(footer_start);
    bytes.insert(bytes.end(), encoded.begin(), encoded.end());
    bytes.insert(bytes.end(), signed_footer.begin(), signed_footer.begin() + 12);
    bytes.insert(bytes.end(), signed_footer.end() - 16, signed_footer.end());
    std::array<uint8_t, 4> length;
    encode_fixed32_le(length.data(), static_cast<uint32_t>(encoded.size() + 28));
    bytes.insert(bytes.end(), length.begin(), length.end());
    bytes.insert(bytes.end(), {'P', 'A', 'R', '1'});
    return bytes;
}

std::vector<uint8_t> encrypted_file(
        bool dictionary = true,
        ::parquet::ParquetDataPageVersion page_version = ::parquet::ParquetDataPageVersion::V1,
        const std::string& key = KEY, bool plaintext_footer = false, int32_t rows_per_group = 4,
        ::parquet::ParquetCipher::type cipher = ::parquet::ParquetCipher::AES_GCM_V1,
        const std::string& column_key = "") {
    auto sink = ::arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto schema = ::parquet::schema::GroupNode::Make(
            "schema", ::parquet::Repetition::REQUIRED,
            {::parquet::schema::PrimitiveNode::Make("id", ::parquet::Repetition::REQUIRED,
                                                    ::parquet::Type::INT32)});
    ::parquet::FileEncryptionProperties::Builder encryption {
            ::arrow::util::SecureString(std::string(key))};
    encryption.aad_prefix(AAD)->disable_aad_prefix_storage()->algorithm(cipher);
    if (plaintext_footer) {
        encryption.set_plaintext_footer();
    }
    if (!column_key.empty()) {
        ::parquet::ColumnEncryptionProperties::Builder column;
        column.key(::arrow::util::SecureString(std::string(column_key)))
                ->key_metadata("synthetic-column-reference");
        encryption.encrypted_columns({{"id", column.build()}});
    }
    ::parquet::WriterProperties::Builder properties;
    properties.encryption(encryption.build())
            ->compression(::parquet::Compression::SNAPPY)
            ->data_page_version(page_version)
            ->enable_write_page_index()
            ->data_pagesize(1)
            ->write_batch_size(1);
    if (dictionary) {
        properties.enable_dictionary();
    } else {
        properties.disable_dictionary();
    }
    auto writer = ::parquet::ParquetFileWriter::Open(
            sink, std::static_pointer_cast<::parquet::schema::GroupNode>(schema),
            properties.build());
    for (int32_t first : {1, 1 + rows_per_group}) {
        auto* group = writer->AppendRowGroup();
        auto* column = static_cast<::parquet::Int32Writer*>(group->NextColumn());
        std::vector<int32_t> values(rows_per_group);
        for (int32_t row = 0; row < rows_per_group; ++row) {
            values[row] = first + row;
        }
        column->WriteBatch(rows_per_group, nullptr, nullptr, values.data());
        group->Close();
    }
    writer->Close();
    auto bytes = sink->Finish().ValueOrDie();
    std::vector<uint8_t> result(bytes->data(), bytes->data() + bytes->size());
    if (plaintext_footer && cipher == ::parquet::ParquetCipher::AES_GCM_CTR_V1) {
        // Arrow 24's writer labels every signed footer GCM even when its pages use CTR. Correct and
        // re-sign this synthetic fixture; the production reader must obey the declared file algorithm.
        result = correct_plaintext_ctr_fixture(std::move(result), key);
    }
    return result;
}

#endif

class EncryptionMemoryReader final : public io::FileReader {
public:
    explicit EncryptionMemoryReader(std::vector<uint8_t> bytes) : _bytes(std::move(bytes)) {}
    Status close() override {
        _closed = true;
        return Status::OK();
    }
    const io::Path& path() const override { return _path; }
    size_t size() const override { return _bytes.size(); }
    bool closed() const override { return _closed; }
    int64_t mtime() const override { return 1; }
    [[maybe_unused]] size_t read_count() const { return _read_count; }
    [[maybe_unused]] size_t max_read_size() const { return _max_read_size; }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext*) override {
        if (offset > _bytes.size() || result.size > _bytes.size() - offset) {
            return Status::IOError("Synthetic encryption fixture read exceeds file");
        }
        ++_read_count;
        _max_read_size = std::max(_max_read_size, result.size);
        memcpy(result.data, _bytes.data() + offset, result.size);
        *bytes_read = result.size;
        return Status::OK();
    }

private:
    std::vector<uint8_t> _bytes;
    io::Path _path {"synthetic-encrypted.parquet"};
    bool _closed = false;
    size_t _read_count = 0;
    size_t _max_read_size = 0;
};

std::vector<uint8_t> java_fixture(const std::string& name = "iceberg_java.parquet") {
    const char* root = std::getenv("ROOT");
    DORIS_CHECK(root != nullptr);
    std::ifstream input(
            std::string(root) + "/be/test/format_v2/parquet/test_data/encryption/" + name,
            std::ios::binary);
    DORIS_CHECK(input.good());
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

TFileEncryptionInfo parameters(const std::string& key = KEY, const std::string& aad = AAD) {
    TFileEncryptionInfo info;
    info.__set_version(1);
    info.__set_key(key);
    info.__set_aad_prefix(aad);
    return info;
}

void expect_cache_counters(const ParquetColumnReaderProfile& counters, bool enabled, int repeat) {
    if (!enabled) {
        EXPECT_EQ(counters.page_cache_write_count->value(), 0);
        EXPECT_EQ(counters.page_cache_hit_count->value(), 0);
    } else if (repeat == 0) {
        EXPECT_GT(counters.page_cache_write_count->value(), 0);
    } else {
        EXPECT_GT(counters.page_cache_hit_count->value(), 0);
    }
}

void verify_explicit_cache_policy(const io::FileReaderSPtr& file,
                                  const NativeParquetMetadata* metadata,
                                  const ParquetColumnSchema& schema, RuntimeState* state,
                                  bool enabled, const std::string& cache_key) {
    const std::unordered_map<int, tparquet::OffsetIndex> indexes;
    const auto rows = metadata->to_thrift().row_groups[0].num_rows;
    for (int repeat : {0, 1}) {
        RuntimeProfile profile("native_cache_policy");
        ParquetColumnReaderProfile counters;
        counters.page_cache_write_count = profile.add_counter("Writes", TUnit::UNIT);
        counters.page_cache_hit_count = profile.add_counter("Hits", TUnit::UNIT);
        std::unique_ptr<ParquetColumnReader> reader;
        ASSERT_TRUE(NativeColumnReader::create(schema, nullptr, file, metadata, 0, {{0, rows}},
                                               indexes, nullptr, std::nullopt, nullptr, state,
                                               enabled, cache_key, false, counters, &reader)
                            .ok());
        auto output = reader->type()->create_column();
        int64_t read = 0;
        ASSERT_TRUE(reader->read(rows, output, &read).ok());
        ASSERT_EQ(read, rows);
        for (int64_t row = 0; row < rows; ++row) {
            EXPECT_EQ((*output)[row].get<TYPE_INT>(), row + 1);
        }
        reader->flush_profile();
        expect_cache_counters(counters, enabled, repeat);
    }
}

TEST(ParquetColumnReaderContextTest, ExplicitCachePolicyOverridesRuntimeOptions) {
    test::ScopedTempDirectory cache_identity("native-context-cache");
    auto file =
            std::make_shared<EncryptionMemoryReader>(java_fixture("iceberg_java_plain.parquet"));
    ParquetFileContext context;
    io::FileDescription description;
    ASSERT_TRUE(context.open(file, nullptr, false, description).ok());
    std::vector<std::unique_ptr<ParquetColumnSchema>> schema;
    ASSERT_TRUE(build_parquet_column_schema(context.native_metadata->schema(), &schema).ok());
    TQueryOptions disabled_options;
    disabled_options.__set_enable_parquet_file_page_cache(false);
    RuntimeState disabled_state {disabled_options, TQueryGlobals()};
    TQueryOptions enabled_options;
    enabled_options.__set_enable_parquet_file_page_cache(true);
    RuntimeState enabled_state {enabled_options, TQueryGlobals()};
    for (bool enabled : {false, true}) {
        SCOPED_TRACE(enabled);
        const auto key = (cache_identity.path() / std::to_string(enabled)).string();
        verify_explicit_cache_policy(file, context.native_metadata, *schema[0], nullptr, enabled,
                                     key + "-no-state");
        verify_explicit_cache_policy(file, context.native_metadata, *schema[0], &disabled_state,
                                     enabled, key + "-session-off");
        verify_explicit_cache_policy(file, context.native_metadata, *schema[0], &enabled_state,
                                     enabled, key + "-session-on");
    }
    ASSERT_TRUE(context.close().ok());
}

TEST(ParquetEncryptionTest, EncryptedFooterWithoutKeyHasExplicitFailure) {
    auto file = std::make_shared<EncryptionMemoryReader>(java_fixture());
    ParquetFileContext context;
    io::FileDescription description;
    auto status = context.open(file, nullptr, false, description);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("[MISSING_KEY]"), std::string::npos) << status;
}

TEST(ParquetEncryptionTest, AcceptsOnlyAuthenticatedZeroPaddingAfterMetadata) {
    EXPECT_TRUE(validate_crypto_metadata_padding(std::vector<uint8_t> {1, 0, 0}, 1).ok());
    EXPECT_TRUE(validate_crypto_metadata_padding(std::vector<uint8_t> {1}, 1).ok());
    EXPECT_FALSE(validate_crypto_metadata_padding(std::vector<uint8_t> {1, 0, 2}, 1).ok());
}

TEST(ParquetEncryptionTest, RejectsAmplifiedNativeContainersBeforeResize) {
    using namespace apache::thrift::protocol;
    auto transport = std::make_shared<apache::thrift::transport::TMemoryBuffer>();
    TCompactProtocol writer(transport);
    writer.writeStructBegin("FileMetaData");
    writer.writeFieldBegin("version", T_I32, 1);
    writer.writeI32(1);
    writer.writeFieldEnd();
    writer.writeFieldBegin("schema", T_LIST, 2);
    writer.writeListBegin(T_STRUCT, 65537);
    for (int i = 0; i < 65537; ++i) {
        writer.writeStructBegin("SchemaElement");
        writer.writeFieldStop();
        writer.writeStructEnd();
    }
    writer.writeListEnd();
    writer.writeFieldEnd();
    writer.writeFieldStop();
    writer.writeStructEnd();
    uint8_t* bytes = nullptr;
    uint32_t size = 0;
    transport->getBuffer(&bytes, &size);
    EXPECT_LT(size, 100000);
    tparquet::FileMetaData parsed;
    uint32_t consumed = 0;
    auto status = deserialize_crypto_metadata(std::span(bytes, size), &consumed, &parsed);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(parsed.schema.empty());
}

TEST(ParquetEncryptionTest, NativeContainerBudgetDoesNotTrustWireElementTypes) {
    using namespace apache::thrift::protocol;
    constexpr uint32_t values_per_container = 4096;
    for (const auto container_type : {T_LIST, T_SET, T_MAP}) {
        SCOPED_TRACE(container_type);
        const size_t elements_per_entry = container_type == T_MAP ? 2 : 1;
        const size_t container_count =
                MAX_ENCRYPTED_PARQUET_MODULE_BYTES / (values_per_container * elements_per_entry *
                                                      sizeof(tparquet::ColumnChunk)) +
                1;
        auto transport = std::make_shared<apache::thrift::transport::TMemoryBuffer>();
        TCompactProtocol writer(transport);
        writer.writeStructBegin("FileMetaData");
        writer.writeFieldBegin("version", T_I32, 1);
        writer.writeI32(1);
        writer.writeFieldEnd();
        writer.writeFieldBegin("schema", T_LIST, 2);
        writer.writeListBegin(T_STRUCT, 0);
        writer.writeListEnd();
        writer.writeFieldEnd();
        writer.writeFieldBegin("num_rows", T_I64, 3);
        writer.writeI64(0);
        writer.writeFieldEnd();
        writer.writeFieldBegin("row_groups", T_LIST, 4);
        writer.writeListBegin(T_STRUCT, 0);
        writer.writeListEnd();
        writer.writeFieldEnd();
        // Skippable fields exercise cumulative accounting without allocating large native vectors.
        // Generated readers can resize struct vectors regardless of the advertised element type.
        for (size_t field = 0; field < container_count; ++field) {
            writer.writeFieldBegin("unknown", container_type, static_cast<int16_t>(100 + field));
            if (container_type == T_LIST) {
                writer.writeListBegin(T_BYTE, values_per_container);
            } else if (container_type == T_SET) {
                writer.writeSetBegin(T_BYTE, values_per_container);
            } else {
                writer.writeMapBegin(T_BYTE, T_BYTE, values_per_container);
            }
            for (uint32_t value = 0; value < values_per_container; ++value) {
                writer.writeByte(0);
                if (container_type == T_MAP) {
                    writer.writeByte(0);
                }
            }
            if (container_type == T_LIST) {
                writer.writeListEnd();
            } else if (container_type == T_SET) {
                writer.writeSetEnd();
            } else {
                writer.writeMapEnd();
            }
            writer.writeFieldEnd();
        }
        writer.writeFieldStop();
        writer.writeStructEnd();
        uint8_t* bytes = nullptr;
        uint32_t size = 0;
        transport->getBuffer(&bytes, &size);
        ASSERT_LT(size, 1 << 20);
        tparquet::FileMetaData parsed;
        uint32_t consumed = 0;
        auto status = deserialize_crypto_metadata(std::span(bytes, size), &consumed, &parsed);
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(consumed, 0);
    }
}

TEST(ParquetEncryptionTest, IndexContainerBudgetDoesNotTrustWireElementTypes) {
    using namespace apache::thrift::protocol;
    constexpr uint32_t values_per_container = 4096;
    const size_t container_count =
            MAX_ENCRYPTED_PARQUET_MODULE_BYTES /
                    (values_per_container * std::max(sizeof(std::string), sizeof(int64_t))) +
            1;
    auto transport = std::make_shared<apache::thrift::transport::TMemoryBuffer>();
    TCompactProtocol writer(transport);
    writer.writeStructBegin("ColumnIndex");
    writer.writeFieldBegin("null_pages", T_LIST, 1);
    writer.writeListBegin(T_BOOL, 0);
    writer.writeListEnd();
    writer.writeFieldEnd();
    writer.writeFieldBegin("max_values", T_LIST, 3);
    writer.writeListBegin(T_STRING, 0);
    writer.writeListEnd();
    writer.writeFieldEnd();
    writer.writeFieldBegin("boundary_order", T_I32, 4);
    writer.writeI32(tparquet::BoundaryOrder::UNORDERED);
    writer.writeFieldEnd();
    // Generated code still resizes vector<string> for a BYTE-advertised min_values field.
    // Repeated fields exceed the cumulative native budget but fit a wire-type-based budget.
    for (size_t field = 0; field < container_count; ++field) {
        writer.writeFieldBegin("min_values", T_LIST, 2);
        writer.writeListBegin(T_BYTE, values_per_container);
        for (uint32_t value = 0; value < values_per_container; ++value) {
            writer.writeByte(0);
        }
        writer.writeListEnd();
        writer.writeFieldEnd();
    }
    writer.writeFieldStop();
    writer.writeStructEnd();
    uint8_t* bytes = nullptr;
    uint32_t size = 0;
    transport->getBuffer(&bytes, &size);
    ASSERT_LT(size, 4 << 20);
    tparquet::ColumnIndex parsed;
    uint32_t consumed = 0;
    const auto status = deserialize_crypto_metadata(std::span(bytes, size), &consumed, &parsed);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(consumed, 0);
    // Generated code clears the vector before reading the next list header; rejection precedes resize.
    EXPECT_TRUE(parsed.min_values.empty());
}

TEST(ParquetEncryptionTest, UnknownIndexFieldsDoNotPoisonHistogramAccounting) {
    using namespace apache::thrift::protocol;
    constexpr uint32_t pages = 30000;
    constexpr uint32_t bins_per_page = 101;
    auto transport = std::make_shared<apache::thrift::transport::TMemoryBuffer>();
    TCompactProtocol writer(transport);
    writer.writeStructBegin("ColumnIndex");
    // Forward-compatible unknown metadata enters Thrift's nonvirtual template skip path.
    writer.writeFieldBegin("future", T_STRUCT, 100);
    writer.writeStructBegin("FutureMetadata");
    writer.writeFieldBegin("nested", T_LIST, 7);
    writer.writeListBegin(T_BYTE, 1);
    writer.writeByte(0);
    writer.writeListEnd();
    writer.writeFieldEnd();
    writer.writeFieldStop();
    writer.writeStructEnd();
    writer.writeFieldEnd();
    writer.writeFieldBegin("null_pages", T_LIST, 1);
    writer.writeListBegin(T_BOOL, pages);
    for (uint32_t page = 0; page < pages; ++page) {
        writer.writeBool(false);
    }
    writer.writeListEnd();
    writer.writeFieldEnd();
    for (int16_t field : {2, 3}) {
        writer.writeFieldBegin("bounds", T_LIST, field);
        writer.writeListBegin(T_STRING, pages);
        for (uint32_t page = 0; page < pages; ++page) {
            writer.writeBinary(std::string(4, '\0'));
        }
        writer.writeListEnd();
        writer.writeFieldEnd();
    }
    writer.writeFieldBegin("boundary_order", T_I32, 4);
    writer.writeI32(tparquet::BoundaryOrder::UNORDERED);
    writer.writeFieldEnd();
    writer.writeFieldBegin("definition_level_histograms", T_LIST, 7);
    writer.writeListBegin(T_I64, pages * bins_per_page);
    for (uint32_t bin = 0; bin < pages * bins_per_page; ++bin) {
        writer.writeI64(bin % bins_per_page == bins_per_page - 1 ? 1 : 0);
    }
    writer.writeListEnd();
    writer.writeFieldEnd();
    writer.writeFieldStop();
    writer.writeStructEnd();
    uint8_t* bytes = nullptr;
    uint32_t size = 0;
    transport->getBuffer(&bytes, &size);
    tparquet::ColumnIndex parsed;
    uint32_t consumed = 0;
    const auto status = deserialize_crypto_metadata(std::span(bytes, size), &consumed, &parsed);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(consumed, size);
    EXPECT_EQ(parsed.min_values.size(), pages);
    EXPECT_EQ(parsed.definition_level_histograms.size(), pages * bins_per_page);
}

tparquet::FileCryptoMetaData crypto_metadata() {
    tparquet::AesGcmV1 aes;
    aes.__set_aad_file_unique("12345678");
    aes.__set_supply_aad_prefix(true);
    tparquet::EncryptionAlgorithm algorithm;
    algorithm.__set_AES_GCM_V1(aes);
    tparquet::FileCryptoMetaData metadata;
    metadata.__set_encryption_algorithm(algorithm);
    return metadata;
}

TEST(ParquetEncryptionTest, DescriptorFieldsAreValidatedBeforeCryptoSetup) {
    const auto metadata = crypto_metadata();
    for (int failure = 0; failure < 6; ++failure) {
        auto info = parameters();
        switch (failure) {
        case 0:
            info.__isset.version = false;
            break;
        case 1:
            info.version = 9;
            break;
        case 2:
            info.__isset.key = false;
            break;
        case 3:
            info.key.resize(33);
            break;
        case 4:
            info.__isset.aad_prefix = false;
            break;
        case 5:
            info.aad_prefix.resize(65537);
            break;
        }
        std::shared_ptr<ParquetFileCrypto> crypto;
        auto status = ParquetFileCrypto::create(info, metadata, &crypto);
        EXPECT_NE(status.to_string().find("[INVALID_DESCRIPTOR]"), std::string::npos) << status;
        EXPECT_EQ(crypto, nullptr);
    }
}

TEST(ParquetEncryptionTest, CipherAndFileAadPoliciesRejectUnsupportedMetadata) {
    for (int failure = 0; failure < 5; ++failure) {
        auto metadata = crypto_metadata();
        auto info = parameters();
        const char* expected = "[INVALID_FILE_AAD]";
        switch (failure) {
        case 0:
            metadata.encryption_algorithm.__isset.AES_GCM_V1 = false;
            expected = "[UNSUPPORTED_CIPHER]";
            break;
        case 1:
            metadata.encryption_algorithm.__set_AES_GCM_CTR_V1(tparquet::AesGcmCtrV1());
            expected = "[UNSUPPORTED_CIPHER]";
            break;
        case 2:
            metadata.encryption_algorithm.AES_GCM_V1.__isset.aad_file_unique = false;
            break;
        case 3:
            metadata.encryption_algorithm.AES_GCM_V1.aad_file_unique.resize(7);
            break;
        case 4:
            info.aad_prefix.clear();
            expected = "[MISSING_AAD]";
            break;
        }
        std::shared_ptr<ParquetFileCrypto> crypto;
        auto status = ParquetFileCrypto::create(info, metadata, &crypto);
        EXPECT_NE(status.to_string().find(expected), std::string::npos) << status;
        EXPECT_EQ(crypto, nullptr);
    }
}

TEST(ParquetEncryptionTest, StoredAndExternalAadPrefixesCannotDisagree) {
    auto metadata = crypto_metadata();
    metadata.encryption_algorithm.AES_GCM_V1.__set_aad_prefix("different-file-aad");
    std::shared_ptr<ParquetFileCrypto> crypto;
    auto status = ParquetFileCrypto::create(parameters(), metadata, &crypto);
    EXPECT_NE(status.to_string().find("[AAD_MISMATCH]"), std::string::npos) << status;
    metadata.encryption_algorithm.AES_GCM_V1.__set_aad_prefix("");
    metadata.encryption_algorithm.AES_GCM_V1.__set_supply_aad_prefix(false);
    status = ParquetFileCrypto::create(parameters(), metadata, &crypto);
    EXPECT_NE(status.to_string().find("[AAD_MISMATCH]"), std::string::npos) << status;
}

TEST(ParquetEncryptionTest, PlaintextFilesRejectEncryptionParameters) {
    auto bytes = java_fixture("iceberg_java_plain.parquet");
    auto info = parameters();
    ParquetFileContext context;
    io::FileDescription description;
    auto status = context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, true,
                               description, false, false, &info);
    EXPECT_NE(status.to_string().find("[ENCRYPTED_FOOTER_REQUIRED]"), std::string::npos) << status;
    ParquetFileContext plain;
    ASSERT_TRUE(
            plain.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, true, description)
                    .ok());
    EXPECT_EQ(plain.native_metadata->to_thrift().num_rows, 8);
    EXPECT_EQ(plain.native_metadata->encryption(), nullptr);
    ASSERT_TRUE(plain.close().ok());
}

TEST(ParquetEncryptionTest, SeparateColumnKeysAndOrdinalBoundsAreRejected) {
    tparquet::ColumnChunk column;
    EXPECT_TRUE(ParquetFileCrypto::validate_column(column, 0, 0).ok());
    tparquet::ColumnCryptoMetaData crypto;
    crypto.__set_ENCRYPTION_WITH_FOOTER_KEY(tparquet::EncryptionWithFooterKey());
    column.__set_crypto_metadata(crypto);
    EXPECT_TRUE(ParquetFileCrypto::validate_column(column, 32767, 32767).ok());
    for (auto [row, col] :
         std::vector<std::pair<int, int>> {{-1, 0}, {0, -1}, {32768, 0}, {0, 32768}}) {
        auto status = ParquetFileCrypto::validate_column(column, row, col);
        EXPECT_NE(status.to_string().find("[ORDINAL_OUT_OF_RANGE]"), std::string::npos) << status;
    }
    column.crypto_metadata.__set_ENCRYPTION_WITH_COLUMN_KEY(tparquet::EncryptionWithColumnKey());
    auto status = ParquetFileCrypto::validate_column(column, 0, 0);
    EXPECT_NE(status.to_string().find("[INVALID_COLUMN_METADATA]"), std::string::npos) << status;
    column.__isset.crypto_metadata = false;
    column.__set_encrypted_column_metadata("opaque-encrypted-column-metadata");
    status = ParquetFileCrypto::validate_column(column, 0, 0);
    EXPECT_NE(status.to_string().find("[INVALID_COLUMN_METADATA]"), std::string::npos) << status;
}

TEST(ParquetEncryptionTest, OversizedFooterLengthIsRejectedBeforeAnAdditionalRead) {
    auto bytes = java_fixture();
    std::fill(bytes.end() - 8, bytes.end() - 4, 0xff);
    auto file = std::make_shared<EncryptionMemoryReader>(std::move(bytes));
    auto info = parameters();
    ParquetFileContext context;
    io::FileDescription description;
    EXPECT_FALSE(context.open(file, nullptr, false, description, false, false, &info).ok());
    EXPECT_EQ(file->read_count(), 1);
}

#if __has_include(<parquet/encryption/encryption_internal.h>)
std::vector<uint8_t> encrypted_scratch_file(::parquet::ParquetDataPageVersion version,
                                            ::parquet::Compression::type compression,
                                            const std::string& large, int small_rows) {
    auto sink = ::arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto schema = ::parquet::schema::GroupNode::Make(
            "schema", ::parquet::Repetition::REQUIRED,
            {::parquet::schema::PrimitiveNode::Make("value", ::parquet::Repetition::OPTIONAL,
                                                    ::parquet::Type::BYTE_ARRAY)});
    ::parquet::FileEncryptionProperties::Builder encryption {
            ::arrow::util::SecureString(std::string(KEY))};
    encryption.aad_prefix(AAD)->disable_aad_prefix_storage();
    ::parquet::WriterProperties::Builder properties;
    properties.encryption(encryption.build())
            ->compression(compression)
            ->data_page_version(version)
            ->disable_dictionary()
            ->data_pagesize(4096)
            ->write_batch_size(2);
    auto writer = ::parquet::ParquetFileWriter::Open(
            sink, std::static_pointer_cast<::parquet::schema::GroupNode>(schema),
            properties.build());
    auto* group = writer->AppendRowGroup();
    auto* column = static_cast<::parquet::ByteArrayWriter*>(group->NextColumn());
    const std::string first_small(256, 'a');
    const ::parquet::ByteArray first_values[] = {
            {static_cast<uint32_t>(large.size()), reinterpret_cast<const uint8_t*>(large.data())},
            {static_cast<uint32_t>(first_small.size()),
             reinterpret_cast<const uint8_t*>(first_small.data())}};
    const int16_t first_levels[] = {1, 1};
    column->WriteBatch(2, first_levels, nullptr, first_values);
    for (int row = 1; row < small_rows; ++row) {
        const std::string small(256, static_cast<char>('a' + row % 26));
        const ::parquet::ByteArray value(small.size(),
                                         reinterpret_cast<const uint8_t*>(small.data()));
        const int16_t defined = row % 5 == 4 ? 0 : 1;
        column->WriteBatch(1, &defined, nullptr, &value);
    }
    group->Close();
    writer->Close();
    auto bytes = sink->Finish().ValueOrDie();
    return {bytes->data(), bytes->data() + bytes->size()};
}

// Assertion macros expand the page-lifetime checks into many branches.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
void verify_decrypted_page_scratch(::parquet::ParquetDataPageVersion version,
                                   ::parquet::Compression::type compression,
                                   const std::string& large) {
    const size_t large_bytes = large.size();
    constexpr size_t retained_limit = 4UL << 20;
    constexpr int small_rows = 64;
    auto file = std::make_shared<EncryptionMemoryReader>(
            encrypted_scratch_file(version, compression, large, small_rows));
    ParquetFileContext context;
    io::FileDescription description;
    const auto info = parameters();
    ASSERT_TRUE(context.open(file, nullptr, false, description, false, false, &info).ok());
    auto field = *context.native_metadata->schema().get_column(0);
    const auto& chunk = context.native_metadata->to_thrift().row_groups[0].columns[0];
    std::shared_ptr<ParquetColumnCrypto> crypto;
    ASSERT_TRUE(context.native_metadata->encryption()->column_crypto(chunk, 0, 0, &crypto).ok());
    const auto ranges = segment_v2::RowRanges::create_single(0, small_rows + 1);
    native::ScalarColumnReader<false, false> reader(ranges, small_rows + 1, chunk, nullptr, nullptr,
                                                    nullptr);
    ASSERT_TRUE(reader.init(file, &field, {}, std::move(crypto)).ok());
    const auto& page_reader = *reader._chunk_reader->_page_reader;
    native::FilterMap filter;
    ASSERT_TRUE(filter.init(nullptr, 1, false).ok());
    for (int row = -1; row < small_rows; ++row) {
        ColumnPtr output = field.data_type->create_column();
        size_t read = 0;
        bool eof = false;
        auto status = reader.read_column_data(output, field.data_type, nullptr, filter, 1, &read,
                                              &eof, false);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(read, 1);
        ASSERT_EQ(output->size(), 1);
        if (row == -1) {
            EXPECT_EQ((*output)[0].get<TYPE_VARBINARY>().str(), large);
            EXPECT_EQ(page_reader.active_scratch_bytes(), page_reader._decrypted_page.size());
            // The next value still uses the large page; active bytes must prevent idle probes
            // from scheduling a release that would defeat steady-state page reuse.
            for (int probe = 0; probe < 3; ++probe) {
                reader.release_batch_scratch(retained_limit);
            }
            EXPECT_GE(reader.retained_batch_scratch_bytes_for_test(), large_bytes);
        } else if (row % 5 == 4) {
            EXPECT_TRUE((*output)[0].is_null());
        } else {
            EXPECT_EQ((*output)[0].get<TYPE_VARBINARY>().str(),
                      std::string(256, static_cast<char>('a' + row % 26)));
        }
        if (row == 0) {
            // Retiring a page must not force value-initialization of its reusable bytes next time.
            EXPECT_GE(page_reader._decrypted_page.size(), large_bytes);
            EXPECT_EQ(page_reader.active_scratch_bytes(), 0);
        }
        if (row >= 0 && row <= 2) {
            reader.release_batch_scratch(retained_limit);
            // V2 levels and uncompressed values still borrow this small page after the third
            // idle probe; the old large capacity can be freed only when this page is exhausted.
            EXPECT_GE(reader.retained_batch_scratch_bytes_for_test(), large_bytes);
        }
    }
    EXPECT_LE(reader.retained_batch_scratch_bytes_for_test(), retained_limit);
    if (compression == ::parquet::Compression::SNAPPY) {
        EXPECT_GT(reader.column_statistics().decompress_cnt, 0);
    }
    ASSERT_TRUE(context.close().ok());
}

TEST(ParquetEncryptionTest, DecryptedPageScratchFollowsScalarReclamation) {
    std::string large(32UL << 20, '\0');
    uint32_t state = 0x12345678;
    for (char& value : large) {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        value = static_cast<char>(state);
    }
    // Keep the compressed body large as well, so both codecs exercise decrypted capacity.
    for (auto version :
         {::parquet::ParquetDataPageVersion::V1, ::parquet::ParquetDataPageVersion::V2}) {
        for (auto compression :
             {::parquet::Compression::UNCOMPRESSED, ::parquet::Compression::SNAPPY}) {
            SCOPED_TRACE(testing::Message() << static_cast<int>(version) << "/" << compression);
            verify_decrypted_page_scratch(version, compression, large);
        }
    }
}

Status native_rows(const std::vector<uint8_t>& bytes, const TFileEncryptionInfo& info,
                   std::vector<std::vector<Field>>* rows) {
    auto file = std::make_shared<EncryptionMemoryReader>(bytes);
    ParquetFileContext context;
    io::FileDescription description;
    description.is_immutable = true;
    RETURN_IF_ERROR(context.open(file, nullptr, true, description, false, false, &info));
    EXPECT_FALSE(context.native_page_cache_enabled);
    EXPECT_EQ(context.native_footer_cache_hits, 0);
    std::vector<std::unique_ptr<ParquetColumnSchema>> schema;
    RETURN_IF_ERROR(build_parquet_column_schema(context.native_metadata->schema(), &schema));
    rows->resize(schema.size());
    const auto& groups = context.native_metadata->to_thrift().row_groups;
    for (int group = 0; std::cmp_less(group, groups.size()); ++group) {
        for (size_t column = 0; column < schema.size(); ++column) {
            std::unique_ptr<ParquetColumnReader> reader;
            RETURN_IF_ERROR(NativeColumnReader::create(
                    *schema[column], nullptr, file, context.native_metadata, group,
                    {{0, groups[group].num_rows}}, {}, nullptr, std::nullopt, nullptr, nullptr,
                    true, "synthetic-cache-key", true, {}, &reader));
            auto output = reader->type()->create_column();
            int64_t offset = 0;
            while (offset < groups[group].num_rows) {
                int64_t read = 0;
                int64_t requested =
                        std::min<int64_t>(offset == 0 ? 1 : 3, groups[group].num_rows - offset);
                RETURN_IF_ERROR(reader->read(requested, output, &read));
                if (read != requested) {
                    return Status::Corruption(
                            "Synthetic native reader returned an incomplete batch");
                }
                offset += read;
            }
            for (size_t row = 0; row < output->size(); ++row) {
                (*rows)[column].push_back((*output)[row]);
            }
        }
    }
    return context.close();
}

bool equal_reference(const Field& value, const std::shared_ptr<::arrow::Scalar>& reference) {
    if (!reference->is_valid) {
        return value.is_null();
    }
    if (value.is_null()) {
        return false;
    }
    switch (reference->type->id()) {
    case ::arrow::Type::INT32:
        return value.get<TYPE_INT>() == static_cast<const ::arrow::Int32Scalar&>(*reference).value;
    case ::arrow::Type::STRING:
        return value.get<TYPE_STRING>() ==
               static_cast<const ::arrow::StringScalar&>(*reference).view();
    case ::arrow::Type::LIST: {
        const auto& items = value.get<TYPE_ARRAY>();
        const auto& expected = static_cast<const ::arrow::ListScalar&>(*reference).value;
        if (std::cmp_not_equal(items.size(), expected->length())) {
            return false;
        }
        for (size_t i = 0; i < items.size(); ++i) {
            if (!equal_reference(items[i], expected->GetScalar(i).ValueOrDie())) {
                return false;
            }
        }
        return true;
    }
    case ::arrow::Type::STRUCT: {
        const auto& fields = value.get<TYPE_STRUCT>();
        const auto& expected = static_cast<const ::arrow::StructScalar&>(*reference).value;
        if (fields.size() != expected.size()) {
            return false;
        }
        for (size_t i = 0; i < fields.size(); ++i) {
            if (!equal_reference(fields[i], expected[i])) {
                return false;
            }
        }
        return true;
    }
    default:
        ADD_FAILURE() << "Unsupported reference fixture type";
        return false;
    }
}

// Assertion macros inflate complexity in this small encoding/page-version/shape matrix.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST(ParquetEncryptionTest, EncryptedNestedPageVersionsPreserveNullAndEmptyShapes) {
    for (bool dictionary : {false, true}) {
        for (auto version :
             {::parquet::ParquetDataPageVersion::V1, ::parquet::ParquetDataPageVersion::V2}) {
            auto values = std::make_shared<::arrow::Int32Builder>();
            ::arrow::ListBuilder lists(::arrow::default_memory_pool(), values);
            for (int id = 1; id <= 8; ++id) {
                int shape = (id - 1) % 4;
                if (shape == 1) {
                    ASSERT_TRUE(lists.AppendNull().ok());
                } else {
                    ASSERT_TRUE(lists.Append().ok());
                    if (shape == 0) {
                        ASSERT_TRUE(values->Append(id).ok());
                        ASSERT_TRUE(values->Append(id + 1).ok());
                    } else if (shape == 3) {
                        ASSERT_TRUE(values->AppendNull().ok());
                        ASSERT_TRUE(values->Append(id).ok());
                    }
                }
            }
            auto array = lists.Finish().ValueOrDie();
            auto table = ::arrow::Table::Make(
                    ::arrow::schema({::arrow::field("items", array->type())}), {array});
            auto sink = ::arrow::io::BufferOutputStream::Create().ValueOrDie();
            ::parquet::FileEncryptionProperties::Builder encryption {
                    ::arrow::util::SecureString(std::string(KEY))};
            encryption.aad_prefix(AAD)->disable_aad_prefix_storage();
            ::parquet::WriterProperties::Builder properties;
            properties.encryption(encryption.build())
                    ->data_page_version(version)
                    ->compression(::parquet::Compression::SNAPPY)
                    ->data_pagesize(1)
                    ->write_batch_size(1);
            if (!dictionary) {
                properties.disable_dictionary();
            }
            ASSERT_TRUE(::parquet::arrow::WriteTable(*table, ::arrow::default_memory_pool(), sink,
                                                     4, properties.build())
                                .ok());
            auto buffer = sink->Finish().ValueOrDie();
            std::vector<uint8_t> bytes(buffer->data(), buffer->data() + buffer->size());
            std::vector<std::vector<Field>> rows;
            auto status = native_rows(bytes, parameters(), &rows);
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(rows.size(), 1);
            ASSERT_EQ(rows[0].size(), 8);
            for (int row = 0; row < 8; ++row) {
                EXPECT_TRUE(equal_reference(rows[0][row], array->GetScalar(row).ValueOrDie()));
            }
        }
    }
}

// Compare both readers for every cipher/footer pair; assertion macros inflate the matrix complexity.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST(ParquetEncryptionTest, PlaintextFooterAndCtrReadThroughNativePages) {
    for (bool plaintext_footer : {false, true}) {
        for (auto cipher :
             {::parquet::ParquetCipher::AES_GCM_V1, ::parquet::ParquetCipher::AES_GCM_CTR_V1}) {
            SCOPED_TRACE(::testing::Message()
                         << "plaintext=" << plaintext_footer << " cipher=" << cipher);
            auto bytes = encrypted_file(true, ::parquet::ParquetDataPageVersion::V2, KEY,
                                        plaintext_footer, 4, cipher);
            ::parquet::FileDecryptionProperties::Builder decryption;
            decryption.footer_key(::arrow::util::SecureString(std::string(KEY)))->aad_prefix(AAD);
            ::parquet::ReaderProperties reader_properties;
            reader_properties.file_decryption_properties(decryption.build());
            ::parquet::arrow::FileReaderBuilder reference_builder;
            ASSERT_TRUE(reference_builder
                                .Open(std::make_shared<::arrow::io::BufferReader>(
                                              ::arrow::Buffer::Wrap(bytes)),
                                      reader_properties)
                                .ok());
            auto reference = reference_builder.Build().ValueOrDie()->ReadTable();
            ASSERT_TRUE(reference.ok()) << reference.status();
            ASSERT_EQ(reference.ValueOrDie()->num_rows(), 8);
            std::vector<std::vector<Field>> rows;
            const auto status = native_rows(bytes, parameters(), &rows);
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(rows.size(), 1);
            ASSERT_EQ(rows[0].size(), 8);
            for (int row = 0; row < 8; ++row) {
                EXPECT_EQ(rows[0][row].get<TYPE_INT>(), row + 1);
            }
        }
    }
}

// This matrix crosses independent key lengths, algorithms and footer modes.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST(ParquetEncryptionTest,
     IndependentColumnKeysAuthenticateEveryRowGroupAndNeverUseCachedPlaintext) {
    for (bool plaintext : {false, true}) {
        for (auto cipher :
             {::parquet::ParquetCipher::AES_GCM_V1, ::parquet::ParquetCipher::AES_GCM_CTR_V1}) {
            for (size_t length : {16, 24, 32}) {
                SCOPED_TRACE(::testing::Message()
                             << plaintext << " cipher=" << cipher << " key=" << length);
                const std::string column_key(length, 'c');
                auto bytes = encrypted_file(false, ::parquet::ParquetDataPageVersion::V1, KEY,
                                            plaintext, 4, cipher, column_key);
                auto info = parameters();
                info.__set_version(2);
                info.__set_column_keys({{0, column_key}, {1 << 16, column_key}});
                std::vector<std::vector<Field>> rows;
                const auto status = native_rows(bytes, info, &rows);
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_EQ(rows.size(), 1);
                ASSERT_EQ(rows[0].size(), 8);
                for (int row = 0; row < 8; ++row) {
                    EXPECT_EQ(rows[0][row].get<TYPE_INT>(), row + 1);
                }
                // Keep the file identity and footer key warm while changing only an independent column key.
                auto wrong = info;
                wrong.column_keys[0] = std::string(length, 'z');
                EXPECT_FALSE(native_rows(bytes, wrong, &rows).ok());
                auto missing = info;
                missing.column_keys.erase(0);
                const auto absent = native_rows(bytes, missing, &rows);
                EXPECT_NE(absent.to_string().find("[MISSING_COLUMN_KEY]"), std::string::npos)
                        << absent;
                auto extra = info;
                extra.column_keys[2 << 16] = column_key;
                const auto surplus = native_rows(bytes, extra, &rows);
                EXPECT_NE(surplus.to_string().find("[INVALID_COLUMN_KEYS]"), std::string::npos)
                        << surplus;
            }
        }
    }
}

TEST(ParquetEncryptionTest, IndependentColumnKeyDescriptorsRejectMalformedMapsBeforeSetup) {
    for (auto [ordinal, length] :
         std::vector<std::pair<int32_t, size_t>> {{-1, 16}, {32768, 16}, {0, 15}, {0, 33}}) {
        auto info = parameters();
        info.__set_version(2);
        info.__set_column_keys({{ordinal, std::string(length, 'x')}});
        std::shared_ptr<ParquetFileCrypto> crypto;
        const auto status = ParquetFileCrypto::create(info, crypto_metadata(), &crypto);
        EXPECT_NE(status.to_string().find("[INVALID_COLUMN_KEYS]"), std::string::npos) << status;
        EXPECT_EQ(crypto, nullptr);
    }
    auto legacy = parameters();
    legacy.__set_column_keys({{0, std::string(16, 'x')}});
    std::shared_ptr<ParquetFileCrypto> crypto;
    EXPECT_FALSE(ParquetFileCrypto::create(legacy, crypto_metadata(), &crypto).ok());
}

TEST(ParquetEncryptionTest, PlaintextFooterSignatureRejectsWrongKeyAndChangedMetadata) {
    auto bytes = encrypted_file(true, ::parquet::ParquetDataPageVersion::V1, KEY, true);
    std::vector<std::vector<Field>> rows;
    auto status = native_rows(bytes, parameters(std::string(16, 'x')), &rows);
    EXPECT_NE(status.to_string().find("[FOOTER_AUTHENTICATION_FAILED]"), std::string::npos)
            << status;
    bytes[bytes.size() - 9] ^= 1;
    status = native_rows(bytes, parameters(), &rows);
    EXPECT_NE(status.to_string().find("[FOOTER_AUTHENTICATION_FAILED]"), std::string::npos)
            << status;
}

// Assertion macros inflate complexity in this dictionary/page-version/key-size matrix.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST(ParquetEncryptionTest, NativePagesMatchReferenceAcrossKeysEncodingsAndRowGroups) {
    for (bool dictionary : {false, true}) {
        for (auto version :
             {::parquet::ParquetDataPageVersion::V1, ::parquet::ParquetDataPageVersion::V2}) {
            for (size_t key_size : {16, 24, 32}) {
                SCOPED_TRACE(::testing::Message() << dictionary << " key=" << key_size
                                                  << " page=" << static_cast<int>(version));
                std::string key(key_size, 'k');
                auto bytes = encrypted_file(dictionary, version, key);
                std::vector<std::vector<Field>> rows;
                ASSERT_TRUE(native_rows(bytes, parameters(key), &rows).ok());
                ASSERT_EQ(rows.size(), 1);
                ASSERT_EQ(rows[0].size(), 8);
                for (int i = 0; i < 8; ++i) {
                    EXPECT_EQ(rows[0][i].get<TYPE_INT>(), i + 1);
                }
            }
        }
    }
}

TEST(ParquetEncryptionTest, IcebergJavaNestedFileMatchesIndependentReferenceReader) {
    auto bytes = java_fixture();
    const std::string aad = "0123456789abcdef";
    std::vector<std::vector<Field>> rows;
    auto status = native_rows(bytes, parameters(KEY, aad), &rows);
    ASSERT_TRUE(status.ok()) << status;
    ::parquet::FileDecryptionProperties::Builder decryption;
    decryption.footer_key(::arrow::util::SecureString(std::string(KEY)));
    ::parquet::ReaderProperties properties;
    properties.file_decryption_properties(decryption.aad_prefix(aad)->build());
    ::parquet::arrow::FileReaderBuilder builder;
    ASSERT_TRUE(
            builder.Open(std::make_shared<::arrow::io::BufferReader>(::arrow::Buffer::Wrap(bytes)),
                         properties)
                    .ok());
    auto reference_reader = builder.Build().ValueOrDie();
    auto table = reference_reader->ReadTable().ValueOrDie();
    ASSERT_EQ(table->num_rows(), 8);
    ASSERT_EQ(rows.size(), table->num_columns());
    for (size_t col = 0; col < rows.size(); ++col) {
        ASSERT_EQ(rows[col].size(), 8);
        for (int row = 0; row < 8; ++row) {
            SCOPED_TRACE(::testing::Message() << "column=" << col << " row=" << row);
            EXPECT_TRUE(equal_reference(rows[col][row],
                                        table->column(col)->GetScalar(row).ValueOrDie()));
        }
    }
}

TEST(ParquetEncryptionTest, WrongKeyMissingAadCorruptFooterAndHeaderFailWithoutLeakingKeys) {
    auto bytes = encrypted_file();
    auto info = parameters();
    for (int failure = 0; failure < 6; ++failure) {
        auto corrupt = bytes;
        auto bad_info = info;
        if (failure == 0) {
            bad_info.key[0] ^= 1;
        }
        if (failure == 1) {
            bad_info.aad_prefix.clear();
        }
        if (failure == 2) {
            corrupt[corrupt.size() - 12] ^= 1;
        }
        if (failure == 3) {
            corrupt.resize(corrupt.size() - 1);
        }
        if (failure == 4) {
            bad_info.__isset.aad_prefix = false;
        }
        if (failure == 5) {
            bad_info.key.resize(15);
        }
        ParquetFileContext context;
        io::FileDescription description;
        auto status = context.open(std::make_shared<EncryptionMemoryReader>(corrupt), nullptr, true,
                                   description, false, false, &bad_info);
        ASSERT_FALSE(status.ok()) << failure;
        EXPECT_EQ(status.to_string().find(KEY), std::string::npos);
        EXPECT_EQ(status.to_string().find(AAD), std::string::npos);
    }
    // Corrupt an authenticated header and its length separately; neither may reach decoding.
    for (int position : {4, 12}) {
        auto corrupt = bytes;
        corrupt[position] ^= 0x7f;
        std::vector<std::vector<Field>> rows;
        auto status = native_rows(corrupt, info, &rows);
        EXPECT_FALSE(status.ok()) << position;
        EXPECT_EQ(status.to_string().find(KEY), std::string::npos);
    }
}

TEST(ParquetEncryptionTest, AuthenticatesDictionaryAndDataPayloadsBeforeDecompression) {
    auto bytes = encrypted_file();
    auto info = parameters();
    ParquetFileContext context;
    io::FileDescription description;
    ASSERT_TRUE(context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, true,
                             description, false, false, &info)
                        .ok());
    const auto& column = context.native_metadata->to_thrift().row_groups[0].columns[0].meta_data;
    for (int64_t header : {column.dictionary_page_offset, column.data_page_offset}) {
        auto corrupt = bytes;
        const auto header_size = decode_fixed32_le(corrupt.data() + header) + 4;
        const auto body = header + header_size;
        ASSERT_LT(body + 8, corrupt.size());
        corrupt[body + 8] ^= 1;
        std::vector<std::vector<Field>> rows;
        auto status = native_rows(corrupt, info, &rows);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("[DECRYPTION_FAILED]"), std::string::npos) << status;
    }
    ASSERT_TRUE(context.close().ok());
}

TEST(ParquetEncryptionTest, SharedMetadataCacheCannotAuthorizeAnotherKey) {
    FileMetaCache cache(64);
    auto* environment = ExecEnv::GetInstance();
    auto* previous = environment->_file_meta_cache;
    environment->_file_meta_cache = &cache;
    Defer restore {[&] { environment->_file_meta_cache = previous; }};
    auto bytes = encrypted_file();
    std::vector<std::vector<Field>> rows;
    ASSERT_TRUE(native_rows(bytes, parameters(), &rows).ok());
    auto wrong = parameters();
    wrong.key[0] ^= 1;
    EXPECT_FALSE(native_rows(bytes, wrong, &rows).ok());
    EXPECT_TRUE(native_rows(bytes, parameters(), &rows).ok());
}

TEST(ParquetEncryptionTest, ScanFooterCachePreservesDescriptorAndStorageIdentity) {
    const std::string column_key(16, 'c');
    const auto bytes = encrypted_file(true, ::parquet::ParquetDataPageVersion::V1, KEY, false, 4,
                                      ::parquet::ParquetCipher::AES_GCM_V1, column_key);
    auto info = parameters();
    info.__set_version(2);
    info.__set_column_keys({{0, column_key}, {1 << 16, column_key}});
    ShardedKVCache cache(1);
    auto open = [&](const TFileEncryptionInfo& descriptor, const std::string& fs,
                    int64_t expected_reads) {
        ParquetFileContext context;
        io::FileDescription description;
        description.fs_name = fs;
        auto status = context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, true,
                                   description, false, false, &descriptor, nullptr, false, &cache);
        EXPECT_TRUE(status.ok()) << status;
        EXPECT_EQ(context.native_footer_read_calls, expected_reads);
        ASSERT_NE(context.shared_file_context, nullptr);
        ASSERT_EQ(context.native_metadata->to_thrift().row_groups.size(), 2);
        EXPECT_FALSE(context.shared_file_context->has_stable_identity);
        EXPECT_FALSE(context.native_page_cache_enabled);
        EXPECT_TRUE(context.close().ok());
    };
    open(info, "fixture-storage", 1);
    open(info, "fixture-storage", 0);
    open(info, "another-storage", 1);
    for (int failure = 0; failure < 8; ++failure) {
        auto bad = info;
        switch (failure) {
        case 0:
            bad.key[0] ^= 1;
            break;
        case 1:
            bad.aad_prefix[0] ^= 1;
            break;
        case 2:
            bad.column_keys[0][0] ^= 1;
            break;
        case 3:
            bad.column_keys.erase(1 << 16);
            break;
        case 4:
            bad.__isset.version = false;
            break;
        case 5:
            bad.__isset.key = false;
            break;
        case 6:
            bad.__isset.aad_prefix = false;
            break;
        case 7:
            bad.version = 9;
            break;
        }
        ParquetFileContext rejected;
        io::FileDescription description;
        description.fs_name = "fixture-storage";
        EXPECT_FALSE(rejected.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, true,
                                   description, false, false, &bad, nullptr, false, &cache)
                             .ok());
        EXPECT_EQ(rejected.native_footer_cache_hits, 0);
        EXPECT_TRUE(rejected.close().ok());
    }
    open(info, "fixture-storage", 0);
    ShardedKVCache other_query(1);
    ParquetFileContext fresh;
    io::FileDescription description;
    description.fs_name = "fixture-storage";
    ASSERT_TRUE(fresh.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, true,
                           description, false, false, &info, nullptr, false, &other_query)
                        .ok());
    EXPECT_EQ(fresh.native_footer_read_calls, 1);
    ASSERT_TRUE(fresh.close().ok());
}

TEST(ParquetEncryptionTest, ScanFooterCacheEvictsAndReleasesKeyOwners) {
    const auto bytes = encrypted_file();
    const auto info = parameters();
    auto cache = std::make_unique<ShardedKVCache>(1);
    std::weak_ptr<const ParquetFileCrypto> first;
    for (int index = 0; index < 9; ++index) {
        ParquetFileContext context;
        io::FileDescription description;
        description.fs_name = "fixture-" + std::to_string(index);
        ASSERT_TRUE(context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                                 description, false, false, &info, nullptr, false, cache.get())
                            .ok());
        EXPECT_EQ(context.native_footer_read_calls, 1);
        if (index == 0) {
            first = context.native_metadata->encryption();
        }
        ASSERT_TRUE(context.close().ok());
        EXPECT_EQ(first.expired(), index == 8);
    }
    io::FileDescription description;
    description.fs_name = "fixture-8";
    ParquetFileContext last;
    ASSERT_TRUE(last.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                          description, false, false, &info, nullptr, false, cache.get())
                        .ok());
    EXPECT_EQ(last.native_footer_cache_hits, 1);
    std::weak_ptr<const ParquetFileCrypto> retained = last.native_metadata->encryption();
    ASSERT_TRUE(last.close().ok());
    EXPECT_FALSE(retained.expired());
    cache.reset();
    EXPECT_TRUE(retained.expired());
}

TEST(ParquetEncryptionTest, FooterByteLimitEvictsBeforeEntryLimitAndSkipsOversize) {
    AuthenticatedFooterCache cache;
    const auto bytes = AuthenticatedFooterCache::MAX_BYTES;
    auto first = std::make_shared<NativeParquetMetadata>(tparquet::FileMetaData {}, 16);
    auto second = std::make_shared<NativeParquetMetadata>(tparquet::FileMetaData {}, 32);
    EXPECT_EQ(cache.put("first", first, bytes / 2), first);
    EXPECT_EQ(cache.put("second", second, bytes / 2), second);
    EXPECT_EQ(cache.put("oversize", first, bytes + 1), first);
    EXPECT_EQ(cache.get("oversize"), nullptr);
    EXPECT_EQ(cache.get("first"), first);
    cache.put("third", second, 1);
    EXPECT_EQ(cache.get("second"), nullptr);
    EXPECT_EQ(cache.get("first"), first);
    EXPECT_EQ(cache.get("third"), second);
}

TEST(ParquetEncryptionTest, QueryChargeFollowsLastAuthenticatedFooterOwner) {
    const auto bytes = encrypted_file();
    const auto info = parameters();
    for (auto type : {MemTrackerLimiter::Type::QUERY, MemTrackerLimiter::Type::LOAD}) {
        auto tracker = MemTrackerLimiter::create_shared(type, "footer-owner");
        SCOPED_ATTACH_TASK(tracker);
        auto consumption = [&]() {
            thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
            return tracker->consumption();
        };
        const auto baseline = consumption();
        std::shared_ptr<const NativeParquetMetadata> owner;
        {
            ShardedKVCache cache(1);
            io::FileDescription description;
            description.fs_name = "query-storage";
            for (int i = 0; i < 2; ++i) {
                ParquetFileContext context;
                ASSERT_TRUE(context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr,
                                         false, description, false, false, &info, nullptr, false,
                                         &cache)
                                    .ok());
                EXPECT_EQ(context.native_footer_cache_hits, i);
                owner = context.shared_file_context->metadata_owner;
                ASSERT_TRUE(context.close().ok());
            }
        }
        ASSERT_NE(owner, nullptr);
        EXPECT_GE(consumption() - baseline, owner->estimated_cache_bytes());
        owner.reset();
        EXPECT_EQ(consumption(), baseline);
        tracker->set_limit(baseline + 1);
        NativeParquetMetadata metadata(tparquet::FileMetaData {}, 1024);
        EXPECT_FALSE(metadata.charge_encrypted_footer(info).ok());
        EXPECT_EQ(consumption(), baseline);
    }
}

TEST(ParquetEncryptionTest, ReopenedFooterUsesOriginalQueryBudgetOnRpcWorker) {
    auto query =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fetch-footer", 1);
    std::shared_ptr<SplitPayloadCharge> charge;
    ASSERT_TRUE(SplitPayloadCharge::reserve(0, query, &charge).ok());
    auto info = parameters();
    auto bytes = encrypted_file();
    io::FileDescription description;
    ParquetFileContext context;
    auto open = [&] {
        return context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                            description, false, false, &info, nullptr, false, nullptr, charge);
    };
    EXPECT_TRUE(open().is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(query->consumption(), 0);
    query->set_limit(1 << 20);
    ASSERT_TRUE(open().ok());
    EXPECT_GT(query->consumption(), 0);
    ASSERT_TRUE(context.close().ok());
    EXPECT_EQ(query->consumption(), 0);
}

TEST(ParquetEncryptionTest, ReopenedColumnKeyMapCountsAgainstTheOriginalQuery) {
    const std::string column_key(16, 'c');
    const auto bytes = encrypted_file(true, ::parquet::ParquetDataPageVersion::V1, KEY, false, 4,
                                      ::parquet::ParquetCipher::AES_GCM_V1, column_key);
    auto info = parameters();
    info.__set_version(2);
    info.__set_column_keys({{0, column_key}, {1 << 16, column_key}});
    auto query = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "column-query");
    auto worker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::GLOBAL, "column-worker");
    std::shared_ptr<SplitPayloadCharge> charge;
    ASSERT_TRUE(SplitPayloadCharge::reserve(0, query, &charge).ok());
    auto open = [&](ParquetFileContext& context) {
        return context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                            io::FileDescription {}, false, false, &info, nullptr, false, nullptr,
                            charge);
    };
    int64_t direct;
    {
        SCOPED_ATTACH_TASK(query);
        ParquetFileContext context;
        ASSERT_TRUE(open(context).ok());
        direct = context.native_metadata->_query_charge.bytes;
        ASSERT_TRUE(context.close().ok());
    }
    EXPECT_EQ(query->consumption(), 0);
    SCOPED_ATTACH_TASK(worker);
    ParquetFileContext reopened;
    // The worker owns the allocator charge for the two tree nodes. The query still
    // needs room for them in addition to the direct reader's explicit reservation.
    query->set_limit(direct);
    EXPECT_TRUE(open(reopened).is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    ASSERT_TRUE(reopened.close().ok());
    EXPECT_EQ(query->consumption(), 0);
    query->set_limit(-1);
    ASSERT_TRUE(open(reopened).ok());
    EXPECT_GT(query->consumption(), direct);
    ASSERT_TRUE(reopened.close().ok());
    EXPECT_EQ(query->consumption(), 0);
}

TEST(ParquetEncryptionTest, FooterReservationOutlivesNestedKeyOwners) {
    auto query =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "footer-teardown");
    int64_t during_release = 0;
    {
        // Observe the last crypto handle during metadata destruction, before the
        // next scanner can use the bytes occupied by the schema and Thrift tree.
        std::shared_ptr<const ParquetFileCrypto> handle(
                nullptr, [&](const ParquetFileCrypto*) { during_release = query->consumption(); });
        NativeParquetMetadata metadata(tparquet::FileMetaData {}, 1024, std::move(handle));
        ASSERT_TRUE(metadata.charge_encrypted_footer(parameters(), nullptr, query).ok());
    }
    EXPECT_GT(during_release, 0);
    EXPECT_EQ(query->consumption(), 0);
}

void verify_idle_column_key_refund(int64_t reserved) {
    const std::string column_key(16, 'c');
    const auto bytes = encrypted_file(true, ::parquet::ParquetDataPageVersion::V1, KEY, false, 4,
                                      ::parquet::ParquetCipher::AES_GCM_V1, column_key);
    auto info = parameters();
    info.__set_version(2);
    info.__set_column_keys({{0, column_key}, {1 << 16, column_key}});
    auto query =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "idle-column-map");
    SCOPED_ATTACH_TASK(query);
    ShardedKVCache scan(1);
    auto cache = scan_footer_cache(&scan);
    io::FileDescription description;
    description.fs_name = "column-storage";
    ParquetFileContext context;
    ASSERT_TRUE(context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                             description, false, false, &info, nullptr, false, &scan)
                        .ok());
    const auto explicit_bytes = context.native_metadata->_query_charge.bytes;
    ASSERT_TRUE(context.close().ok());
    // Simulate a scheduler hand-off after the original scanner flushed its allocations.
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const auto limit = query->consumption();
    ASSERT_GT(limit, explicit_bytes);
    auto* manager = thread_context()->thread_mem_tracker_mgr.get();
    if (reserved != 0) {
        ASSERT_TRUE(manager->try_reserve(reserved).ok());
    }
    DEFER_RELEASE_RESERVED();
    query->set_limit(limit + reserved);
    ASSERT_TRUE(cache->try_charge([&] { return query->try_consume_without_reclaim(limit); }));
    query->release(limit);
    EXPECT_EQ(manager->reserved_mem(), reserved);
    EXPECT_EQ(query->consumption(), reserved);
}

TEST(ParquetEncryptionTest, IdleColumnKeyMapReturnsBufferedCreditsBeforeRetry) {
    ASSERT_NO_FATAL_FAILURE(verify_idle_column_key_refund(0));
    ASSERT_NO_FATAL_FAILURE(verify_idle_column_key_refund(4096));
}

TEST(ParquetEncryptionTest, NextSplitSeesDeferredColumnRefundAcrossScannerTasks) {
    constexpr int64_t limit = 512 * 1024;
    for (bool footer : {false, true}) {
        auto query =
                MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "split-refund");
        query->set_limit(limit);
        {
            SCOPED_ATTACH_TASK(query);
            thread_context()->thread_mem_tracker_mgr->consume(limit);
        }
        ASSERT_EQ(query->consumption(), limit);
        {
            SCOPED_ATTACH_TASK(query);
            AuthenticatedFooterCache cache;
            const auto info = parameters();
            ASSERT_TRUE(info.column_keys.empty());
            auto admit = [&] {
                if (footer) {
                    NativeParquetMetadata metadata(tparquet::FileMetaData {}, 1024, nullptr);
                    return metadata.charge_encrypted_footer(info, &cache, query);
                }
                std::shared_ptr<SplitPayloadCharge> charge;
                return SplitPayloadCharge::reserve(limit, query, &charge);
            };
            EXPECT_TRUE(admit().is<ErrorCode::MEM_LIMIT_EXCEEDED>());
            // A private delete column freed at EOF can stay in the scanner's
            // thread-local delta until the scheduler detaches the second task.
            thread_context()->thread_mem_tracker_mgr->consume(-limit);
            EXPECT_TRUE(admit().ok()) << "footer=" << footer;
            EXPECT_EQ(query->consumption(), 0);
        }
    }
}

TEST(ParquetEncryptionTest, ColdOpenReclaimsIdleFootersButRespectsPinnedReaders) {
    auto query = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "cold-open");
    std::shared_ptr<SplitPayloadCharge> charge;
    ASSERT_TRUE(SplitPayloadCharge::reserve(0, query, &charge).ok());
    ShardedKVCache cache(1);
    const auto info = parameters();
    const auto bytes = encrypted_file();
    auto open = [&](ParquetFileContext& context, const std::string& storage) {
        io::FileDescription description;
        description.fs_name = storage;
        return context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                            description, false, false, &info, nullptr, false, &cache, charge);
    };
    ParquetFileContext first;
    ASSERT_TRUE(open(first, "storage-a").ok());
    const auto limit = query->consumption();
    ASSERT_GT(limit, 0);
    query->set_limit(limit);
    ParquetFileContext next;
    EXPECT_TRUE(open(next, "storage-b").is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(next.native_footer_read_calls, 1);
    ASSERT_TRUE(first.close().ok());
    EXPECT_EQ(query->consumption(), limit);
    ASSERT_TRUE(open(next, "storage-b").ok());
    EXPECT_EQ(next.native_footer_read_calls, 2);
    EXPECT_EQ(query->consumption(), limit);
    ASSERT_TRUE(next.close().ok());
}

struct CheckedFooterScan {
    static Status allocate_page(DorisVector<uint8_t>* page, size_t bytes) {
        Status status;
        ASSIGN_STATUS_IF_CATCH_EXCEPTION(page->resize(bytes), status);
        return status;
    }

    ShardedKVCache cache {1};
    const TFileEncryptionInfo info = parameters();
    const std::vector<uint8_t> bytes = encrypted_file();

    Status open(ParquetFileContext& context, const std::string& storage) {
        io::FileDescription description;
        description.fs_name = storage;
        Status status;
        ASSIGN_STATUS_IF_CATCH_EXCEPTION(
                status = context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr,
                                      false, description, false, false, &info, nullptr, false,
                                      &cache),
                status);
        return status;
    }
};

TEST(ParquetEncryptionTest, AllocatorReclaimsIdleFootersBeforeParsingTheNextFile) {
    auto query = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "footer-scratch");
    query->set_enable_check_limit(true);
    SCOPED_ATTACH_TASK(query);
    CheckedFooterScan scan;
    ParquetFileContext first;
    ASSERT_TRUE(scan.open(first, "storage-a").ok());
    const auto limit = query->consumption();
    ASSERT_GT(limit, 0);
    query->set_limit(limit);
    ParquetFileContext next;
    // The scanner can fail to allocate the temporary plaintext buffer before
    // the parsed metadata reaches its explicit admission check.
    const auto pinned = scan.open(next, "storage-b");
    EXPECT_TRUE(pinned.is<ErrorCode::MEM_ALLOC_FAILED>()) << pinned;
    EXPECT_EQ(next.native_footer_read_calls, 0);
    ASSERT_TRUE(first.close().ok());
    EXPECT_EQ(query->consumption(), limit);
    ASSERT_TRUE(scan.open(next, "storage-b").ok());
    EXPECT_EQ(next.native_footer_read_calls, 1);
    ASSERT_TRUE(next.close().ok());
    EXPECT_EQ(query->consumption(), limit);
}

TEST(ParquetEncryptionTest, PageAllocationReclaimsOnlyIdleFootersAfterOpen) {
    auto query = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "page-scratch");
    query->set_enable_check_limit(true);
    SCOPED_ATTACH_TASK(query);
    CheckedFooterScan scan;
    ParquetFileContext first;
    ASSERT_TRUE(scan.open(first, "storage-a").ok());
    const auto limit = query->consumption();
    std::weak_ptr<const NativeParquetMetadata> idle = first.shared_file_context->metadata_owner;
    ASSERT_TRUE(first.close().ok());
    // Both footers can fit at open while a later page buffer requires eviction.
    ParquetFileContext active;
    ASSERT_TRUE(scan.open(active, "storage-b").ok());
    ASSERT_FALSE(idle.expired());
    ASSERT_EQ(query->consumption(), 2 * limit);
    constexpr int64_t page_bytes = 64 * 1024;
    query->set_limit(limit + page_bytes);
    {
        DorisVector<uint8_t> page;
        const auto status = CheckedFooterScan::allocate_page(&page, page_bytes);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_TRUE(idle.expired());
        EXPECT_EQ(active.native_metadata->to_thrift().num_rows, 8);
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_EQ(query->consumption(), limit + page_bytes);
    }
    ASSERT_TRUE(active.close().ok());
    scan_footer_cache(&scan.cache)->release_idle();
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(query->consumption(), 0);
}

TEST(ParquetEncryptionTest, SystemPressureReleasesIdleFootersWithoutGrantingMemory) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "system");
    SCOPED_ATTACH_TASK(tracker);
    CheckedFooterScan scan;
    ParquetFileContext first;
    ASSERT_TRUE(scan.open(first, "storage").ok());
    std::weak_ptr<const NativeParquetMetadata> idle = first.shared_file_context->metadata_owner;
    ASSERT_TRUE(first.close().ok());
    ASSERT_FALSE(idle.expired());
    auto& manager = *thread_context()->thread_mem_tracker_mgr;
    const auto original_limit = MemInfo::mem_limit();
    const auto wait = manager.wait_gc();
    Defer restore {[&] {
        MemInfo::set_mem_limit_for_test(original_limit);
        if (wait) {
            manager.enable_wait_gc();
        }
    }};
    manager.disable_wait_gc();
    MemInfo::set_mem_limit_for_test(1);
    DorisVector<uint8_t> page;
    const auto status = CheckedFooterScan::allocate_page(&page, 4096);
    EXPECT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    EXPECT_TRUE(idle.expired());
    EXPECT_EQ(tracker->consumption(), 0);
}

Status route_load_key(const std::shared_ptr<MemTrackerLimiter>& tracker,
                      std::vector<uint32_t>* channels) {
    auto key = ColumnInt32::create();
    key->insert_value(1);
    Block input;
    input.insert({std::move(key), std::make_shared<DataTypeInt32>(), "id"});
    PaimonFixedBucketPartitionFunction router(8, 4, {}, {0});
    RETURN_IF_ERROR(router._init_router(MockSlotRef::create_mock_contexts(input.get_data_types())));
    RuntimeState state;
    state.set_query_mem_tracker(tracker);
    return router.get_partitions(&state, &input, 8, *channels);
}

TEST(ParquetEncryptionTest, DirectLoadChargeReclaimsIdleFootersButOptionalHintsDoNot) {
    auto load = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::LOAD, "source-and-sink");
    auto worker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "sink-worker");
    SCOPED_ATTACH_TASK(worker);
    bool released_on_load = false;
    ShardedKVCache scan(1);
    auto cache = scan_footer_cache(&scan);
    auto metadata = std::shared_ptr<NativeParquetMetadata>(
            new NativeParquetMetadata(tparquet::FileMetaData {}, 4096),
            [&](NativeParquetMetadata* footer) {
                released_on_load =
                        thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr() ==
                        load;
                delete footer;
            });
    ASSERT_TRUE(metadata->charge_encrypted_footer(parameters(), cache.get(), load).ok());
    cache->put("source", metadata, metadata->estimated_cache_bytes());
    const auto limit = load->consumption();
    load->set_limit(limit);
    std::vector<uint32_t> channels;
    EXPECT_TRUE(route_load_key(load, &channels).is<ErrorCode::QUERY_MEMORY_EXCEEDED>());
    metadata.reset();
    // The optional filter should fall back, whereas a sink budget is mandatory.
    EXPECT_EQ(FineFilter::create(0, 1, load), nullptr);
    EXPECT_NE(cache->get("source"), nullptr);
    ASSERT_TRUE(route_load_key(load, &channels).ok());
    EXPECT_EQ(channels, (std::vector<uint32_t> {5}));
    EXPECT_TRUE(released_on_load);
    EXPECT_EQ(thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr(), worker);
    EXPECT_EQ(load->consumption(), 0);
}

TEST(ParquetEncryptionTest, ColdFooterAdmissionReclaimsOnlyIdleOwners) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "footer-pressure");
    SCOPED_ATTACH_TASK(tracker);
    auto info = parameters();
    AuthenticatedFooterCache cache;
    auto first = std::make_shared<NativeParquetMetadata>(tparquet::FileMetaData {}, 1024);
    auto next = std::make_shared<NativeParquetMetadata>(tparquet::FileMetaData {}, 1024);
    ASSERT_TRUE(first->charge_encrypted_footer(info, &cache).ok());
    cache.put("first", first, first->estimated_cache_bytes());
    auto limit = tracker->consumption();
    tracker->set_limit(limit);
    EXPECT_FALSE(next->charge_encrypted_footer(info, &cache).ok());
    EXPECT_EQ(cache.get("first"), first);
    first.reset();
    ASSERT_TRUE(next->charge_encrypted_footer(info, &cache).ok());
    EXPECT_EQ(cache.get("first"), nullptr);
    EXPECT_EQ(tracker->consumption(), limit);
}

TEST(ParquetEncryptionTest, RangeAdmissionReclaimsIdleFootersBeforeOpeningTheNextFile) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "range-pressure");
    TFileRangeDesc range;
    range.__set_path("next.avro");
    std::shared_ptr<SplitPayloadCharge> source;
    {
        bool released_on_query = false;
        ShardedKVCache scan(1);
        auto cache = scan_footer_cache(&scan);
        auto idle = std::make_shared<NativeParquetMetadata>(tparquet::FileMetaData {}, 64 * 1024);
        ASSERT_TRUE(idle->charge_encrypted_footer(parameters(), cache.get(), tracker).ok());
        cache->put("previous", idle, idle->estimated_cache_bytes());
        tracker->set_limit(tracker->consumption());
        EXPECT_TRUE(SplitPayloadCharge::acquire(range, tracker, &source, cache)
                            .is<ErrorCode::MEM_LIMIT_EXCEEDED>());
        idle.reset();
        ASSERT_TRUE(SplitPayloadCharge::acquire(range, tracker, &source, cache).ok());
        EXPECT_EQ(cache->get("previous"), nullptr);
        const auto bytes = tracker->consumption();
        tracker->set_limit(-1);
        auto other = std::shared_ptr<NativeParquetMetadata>(
                new NativeParquetMetadata(tparquet::FileMetaData {}, 64 * 1024),
                [&](NativeParquetMetadata* footer) {
                    released_on_query =
                            thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr() ==
                            tracker;
                    delete footer;
                });
        ASSERT_TRUE(other->charge_encrypted_footer(parameters(), cache.get(), tracker).ok());
        cache->put("other", other, other->estimated_cache_bytes());
        tracker->set_limit(tracker->consumption());
        other.reset();
        std::shared_ptr<SplitPayloadCharge> copy;
        auto worker =
                MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fetch-worker");
        SCOPED_ATTACH_TASK(worker);
        ASSERT_TRUE(SplitPayloadCharge::duplicate(source, &copy).ok());
        EXPECT_TRUE(released_on_query);
        EXPECT_EQ(thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr(), worker);
        EXPECT_EQ(tracker->consumption(), 2 * bytes);
    }
    EXPECT_TRUE(source->footer_cache().expired());
    source.reset();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(ParquetEncryptionTest, SharedLimitReclaimsOnlyIdleFootersOfSiblingScans) {
    auto query = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "shared-limit");
    auto unrelated =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "shared-limit");
    ShardedKVCache first(1);
    ShardedKVCache second(1);
    ShardedKVCache foreign(1);
    const auto cache = scan_footer_cache(&first);
    const auto sibling = scan_footer_cache(&second);
    const auto other = scan_footer_cache(&foreign);
    const auto info = parameters();
    auto publish = [&](const auto& target, const auto& tracker) {
        auto footer = std::make_shared<NativeParquetMetadata>(tparquet::FileMetaData {}, 64 * 1024);
        EXPECT_TRUE(footer->charge_encrypted_footer(info, target.get(), tracker).ok());
        target->put("file", footer, footer->estimated_cache_bytes());
        return footer;
    };
    publish(other, unrelated);
    auto pinned = publish(cache, query);
    const auto limit = query->consumption();
    query->set_limit(limit);
    EXPECT_EQ(sibling->get("file"), nullptr);
    std::shared_ptr<SplitPayloadCharge> charge;
    EXPECT_TRUE(SplitPayloadCharge::reserve(limit, query, &charge, sibling)
                        .is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(cache->get("file"), pinned);
    pinned.reset();
    ASSERT_TRUE(SplitPayloadCharge::reserve(limit, query, &charge, sibling).ok());
    EXPECT_EQ(cache->get("file"), nullptr);
    charge.reset();
    publish(cache, query);
    publish(sibling, query);
    EXPECT_EQ(cache->get("file"), nullptr);
    // A fetch can outlive its own scan cache and still need the sibling's idle bytes.
    ASSERT_TRUE(SplitPayloadCharge::reserve(limit, query, &charge).ok());
    EXPECT_EQ(sibling->get("file"), nullptr);
    EXPECT_NE(other->get("file"), nullptr);
    charge.reset();
    EXPECT_EQ(query->consumption(), 0);
}

TEST(ParquetEncryptionTest, AdmissionWaitsForOrdinaryFooterReplacement) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "replacement");
    std::promise<void> detached;
    std::promise<void> retry;
    auto ready = detached.get_future();
    auto release = retry.get_future();
    AuthenticatedFooterCache cache;
    auto victim = std::shared_ptr<NativeParquetMetadata>(
            new NativeParquetMetadata(tparquet::FileMetaData {}, 1024),
            [&](NativeParquetMetadata* footer) {
                detached.set_value();
                EXPECT_EQ(release.wait_for(std::chrono::seconds(10)), std::future_status::ready);
                delete footer;
            });
    ASSERT_TRUE(victim->charge_encrypted_footer(parameters(), &cache, tracker).ok());
    const auto limit = tracker->consumption();
    tracker->set_limit(limit);
    cache.put("victim", victim, AuthenticatedFooterCache::MAX_BYTES);
    victim.reset();
    auto replacement = std::make_shared<NativeParquetMetadata>(tparquet::FileMetaData {}, 1024);
    auto insertion = std::async(std::launch::async, [&] {
        SCOPED_INIT_THREAD_CONTEXT();
        cache.put("next", replacement, replacement->estimated_cache_bytes());
    });
    // The victim has left the LRU, but the replacement must still hold the shared
    // guard until the destructor returns its reservation. No scheduling delay is needed.
    if (ready.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
        retry.set_value();
        insertion.get();
        FAIL() << "Replacement did not evict the old footer";
    }
    bool first = true;
    const bool admitted = cache.try_charge([&] {
        const bool ok = tracker->try_consume(limit);
        if (std::exchange(first, false)) {
            EXPECT_FALSE(ok);
            std::unique_lock guard(cache._reclamation, std::try_to_lock);
            EXPECT_FALSE(guard.owns_lock());
            retry.set_value();
        }
        return ok;
    });
    insertion.get();
    EXPECT_TRUE(admitted);
    if (admitted) {
        tracker->release(limit);
    }
}

TEST(ParquetEncryptionTest, DistinctColdOpensRetryAfterSharedReclamation) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "concurrent-pressure");
    AuthenticatedFooterCache cache;
    for (const auto* name : {"first", "second"}) {
        auto owner = std::make_shared<NativeParquetMetadata>(tparquet::FileMetaData {}, 1024);
        ASSERT_TRUE(owner->charge_encrypted_footer(parameters(), &cache, tracker).ok());
        cache.put(name, owner, owner->estimated_cache_bytes());
    }
    const auto limit = tracker->consumption();
    ASSERT_GT(limit, 0);
    tracker->set_limit(limit);
    std::barrier failed(2);
    auto open = [&] {
        SCOPED_INIT_THREAD_CONTEXT();
        bool initial = true;
        return cache.try_charge([&] {
            const bool admitted = tracker->try_consume(limit / 2);
            // Both misses must see the full cache before either is allowed to evict.
            if (std::exchange(initial, false)) {
                EXPECT_FALSE(admitted);
                failed.arrive_and_wait();
            }
            return admitted;
        });
    };
    auto first = std::async(std::launch::async, open);
    const bool second = open();
    const bool first_ok = first.get();
    EXPECT_TRUE(first_ok);
    EXPECT_TRUE(second);
    EXPECT_EQ(tracker->consumption(), limit);
    if (first_ok) {
        tracker->release(limit / 2);
    }
    if (second) {
        tracker->release(limit / 2);
    }
}

TEST(ParquetEncryptionTest, ScanCacheChargesParsedChunkAndNestedVectorCapacity) {
    tparquet::FileMetaData footer;
    footer.schema.resize(16);
    footer.row_groups.resize(1);
    auto& group = footer.row_groups.front();
    group.columns.resize(16);
    group.columns.back().meta_data.size_statistics.definition_level_histogram.resize(4096);
    NativeParquetMetadata without_path(footer, 1024);
    group.columns.front().meta_data.path_in_schema.resize(128);
    NativeParquetMetadata metadata(std::move(footer), 1024);
    // A fixed schema allowance must not hide a missing nested path allocation.
    EXPECT_GE(metadata.estimated_cache_bytes(),
              without_path.estimated_cache_bytes() + 128 * sizeof(std::string));
    EXPECT_GE(metadata.estimated_cache_bytes(),
              metadata.get_mem_size() +
                      16 * (sizeof(NativeFieldSchema) + sizeof(tparquet::ColumnChunk)) +
                      128 * sizeof(std::string) + 4096 * sizeof(int64_t));
}

TEST(ParquetEncryptionTest, ConcurrentScanFooterLoadsShareOnlyImmutableMetadata) {
    const auto bytes = encrypted_file();
    const auto info = parameters();
    ShardedKVCache cache(1);
    std::atomic<int64_t> reads = 0;
    std::atomic<int> claims = 0;
    std::promise<void> joined;
    auto ready = joined.get_future().share();
    // No loader can publish a warm hit until all callers hold the same pending entry.
    scan_footer_cache(&cache)->on_pending_claim = [&] {
        if (++claims == 8) {
            joined.set_value();
        }
        EXPECT_EQ(ready.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    };
    std::vector<std::future<std::shared_ptr<const ParquetSharedFileContext>>> workers;
    for (int index = 0; index < 8; ++index) {
        workers.push_back(std::async(std::launch::async, [&] {
            SCOPED_INIT_THREAD_CONTEXT();
            ParquetFileContext context;
            io::FileDescription description;
            auto status =
                    context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                                 description, false, false, &info, nullptr, false, &cache);
            EXPECT_TRUE(status.ok()) << status;
            reads += context.native_footer_read_calls;
            auto shared = context.shared_file_context;
            EXPECT_TRUE(context.close().ok());
            return shared;
        }));
    }
    for (auto& worker : workers) {
        ASSERT_EQ(worker.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    }
    EXPECT_EQ(claims.load(), 8);
    EXPECT_EQ(reads.load(), 1);
    auto first = workers.front().get();
    ASSERT_NE(first, nullptr);
    for (size_t index = 1; index < workers.size(); ++index) {
        auto other = workers[index].get();
        ASSERT_NE(other, nullptr);
        EXPECT_EQ(other->metadata, first->metadata);
        ASSERT_NE(first->adaptive_scan_context, nullptr);
        EXPECT_NE(other->adaptive_scan_context, first->adaptive_scan_context);
    }
}

void verify_concurrent_file_reads(const std::vector<std::vector<uint8_t>>& files,
                                  const std::vector<std::string>& keys, size_t worker) {
    SCOPED_INIT_THREAD_CONTEXT();
    for (size_t iteration = 0; iteration < 4; ++iteration) {
        size_t index = (worker + iteration) % files.size();
        std::vector<std::vector<Field>> rows;
        auto status = native_rows(files[index], parameters(keys[index]), &rows);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(rows.size(), 1);
        ASSERT_EQ(rows[0].size(), 8);
        for (size_t row = 0; row < rows[0].size(); ++row) {
            EXPECT_EQ(rows[0][row].get<TYPE_INT>(), row + 1);
        }
        EXPECT_FALSE(
                native_rows(files[index], parameters(keys[(index + 1) % keys.size()]), &rows).ok());
        EXPECT_FALSE(
                native_rows(files[index], parameters(keys[index], "different-aad"), &rows).ok());
        EXPECT_TRUE(native_rows(files[index], parameters(keys[index]), &rows).ok());
    }
}

TEST(ParquetEncryptionTest, ConcurrentReadersKeepIndependentKeysAndDecryptorState) {
    std::vector<std::string> keys {std::string(16, 'a'), std::string(24, 'b'),
                                   std::string(32, 'c')};
    std::vector<std::vector<uint8_t>> files;
    for (size_t i = 0; i < keys.size(); ++i) {
        files.push_back(encrypted_file(i % 2 == 0,
                                       i % 2 == 0 ? ::parquet::ParquetDataPageVersion::V1
                                                  : ::parquet::ParquetDataPageVersion::V2,
                                       keys[i]));
    }
    std::vector<std::future<void>> workers;
    for (size_t worker = 0; worker < 8; ++worker) {
        workers.emplace_back(std::async(std::launch::async, [&, worker] {
            verify_concurrent_file_reads(files, keys, worker);
        }));
    }
    for (auto& worker : workers) {
        worker.get();
    }
}

TEST(ParquetEncryptionTest, ClosingFileContextReleasesItsKeyOwner) {
    auto file = std::make_shared<EncryptionMemoryReader>(encrypted_file());
    auto info = parameters();
    ParquetFileContext context;
    io::FileDescription description;
    ASSERT_TRUE(context.open(file, nullptr, true, description, false, false, &info).ok());
    std::weak_ptr<const ParquetFileCrypto> key = context.native_metadata->encryption();
    ASSERT_FALSE(key.expired());
    ASSERT_TRUE(context.close().ok());
    EXPECT_TRUE(key.expired());
    EXPECT_EQ(context.native_metadata, nullptr);
    EXPECT_EQ(context.native_file, nullptr);
    EXPECT_TRUE(context.close().ok());
}

void verify_reader_close(const std::filesystem::path& path, size_t file_size, bool cancelled,
                         bool valid_key) {
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_LOCAL;
    auto description = std::make_unique<io::FileDescription>();
    description->path = path;
    description->file_size = file_size;
    auto io_context = std::make_shared<io::IOContext>();
    io_context->should_stop = cancelled;
    auto info = parameters();
    if (!valid_key) {
        info.key[0] ^= 1;
    }
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ParquetReader reader(properties, description, io_context, nullptr, std::nullopt, false,
                         std::nullopt, false, nullptr, info);
    auto status = reader.init(&state);
    if (cancelled) {
        EXPECT_TRUE(status.is<ErrorCode::END_OF_FILE>());
    } else {
        EXPECT_EQ(status.ok(), valid_key) << status;
    }
    ASSERT_TRUE(reader.close().ok());
    EXPECT_FALSE(reader._encryption_info.has_value());
    EXPECT_EQ(reader._file_reader, nullptr);
    EXPECT_EQ(reader._tracing_file_reader, nullptr);
    EXPECT_TRUE(reader.close().ok());
}

TEST(ParquetEncryptionTest, DescriptorWipesEveryTemporaryKeyBeforeReset) {
    auto info = parameters();
    info.__set_version(2);
    info.__set_column_keys(
            {{0, std::string(16, 'a')}, {1, std::string(24, 'b')}, {65536, std::string(32, 'c')}});
    ParquetReader::_wipe_decryption_keys(info);
    EXPECT_TRUE(info.key.empty());
    ASSERT_EQ(3, info.column_keys.size());
    for (const auto& [ordinal, key] : info.column_keys) {
        EXPECT_TRUE(key.empty()) << ordinal;
    }
    ParquetReader::_wipe_decryption_keys(info);
}

TEST(ParquetEncryptionTest, CloseClearsKeysAfterSuccessfulCancelledAndFailedInitialization) {
    const auto bytes = encrypted_file();
    test::ScopedTempDirectory directory("encrypted-reader-lifetime");
    const auto path = directory.path() / "data.parquet";
    {
        std::ofstream output(path, std::ios::binary);
        output.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    }
    for (bool cancelled : {false, true}) {
        for (bool valid_key : {false, true}) {
            verify_reader_close(path, bytes.size(), cancelled, valid_key);
        }
    }
}

class EncryptedIndexPredicate final : public VExpr {
public:
    EncryptedIndexPredicate(int32_t value, bool equality)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _value(value),
              _equality(equality) {
        _fn.name.function_name = equality ? "eq" : "gt";
        auto type = std::make_shared<DataTypeInt32>();
        add_child(VSlotRef::create_shared(0, 0, -1, type, "id"));
        add_child(VLiteral::create_shared(type, Field::create_field<TYPE_INT>(value)));
    }
    const std::string& expr_name() const override { return _name; }
    bool can_evaluate_zonemap_filter() const override { return true; }
    bool can_evaluate_bloom_filter() const override { return _equality; }
    void collect_slot_column_ids(std::set<int>& ids) const override { ids.insert(0); }
    ZoneMapFilterResult evaluate_zonemap_filter(const ZoneMapEvalContext& ctx) const override {
        const auto map = ctx.zone_map(0);
        if (map == nullptr) {
            return unsupported_zonemap_filter(ctx);
        }
        const auto value = Field::create_field<TYPE_INT>(_value);
        const bool excluded = !map->has_not_null || map->max_value < value ||
                              (!_equality && map->max_value == value) ||
                              (_equality && map->min_value > value);
        return excluded ? ZoneMapFilterResult::kNoMatch : ZoneMapFilterResult::kMayMatch;
    }
    ZoneMapFilterResult evaluate_bloom_filter(const BloomFilterEvalContext& ctx) const override {
        return expr_zonemap::eval_eq_bloom_filter(ctx,
                                                  {.slot_index = 0,
                                                   .slot_type = get_child(0)->data_type(),
                                                   .literal = Field::create_field<TYPE_INT>(_value),
                                                   .literal_type = get_child(0)->data_type(),
                                                   .literal_on_left = false});
    }
    Status execute_column_impl(VExprContext*, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& input = *block->get_by_position(0).column;
        auto result = ColumnUInt8::create(count);
        for (size_t row = 0; row < count; ++row) {
            const auto value = input[selector == nullptr ? row : (*selector)[row]].get<TYPE_INT>();
            result->get_data()[row] = _equality ? value == _value : value > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

private:
    int32_t _value;
    bool _equality;
    const std::string _name = "EncryptedIndexPredicate";
};

// GTest assertions expand into branches; keep the scan and pruning/reference counters together.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
void verify_java_index_scan(const std::filesystem::path& path, bool encrypted, bool pruning,
                            int32_t value, bool equality, const std::vector<int32_t>& expected) {
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_LOCAL;
    auto description = std::make_unique<io::FileDescription>();
    description->path = path;
    description->file_size = std::filesystem::file_size(path);
    TQueryOptions options;
    const bool previous_page_index = config::enable_parquet_page_index;
    test::set_config(config::enable_parquet_page_index, pruning);
    Defer restore_page_index {
            [&] { test::set_config(config::enable_parquet_page_index, previous_page_index); }};
    options.__set_enable_parquet_filter_by_bloom_filter(pruning);
    RuntimeState state {options, TQueryGlobals()};
    RuntimeProfile profile("encrypted_index_scan");
    ParquetReader reader(
            properties, description, nullptr, &profile, std::nullopt, false, std::nullopt, false,
            nullptr,
            encrypted ? std::optional(parameters(KEY, "synthetic-index-aad")) : std::nullopt);
    ASSERT_TRUE(reader.init(&state).ok());
    auto request = std::make_shared<FileScanRequest>();
    request->predicate_columns = {LocalColumnIndex::top_level(LocalColumnId(0))};
    request->local_positions.emplace(LocalColumnId(0), LocalIndex(0));
    auto context =
            VExprContext::create_shared(std::make_shared<EncryptedIndexPredicate>(value, equality));
    context->_prepared = true;
    context->_opened = true;
    request->conjuncts = {context};
    // The native reader does not use the legacy min/max option. Fence metadata pruning while
    // retaining the same residual predicate so the reference really decodes every input row.
    request->metadata_pruning_safe_conjunct_count = pruning ? 1 : 0;
    ASSERT_TRUE(reader.open(request).ok());
    std::vector<int32_t> actual;
    bool eof = false;
    while (!eof) {
        Block block;
        block.insert({std::make_shared<DataTypeInt32>()->create_column(),
                      std::make_shared<DataTypeInt32>(), "id"});
        size_t read = 0;
        auto status = reader.get_block(&block, &read, &eof);
        ASSERT_TRUE(status.ok()) << status;
        for (size_t row = 0; row < read; ++row) {
            actual.push_back((*block.get_by_position(0).column)[row].get<TYPE_INT>());
        }
    }
    EXPECT_EQ(actual, expected);
    ASSERT_TRUE(reader.close().ok());
    if (!pruning) {
        EXPECT_EQ(reader._parquet_profile.filtered_row_groups->value(), 0);
        EXPECT_EQ(reader._parquet_profile.filtered_page_rows->value(), 0);
        EXPECT_EQ(reader._parquet_profile.raw_rows_read->value(), 512);
    }
    if (pruning && equality && expected.empty()) {
        EXPECT_GT(reader._parquet_profile.filtered_row_groups_by_bloom_filter->value(), 0);
        EXPECT_GT(reader._parquet_profile.bloom_filter_probe_successes->value(), 0);
    }
    if (pruning && !equality) {
        EXPECT_GT(reader._parquet_profile.filtered_page_rows->value(), 0);
    }
}

TEST(ParquetEncryptionTest, JavaIndexesAndBloomPruningMatchUnprunedAndPlaintextScans) {
    test::ScopedTempDirectory directory("encrypted-index-reference");
    std::vector<int32_t> tail;
    for (int32_t value = 902; value < 1024; value += 2) {
        tail.push_back(value);
    }
    for (bool encrypted : {false, true}) {
        const auto bytes =
                java_fixture(encrypted ? "indexes_java.parquet" : "indexes_java_plain.parquet");
        const auto path = directory.path() / (encrypted ? "encrypted.parquet" : "plain.parquet");
        {
            std::ofstream out(path, std::ios::binary);
            out.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
        }
        for (bool pruning : {false, true}) {
            verify_java_index_scan(path, encrypted, pruning, 900, false, tail);
            verify_java_index_scan(path, encrypted, pruning, 3, true, {});
            verify_java_index_scan(path, encrypted, pruning, 900, true, {900});
        }
    }
}

TEST(ParquetEncryptionTest, MissingEncryptedBloomFilterRetainsCandidateRowGroups) {
    auto info = parameters();
    ParquetFileContext context;
    io::FileDescription description;
    ASSERT_TRUE(context.open(std::make_shared<EncryptionMemoryReader>(encrypted_file()), nullptr,
                             false, description, false, false, &info)
                        .ok());
    std::vector<std::unique_ptr<ParquetColumnSchema>> schema;
    ASSERT_TRUE(build_parquet_column_schema(context.native_metadata->schema(), &schema).ok());
    FileScanRequest request;
    request.local_positions.emplace(LocalColumnId(0), LocalIndex(0));
    request.predicate_columns = {LocalColumnIndex::top_level(LocalColumnId(0))};
    request.conjuncts = {
            VExprContext::create_shared(std::make_shared<EncryptedIndexPredicate>(3, true))};
    std::vector<int> selected;
    ParquetPruningStats stats;
    auto status = select_row_groups_by_metadata(
            context.native_metadata->to_thrift(), schema, request, nullptr, &selected, true, &stats,
            nullptr, nullptr, &context, {}, ParquetMetadataProbeMode::EXPENSIVE_ONLY);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(selected, (std::vector<int> {0, 1}));
    EXPECT_EQ(stats.bloom_filter_conservative_fallbacks, 2);
    ASSERT_TRUE(context.close().ok());
}

void verify_index_module_binding(
        const std::vector<uint8_t>& bytes, const tparquet::ColumnChunk& chunk,
        const std::shared_ptr<ParquetColumnCrypto>& correct,
        const std::vector<std::shared_ptr<ParquetColumnCrypto>>& mismatched) {
    for (auto module : {ParquetMetadataModule::COLUMN_INDEX, ParquetMetadataModule::OFFSET_INDEX}) {
        const bool column = module == ParquetMetadataModule::COLUMN_INDEX;
        const auto offset = column ? chunk.column_index_offset : chunk.offset_index_offset;
        const auto length = column ? chunk.column_index_length : chunk.offset_index_length;
        const auto ciphertext = std::span(bytes).subspan(offset, length);
        DorisVector<uint8_t> plaintext;
        ASSERT_TRUE(correct->decrypt_metadata(module, ciphertext, &plaintext).ok());
        for (const auto& crypto : mismatched) {
            EXPECT_FALSE(crypto->decrypt_metadata(module, ciphertext, &plaintext).ok());
        }
        const auto swapped =
                column ? ParquetMetadataModule::OFFSET_INDEX : ParquetMetadataModule::COLUMN_INDEX;
        EXPECT_FALSE(correct->decrypt_metadata(swapped, ciphertext, &plaintext).ok());
    }
}

TEST(ParquetEncryptionTest, IndexAuthenticationBindsModuleRowGroupColumnAndFile) {
    auto bytes = encrypted_file();
    auto info = parameters();
    ParquetFileContext context;
    ParquetFileContext other_file;
    io::FileDescription description;
    ASSERT_TRUE(context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                             description, false, false, &info)
                        .ok());
    ASSERT_TRUE(other_file
                        .open(std::make_shared<EncryptionMemoryReader>(encrypted_file()), nullptr,
                              false, description, false, false, &info)
                        .ok());
    const auto& chunk = context.native_metadata->to_thrift().row_groups[0].columns[0];
    std::shared_ptr<ParquetColumnCrypto> correct;
    std::shared_ptr<ParquetColumnCrypto> wrong_group;
    std::shared_ptr<ParquetColumnCrypto> wrong_column;
    std::shared_ptr<ParquetColumnCrypto> wrong_file;
    ASSERT_TRUE(context.native_metadata->encryption()->column_crypto(chunk, 0, 0, &correct).ok());
    ASSERT_TRUE(
            context.native_metadata->encryption()->column_crypto(chunk, 1, 0, &wrong_group).ok());
    ASSERT_TRUE(
            context.native_metadata->encryption()->column_crypto(chunk, 0, 1, &wrong_column).ok());
    ASSERT_TRUE(
            other_file.native_metadata->encryption()->column_crypto(chunk, 0, 0, &wrong_file).ok());
    verify_index_module_binding(bytes, chunk, correct, {wrong_group, wrong_column, wrong_file});
    ASSERT_TRUE(context.close().ok());
    ASSERT_TRUE(other_file.close().ok());
}

// Both loaders must reject incomplete authenticated maps before they can prune rows.
TEST(ParquetEncryptionTest, EncryptedIndexesRejectUncoveredDataSuffix) {
    const auto bytes = encrypted_file();
    auto info = parameters();
    for (bool offset_only : {false, true}) {
        SCOPED_TRACE(offset_only);
        auto file = std::make_shared<EncryptionMemoryReader>(bytes);
        ParquetFileContext context;
        io::FileDescription description;
        ASSERT_TRUE(context.open(file, nullptr, false, description, false, false, &info).ok());
        auto metadata = context.native_metadata->to_thrift();
        auto& chunk = metadata.row_groups[0].columns[0].meta_data;
        // An index ending before its owning chunk can omit a data page. Its authenticated
        // ordinals cannot authorize pruning, even when every listed location is in bounds.
        chunk.__set_total_compressed_size(chunk.total_compressed_size + 1);
        auto invalid_metadata = std::make_unique<NativeParquetMetadata>(
                std::move(metadata), 0, context.native_metadata->encryption());
        context.native_metadata = invalid_metadata.get();
        std::unordered_map<int, NativeParquetPageIndex> pages;
        std::unordered_map<int, tparquet::OffsetIndex> offsets;
        const auto status = offset_only ? context.load_native_offset_indexes(0, {0}, &offsets)
                                        : context.load_native_page_indexes(0, {0}, &pages);
        EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
        EXPECT_NE(status.to_string().find("[INVALID_INDEX]"), std::string::npos) << status;
        ASSERT_TRUE(context.close().ok());
    }
}

TEST(ParquetEncryptionTest, EncryptedIndexRangesRejectInvalidOffsetsBeforeIo) {
    auto bytes = encrypted_file();
    auto info = parameters();
    for (bool offset_only : {false, true}) {
        auto file = std::make_shared<EncryptionMemoryReader>(bytes);
        ParquetFileContext context;
        io::FileDescription description;
        ASSERT_TRUE(context.open(file, nullptr, false, description, false, false, &info).ok());
        auto metadata = context.native_metadata->to_thrift();
        metadata.row_groups[0].columns[0].__set_offset_index_offset(-1);
        auto crypto = context.native_metadata->encryption();
        auto invalid_metadata =
                std::make_unique<NativeParquetMetadata>(std::move(metadata), 0, crypto);
        context.native_metadata = invalid_metadata.get();
        const auto reads = file->read_count();
        std::unordered_map<int, NativeParquetPageIndex> pages;
        std::unordered_map<int, tparquet::OffsetIndex> offsets;
        const auto status = offset_only ? context.load_native_offset_indexes(0, {0}, &offsets)
                                        : context.load_native_page_indexes(0, {0}, &pages);
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(file->read_count(), reads);
        ASSERT_TRUE(context.close().ok());
    }
}

TEST(ParquetEncryptionTest, EncryptedBloomAuthenticationAndLengthFailuresPropagate) {
    const auto original = java_fixture("indexes_java.parquet");
    auto info = parameters(KEY, "synthetic-index-aad");
    ParquetFileContext base;
    io::FileDescription description;
    ASSERT_TRUE(base.open(std::make_shared<EncryptionMemoryReader>(original), nullptr, false,
                          description, false, false, &info)
                        .ok());
    const auto& metadata = base.native_metadata->to_thrift().row_groups[0].columns[0].meta_data;
    ASSERT_TRUE(metadata.__isset.bloom_filter_offset);
    const auto header_offset = static_cast<size_t>(metadata.bloom_filter_offset);
    const auto header_length =
            static_cast<size_t>(decode_fixed32_le(original.data() + header_offset)) + 4;
    for (int failure : {0, 1, 2}) {
        auto bytes = original;
        if (failure == 0) {
            bytes.at(header_offset + header_length - 1) ^= 1;
        } else if (failure == 1) {
            const auto offset = header_offset + header_length;
            const auto length = static_cast<size_t>(decode_fixed32_le(bytes.data() + offset)) + 4;
            bytes.at(offset + length - 1) ^= 1;
        } else {
            encode_fixed32_le(bytes.data() + header_offset, std::numeric_limits<uint32_t>::max());
        }
        ParquetFileContext context;
        ASSERT_TRUE(context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                                 description, false, false, &info)
                            .ok());
        std::vector<std::unique_ptr<ParquetColumnSchema>> schema;
        ASSERT_TRUE(build_parquet_column_schema(context.native_metadata->schema(), &schema).ok());
        FileScanRequest request;
        request.local_positions.emplace(LocalColumnId(0), LocalIndex(0));
        request.predicate_columns = {LocalColumnIndex::top_level(LocalColumnId(0))};
        request.conjuncts = {
                VExprContext::create_shared(std::make_shared<EncryptedIndexPredicate>(3, true))};
        const std::vector<int> candidate {0};
        std::vector<int> selected;
        ParquetPruningStats stats;
        const auto status = select_row_groups_by_metadata(context.native_metadata->to_thrift(),
                                                          schema, request, &candidate, &selected,
                                                          true, &stats, nullptr, nullptr, &context);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(
                status.to_string().find(failure == 2 ? "INVALID_MODULE_SIZE" : "DECRYPTION_FAILED"),
                std::string::npos);
        ASSERT_TRUE(context.close().ok());
    }
    ASSERT_TRUE(base.close().ok());
}

TEST(ParquetEncryptionTest, EncryptedIndexAuthenticationFailureIsNotOptional) {
    auto original = encrypted_file();
    auto info = parameters();
    ParquetFileContext original_context;
    io::FileDescription description;
    ASSERT_TRUE(original_context
                        .open(std::make_shared<EncryptionMemoryReader>(original), nullptr, false,
                              description, false, false, &info)
                        .ok());
    const auto chunk = original_context.native_metadata->to_thrift().row_groups[0].columns[0];
    for (bool column : {false, true}) {
        auto bytes = original;
        const auto offset = column ? chunk.column_index_offset : chunk.offset_index_offset;
        const auto length = column ? chunk.column_index_length : chunk.offset_index_length;
        bytes.at(offset + length - 1) ^= 1;
        ParquetFileContext context;
        ASSERT_TRUE(context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                                 description, false, false, &info)
                            .ok());
        std::unordered_map<int, NativeParquetPageIndex> pages;
        auto status = context.load_native_page_indexes(0, {0}, &pages);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("DECRYPTION_FAILED"), std::string::npos);
        ASSERT_TRUE(context.close().ok());
    }
    ASSERT_TRUE(original_context.close().ok());
}

std::vector<uint8_t> wide_index_file(bool encrypted) {
    auto sink = ::arrow::io::BufferOutputStream::Create().ValueOrDie();
    ::parquet::schema::NodeVector fields;
    for (int column = 0; column < 65; ++column) {
        fields.push_back(::parquet::schema::PrimitiveNode::Make("value_" + std::to_string(column),
                                                                ::parquet::Repetition::REQUIRED,
                                                                ::parquet::Type::BYTE_ARRAY));
    }
    auto schema =
            ::parquet::schema::GroupNode::Make("schema", ::parquet::Repetition::REQUIRED, fields);
    ::parquet::WriterProperties::Builder properties;
    properties.compression(::parquet::Compression::SNAPPY)
            ->disable_dictionary()
            ->enable_write_page_index()
            ->data_pagesize(256)
            ->write_batch_size(1);
    if (encrypted) {
        ::parquet::FileEncryptionProperties::Builder encryption {
                ::arrow::util::SecureString(std::string(KEY))};
        encryption.aad_prefix(AAD)->disable_aad_prefix_storage();
        properties.encryption(encryption.build());
    }
    auto writer = ::parquet::ParquetFileWriter::Open(
            sink, std::static_pointer_cast<::parquet::schema::GroupNode>(schema),
            properties.build());
    auto* group = writer->AppendRowGroup();
    for (int column = 0; column < 65; ++column) {
        auto* values = static_cast<::parquet::ByteArrayWriter*>(group->NextColumn());
        for (int row = 0; row < 1024; ++row) {
            std::string value(512, 'x');
            value.replace(0, 4, std::to_string(1000 + row));
            const ::parquet::ByteArray bytes(value.size(),
                                             reinterpret_cast<const uint8_t*>(value.data()));
            values->WriteBatch(1, nullptr, nullptr, &bytes);
        }
    }
    group->Close();
    writer->Close();
    auto bytes = sink->Finish().ValueOrDie();
    return {bytes->data(), bytes->data() + bytes->size()};
}

// GTest assertions expand into branches; keep the complete bounded-I/O scenario together.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
void verify_large_index_block(bool encrypted) {
    auto file = std::make_shared<EncryptionMemoryReader>(wide_index_file(encrypted));
    auto info = parameters();
    ParquetFileContext context;
    io::FileDescription description;
    ASSERT_TRUE(context.open(file, nullptr, false, description, false, false,
                             encrypted ? &info : nullptr)
                        .ok());
    const auto& chunks = context.native_metadata->to_thrift().row_groups[0].columns;
    std::unordered_set<int> leaves;
    int64_t span_end = chunks.front().column_index_offset;
    for (int column = 0; column < 65; ++column) {
        ASSERT_EQ(chunks[column].column_index_offset, span_end);
        ASSERT_LT(chunks[column].column_index_length, detail::MAX_SERIALIZED_PARQUET_INDEX_BYTES);
        span_end += chunks[column].column_index_length;
        leaves.insert(column);
    }
    // Each module fits the budget; only the writer's contiguous block exceeds it.
    ASSERT_GT(span_end - chunks.front().column_index_offset,
              detail::MAX_SERIALIZED_PARQUET_INDEX_BYTES);
    const auto reads = file->read_count();
    std::unordered_map<int, NativeParquetPageIndex> pages;
    const auto status = context.load_native_page_indexes(0, leaves, &pages);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(pages.size(), 65);
    for (const auto& [column, indexes] : pages) {
        EXPECT_EQ(indexes.column_index.null_pages.size(), 1024);
        EXPECT_EQ(indexes.offset_index.page_locations.size(), 1024);
    }
    // Two bounded ColumnIndex reads and one coalesced OffsetIndex read retain all leaves.
    EXPECT_EQ(file->read_count() - reads, 3);
    EXPECT_LE(file->max_read_size(), detail::MAX_SERIALIZED_PARQUET_INDEX_BYTES);
    if (encrypted) {
        // A tag failure in the last module must still fail after the earlier I/O block succeeded.
        file->_bytes.at(span_end - 1) ^= 1;
        const auto corrupt = context.load_native_page_indexes(0, leaves, &pages);
        EXPECT_FALSE(corrupt.ok());
        EXPECT_NE(corrupt.to_string().find("DECRYPTION_FAILED"), std::string::npos);
        EXPECT_TRUE(pages.empty());
    }
    ASSERT_TRUE(context.close().ok());
}

TEST(ParquetEncryptionTest, LargePlaintextIndexBlocksStayBounded) {
    verify_large_index_block(false);
}

TEST(ParquetEncryptionTest, LargeEncryptedIndexBlocksStayBounded) {
    verify_large_index_block(true);
}

TEST(ParquetEncryptionTest, ManyPageEncryptedIndexesFitNativeContainerBudget) {
    constexpr int32_t pages = 30000;
    auto file = std::make_shared<EncryptionMemoryReader>(
            encrypted_file(false, ::parquet::ParquetDataPageVersion::V1, KEY, false, pages));
    auto info = parameters();
    ParquetFileContext context;
    io::FileDescription description;
    ASSERT_TRUE(context.open(file, nullptr, false, description, false, false, &info).ok());
    for (int group = 0; group < 2; ++group) {
        std::unordered_map<int, NativeParquetPageIndex> indexes;
        const auto status = context.load_native_page_indexes(group, {0}, &indexes);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(indexes.size(), 1);
        EXPECT_EQ(indexes.at(0).column_index.min_values.size(), pages);
        EXPECT_EQ(indexes.at(0).column_index.max_values.size(), pages);
        ASSERT_EQ(indexes.at(0).offset_index.page_locations.size(), pages);
        EXPECT_EQ(indexes.at(0).offset_index.page_locations.back().first_row_index, pages - 1);
    }
    ASSERT_TRUE(context.close().ok());
}

std::vector<uint8_t> encrypted_histogram_file(int16_t max_definition_level, int32_t pages) {
    auto sink = ::arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto field = ::parquet::schema::PrimitiveNode::Make("value", ::parquet::Repetition::OPTIONAL,
                                                        ::parquet::Type::INT32);
    for (int level = 1; level < max_definition_level; ++level) {
        field = ::parquet::schema::GroupNode::Make("level_" + std::to_string(level),
                                                   ::parquet::Repetition::OPTIONAL, {field});
    }
    auto schema =
            ::parquet::schema::GroupNode::Make("schema", ::parquet::Repetition::REQUIRED, {field});
    ::parquet::FileEncryptionProperties::Builder encryption {
            ::arrow::util::SecureString(std::string(KEY))};
    encryption.aad_prefix(AAD)->disable_aad_prefix_storage();
    ::parquet::WriterProperties::Builder properties;
    properties.encryption(encryption.build())
            ->compression(::parquet::Compression::SNAPPY)
            ->disable_dictionary()
            ->enable_write_page_index()
            ->set_size_statistics_level(::parquet::SizeStatisticsLevel::PageAndColumnChunk)
            ->max_rows_per_page(1)
            ->data_pagesize(1)
            ->write_batch_size(1);
    auto writer = ::parquet::ParquetFileWriter::Open(
            sink, std::static_pointer_cast<::parquet::schema::GroupNode>(schema),
            properties.build());
    auto* group = writer->AppendRowGroup();
    auto* column = static_cast<::parquet::Int32Writer*>(group->NextColumn());
    for (int32_t row = 0; row < pages; ++row) {
        column->WriteBatch(1, &max_definition_level, nullptr, &row);
    }
    group->Close();
    writer->Close();
    auto bytes = sink->Finish().ValueOrDie();
    return {bytes->data(), bytes->data() + bytes->size()};
}

void verify_encrypted_histogram(int16_t max_definition_level, int32_t pages) {
    auto file = std::make_shared<EncryptionMemoryReader>(
            encrypted_histogram_file(max_definition_level, pages));
    auto info = parameters();
    ParquetFileContext context;
    io::FileDescription description;
    ASSERT_TRUE(context.open(file, nullptr, false, description, false, false, &info).ok());
    std::unordered_map<int, NativeParquetPageIndex> indexes;
    const auto status = context.load_native_page_indexes(0, {0}, &indexes);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(indexes.size(), 1);
    const auto& index = indexes.at(0);
    EXPECT_EQ(index.column_index.min_values.size(), pages);
    ASSERT_EQ(index.column_index.definition_level_histograms.size(),
              pages * (max_definition_level + 1));
    EXPECT_EQ(index.column_index.definition_level_histograms[max_definition_level], 1);
    EXPECT_EQ(index.column_index.definition_level_histograms.back(), 1);
    EXPECT_EQ(index.offset_index.page_locations.size(), pages);
    ASSERT_TRUE(context.close().ok());
}

TEST(ParquetEncryptionTest, NestedEncryptedHistogramsExceedFooterContainerLimit) {
    verify_encrypted_histogram(2, 22000);
}

TEST(ParquetEncryptionTest, DeepEncryptedHistogramsUseNativeCounterBudget) {
    verify_encrypted_histogram(100, 30000);
}

void verify_loaded_indexes(ParquetFileContext& context, int group,
                           std::unordered_map<int, tparquet::OffsetIndex>* offsets) {
    std::unordered_map<int, NativeParquetPageIndex> pages;
    ASSERT_TRUE(context.load_native_offset_indexes(group, {0}, offsets).ok());
    ASSERT_TRUE(context.load_native_page_indexes(group, {0}, &pages).ok());
    ASSERT_EQ(offsets->size(), 1);
    ASSERT_EQ(pages.size(), 1);
    ASSERT_EQ(offsets->at(0).page_locations.size(), 4);
    EXPECT_EQ(pages.at(0).column_index.null_pages.size(), 4);
}

void verify_indexed_row_group(ParquetFileContext& context,
                              const std::vector<std::unique_ptr<ParquetColumnSchema>>& schema,
                              const std::shared_ptr<EncryptionMemoryReader>& file, int group,
                              bool dictionary) {
    std::unordered_map<int, tparquet::OffsetIndex> offsets;
    ASSERT_NO_FATAL_FAILURE(verify_loaded_indexes(context, group, &offsets));
    // Skip the first two physical pages: the first page we decrypt still has AAD 2.
    RuntimeProfile profile("indexed_headers");
    ParquetColumnReaderProfile counters;
    counters.parse_page_header_count = profile.add_counter("ParsedHeaders", TUnit::UNIT);
    std::unique_ptr<ParquetColumnReader> reader;
    ASSERT_TRUE(NativeColumnReader::create(*schema[0], nullptr, file, context.native_metadata,
                                           group, {{2, 2}}, offsets, nullptr, std::nullopt, nullptr,
                                           nullptr, false, "", false, counters, &reader)
                        .ok());
    auto output = reader->type()->create_column();
    int64_t read = 0;
    ASSERT_TRUE(reader->skip(2).ok());
    const auto status = reader->read(2, output, &read);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(read, 2);
    ASSERT_EQ(output->size(), 2);
    EXPECT_EQ((*output)[0].get<TYPE_INT>(), group * 4 + 3);
    EXPECT_EQ((*output)[1].get<TYPE_INT>(), group * 4 + 4);
    reader->flush_profile();
    EXPECT_LT(counters.parse_page_header_count->value(), 4 + static_cast<int>(dictionary));
}

TEST(ParquetEncryptionTest, EncryptedIndexesLoadAndIndexedReadsKeepPhysicalPageOrdinals) {
    for (auto version :
         {::parquet::ParquetDataPageVersion::V1, ::parquet::ParquetDataPageVersion::V2}) {
        for (bool dictionary : {false, true}) {
            auto file =
                    std::make_shared<EncryptionMemoryReader>(encrypted_file(dictionary, version));
            auto info = parameters();
            ParquetFileContext context;
            io::FileDescription description;
            ASSERT_TRUE(context.open(file, nullptr, false, description, false, false, &info).ok());
            std::vector<std::unique_ptr<ParquetColumnSchema>> schema;
            ASSERT_TRUE(
                    build_parquet_column_schema(context.native_metadata->schema(), &schema).ok());
            for (int group : {0, 1}) {
                verify_indexed_row_group(context, schema, file, group, dictionary);
            }
            ASSERT_TRUE(context.close().ok());
        }
    }
}

TEST(ParquetEncryptionTest, LevelsOnlyReaderDecryptsNullableNestedShape) {
    auto file = std::make_shared<EncryptionMemoryReader>(java_fixture());
    auto info = parameters(KEY, "0123456789abcdef");
    ParquetFileContext context;
    io::FileDescription description;
    ASSERT_TRUE(context.open(file, nullptr, false, description, false, false, &info).ok());
    std::vector<std::unique_ptr<ParquetColumnSchema>> schema;
    ASSERT_TRUE(build_parquet_column_schema(context.native_metadata->schema(), &schema).ok());
    std::unique_ptr<CountColumnReader> reader;
    ASSERT_TRUE(CountColumnReader::create(file, context.native_metadata, 0, *schema[2], nullptr,
                                          nullptr, true, "synthetic-cache-key", {}, &reader)
                        .ok());
    int64_t read = 0;
    auto status = reader->read_levels(8, &read);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(read, 8);
    EXPECT_EQ(reader->definition_levels(),
              (std::vector<int16_t> {3, 3, 0, 1, 2, 3, 3, 3, 0, 1, 2, 3}));
    reader.reset();
    ASSERT_TRUE(context.close().ok());
}

TEST(ParquetEncryptionTest, PhysicalReaderAcceptsParametersWithoutOpeningSqlAdmission) {
    auto bytes = encrypted_file();
    test::ScopedTempDirectory directory("parquet-encryption");
    auto path = directory.path() / "data.parquet";
    {
        std::ofstream out(path, std::ios::binary);
        out.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    }
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_LOCAL;
    auto description = std::make_unique<io::FileDescription>();
    description->path = path;
    description->file_size = bytes.size();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ParquetReader reader(properties, description, nullptr, nullptr, std::nullopt, false,
                         std::nullopt, false, nullptr, parameters());
    ASSERT_TRUE(reader.init(&state).ok());
    auto request = std::make_shared<FileScanRequest>();
    request->non_predicate_columns = {LocalColumnIndex::top_level(LocalColumnId(0))};
    request->local_positions.emplace(LocalColumnId(0), LocalIndex(0));
    ASSERT_TRUE(reader.open(request).ok());
    bool eof = false;
    int64_t total = 0;
    while (!eof) {
        Block block;
        block.insert({std::make_shared<DataTypeInt32>()->create_column(),
                      std::make_shared<DataTypeInt32>(), "id"});
        size_t read = 0;
        auto status = reader.get_block(&block, &read, &eof);
        ASSERT_TRUE(status.ok()) << status;
        for (size_t row = 0; row < read; ++row) {
            EXPECT_EQ((*block.get_by_position(0).column)[row].get<TYPE_INT>(), ++total);
        }
    }
    EXPECT_EQ(total, 8);
    ASSERT_TRUE(reader.close().ok());
}
TEST(ParquetEncryptionTest, PlaintextFooterEncryptionStillRequiresAKey) {
    auto bytes = encrypted_file(true, ::parquet::ParquetDataPageVersion::V1, KEY, true);
    ParquetFileContext context;
    io::FileDescription description;
    auto status = context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, true,
                               description);
    EXPECT_NE(status.to_string().find("[MISSING_KEY]"), std::string::npos) << status;
}

TEST(ParquetEncryptionTest, WrongNonemptyFileAadFailsAuthentication) {
    std::vector<std::vector<Field>> rows;
    auto status = native_rows(encrypted_file(), parameters(KEY, "different-file-aad"), &rows);
    EXPECT_NE(status.to_string().find("[DECRYPTION_FAILED]"), std::string::npos) << status;
    EXPECT_EQ(status.to_string().find("different-file-aad"), std::string::npos);
}

TEST(ParquetEncryptionTest, EncryptedModuleBoundsAreCheckedBeforeAllocation) {
    auto info = parameters();
    std::shared_ptr<ParquetFileCrypto> file;
    ASSERT_TRUE(ParquetFileCrypto::create(info, crypto_metadata(), &file).ok());
    tparquet::ColumnChunk column;
    tparquet::ColumnCryptoMetaData metadata;
    metadata.__set_ENCRYPTION_WITH_FOOTER_KEY(tparquet::EncryptionWithFooterKey());
    column.__set_crypto_metadata(metadata);
    std::shared_ptr<ParquetColumnCrypto> crypto;
    ASSERT_TRUE(file->column_crypto(column, 0, 0, &crypto).ok());
    for (int32_t length :
         {-1, 0, 31, static_cast<int32_t>(MAX_ENCRYPTED_PARQUET_MODULE_BYTES) + 1}) {
        int32_t plaintext = -1;
        auto status = crypto->plaintext_size(length, &plaintext);
        EXPECT_NE(status.to_string().find("[INVALID_MODULE_SIZE]"), std::string::npos) << status;
    }
    int32_t plaintext = 0;
    EXPECT_TRUE(crypto->plaintext_size(MAX_ENCRYPTED_PARQUET_MODULE_BYTES, &plaintext).ok());
    EXPECT_EQ(plaintext, MAX_ENCRYPTED_PARQUET_MODULE_BYTES - 32);
    DorisVector<uint8_t> output;
    auto status = crypto->decrypt_header(std::vector<uint8_t> {0xff, 0xff, 0xff, 0xff}, false, 0,
                                         &output);
    EXPECT_NE(status.to_string().find("[INVALID_MODULE_SIZE]"), std::string::npos) << status;
    EXPECT_TRUE(output.empty());
    for (int32_t page : {-1, 32768}) {
        status = crypto->decrypt_header({}, false, page, &output);
        EXPECT_NE(status.to_string().find("[ORDINAL_OUT_OF_RANGE]"), std::string::npos) << status;
    }
}

// Assertion macros expand the module/row/column/page authentication checks into many branches.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST(ParquetEncryptionTest, AuthenticationBindsHeadersToModulesAndPhysicalOrdinals) {
    auto bytes = encrypted_file();
    auto info = parameters();
    ParquetFileContext context;
    io::FileDescription description;
    ASSERT_TRUE(context.open(std::make_shared<EncryptionMemoryReader>(bytes), nullptr, false,
                             description, false, false, &info)
                        .ok());
    const auto& column = context.native_metadata->to_thrift().row_groups[0].columns[0];
    size_t offset = column.meta_data.data_page_offset;
    size_t length = decode_fixed32_le(bytes.data() + offset) + 4;
    const auto header = std::span(bytes).subspan(offset, length);
    auto file = context.native_metadata->encryption();
    std::shared_ptr<ParquetColumnCrypto> first;
    std::shared_ptr<ParquetColumnCrypto> second;
    ASSERT_TRUE(file->column_crypto(column, 0, 0, &first).ok());
    ASSERT_TRUE(file->column_crypto(column, 0, 0, &second).ok());
    EXPECT_NE(first.get(), second.get());
    DorisVector<uint8_t> expected;
    ASSERT_TRUE(first->decrypt_header(header, false, 0, &expected).ok());
    DorisVector<uint8_t> output;
    EXPECT_FALSE(first->decrypt_header(header, true, 0, &output).ok());
    EXPECT_FALSE(first->decrypt_header(header, false, 1, &output).ok());
    EXPECT_FALSE(first->decrypt_page(header, false, 0, &output).ok());
    for (auto [row, col] : std::vector<std::pair<int, int>> {{1, 0}, {0, 1}}) {
        std::shared_ptr<ParquetColumnCrypto> other;
        ASSERT_TRUE(file->column_crypto(column, row, col, &other).ok());
        EXPECT_FALSE(other->decrypt_header(header, false, 0, &output).ok());
    }
    // A failed or interleaved decryptor must not contaminate another reader sharing the file key.
    ASSERT_TRUE(second->decrypt_header(header, false, 0, &output).ok());
    EXPECT_EQ(output, expected);
    ASSERT_TRUE(first->decrypt_header(header, false, 0, &output).ok());
    EXPECT_EQ(output, expected);
    ASSERT_TRUE(context.close().ok());
}

#else
TEST(ParquetEncryptionTest, DependencyBundleMustBeRebuiltForDecryption) {
    auto file = std::make_shared<EncryptionMemoryReader>(java_fixture());
    ParquetFileContext context;
    io::FileDescription description;
    auto info = parameters(KEY, "0123456789abcdef");
    auto status = context.open(file, nullptr, false, description, false, false, &info);
    EXPECT_NE(status.to_string().find("[PME_DEPENDENCY_UNAVAILABLE]"), std::string::npos) << status;
}
#endif

} // namespace
} // namespace doris::format::parquet
