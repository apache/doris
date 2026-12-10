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

#include "runtime/blob_reader.h"

#include <gtest/gtest.h>

#include <string>

#include "agent/be_exec_version_manager.h"
#include "core/column/column_file.h"
#include "core/column/column_nullable.h"
#include "core/column/column_varbinary.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/string_view.h"
#include "exec/sink/writer/vmysql_result_writer.h"
#include "exprs/function/array/function_array_element.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "exprs/mock_vexpr.h"
#include "exprs/table_function/vexplode_file.h"
#include "exprs/vexpr_context.h"
#include "format_v2/paimon/paimon_blob_storage_reader.h"
#include "format_v2/paimon/paimon_blob_test_util.h"
#include "runtime/runtime_state.h"
#include "testutil/mock/mock_query_context.h"

namespace doris {
namespace {
class BlobReaderTest : public format::blob_test::PaimonBlobTest {
protected:
    static TBlobReadResource paimon_resource(int source_id) {
        TPaimonBlobResource paimon_blob_resource;
        // Local resources exercise the
        // exact FileFactory/provider path without requiring an object-store service in BE UT.
        paimon_blob_resource.__set_file_type(TFileType::FILE_LOCAL);
        TBlobReadResource blob_read_resource;
        blob_read_resource.__set_source_id(source_id);
        blob_read_resource.__set_provider(TBlobReadProvider::PAIMON);
        blob_read_resource.__set_paimon_resource(paimon_blob_resource);
        return blob_read_resource;
    }

    static Status read_files(RuntimeState* runtime_state, const ColumnPtr& files,
                             ColumnPtr* result_column) {
        auto file_type = std::make_shared<DataTypeFile>();
        auto result_type = make_nullable(std::make_shared<DataTypeVarbinary>());
        Block block({{files, file_type, "file"}, {nullptr, result_type, "payload"}});
        auto function = SimpleFunctionFactory::instance().get_function(
                "fl_get_binary", {block.get_by_position(0)}, result_type);
        auto context = FunctionContext::create_context(runtime_state, result_type, {file_type});
        RETURN_IF_ERROR(
                function->open(context.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        auto status = function->execute(context.get(), block, {0}, 1, files->size());
        RETURN_IF_ERROR(function->close(context.get(),
                                        FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        RETURN_IF_ERROR(status);
        *result_column = block.get_by_position(1).column;
        return Status::OK();
    }

    static TBlobReadResource lance_resource(int source_id) {
        TLanceBlobResource lance_blob_resource;
        lance_blob_resource.__set_dataset_uri("s3://bucket/data.lance");
        lance_blob_resource.__set_version(7);
        lance_blob_resource.__set_column_name("image");
        TBlobReadResource blob_read_resource;
        blob_read_resource.__set_source_id(source_id);
        blob_read_resource.__set_provider(TBlobReadProvider::LANCE);
        blob_read_resource.__set_lance_resource(lance_blob_resource);
        return blob_read_resource;
    }

    static Field reference(uint32_t source_id, const std::string& uri, int64_t offset,
                           int64_t size) {
        File file(DataTypeFile::FIELD_COUNT);
        file.blob_source_id = source_id;
        file[0] = Field::create_field<TYPE_STRING>(uri);
        file[1] = Field::create_field<TYPE_BIGINT>(offset);
        file[2] = Field::create_field<TYPE_BIGINT>(size);
        return Field::create_field<TYPE_FILE>(std::move(file));
    }
};

TEST_F(BlobReaderTest, ReadsTransportedPayloadRangesAndDeduplicates) {
    const std::string payload = "shared BLOB payload";
    ASSERT_GT(payload.size(), StringView::kInlineSize);
    const auto payload_size = static_cast<int64_t>(payload.size());
    const auto blob = write_blob("payload.blob", 7, 0, {payload, ""});
    auto query = MockQueryContext::create();
    ASSERT_TRUE(query->init_blob_read_resources({{1, paimon_resource(1)}, {2, paimon_resource(2)}})
                        .ok());
    auto files = ColumnFile::create();
    files->insert(reference(1, blob.path, 4, payload_size));
    files->insert(reference(2, blob.path, 4, payload_size));
    files->insert(reference(1, blob.path, 4, payload_size));
    // Records have 16 framing bytes; the next payload follows its four-byte magic.
    files->insert(reference(2, blob.path, payload_size + 20, 0));
    // A consumer needs only query resources and transported FILE values, not scanner state.
    DataTypeFile type;
    const int version = BeExecVersionManager::get_newest_version();
    std::vector<char> wire(type.get_uncompressed_serialized_bytes(*files, version));
    type.serialize(*files, wire.data(), version);
    MutableColumnPtr restored = type.create_column();
    type.deserialize(wire.data(), &restored, version);
    RuntimeState state;
    state._query_ctx = query.get();
    ColumnPtr received = std::move(restored);
    ColumnPtr result;
    ASSERT_TRUE(read_files(&state, received, &result).ok());
    const auto& values = assert_cast<const ColumnVarbinary&>(
            assert_cast<const ColumnNullable&>(*result).get_nested_column());
    EXPECT_EQ(values.get_data_at(0).to_string(), payload);
    EXPECT_EQ(values.get_data_at(1).to_string(), payload);
    EXPECT_EQ(values.get_data_at(2).to_string(), payload);
    EXPECT_EQ(values.get_data()[0].data(), values.get_data()[2].data());
    EXPECT_EQ(values.get_data_at(3).size, 0);
    auto options = state.query_options();
    options.__set_paimon_blob_max_size(4);
    state.set_query_options(options);
    EXPECT_FALSE(read_files(&state, received, &result).ok());
}

TEST_F(BlobReaderTest, ReadsRawSubrangesAndResolvesUnknownLength) {
    const auto file = write_blob_bytes("external.data", 7, 0, 1, "prefixhello");
    auto resource = paimon_resource(1);
    auto query = MockQueryContext::create();
    ASSERT_TRUE(query->init_blob_read_resources({{1, resource}}).ok());
    RuntimeState state;
    state._query_ctx = query.get();
    auto files = ColumnFile::create();
    auto unknown = reference(1, "file:" + file.path, 6, 0);
    unknown.get<TYPE_FILE>()[DataTypeFile::SIZE_FIELD_INDEX] = Field();
    files->insert(unknown);
    auto eof = reference(1, file.path, 11, 0);
    eof.get<TYPE_FILE>()[DataTypeFile::SIZE_FIELD_INDEX] = Field();
    files->insert(eof);
    // A collection element can be an interior range without individual record framing.
    files->insert(reference(1, file.path, 7, 2));
    ColumnPtr received = std::move(files);
    ColumnPtr result;
    ASSERT_TRUE(read_files(&state, received, &result).ok());
    const auto& values = assert_cast<const ColumnNullable&>(*result).get_nested_column();
    EXPECT_EQ(values.get_data_at(0).to_string(), "hello");
    EXPECT_EQ(values.get_data_at(1).size, 0);
    EXPECT_EQ(values.get_data_at(2).to_string(), "el");
    auto options = state.query_options();
    options.__set_paimon_blob_max_size(4);
    state.set_query_options(options);
    const auto limited = read_files(&state, received, &result);
    EXPECT_TRUE(limited.is<ErrorCode::INVALID_ARGUMENT>()) << limited;
    EXPECT_NE(limited.to_string().find("paimon_blob_max_size=4"), std::string::npos);
}

TEST_F(BlobReaderTest, NormalizesDescriptorStoragePathsWithoutChangingPublicUris) {
    io::FileDescription file;
    auto context = read_context();
    _system_properties.system_type = TFileType::FILE_S3;
    _system_properties.properties["AWS_ENDPOINT"] = "https://oss-cn-test.aliyuncs.com/";
    for (const auto* scheme : {"s3", "s3a", "s3n", "oss", "cos", "cosn", "obs", "bos", "gs"}) {
        file.path = std::string(scheme) + "://images.prod/a.bin";
        format::paimon::PaimonBlobStorageReader::prepare_file_description(&file, context);
        EXPECT_EQ(file.path, "s3://images.prod/a.bin");
    }
    file.path = "s3://images.prod.oss-cn-test.aliyuncs.com/a.bin";
    format::paimon::PaimonBlobStorageReader::prepare_file_description(&file, context);
    EXPECT_EQ(file.path, "s3://images.prod.oss-cn-test.aliyuncs.com/a.bin");
    _system_properties.properties["doris.paimon.blob.oss_uri"] = "true";
    file.path = "oss://images.prod.oss-cn-test.aliyuncs.com/a.bin";
    format::paimon::PaimonBlobStorageReader::prepare_file_description(&file, context);
    EXPECT_EQ(file.path, "s3://images.prod/a.bin");
    file.path = "https://endpoint/bucket/a.bin";
    format::paimon::PaimonBlobStorageReader::prepare_file_description(&file, context);
    EXPECT_EQ(file.path, "https://endpoint/bucket/a.bin");
    _system_properties.system_type = TFileType::FILE_HDFS;
    for (const auto* uri : {"hdfs://other-nn:8020/a.bin", "viewfs://other-ns/a.bin"}) {
        file.path = uri;
        file.fs_name = "hdfs://catalog-nn:8020";
        format::paimon::PaimonBlobStorageReader::prepare_file_description(&file, context);
        EXPECT_EQ(file.fs_name,
                  file.path.substr(0, file.path.find('/', file.path.find("://") + 3)));
    }
    file.path = "/without-authority/a.bin";
    file.fs_name = "hdfs://catalog-nn:8020";
    format::paimon::PaimonBlobStorageReader::prepare_file_description(&file, context);
    EXPECT_EQ(file.fs_name, "hdfs://catalog-nn:8020");
}

TEST_F(BlobReaderTest, RejectsMissingSourcesAndInvalidRanges) {
    const auto blob = write_blob("payload.blob", 7, 0, {"hello"});
    auto query = MockQueryContext::create();
    ASSERT_TRUE(query->init_blob_read_resources({{1, paimon_resource(1)}}).ok());
    RuntimeState state;
    state._query_ctx = query.get();
    const auto read = [&](uint32_t source_id, const std::string& uri, int64_t offset,
                          int64_t length) {
        auto files = ColumnFile::create();
        files->insert(reference(source_id, uri, offset, length));
        ColumnPtr result;
        return read_files(&state, std::move(files), &result);
    };
    EXPECT_FALSE(read(9, blob.path, 4, 5).ok());
    EXPECT_FALSE(read(1, blob.path, -1, 5).ok());
    EXPECT_FALSE(read(1, blob.path, 4, 500).ok());
    EXPECT_FALSE(read(1, blob.path, 4, -2).ok());
    auto bytes = format::blob_test::make_blob_file({"hello"});
    bytes[4] ^= 1;
    const auto corrupt = write_blob_bytes("corrupt.blob", 7, 0, 1, bytes);
    auto files = ColumnFile::create();
    files->insert(reference(1, corrupt.path, 4, 5));
    ColumnPtr result;
    ASSERT_TRUE(read_files(&state, std::move(files), &result).ok());
    // Raw ranges return the stored payload bytes without interpreting the record's checksum.
    EXPECT_EQ(assert_cast<const ColumnNullable&>(*result)
                      .get_nested_column()
                      .get_data_at(0)
                      .to_string(),
              "iello");
}

TEST_F(BlobReaderTest, MysqlOutputKeepsPaimonAndLanceReferencesWithoutReading) {
    auto query = MockQueryContext::create();
    ASSERT_TRUE(query->init_blob_read_resources({{1, paimon_resource(1)}, {2, lance_resource(2)}})
                        .ok());
    RuntimeState state;
    state._query_ctx = query.get();
    auto options = state.query_options();
    options.__set_paimon_blob_max_size(1);
    state.set_query_options(options);
    auto files = ColumnFile::create();
    files->insert(reference(1, "/does/not/exist", 4, 100));
    files->insert(reference(2, "lance-blob://1", 0, 100));
    files->insert(reference(0, "s3://bucket/metadata-only", 0, 100));
    auto type = std::make_shared<DataTypeFile>();
    Block block({{std::move(files), type, "payload"}});
    auto expression = std::make_shared<MockVExpr>();
    expression->data_type() = type;
    const std::string name = "payload";
    EXPECT_CALL(*expression, expr_name()).WillRepeatedly(testing::ReturnRef(name));
    EXPECT_CALL(*expression,
                execute_column_impl(testing::_, testing::_, testing::_, testing::_, testing::_))
            .WillRepeatedly(testing::Invoke([](VExprContext*, const Block* input, const Selector*,
                                               size_t, ColumnPtr& result) {
                result = input->get_by_position(0).column;
                return Status::OK();
            }));
    VExprContextSPtrs expressions {std::make_shared<VExprContext>(expression)};
    auto sinker = std::make_shared<MySQLResultBlockBuffer>(TUniqueId(), &state, 1024);
    VMysqlResultWriter writer(sinker, expressions, nullptr, false);
    ASSERT_TRUE(writer.init(&state).ok());
    // Missing payloads and a low content limit must not affect reference output.
    ASSERT_TRUE(writer.write(&state, block).ok());
    ASSERT_EQ(sinker->_result_batch_queue.size(), 1);
    const auto& rows = sinker->_result_batch_queue.front()->result_batch.rows;
    ASSERT_EQ(rows.size(), 3);
    for (size_t row = 0; row < rows.size(); ++row) {
        EXPECT_NE(rows[row].find("\"inline\":null"), std::string::npos);
        EXPECT_NE(rows[row].find("\"size\":100"), std::string::npos);
    }
    EXPECT_NE(rows[0].find("/does/not/exist"), std::string::npos);
    EXPECT_NE(rows[1].find("lance-blob://1"), std::string::npos);
    EXPECT_NE(rows[2].find("s3://bucket/metadata-only"), std::string::npos);
}

TEST_F(BlobReaderTest, BinaryGetterReadsBoundContentAndPreservesNullsAndDescriptors) {
    const auto blob = write_blob("payload.blob", 7, 0, {"hello"});
    auto query = MockQueryContext::create();
    ASSERT_TRUE(query->init_blob_read_resources({{1, paimon_resource(1)}}).ok());
    RuntimeState state;
    state._query_ctx = query.get();
    auto files = ColumnFile::create();
    files->insert(reference(1, blob.path, 4, 5));
    files->insert(reference(0, blob.path, 4, 5));
    files->insert(reference(999, "/does/not/exist", 0, 7));
    File inline_value(DataTypeFile::FIELD_COUNT);
    inline_value[DataTypeFile::INLINE_FIELD_INDEX] =
            Field::create_field<TYPE_VARBINARY>(StringView());
    files->insert(Field::create_field<TYPE_FILE>(std::move(inline_value)));
    auto nulls = ColumnUInt8::create(4, 0);
    nulls->get_data()[2] = 1;
    auto type = std::make_shared<DataTypeFile>();
    auto input_type = make_nullable(type);
    auto output_type = type->get_element(DataTypeFile::INLINE_FIELD_INDEX);
    Block block({{ColumnNullable::create(std::move(files), std::move(nulls)), input_type, "file"},
                 {nullptr, output_type, "payload"}});
    auto function = SimpleFunctionFactory::instance().get_function(
            "fl_get_binary", {block.get_by_position(0)}, output_type);
    ASSERT_NE(function, nullptr);
    EXPECT_TRUE(function->is_blockable());
    auto context = FunctionContext::create_context(&state, output_type, {input_type});
    ASSERT_TRUE(function->open(context.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
    auto cloned_context = context->clone();
    EXPECT_EQ(context->get_function_state(FunctionContext::FunctionStateScope::FRAGMENT_LOCAL),
              cloned_context->get_function_state(
                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    ASSERT_TRUE(function->close(context.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
    context.reset();
    ASSERT_TRUE(function->execute(cloned_context.get(), block, {0}, 1, 4).ok());
    ASSERT_TRUE(function->close(cloned_context.get(),
                                FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
    const auto& result = block.get_by_position(1).column;
    EXPECT_EQ(result->get_data_at(0).to_string(), "hello");
    EXPECT_TRUE(result->is_null_at(1));
    EXPECT_TRUE(result->is_null_at(2));
    EXPECT_FALSE(result->is_null_at(3));
    EXPECT_EQ(result->get_data_at(3).size, 0);
}

TEST_F(BlobReaderTest, FieldAccessExposesReferencesWithoutReading) {
    auto query = MockQueryContext::create();
    ASSERT_TRUE(query->init_blob_read_resources({{1, paimon_resource(1)}, {2, lance_resource(2)}})
                        .ok());
    RuntimeState state;
    state._query_ctx = query.get();
    auto file_type = std::make_shared<DataTypeFile>();
    auto string_type = std::make_shared<DataTypeString>();
    for (size_t index : {DataTypeFile::INLINE_FIELD_INDEX, DataTypeFile::URI_FIELD_INDEX}) {
        auto files = ColumnFile::create();
        files->insert(reference(1, "/does/not/exist", 4, 5));
        files->insert(reference(2, "lance-blob://1", 0, 5));
        files->insert(reference(0, "s3://bucket/metadata", 0, 5));
        const auto selector =
                Field::create_field<TYPE_STRING>(file_type->get_element_names()[index]);
        Block block({{std::move(files), file_type, "file"},
                     {string_type->create_column_const(3, selector), string_type, "key"},
                     {nullptr, file_type->get_element(index), "value"}});
        auto context = FunctionContext::create_context(&state, file_type->get_element(index),
                                                       {file_type, string_type});
        FunctionArrayElement function;
        ASSERT_TRUE(function.execute_impl(context.get(), block, {0, 1}, 2, 3).ok());
        const auto& result = block.get_by_position(2).column;
        if (index == DataTypeFile::INLINE_FIELD_INDEX) {
            for (size_t row = 0; row < 3; ++row) EXPECT_TRUE(result->is_null_at(row));
        } else {
            EXPECT_EQ(result->get_data_at(0).to_string(), "/does/not/exist");
            EXPECT_EQ(result->get_data_at(1).to_string(), "lance-blob://1");
            EXPECT_EQ(result->get_data_at(2).to_string(), "s3://bucket/metadata");
        }
    }
    auto implementation = std::make_shared<FunctionArrayElement>();
    DefaultFunction file(implementation, {file_type, string_type}, file_type->get_element(0));
    EXPECT_FALSE(file.is_blockable());
    auto integer = std::make_shared<DataTypeInt64>();
    DefaultFunction array(implementation, {std::make_shared<DataTypeArray>(integer), integer},
                          make_nullable(integer));
    EXPECT_FALSE(array.is_blockable());
}

TEST_F(BlobReaderTest, ExplodeExposesReferencesWithoutReading) {
    auto query = MockQueryContext::create();
    ASSERT_TRUE(query->init_blob_read_resources({{1, paimon_resource(1)}, {2, lance_resource(2)}})
                        .ok());
    RuntimeState state;
    state._query_ctx = query.get();
    auto files = ColumnFile::create();
    files->insert(reference(1, "/does/not/exist", 4, 5));
    files->insert(reference(2, "lance-blob://1", 0, 5));
    files->insert(reference(0, "s3://bucket/metadata", 0, 5));
    auto file_type = std::make_shared<DataTypeFile>();
    Block block({{std::move(files), file_type, "file"}});
    auto root = std::make_shared<MockVExpr>();
    auto child = std::make_shared<MockVExpr>();
    EXPECT_CALL(*child,
                execute_column_impl(testing::_, testing::_, testing::_, testing::_, testing::_))
            .WillRepeatedly(testing::Invoke([](VExprContext*, const Block* input, const Selector*,
                                               size_t, ColumnPtr& result) {
                result = input->get_by_position(0).column;
                return Status::OK();
            }));
    root->add_child(child);
    auto context = std::make_shared<VExprContext>(root);
    VExplodeFileTableFunction explode;
    explode.set_expr_context(context);
    ASSERT_TRUE(explode.process_init(&block, &state).ok());
    auto struct_type = std::make_shared<DataTypeStruct>(file_type->get_elements(),
                                                        file_type->get_element_names());
    auto output = struct_type->create_column();
    for (size_t row = 0; row < 3; ++row) {
        explode.process_row(row);
        ASSERT_EQ(explode.get_value(output, 1), 1);
        const auto value = (*output)[row];
        const auto& fields = value.get<TYPE_STRUCT>();
        EXPECT_EQ(fields[DataTypeFile::SIZE_FIELD_INDEX].get<TYPE_BIGINT>(), 5);
        EXPECT_TRUE(fields[DataTypeFile::INLINE_FIELD_INDEX].is_null());
    }
    EXPECT_EQ((*output)[0].get<TYPE_STRUCT>()[0].get<TYPE_STRING>(), "/does/not/exist");
    EXPECT_EQ((*output)[1].get<TYPE_STRUCT>()[0].get<TYPE_STRING>(), "lance-blob://1");
    EXPECT_EQ((*output)[2].get<TYPE_STRUCT>()[0].get<TYPE_STRING>(), "s3://bucket/metadata");
    explode.process_close();
}

TEST_F(BlobReaderTest, CancellationStopsBeforeOpeningThePayload) {
    auto query = MockQueryContext::create();
    ASSERT_TRUE(query->init_blob_read_resources({{1, paimon_resource(1)}}).ok());
    RuntimeState state;
    state._query_ctx = query.get();
    state.cancel(Status::Cancelled("test cancelled"));
    auto files = ColumnFile::create();
    files->insert(reference(1, "/does/not/exist", 0, 7));
    ColumnPtr result;
    const auto status = read_files(&state, std::move(files), &result);
    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>());
}

TEST_F(BlobReaderTest, RejectsAmbiguousAndMismatchedResourceDeclarations) {
    auto mismatched_id = paimon_resource(1);
    EXPECT_FALSE(validate_blob_read_resource(2, mismatched_id).ok());
    auto ambiguous = paimon_resource(1);
    ambiguous.__set_lance_resource(lance_resource(1).lance_resource);
    EXPECT_FALSE(validate_blob_read_resource(1, ambiguous).ok());
    auto unpinned = lance_resource(1);
    unpinned.lance_resource.__set_version(0);
    EXPECT_FALSE(validate_blob_read_resource(1, unpinned).ok());
    auto missing_file_type = paimon_resource(1);
    missing_file_type.paimon_resource.__isset.file_type = false;
    EXPECT_FALSE(validate_blob_read_resource(1, missing_file_type).ok());

    auto wrong_provider = paimon_resource(1);
    wrong_provider.__set_provider(TBlobReadProvider::LANCE);
    EXPECT_FALSE(validate_blob_read_resource(1, wrong_provider).ok());
    wrong_provider = lance_resource(1);
    wrong_provider.__set_provider(TBlobReadProvider::PAIMON);
    EXPECT_FALSE(validate_blob_read_resource(1, wrong_provider).ok());
    auto unknown_provider = paimon_resource(1);
    // Deliberately inject an unassigned wire tag to exercise initialization's rejection path.
    // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
    unknown_provider.__set_provider(static_cast<TBlobReadProvider::type>(0));
    EXPECT_FALSE(validate_blob_read_resource(1, unknown_provider).ok());

    TBlobReadResource missing_payload;
    missing_payload.__set_source_id(1);
    missing_payload.__set_provider(TBlobReadProvider::LANCE);
    EXPECT_FALSE(validate_blob_read_resource(1, missing_payload).ok());
}

TEST_F(BlobReaderTest, RejectsMissingProvidersBeforePublishingResources) {
    auto missing_provider = lance_resource(1);
    missing_provider.__isset.provider = false;
    EXPECT_FALSE(validate_blob_read_resource(1, missing_provider).ok());
    missing_provider = paimon_resource(2);
    missing_provider.__isset.provider = false;
    EXPECT_FALSE(validate_blob_read_resource(2, missing_provider).ok());
    auto query = MockQueryContext::create();
    EXPECT_FALSE(
            query->init_blob_read_resources({{1, lance_resource(1)}, {2, missing_provider}}).ok());
    EXPECT_TRUE(query->get_blob_read_resources().empty());

    ASSERT_TRUE(query->init_blob_read_resources({{1, lance_resource(1)}, {2, paimon_resource(2)}})
                        .ok());

    // A later invalid entry must not publish even the preceding valid resource.
    auto invalid = paimon_resource(4);
    invalid.__set_provider(TBlobReadProvider::LANCE);
    EXPECT_FALSE(query->init_blob_read_resources({{3, paimon_resource(3)}, {4, invalid}}).ok());
    EXPECT_EQ(query->get_blob_read_resources().size(), 2);
    EXPECT_TRUE(query->get_blob_read_resources().contains(1));
    EXPECT_FALSE(query->get_blob_read_resources().contains(3));
}
} // namespace
} // namespace doris
