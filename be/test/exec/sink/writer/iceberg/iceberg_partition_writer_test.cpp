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

#include <arrow/memory_pool.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <optional>

#include "core/data_type/data_type_number.h"
#include "cpp/sync_point.h"
#include "exec/sink/writer/iceberg/viceberg_partition_writer.h"
#include "exec/sink/writer/iceberg/viceberg_sort_writer.h"
#include "format/table/iceberg/schema_parser.h"
#include "format/transformer/viceberg_parquet_writer.h"
#include "format/transformer/vparquet_writer.h"
#include "io/fs/file_system.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/defer_op.h"
#include "util/timezone_utils.h"
#include "util/uid_util.h"

namespace doris {

class CleanupFileSystem final : public io::FileSystem {
public:
    CleanupFileSystem() : FileSystem("cleanup", io::FileSystemType::LOCAL) {}
    MOCK_METHOD(Status, create_file_impl,
                (const io::Path&, io::FileWriterPtr*, const io::FileWriterOptions*), (override));
    MOCK_METHOD(Status, open_file_impl,
                (const io::Path&, io::FileReaderSPtr*, const io::FileReaderOptions*), (override));
    MOCK_METHOD(Status, create_directory_impl, (const io::Path&, bool), (override));
    MOCK_METHOD(Status, delete_file_impl, (const io::Path&), (override));
    MOCK_METHOD(Status, batch_delete_impl, (const std::vector<io::Path>&), (override));
    MOCK_METHOD(Status, delete_directory_impl, (const io::Path&), (override));
    MOCK_METHOD(Status, exists_impl, (const io::Path&, bool*), (const, override));
    MOCK_METHOD(Status, file_size_impl, (const io::Path&, int64_t*), (const, override));
    MOCK_METHOD(Status, list_impl, (const io::Path&, bool, std::vector<io::FileInfo>*, bool*),
                (override));
    MOCK_METHOD(Status, rename_impl, (const io::Path&, const io::Path&), (override));
    MOCK_METHOD(Status, absolute_path, (const io::Path&, io::Path&), (const, override));
};

namespace {

class PublishingFileWriter final : public io::FileWriter {
public:
    PublishingFileWriter(std::vector<std::string>& events, bool& object_exists, State state,
                         bool fail_close)
            : _events(events),
              _object_exists(object_exists),
              _state(state),
              _fail_close(fail_close) {}
    ~PublishingFileWriter() override {
        // Model pending S3 work that must finish in destruction even after a failed close.
        if (_state != State::CLOSED) {
            _object_exists = true;
        }
        _events.emplace_back("destroy");
    }
    Status close(bool non_block = false) override {
        EXPECT_FALSE(non_block);
        EXPECT_TRUE(_state != State::CLOSED);
        _events.emplace_back("close");
        _object_exists = true;
        if (_fail_close) {
            return Status::IOError("injected close failure");
        }
        _state = State::CLOSED;
        return Status::OK();
    }
    Status appendv(const Slice*, size_t) override { return Status::OK(); }
    const io::Path& path() const override { return _path; }
    size_t bytes_appended() const override { return 0; }
    State state() const override { return _state; }

private:
    std::vector<std::string>& _events;
    bool& _object_exists;
    State _state;
    bool _fail_close;
    io::Path _path = "failed.parquet";
};

class StreamFileFormatTransformer final : public VFileFormatTransformer {
public:
    StreamFileFormatTransformer(const VExprContextSPtrs& output_exprs, io::FileWriter* writer)
            : VFileFormatTransformer(nullptr, output_exprs, false), _stream(writer) {}
    Status open() override { return Status::NotSupported("Referenced spatial CRS"); }
    Status write(const Block&) override { return Status::OK(); }
    Status close() override { return Status::IOError("transformer close failed"); }
    int64_t written_len() override { return 0; }

private:
    ParquetOutputStream _stream;
};

class FakeFileFormatTransformer final : public VFileFormatTransformer {
public:
    explicit FakeFileFormatTransformer(const VExprContextSPtrs& output_exprs,
                                       Status close_status = Status::OK(),
                                       bool* destroyed = nullptr)
            : VFileFormatTransformer(nullptr, output_exprs, false),
              _close_status(std::move(close_status)),
              _destroyed(destroyed) {}

    ~FakeFileFormatTransformer() override {
        if (_destroyed != nullptr) {
            *_destroyed = true;
        }
    }

    Status open() override { return Status::OK(); }
    Status write(const Block&) override { return Status::OK(); }
    Status close() override { return _close_status; }
    int64_t written_len() override { return 64; }

private:
    Status _close_status;
    bool* _destroyed;
};

TDataSink make_table_sink(std::optional<bool> collect_column_stats) {
    TIcebergTableSink iceberg_sink;
    if (collect_column_stats.has_value()) {
        iceberg_sink.__set_collect_column_stats(*collect_column_stats);
    }
    TDataSink sink;
    sink.__set_type(TDataSinkType::ICEBERG_TABLE_SINK);
    sink.__set_iceberg_table_sink(iceberg_sink);
    return sink;
}

} // namespace

class VIcebergPartitionWriterTest : public testing::Test {
protected:
    static std::unique_ptr<VIcebergPartitionWriter> make_writer(
            const TDataSink& sink, const VExprContextSPtrs& output_exprs,
            const iceberg::Schema& schema, const std::string* schema_json,
            const std::map<std::string, std::string>& hadoop_conf,
            TFileFormatType::type format = TFileFormatType::FORMAT_ORC,
            IcebergOutputLocation location = IcebergOutputLocation(
                    "/tmp/iceberg_partition_writer_test", "/tmp/iceberg_partition_writer_test")) {
        IPartitionWriterBase::WriteInfo write_info {.location = std::move(location),
                                                    .file_type = TFileType::FILE_LOCAL,
                                                    .broker_addresses = {}};
        return std::make_unique<VIcebergPartitionWriter>(
                sink, std::vector<std::optional<std::string>> {}, output_exprs, schema, schema_json,
                std::vector<std::string> {}, std::move(write_info), "data", 0, format,
                TFileCompressType::ZLIB, hadoop_conf);
    }

    static void install_fake_transformer(VIcebergPartitionWriter* writer,
                                         const VExprContextSPtrs& output_exprs,
                                         Status close_status = Status::OK(),
                                         bool* destroyed = nullptr) {
        writer->_file_format_transformer = std::make_unique<FakeFileFormatTransformer>(
                output_exprs, std::move(close_status), destroyed);
    }

    static void install_parquet_transformer(VIcebergPartitionWriter* writer,
                                            std::unique_ptr<VIcebergParquetWriter> transformer) {
        writer->_file_format_transformer = std::move(transformer);
    }

    static Status build_commit_data(VIcebergPartitionWriter* writer,
                                    TIcebergCommitData* commit_data) {
        return writer->_build_iceberg_commit_data(commit_data);
    }

    static bool collect_column_stats(const VIcebergPartitionWriter& writer) {
        return writer._collect_column_stats;
    }

    static void install_cleanup_resources(VIcebergPartitionWriter* writer,
                                          const VExprContextSPtrs& output_exprs,
                                          std::shared_ptr<io::FileSystem> fs,
                                          std::unique_ptr<io::FileWriter> file_writer,
                                          bool with_stream) {
        writer->_fs = std::move(fs);
        writer->_path = "failed.parquet";
        writer->_file_writer = std::move(file_writer);
        if (with_stream) {
            writer->_file_format_transformer = std::make_unique<StreamFileFormatTransformer>(
                    output_exprs, writer->_file_writer.get());
        }
    }

    static void cleanup_open_error(VIcebergPartitionWriter* writer) {
        writer->_defer_file_cleanup();
    }

    static void expect_referenced_crs_rejected_before_output(RuntimeState* state,
                                                             const iceberg::Schema& schema,
                                                             const std::string& json) {
        VExprContextSPtrs output_exprs;
        std::map<std::string, std::string> hadoop_conf;
        auto writer = make_writer(make_table_sink(false), output_exprs, schema, &json, hadoop_conf,
                                  TFileFormatType::FORMAT_PARQUET);
        writer->_write_info.location = IcebergOutputLocation(".", ".");
        writer->_file_name = "iceberg_rejected_crs_" + UniqueId::gen_uid().to_string();
        writer->_compress_type = TFileCompressType::ZSTD;

        const auto status = writer->open(state, nullptr, nullptr);

        ASSERT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Referenced spatial CRS"), std::string::npos);
        EXPECT_EQ(nullptr, writer->_fs);
        EXPECT_EQ(nullptr, writer->_file_writer);
        EXPECT_EQ(nullptr, writer->_file_format_transformer);
        EXPECT_TRUE(writer->_path.empty());
        EXPECT_TRUE(writer->close(status).ok());
    }
};

TEST_F(VIcebergPartitionWriterTest, RejectsReferencedSpatialCrsBeforeCreatingOutputResources) {
    TimezoneUtils::load_timezones_to_cache();
    auto* env = ExecEnv::GetInstance();
    auto* previous_pool = env->_arrow_memory_pool;
    env->_arrow_memory_pool = arrow::default_memory_pool();
    Defer restore_pool([&] { env->_arrow_memory_pool = previous_pool; });
    RuntimeState state;
    state.set_timezone("UTC");

    for (const std::string spatial_type :
         {R"json("geometry(projjson:my_crs)")json", R"json("geometry(PrOjJsOn:my_crs)")json",
          R"json("geography(projjson:my_crs,spherical)")json",
          R"json("geography(PrOjJsOn:my_crs,spherical)")json"}) {
        const std::vector<std::string> field_types {
                spatial_type,
                R"({"type":"struct","fields":[{"id":2,"name":"shape","required":false,"type":)" +
                        spatial_type + R"(}]})",
                R"({"type":"list","element-id":2,"element-required":false,"element":)" +
                        spatial_type + R"(})",
                R"({"type":"map","key-id":2,"key":)" + spatial_type +
                        R"(,"value-id":3,"value":"string","value-required":false})",
                R"({"type":"map","key-id":2,"key":"string","value-id":3,"value-required":false,"value":)" +
                        spatial_type + R"(})"};
        for (const auto& field_type : field_types) {
            SCOPED_TRACE(field_type);
            const std::string json =
                    R"({"type":"struct","fields":[{"id":1,"name":"payload","required":false,"type":)" +
                    field_type + R"(}]})";
            auto schema = iceberg::SchemaParser::from_json(json);
            for (int attempt = 0; attempt < 2; ++attempt) {
                expect_referenced_crs_rejected_before_output(&state, *schema, json);
            }
        }
    }
}

TEST_F(VIcebergPartitionWriterTest, FailedOpenFinishesUploadsBeforeDeletingObject) {
    for (bool with_stream : {false, true}) {
        for (bool fail_close : {false, true}) {
            VExprContextSPtrs output_exprs;
            iceberg::Schema schema(std::vector<iceberg::NestedField> {});
            std::string schema_json;
            std::map<std::string, std::string> hadoop_conf;
            auto writer = make_writer(make_table_sink(false), output_exprs, schema, &schema_json,
                                      hadoop_conf);
            std::vector<std::string> events;
            bool object_exists = false;
            auto fs = std::make_shared<CleanupFileSystem>();
            EXPECT_CALL(*fs, delete_file_impl(testing::_)).WillOnce([&](const io::Path&) {
                events.emplace_back("delete");
                object_exists = false;
                return Status::OK();
            });
            install_cleanup_resources(
                    writer.get(), output_exprs, fs,
                    std::make_unique<PublishingFileWriter>(
                            events, object_exists, io::FileWriter::State::OPENED, fail_close),
                    with_stream);
            cleanup_open_error(writer.get());
            writer.reset();
            EXPECT_FALSE(object_exists);
            ASSERT_GE(events.size(), 3);
            EXPECT_EQ("close", events.front());
            EXPECT_EQ("destroy", events[events.size() - 2]);
            EXPECT_EQ("delete", events.back());
        }
    }
}

TEST_F(VIcebergPartitionWriterTest, FailedOpenHandlesClosedAndAsyncClosingWriters) {
    for (auto state : {io::FileWriter::State::CLOSED, io::FileWriter::State::ASYNC_CLOSING}) {
        VExprContextSPtrs output_exprs;
        iceberg::Schema schema(std::vector<iceberg::NestedField> {});
        std::string schema_json;
        std::map<std::string, std::string> hadoop_conf;
        auto writer = make_writer(make_table_sink(false), output_exprs, schema, &schema_json,
                                  hadoop_conf);
        std::vector<std::string> events;
        bool object_exists = true;
        auto fs = std::make_shared<CleanupFileSystem>();
        EXPECT_CALL(*fs, delete_file_impl(testing::_)).WillOnce([&](const io::Path&) {
            events.emplace_back("delete");
            return Status::IOError("injected delete failure");
        });
        install_cleanup_resources(
                writer.get(), output_exprs, fs,
                std::make_unique<PublishingFileWriter>(events, object_exists, state, false), false);
        cleanup_open_error(writer.get());
        writer.reset();
        // A provider deletion failure can leave an object, but all publishing owners must
        // already be gone so destruction cannot recreate it after a later cleanup attempt.
        EXPECT_TRUE(object_exists);
        EXPECT_EQ(state == io::FileWriter::State::CLOSED ? 2 : 3, events.size());
        EXPECT_EQ("destroy", events[events.size() - 2]);
        EXPECT_EQ("delete", events.back());
    }
}

TEST_F(VIcebergPartitionWriterTest, FailedOpenFinishesUploadsBeforeOuterCleanup) {
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    auto writer =
            make_writer(make_table_sink(false), output_exprs, schema, &schema_json, hadoop_conf);
    std::vector<std::string> events;
    bool object_exists = false;
    auto fs = std::make_shared<CleanupFileSystem>();
    EXPECT_CALL(*fs, delete_file_impl(testing::_)).Times(0);
    install_cleanup_resources(
            writer.get(), output_exprs, fs,
            std::make_unique<PublishingFileWriter>(events, object_exists,
                                                   io::FileWriter::State::ASYNC_CLOSING, true),
            true);
    int cleanup_calls = 0;
    writer->_closed_file_callback = [&](std::shared_ptr<io::FileSystem> cleanup_fs,
                                        const std::string& path) {
        EXPECT_EQ(fs, cleanup_fs);
        EXPECT_EQ("failed.parquet", path);
        EXPECT_TRUE(object_exists);
        ASSERT_FALSE(events.empty());
        EXPECT_EQ("destroy", events.back());
        events.emplace_back("cleanup");
        ++cleanup_calls;
    };

    cleanup_open_error(writer.get());
    EXPECT_TRUE(writer->close(Status::Cancelled("injected open failure")).ok());
    writer.reset();
    EXPECT_EQ(1, cleanup_calls);
    EXPECT_EQ("cleanup", events.back());
}

TEST_F(VIcebergPartitionWriterTest, OrcSkipsFooterCollectionWhenMetricsAreDisabled) {
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    auto writer =
            make_writer(make_table_sink(false), output_exprs, schema, &schema_json, hadoop_conf);
    install_fake_transformer(writer.get(), output_exprs);

    TIcebergCommitData commit_data;
    ASSERT_TRUE(build_commit_data(writer.get(), &commit_data).ok());
    EXPECT_FALSE(commit_data.__isset.column_stats);
}

TEST_F(VIcebergPartitionWriterTest, CommitDataPreservesPartitionNullBitmap) {
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    IPartitionWriterBase::WriteInfo write_info {
            .location = IcebergOutputLocation("/tmp/iceberg_null_test", "/tmp/iceberg_null_test"),
            .file_type = TFileType::FILE_LOCAL,
            .broker_addresses = {}};
    VIcebergPartitionWriter writer(make_table_sink(false), {"null", std::nullopt, "ordinary", ""},
                                   output_exprs, schema, &schema_json, {}, std::move(write_info),
                                   "data", 0, TFileFormatType::FORMAT_ORC, TFileCompressType::ZLIB,
                                   hadoop_conf);
    install_fake_transformer(&writer, output_exprs);
    TIcebergCommitData commit;
    ASSERT_TRUE(build_commit_data(&writer, &commit).ok());
    EXPECT_EQ(std::vector<std::string>({"null", "null", "ordinary", ""}), commit.partition_values);
    ASSERT_TRUE(commit.__isset.partition_values_is_null);
    EXPECT_EQ(std::vector<bool>({false, true, false, false}), commit.partition_values_is_null);
}

TEST_F(VIcebergPartitionWriterTest, CommitDataRecordsTheTableFormOfTheLocation) {
    // The file is written through FE's normalized form; the commit must keep the table's own.
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    auto writer =
            make_writer(make_table_sink(false), output_exprs, schema, &schema_json, hadoop_conf,
                        TFileFormatType::FORMAT_ORC,
                        IcebergOutputLocation("s3://b/db/t/data/p=1", "oss://b/db/t/data/p=1"));
    install_fake_transformer(writer.get(), output_exprs);

    TIcebergCommitData commit_data;
    ASSERT_TRUE(build_commit_data(writer.get(), &commit_data).ok());
    EXPECT_EQ("oss://b/db/t/data/p=1/data-0.zlib.orc", commit_data.file_path);
    EXPECT_EQ(TFileContent::DATA, commit_data.file_content);
}

TEST_F(VIcebergPartitionWriterTest, ParquetKeepsSplitOffsetsWhenColumnMetricsAreDisabled) {
    TimezoneUtils::load_timezones_to_cache();
    auto* env = ExecEnv::GetInstance();
    auto* previous_pool = env->_arrow_memory_pool;
    env->_arrow_memory_pool = arrow::default_memory_pool();
    const auto path = "./iceberg_split_offsets_" + UniqueId::gen_uid().to_string() + ".parquet";
    auto fs = io::global_local_filesystem();
    Defer cleanup([&] {
        env->_arrow_memory_pool = previous_pool;
        static_cast<void>(fs->delete_file(path));
    });
    auto type = std::make_shared<DataTypeInt32>();
    auto output_exprs = MockSlotRef::create_mock_contexts(DataTypes {type});
    const std::string json =
            R"({"type":"struct","fields":[{"id":1,"name":"value","required":true,"type":"int"}]})";
    auto schema = iceberg::SchemaParser::from_json(json);
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(fs->create_file(path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    ParquetFileOptions options {.compression_type = TParquetCompressionType::SNAPPY,
                                .parquet_version = TParquetVersion::PARQUET_1_0,
                                .parquet_disable_dictionary = false,
                                .enable_int96_timestamps = false};
    auto transformer = std::make_unique<VIcebergParquetWriter>(
            &state, file_writer.get(), output_exprs, std::vector<std::string> {"value"}, false,
            options, &json, *schema);
    ASSERT_TRUE(transformer->open().ok());
    auto column = type->create_column();
    column->insert(Field::create_field<TYPE_INT>(7));
    Block block;
    block.insert({std::move(column), type, "value"});
    ASSERT_TRUE(transformer->write(block).ok());
    ASSERT_TRUE(transformer->close().ok());
    auto writer = make_writer(make_table_sink(false), output_exprs, *schema, &json, {},
                              TFileFormatType::FORMAT_PARQUET);
    install_parquet_transformer(writer.get(), std::move(transformer));
    TIcebergCommitData commit;
    ASSERT_TRUE(build_commit_data(writer.get(), &commit).ok());
    EXPECT_FALSE(commit.__isset.column_stats);
    ASSERT_TRUE(commit.__isset.split_offsets);
    ASSERT_EQ(1, commit.split_offsets.size());
    EXPECT_EQ(4, commit.split_offsets[0]);
}

TEST_F(VIcebergPartitionWriterTest, MissingPolicyKeepsCollectionEnabledForRollingUpgrade) {
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    auto writer = make_writer(make_table_sink(std::nullopt), output_exprs, schema, &schema_json,
                              hadoop_conf);

    EXPECT_TRUE(collect_column_stats(*writer));
}

TEST_F(VIcebergPartitionWriterTest, UnsupportedParquetCodecDoesNotCreateFile) {
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    IPartitionWriterBase::WriteInfo write_info {.location = IcebergOutputLocation(".", "."),
                                                .file_type = TFileType::FILE_LOCAL,
                                                .broker_addresses = {}};
    auto writer = std::make_unique<VIcebergPartitionWriter>(
            make_table_sink(std::nullopt), std::vector<std::optional<std::string>> {}, output_exprs,
            schema, &schema_json, std::vector<std::string> {}, std::move(write_info),
            "unsupported_parquet_codec_" + UniqueId::gen_uid().to_string(), 0,
            TFileFormatType::FORMAT_PARQUET, TFileCompressType::ZLIB, hadoop_conf);

    auto* sync_point = SyncPoint::get_instance();
    const bool sync_point_was_enabled = sync_point->get_enable();
    int create_file_calls = 0;
    SyncPoint::CallbackGuard callback_guard;
    sync_point->set_call_back(
            "LocalFileSystem::create_file_impl", [&](auto&&) { ++create_file_calls; },
            &callback_guard);
    sync_point->enable_processing();
    Defer restore_sync_point([&] {
        if (!sync_point_was_enabled) {
            sync_point->disable_processing();
        }
    });

    MockRuntimeState state;
    Status status = writer->open(&state, nullptr, nullptr);

    EXPECT_EQ(0, create_file_calls);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("Unsupported compress type"));
    EXPECT_EQ(nullptr, writer->_file_writer);
    ASSERT_NE(nullptr, writer->_fs);
    bool exists = true;
    ASSERT_TRUE(writer->_fs->exists(writer->_path, &exists).ok());
    EXPECT_FALSE(exists);
}

TEST_F(VIcebergPartitionWriterTest, SortWriterPropagatesUnderlyingCloseFailure) {
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    auto partition_writer = std::shared_ptr<VIcebergPartitionWriter>(
            make_writer(make_table_sink(false), output_exprs, schema, &schema_json, hadoop_conf));
    install_fake_transformer(partition_writer.get(), output_exprs,
                             Status::IOError("injected close failure"));
    VIcebergSortWriter sort_writer(partition_writer, TSortInfo(), 1024);
    MockRuntimeState state;
    sort_writer._runtime_state = &state;

    Status status = sort_writer.close(Status::OK());

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("injected close failure"), std::string::npos);
}

TEST_F(VIcebergPartitionWriterTest, FailedCloseDefersFileCleanupToOuterCallback) {
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    auto writer = std::shared_ptr<VIcebergPartitionWriter>(
            make_writer(make_table_sink(false), output_exprs, schema, &schema_json, hadoop_conf));
    bool transformer_destroyed = false;
    install_fake_transformer(writer.get(), output_exprs, Status::OK(), &transformer_destroyed);
    writer->_fs = io::global_local_filesystem();
    writer->_path = "/tmp/doris-iceberg-failed-close.orc";
    int cleanup_calls = 0;
    writer->_closed_file_callback = [&](std::shared_ptr<io::FileSystem> fs,
                                        const std::string& path) {
        EXPECT_EQ(writer->_fs, fs);
        EXPECT_EQ(writer->_path, path);
        EXPECT_TRUE(transformer_destroyed);
        ++cleanup_calls;
    };

    EXPECT_TRUE(writer->close(Status::Cancelled("injected write failure")).ok());
    EXPECT_EQ(1, cleanup_calls);
    EXPECT_EQ(0, writer->written_len());

    EXPECT_TRUE(writer->close(Status::Cancelled("injected write failure")).ok());
    EXPECT_EQ(1, cleanup_calls);
}

TEST_F(VIcebergPartitionWriterTest, RepeatedClosePreservesTerminalError) {
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    auto writer = std::shared_ptr<VIcebergPartitionWriter>(
            make_writer(make_table_sink(false), output_exprs, schema, &schema_json, hadoop_conf));
    install_fake_transformer(writer.get(), output_exprs, Status::IOError("injected close failure"));
    writer->_fs = io::global_local_filesystem();
    writer->_path = "/tmp/doris-iceberg-close-failure.orc";
    int cleanup_calls = 0;
    writer->_closed_file_callback = [&](std::shared_ptr<io::FileSystem>, const std::string&) {
        ++cleanup_calls;
    };

    Status first_status = writer->close(Status::OK());
    Status second_status = writer->close(Status::OK());

    EXPECT_FALSE(first_status.ok());
    EXPECT_FALSE(second_status.ok());
    EXPECT_NE(first_status.to_string().find("injected close failure"), std::string::npos);
    EXPECT_EQ(first_status, second_status);
    EXPECT_EQ(1, cleanup_calls);
}

TEST_F(VIcebergPartitionWriterTest, EosReservationIncludesActualSpillFanIn) {
    VExprContextSPtrs output_exprs;
    iceberg::Schema schema(std::vector<iceberg::NestedField> {});
    std::string schema_json;
    std::map<std::string, std::string> hadoop_conf;
    auto partition_writer = std::shared_ptr<VIcebergPartitionWriter>(
            make_writer(make_table_sink(false), output_exprs, schema, &schema_json, hadoop_conf));
    VIcebergSortWriter sort_writer(partition_writer, TSortInfo(), 1024);
    MockRuntimeState state;
    ObjectPool pool;
    auto row_desc = std::make_unique<MockRowDescriptor>(
            std::vector<DataTypePtr> {std::make_shared<DataTypeInt64>()}, &pool);
    auto ordering_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    std::vector<bool> is_asc_order {true};
    std::vector<bool> nulls_first {false};
    sort_writer._sorter = FullSorter::create_unique(ordering_expr_ctxs, -1, 0, &pool, is_asc_order,
                                                    nulls_first, *row_desc, &state, nullptr);
    sort_writer._sorted_spill_files.resize(12);

    const auto reservation = sort_writer.get_reserve_mem_size_components(&state, true, 0, 0);

    EXPECT_EQ(72 * 1024 * 1024, reservation.transient_workspace);
}

} // namespace doris
