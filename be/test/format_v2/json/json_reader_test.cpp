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

#include "format_v2/json/json_reader.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/config.h"
#include "common/object_pool.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/value/bitmap_value.h"
#include "core/value/jsonb_value.h"
#include "cpp/obj-storage/client/obj_storage_client_factory.h"
#include "cpp/sync_point.h"
#include "exec/scan/scanner.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "format_v2/column_data.h"
#include "format_v2/native_table_reader.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/obj_storage_client_test_stub.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/threadpool.h"

namespace doris::format::json {
namespace {

class JsonPrefetchS3Client : public io::ObjStorageClientTestStub {
public:
    const std::string data = R"({"id":1,"name":"alice"})"
                             "\n";
    const std::thread::id scanner_thread = std::this_thread::get_id();
    std::atomic<size_t> foreground_reads {0};
    std::atomic<size_t> reads {0};

    io::ObjStorageHeadResult head_object(const io::ObjStoragePath&) override {
        return {.resp = io::ObjStorageResponse::OK(),
                .file_size = static_cast<long long>(data.size())};
    }

    io::ObjStorageResponse get_object(const io::ObjStoragePath&, void* buffer, size_t offset,
                                      size_t bytes_read, size_t* size_return) override {
        ++reads;
        if (std::this_thread::get_id() == scanner_thread) {
            ++foreground_reads;
        }
        EXPECT_LE(offset + bytes_read, data.size());
        *size_return = std::min(bytes_read, data.size() - offset);
        std::memcpy(buffer, data.data() + offset, *size_return);
        return io::ObjStorageResponse::OK();
    }

    // Only HEAD and GET belong to this read test. Explicit overrides avoid generating unused
    // gMock expectation helpers for this anonymous-namespace client.
    io::ObjStorageUploadResult create_multipart_upload(const io::ObjStoragePath&) override {
        return {.resp = unexpected_operation()};
    }

    io::ObjStorageResponse put_object(const io::ObjStoragePath&, std::string_view) override {
        return unexpected_operation();
    }

    io::ObjStorageUploadResult upload_part(const io::ObjStoragePath&, const std::string&,
                                           std::string_view, int) override {
        return {.resp = unexpected_operation()};
    }

    io::ObjStorageResponse complete_multipart_upload(
            const io::ObjStoragePath&, const std::string&,
            const std::vector<io::ObjStorageCompletedPart>&) override {
        return unexpected_operation();
    }

    io::ObjStorageResponse delete_objects(const io::ObjStoragePath&,
                                          std::vector<std::string>) override {
        return unexpected_operation();
    }

    io::ObjStorageResponse delete_object(const io::ObjStoragePath&) override {
        return unexpected_operation();
    }

    std::string generate_presigned_url(const io::ObjStoragePath&, int64_t) override {
        ADD_FAILURE() << "Unexpected signed URL request in JSON prefetch test";
        return {};
    }

    io::ObjStorageListPageResult list_objects_page(const io::ObjStoragePath&,
                                                   std::string_view) override {
        return {.resp = unexpected_operation()};
    }

private:
    static io::ObjStorageResponse unexpected_operation() {
        ADD_FAILURE() << "Unexpected object storage operation in JSON prefetch test";
        return {.status = {TStatusCode::NOT_IMPLEMENTED_ERROR,
                           "JSON prefetch test only supports HEAD and GET"},
                .http_code = 0};
    }
};

TFileScanRangeParams json_scan_params(bool read_json_by_line = true, bool strip_outer_array = false,
                                      std::string jsonpaths = "", std::string json_root = "",
                                      bool ignore_malformed = false) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_JSON);
    params.__set_file_type(TFileType::FILE_LOCAL);
    params.__set_compress_type(TFileCompressType::PLAIN);
    TFileAttributes attributes;
    TFileTextScanRangeParams text_params;
    text_params.__set_line_delimiter("\n");
    attributes.__set_text_params(std::move(text_params));
    attributes.__set_read_json_by_line(read_json_by_line);
    attributes.__set_strip_outer_array(strip_outer_array);
    attributes.__set_num_as_string(false);
    attributes.__set_fuzzy_parse(false);
    if (!jsonpaths.empty()) {
        attributes.__set_jsonpaths(std::move(jsonpaths));
    }
    if (!json_root.empty()) {
        attributes.__set_json_root(std::move(json_root));
    }
    if (ignore_malformed) {
        attributes.__set_openx_json_ignore_malformed(true);
    }
    params.__set_file_attributes(std::move(attributes));
    return params;
}

SlotDescriptor* make_test_slot(ObjectPool* pool, int slot_id, int slot_idx, DataTypePtr type,
                               const std::string& name) {
    TSlotDescriptor slot_desc;
    slot_desc.__set_id(slot_id);
    slot_desc.__set_parent(0);
    slot_desc.__set_slotType(type->to_thrift());
    slot_desc.__set_columnPos(slot_idx);
    slot_desc.__set_byteOffset(0);
    if (type->is_nullable()) {
        slot_desc.__set_nullIndicatorByte(slot_idx / 8);
        slot_desc.__set_nullIndicatorBit(slot_idx % 8);
    } else {
        slot_desc.__set_nullIndicatorByte(0);
        slot_desc.__set_nullIndicatorBit(-1);
    }
    slot_desc.__set_slotIdx(slot_idx);
    slot_desc.__set_isMaterialized(true);
    slot_desc.__set_colName(name);
    return pool->add(new SlotDescriptor(slot_desc));
}

std::vector<SlotDescriptor*> build_slots(ObjectPool* pool) {
    return {make_test_slot(pool, 0, 0, make_nullable(std::make_shared<DataTypeInt32>()), "id"),
            make_test_slot(pool, 1, 1, make_nullable(std::make_shared<DataTypeString>()), "name")};
}

std::vector<SlotDescriptor*> build_slots_with_required_name(ObjectPool* pool) {
    return {make_test_slot(pool, 0, 0, make_nullable(std::make_shared<DataTypeInt32>()), "id"),
            make_test_slot(pool, 1, 1, std::make_shared<DataTypeString>(), "name")};
}

std::vector<SlotDescriptor*> build_complex_slots(ObjectPool* pool) {
    auto varchar_type = make_nullable(std::make_shared<DataTypeString>(8, TYPE_VARCHAR));
    auto array_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>())));
    auto map_type = make_nullable(std::make_shared<DataTypeMap>(
            std::make_shared<DataTypeString>(4, TYPE_CHAR),
            make_nullable(std::make_shared<DataTypeString>(16, TYPE_VARCHAR))));
    auto struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {std::make_shared<DataTypeString>(8, TYPE_VARCHAR),
                       make_nullable(std::make_shared<DataTypeArray>(
                               make_nullable(std::make_shared<DataTypeInt32>())))},
            Strings {"name", "scores"}));
    return {make_test_slot(pool, 0, 0, varchar_type, "nickname"),
            make_test_slot(pool, 1, 1, array_type, "tags"),
            make_test_slot(pool, 2, 2, map_type, "props"),
            make_test_slot(pool, 3, 3, struct_type, "profile")};
}

std::unique_ptr<io::FileDescription> file_description(const std::string& path) {
    auto desc = std::make_unique<io::FileDescription>();
    desc->path = path;
    desc->file_size = static_cast<int64_t>(std::filesystem::file_size(path));
    desc->range_start_offset = 0;
    desc->range_size = desc->file_size;
    return desc;
}

std::filesystem::path write_json_file(const std::string& name, const std::string& content) {
    static const doris::test::ScopedTempDirectory test_dir("doris_format_v2_json_reader");
    const auto file_path = test_dir.path() / name;
    std::ofstream out(file_path);
    out << content;
    return file_path;
}

TFileRangeDesc file_range(const std::filesystem::path& file_path) {
    TFileRangeDesc range;
    range.__set_path(file_path.string());
    range.__set_start_offset(0);
    range.__set_size(static_cast<int64_t>(std::filesystem::file_size(file_path)));
    range.__set_file_size(static_cast<int64_t>(std::filesystem::file_size(file_path)));
    return range;
}

Block make_block(const std::vector<ColumnDefinition>& schema,
                 const std::vector<int32_t>& local_ids) {
    Block block;
    for (const auto local_id : local_ids) {
        const auto it = std::ranges::find_if(
                schema, [&](const auto& column) { return column.local_id == local_id; });
        EXPECT_TRUE(it != schema.end());
        block.insert({it->type->create_column(), it->type, it->name});
    }
    return block;
}

struct ReadResult {
    Status status;
    Status second_status = Status::OK();
    Block block;
    size_t rows = 0;
    bool eof = false;
    size_t second_rows = 0;
    bool second_eof = false;
    bool document_in_padding_buffer = false;
    size_t padding_buffer_size = 0;
    int64_t rejected_rows = 0;
    std::map<LocalColumnId, std::vector<uint8_t>> missing_fields;
    std::vector<ColumnDefinition> schema;
};

ReadResult read_once(const std::string& file_name, const std::string& content,
                     TFileScanRangeParams params, const std::vector<SlotDescriptor*>& slots,
                     const std::vector<int32_t>& requested_local_ids, bool read_twice = false,
                     bool is_hive_table = false, bool reject_invalid_rows = false,
                     std::optional<bool> track_missing_fields = std::nullopt) {
    const auto file_path = write_json_file(file_name, content);
    auto range = file_range(file_path);
    if (is_hive_table) {
        TTableFormatFileDesc table_format;
        table_format.__set_table_format_type("hive");
        range.__set_table_format_params(std::move(table_format));
    }

    auto system_properties = std::make_shared<io::FileSystemProperties>();
    system_properties->system_type = TFileType::FILE_LOCAL;
    auto desc = file_description(file_path.string());
    RuntimeProfile profile("json_v2_reader_test");
    MockRuntimeState state;
    auto io_ctx = std::make_shared<io::IOContext>();
    JsonReader reader(system_properties, desc, io_ctx, &profile, &params, range, slots);

    ReadResult result;
    result.status = reader.init(&state);
    if (!result.status.ok()) {
        return result;
    }
    result.status = reader.get_schema(&result.schema);
    if (!result.status.ok()) {
        return result;
    }

    auto request = std::make_shared<FileScanRequest>();
    request->reject_invalid_rows = reject_invalid_rows;
    request->track_missing_fields = track_missing_fields.value_or(reject_invalid_rows);
    for (size_t i = 0; i < requested_local_ids.size(); ++i) {
        request->local_positions.emplace(LocalColumnId(requested_local_ids[i]), LocalIndex(i));
    }
    result.status = reader.open(request);
    if (!result.status.ok()) {
        return result;
    }

    result.block = make_block(result.schema, requested_local_ids);
    result.status = reader.get_block(&result.block, &result.rows, &result.eof);
    result.document_in_padding_buffer = reader.TEST_document_in_padding_buffer();
    result.padding_buffer_size = reader.TEST_padding_buffer_size();
    result.rejected_rows = io_ctx->load_filtered_rows;
    result.missing_fields = reader.missing_fields();
    if (result.status.ok() && read_twice) {
        auto eof_block = make_block(result.schema, requested_local_ids);
        result.second_status =
                reader.get_block(&eof_block, &result.second_rows, &result.second_eof);
    }
    return result;
}

std::string nullable_string_at(const IColumn& column, size_t row) {
    const auto& nullable = assert_cast<const ColumnNullable&>(column);
    const auto& nested = assert_cast<const ColumnString&>(nullable.get_nested_column());
    return nested.get_data_at(row).to_string();
}

std::string string_at(const IColumn& column, size_t row) {
    const auto& nested = assert_cast<const ColumnString&>(column);
    return nested.get_data_at(row).to_string();
}

int32_t nullable_int_at(const IColumn& column, size_t row) {
    const auto& nullable = assert_cast<const ColumnNullable&>(column);
    const auto& nested = assert_cast<const ColumnInt32&>(nullable.get_nested_column());
    return nested.get_data()[row];
}

bool nullable_is_null_at(const IColumn& column, size_t row) {
    const auto& nullable = assert_cast<const ColumnNullable&>(column);
    return nullable.is_null_at(row);
}

class NullableIntGreaterThanExpr final : public VExpr {
public:
    NullableIntGreaterThanExpr(size_t block_position, int32_t value,
                               std::optional<size_t> child = std::nullopt)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE),
              _block_position(block_position),
              _value(value),
              _child(child) {}

    const std::string& expr_name() const override { return _name; }

    bool is_constant() const override { return false; }

    Status execute_column_impl(VExprContext*, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        DORIS_CHECK(block != nullptr);
        const auto& root = block->get_by_position(_block_position).get_nullable_column();
        const auto& nullable =
                _child ? assert_cast<const ColumnNullable&>(
                                 assert_cast<const ColumnStruct&>(root.get_nested_column())
                                         .get_column(*_child))
                       : root;
        const auto& data = assert_cast<const ColumnInt32&>(nullable.get_nested_column());

        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const auto source_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !root.is_null_at(source_row) && !nullable.is_null_at(source_row) &&
                               data.get_element(source_row) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    Status clone_node(VExprSPtr* cloned_expr) const override {
        DORIS_CHECK(cloned_expr != nullptr);
        *cloned_expr =
                std::make_shared<NullableIntGreaterThanExpr>(_block_position, _value, _child);
        return Status::OK();
    }

private:
    size_t _block_position;
    int32_t _value;
    std::optional<size_t> _child;
    const std::string _name = "NullableIntGreaterThanExpr";
};

VExprContextSPtr prepared_conjunct(RuntimeState* state, const VExprSPtr& expr) {
    auto context = VExprContext::create_shared(expr);
    auto status = context->prepare(state, RowDescriptor());
    EXPECT_TRUE(status.ok()) << status;
    status = context->open(state);
    EXPECT_TRUE(status.ok()) << status;
    return context;
}

} // namespace

// Exercise physical splits and compare the complete record sequence,
// since a row-count assertion alone can hide one lost record and one duplicated record.
class JsonReaderSplitTest : public testing::Test {
protected:
    void read_range(const std::filesystem::path& path, const std::string& delimiter, int64_t start,
                    int64_t size, std::vector<int32_t>* ids) {
        auto params = json_scan_params();
        params.file_attributes.text_params.__set_line_delimiter(delimiter);
        auto range = file_range(path);
        range.__set_start_offset(start);
        range.__set_size(size);
        ObjectPool pool;
        auto type = make_nullable(std::make_shared<DataTypeInt32>());
        std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, type, "id")};
        RuntimeProfile profile("json_split_test");
        MockRuntimeState state;
        state._batch_size = 2;

        auto read_blocks = [&](auto&& next_block) {
            bool eof = false;
            while (!eof) {
                Block block;
                block.insert({type->create_column(), type, "id"});
                size_t rows = 0;
                auto status = next_block(&block, &rows, &eof);
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_EQ(rows, block.rows());
                const auto& nullable =
                        assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
                const auto& column = assert_cast<const ColumnInt32&>(nullable.get_nested_column());
                for (size_t row = 0; row < rows; ++row) {
                    ASSERT_FALSE(nullable.is_null_at(row));
                    ids->push_back(column.get_element(row));
                }
            }
        };

        auto properties = std::make_shared<io::FileSystemProperties>();
        properties->system_type = TFileType::FILE_LOCAL;
        auto desc = file_description(path.string());
        desc->range_start_offset = start;
        desc->range_size = size;
        JsonReader reader(properties, desc, nullptr, &profile, &params, range, slots);
        ASSERT_TRUE(reader.init(&state).ok());
        auto request = std::make_shared<FileScanRequest>();
        request->local_positions.emplace(LocalColumnId(0), LocalIndex(0));
        ASSERT_TRUE(reader.open(request).ok());
        read_blocks([&](Block* block, size_t* rows, bool* eof) {
            return reader.get_block(block, rows, eof);
        });
    }
};

// Keep the exhaustive delimiter/split cross-product together to detect lost or duplicated rows.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(JsonReaderSplitTest, EveryByteBoundaryPreservesRecords) {
    // Includes single-byte delimiters, CRLF, UTF-8 bytes, and a delimiter longer than a record
    // to cover starts smaller than the amount of lookbehind. Test EOF with and without a delimiter.
    for (const std::string delimiter : {"\n", "\r\n", "ABCDE", "\xE2\x98\x83", "ABCDEFGHIJKLM"}) {
        for (bool trailing_delimiter : {false, true}) {
            SCOPED_TRACE(testing::Message()
                         << "delimiter=" << delimiter << ", trailing=" << trailing_delimiter);
            std::string content =
                    R"({"id":1})" + delimiter + R"({"id":2})" + delimiter + R"({"id":3})";
            if (trailing_delimiter) {
                content += delimiter;
            }
            const auto path = write_json_file("split_boundaries.json", content);
            const auto file_size = static_cast<int64_t>(content.size());
            const std::vector<int32_t> expected {1, 2, 3};
            std::vector<int32_t> unsplit;
            ASSERT_NO_FATAL_FAILURE(read_range(path, delimiter, 0, file_size, &unsplit));
            ASSERT_EQ(unsplit, expected);
            for (int64_t split = 1; split < file_size; ++split) {
                SCOPED_TRACE(testing::Message() << "split=" << split);
                std::vector<int32_t> ids;
                ASSERT_NO_FATAL_FAILURE(read_range(path, delimiter, 0, split, &ids));
                ASSERT_NO_FATAL_FAILURE(
                        read_range(path, delimiter, split, file_size - split, &ids));
                ASSERT_EQ(ids, expected);
            }
        }
    }
}

// Keep the exhaustive delimiter/split cross-product together to detect lost or duplicated rows.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(JsonReaderSplitTest, OverlappingDelimitersPreserveRecords) {
    for (const std::string delimiter : {"\n\n", "\r\n\r\n", " \t "}) {
        for (bool trailing_delimiter : {false, true}) {
            SCOPED_TRACE(testing::Message()
                         << "delimiter=" << delimiter << ", trailing=" << trailing_delimiter);
            // The delimiter followed by its prefix has overlapping matches. For "\n\n", a split
            // at byte 11 previously returned {1, 2, 2, 3}: the two splits matched different pairs
            // of newlines in the three-newline run before id=2.
            std::string content = R"({"id":1})" + delimiter +
                                  delimiter.substr(0, delimiter.size() / 2) + R"({"id":2})" +
                                  delimiter + R"({"id":3})";
            if (trailing_delimiter) {
                content += delimiter;
            }
            const auto path = write_json_file("overlapping_delimiters.json", content);
            const auto file_size = static_cast<int64_t>(content.size());
            const std::vector<int32_t> expected {1, 2, 3};
            std::vector<int32_t> unsplit;
            ASSERT_NO_FATAL_FAILURE(read_range(path, delimiter, 0, file_size, &unsplit));
            ASSERT_EQ(unsplit, expected);
            for (int64_t split = 1; split < file_size; ++split) {
                SCOPED_TRACE(testing::Message() << "split=" << split);
                std::vector<int32_t> ids;
                ASSERT_NO_FATAL_FAILURE(read_range(path, delimiter, 0, split, &ids));
                ASSERT_NO_FATAL_FAILURE(
                        read_range(path, delimiter, split, file_size - split, &ids));
                ASSERT_EQ(ids, expected);
            }
            std::vector<int32_t> ids;
            for (int64_t start = 0; start < file_size; ++start) {
                ASSERT_NO_FATAL_FAILURE(read_range(path, delimiter, start, 1, &ids));
            }
            EXPECT_EQ(ids, expected);
        }
    }
}

TEST_F(JsonReaderSplitTest, OverlappingDelimiterRunCrossesLookbehindBuffers) {
    const std::string delimiter = "\n\n";
    // An odd run longer than the alignment scratch buffer must be replayed from its true start.
    const std::string prefix = R"({"id":1})" + std::string(64 * 1024 + 3, '\n');
    const std::string content = prefix + R"({"id":2})" + delimiter + R"({"id":3})";
    const auto path = write_json_file("long_overlapping_delimiters.json", content);
    const auto file_size = static_cast<int64_t>(content.size());
    const auto split = static_cast<int64_t>(prefix.size());
    const std::vector<int32_t> expected {1, 2, 3};
    std::vector<int32_t> ids;
    ASSERT_NO_FATAL_FAILURE(read_range(path, delimiter, 0, split, &ids));
    ASSERT_NO_FATAL_FAILURE(read_range(path, delimiter, split, file_size - split, &ids));
    EXPECT_EQ(ids, expected);
}

TEST_F(JsonReaderSplitTest, FourRangesPreserveEveryRecord) {
    const std::string delimiter = "ABCDE";
    std::string content;
    std::vector<int32_t> expected;
    // Equal-width, distinct IDs retain deterministic byte boundaries while detecting duplicates.
    for (int32_t id = 100; id < 503; ++id) {
        content += "{\"id\":" + std::to_string(id) + "}" + delimiter;
        expected.push_back(id);
    }
    const auto path = write_json_file("four_ranges.json", content);
    const auto file_size = static_cast<int64_t>(content.size());
    const int64_t bytes_per_range = file_size / 4 + 1;
    std::vector<int32_t> ids;
    for (int64_t start = 0; start < file_size; start += bytes_per_range) {
        ASSERT_NO_FATAL_FAILURE(read_range(path, delimiter, start,
                                           std::min(bytes_per_range, file_size - start), &ids));
    }
    EXPECT_EQ(ids, expected);
}

// Cover line scans, whole-document scans, and schema probes through the same S3 reader lifecycle.
class JsonReaderPrefetchTest : public testing::TestWithParam<int> {
protected:
    // Each copy out of the prefetch buffer pauses this long. A copy of this small fixture takes
    // less than one tick of the clock on some platforms (1 us on macOS) and would count as 0.
    static constexpr auto kCopyPause = std::chrono::milliseconds(2);
    // At least half of it must show in CopyTime: the pause and the timer use different clocks.
    static constexpr int64_t kMinCopyTimeNs =
            std::chrono::duration_cast<std::chrono::nanoseconds>(kCopyPause).count() / 2;

    static void read_rows(JsonReader& reader, RuntimeState& state) {
        ASSERT_TRUE(reader.init(&state).ok());
        std::vector<ColumnDefinition> schema;
        ASSERT_TRUE(reader.get_schema(&schema).ok());
        auto request = std::make_shared<FileScanRequest>();
        request->local_positions.emplace(LocalColumnId(0), LocalIndex(0));
        request->local_positions.emplace(LocalColumnId(1), LocalIndex(1));
        ASSERT_TRUE(reader.open(request).ok());
        auto block = make_block(schema, {0, 1});
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader.get_block(&block, &rows, &eof).ok());
        ASSERT_EQ(rows, 1);
        EXPECT_EQ(nullable_int_at(*block.get_by_position(0).column, 0), 1);
        EXPECT_EQ(nullable_string_at(*block.get_by_position(1).column, 0), "alice");
        auto eof_block = make_block(schema, {0, 1});
        ASSERT_TRUE(reader.get_block(&eof_block, &rows, &eof).ok());
        EXPECT_EQ(rows, 0);
        EXPECT_TRUE(eof);
    }

    static void probe_schema(JsonReader& reader, RuntimeState& state) {
        std::vector<ColumnDefinition> schema;
        ASSERT_TRUE(reader.infer_schema(&state, &schema).ok());
        ASSERT_EQ(schema.size(), 2);
        EXPECT_EQ(schema[0].name, "id");
        EXPECT_EQ(schema[1].name, "name");
    }

    static void check_profile(JsonReader& reader, RuntimeProfile& profile) {
        ASSERT_TRUE(reader.close().ok());
        std::vector<std::pair<RuntimeProfile::Counter*, int64_t>> snapshots;
        for (const auto* name : {"PreRequestIO", "PreRequestBytes", "ReadTime", "CopyTime"}) {
            auto* counter = profile.get_counter(name);
            ASSERT_NE(counter, nullptr) << name;
            EXPECT_GT(counter->value(), 0) << name;
            snapshots.emplace_back(counter, counter->value());
        }
        EXPECT_GE(profile.get_counter("CopyTime")->value(), kMinCopyTimeNs);
        ASSERT_TRUE(reader.close().ok());
        for (const auto& [counter, collected] : snapshots) {
            EXPECT_EQ(counter->value(), collected);
        }
    }
};

TEST_P(JsonReaderPrefetchTest, ClosePublishesReadStatisticsOnce) {
    auto* env = ExecEnv::GetInstance();
    auto saved_pool = std::move(env->_buffered_reader_prefetch_thread_pool);
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard copy_guard;
    sync_point->set_call_back(
            "PrefetchBuffer::read_buffer:copy",
            [](auto&&) { std::this_thread::sleep_for(kCopyPause); }, &copy_guard);
    sync_point->enable_processing();
    Defer restore([&] {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
        env->_buffered_reader_prefetch_thread_pool.reset();
        env->_buffered_reader_prefetch_thread_pool = std::move(saved_pool);
        ObjStorageClientFactory::instance().clear_client_creator_for_test();
    });
    ASSERT_TRUE(ThreadPoolBuilder("JsonPrefetchTest")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&env->_buffered_reader_prefetch_thread_pool)
                        .ok());
    // A small fixture must still use prefetch rather than the in-memory S3 optimization.
    test::set_config(config::in_memory_file_size, 0);
    auto client = std::make_shared<JsonPrefetchS3Client>();
    ObjStorageClientFactory::instance().set_client_creator_for_test(
            [client](const ObjStorageClientConfig&) { return client; });
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_S3;
    properties->properties = {{"AWS_ENDPOINT", "http://json-prefetch.invalid"},
                              {"AWS_REGION", "test-region"}};
    auto desc = std::make_unique<io::FileDescription>();
    desc->path = "s3://json-prefetch/reader.json";
    desc->file_size = static_cast<int64_t>(client->data.size());
    desc->range_size = desc->file_size;
    TFileRangeDesc range;
    range.__set_path(desc->path);
    range.__set_start_offset(0);
    range.__set_size(desc->file_size);
    range.__set_file_size(desc->file_size);
    auto params = json_scan_params(GetParam() != 1);
    params.__set_file_type(TFileType::FILE_S3);
    ObjectPool pool;
    auto slots = build_slots(&pool);
    RuntimeProfile profile("json_prefetch_test");
    MockRuntimeState state;
    state._query_options.__set_enable_file_cache(false);
    io::FileReaderStats stats;
    auto io_ctx = std::make_shared<io::IOContext>();
    io_ctx->file_reader_stats = &stats;
    JsonReader reader(properties, desc, io_ctx, &profile, &params, range, slots);
    if (GetParam() == 2) {
        probe_schema(reader, state);
    } else {
        read_rows(reader, state);
    }
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_GT(stats.read_calls, 0);
    EXPECT_GT(stats.read_bytes, 0);
    ASSERT_NO_FATAL_FAILURE(check_profile(reader, profile));
    EXPECT_GT(client->reads.load(), 0);
    EXPECT_EQ(client->foreground_reads.load(), 0);
}

INSTANTIATE_TEST_SUITE_P(S3, JsonReaderPrefetchTest, testing::Values(0, 1, 2));

TEST(JsonReaderTest, ReadsRequestedColumnsInFileScanRequestOrder) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("order.jsonl",
                            R"({"id":1,"name":"alice"})"
                            "\n"
                            R"({"id":2,"name":"bob"})"
                            "\n",
                            json_scan_params(), slots, {1, 0}, true);

    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.schema.size(), 2);
    EXPECT_EQ(result.schema[0].name, "id");
    EXPECT_EQ(result.schema[0].local_id, 0);
    EXPECT_EQ(result.schema[1].name, "name");
    EXPECT_EQ(result.schema[1].local_id, 1);
    ASSERT_EQ(result.rows, 2);
    ASSERT_EQ(result.block.columns(), 2);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(0).column, 0), "alice");
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(0).column, 1), "bob");
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(1).column, 0), 1);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(1).column, 1), 2);
    ASSERT_TRUE(result.second_status.ok()) << result.second_status.to_string();
    EXPECT_EQ(result.second_rows, 0);
    EXPECT_TRUE(result.second_eof);
    EXPECT_FALSE(result.document_in_padding_buffer);
    // The buffer fits the longest line instead of a fixed 8 MB.
    EXPECT_EQ(result.padding_buffer_size,
              std::string_view(R"({"id":1,"name":"alice"})").size() + simdjson::SIMDJSON_PADDING);
}

TEST(JsonReaderTest, HiveColumnLookupIsCaseInsensitiveWithoutNormalizedKeys) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("hive_case.jsonl",
                            R"({"ID":7,"NaMe":"alice"})"
                            "\n",
                            json_scan_params(), slots, {0, 1}, false, true);
    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.rows, 1);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 0), 7);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 0), "alice");
}

TEST(JsonReaderTest, ReadsSingleDocumentOuterArray) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result =
            read_once("outer_array.json", R"([{"id":3,"name":"carol"},{"id":4,"name":"dave"}])",
                      json_scan_params(false, true), slots, {0, 1});

    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.rows, 2);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 0), 3);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 0), "carol");
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 1), 4);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 1), "dave");
    EXPECT_TRUE(result.document_in_padding_buffer);
    EXPECT_EQ(result.padding_buffer_size,
              std::string_view(R"([{"id":3,"name":"carol"},{"id":4,"name":"dave"}])").size() +
                      simdjson::SIMDJSON_PADDING);
}

TEST(JsonReaderTest, ReadsJsonRootByLine) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("json_root.jsonl",
                            R"({"payload":{"id":5,"name":"eve"}})"
                            "\n"
                            R"({"payload":{"id":6,"name":"frank"}})"
                            "\n",
                            json_scan_params(true, false, "", "$.payload"), slots, {0, 1});

    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.rows, 2);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 0), 5);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 0), "eve");
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 1), 6);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 1), "frank");
}

TEST(JsonReaderTest, ReadsJsonPathsBySourceSlotAndReturnsRequestedBlockOrder) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("jsonpaths.jsonl",
                            R"({"payload":{"id":7,"user":"grace"}})"
                            "\n"
                            R"({"payload":{"id":8,"user":"heidi"}})"
                            "\n",
                            json_scan_params(true, false, R"(["$.payload.id","$.payload.user"])"),
                            slots, {1, 0});

    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.rows, 2);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(0).column, 0), "grace");
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(0).column, 1), "heidi");
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(1).column, 0), 7);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(1).column, 1), 8);
}

TEST(JsonReaderTest, ReadsJsonPathsFromAnArraySelectedByJsonRoot) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once(
            "rooted_outer_array_jsonpaths.json",
            R"({"rows":[{"payload":{"id":12,"user":"kate"}},{"payload":{"id":13,"user":"leo"}}]})",
            json_scan_params(false, true, R"(["$.payload.id","$.payload.user"])", "$.rows"), slots,
            {0, 1});
    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.rows, 2);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 0), 12);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 1), "leo");
}

TEST(JsonReaderTest, ReadsJsonPathsFromSingleDocumentOuterArray) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once(
            "outer_array_jsonpaths.json",
            R"([{"payload":{"id":12,"user":"kate"}},{"payload":{"id":13,"user":"leo"}}])",
            json_scan_params(false, true, R"(["$.payload.id","$.payload.user"])"), slots, {0, 1});

    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.rows, 2);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 0), 12);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 0), "kate");
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 1), 13);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 1), "leo");
}

TEST(JsonReaderTest, FillsMissingNullableColumnWithNull) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("missing_nullable.jsonl",
                            R"({"id":9})"
                            "\n",
                            json_scan_params(), slots, {0, 1});

    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.rows, 1);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 0), 9);
    EXPECT_TRUE(nullable_is_null_at(*result.block.get_by_position(1).column, 0));
}

TEST(JsonReaderTest, ReturnsErrorForMissingRequiredColumn) {
    ObjectPool pool;
    auto slots = build_slots_with_required_name(&pool);
    auto result = read_once("missing_required.jsonl",
                            R"({"id":10})"
                            "\n",
                            json_scan_params(), slots, {0, 1});

    EXPECT_FALSE(result.status.ok());
}

TEST(JsonReaderTest, ReadsPresentRequiredColumn) {
    ObjectPool pool;
    auto slots = build_slots_with_required_name(&pool);
    auto result = read_once("present_required.jsonl",
                            R"({"id":14,"name":"mallory"})"
                            "\n",
                            json_scan_params(), slots, {0, 1});

    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.schema.size(), 2);
    EXPECT_TRUE(result.schema[0].type->is_nullable());
    EXPECT_FALSE(result.schema[1].type->is_nullable());
    ASSERT_EQ(result.rows, 1);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 0), 14);
    EXPECT_EQ(string_at(*result.block.get_by_position(1).column, 0), "mallory");
}

TEST(JsonReaderTest, StructPresencePreservesSiblingPositionAndEmptyEof) {
    ObjectPool pool;
    auto slots = build_complex_slots(&pool);
    const auto file_path = write_json_file(
            "profile_presence.jsonl", R"({"profile":{"name":"x","scores":[1]},"nickname":"first"})"
                                      "\n"
                                      R"({"profile":null,"nickname":"second"})"
                                      "\n");
    auto params = json_scan_params();
    auto range = file_range(file_path);
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_LOCAL;
    auto desc = file_description(file_path.string());
    RuntimeProfile profile("json_struct_presence");
    MockRuntimeState state;
    JsonReader reader(properties, desc, nullptr, &profile, &params, range, slots);
    ASSERT_TRUE(reader.init(&state).ok());
    auto request = std::make_shared<FileScanRequest>();
    FileScanRequestBuilder builder(request.get());
    ASSERT_TRUE(builder.add_non_predicate_column(LocalColumnIndex::nullability_only(3)).ok());
    ASSERT_TRUE(builder.add_non_predicate_column(LocalColumnId(0)).ok());
    ASSERT_TRUE(reader.open(request).ok());

    Block block;
    block.insert({make_nullable(std::make_shared<DataTypeUInt8>()), "profile"});
    block.insert({make_nullable(std::make_shared<DataTypeString>()), "nickname"});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader.get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    const auto& projected = block.get_by_position(0);
    EXPECT_EQ(remove_nullable(projected.type)->get_primitive_type(), TYPE_BOOLEAN);
    EXPECT_FALSE(projected.column->is_null_at(0));
    EXPECT_TRUE(projected.column->is_null_at(1));
    EXPECT_EQ(nullable_string_at(*block.get_by_position(1).column, 1), "second");

    auto empty = block.clone_empty();
    ASSERT_TRUE(reader.get_block(&empty, &rows, &eof).ok());
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
    EXPECT_EQ(empty.rows(), 0);
    EXPECT_TRUE(empty.get_by_position(0).type->equals(*projected.type));
}

void expect_whole_payload_children(const ColumnNullable& result) {
    EXPECT_TRUE(result.is_null_at(1));
    const auto& tuple = assert_cast<const ColumnStruct&>(result.get_nested_column());
    ASSERT_EQ(tuple.tuple_size(), 3);
    auto nested = [&](size_t index) -> const IColumn& {
        return assert_cast<const ColumnNullable&>(tuple.get_column(index)).get_nested_column();
    };
    EXPECT_EQ(nullable_int_at(assert_cast<const ColumnStruct&>(nested(0)).get_column(0), 0), 5);
    const auto& array = assert_cast<const ColumnArray&>(nested(1));
    ASSERT_EQ(array.get_offsets()[0], 1);
    EXPECT_EQ(nullable_int_at(array.get_data(), 0), 7);
    const auto& map = assert_cast<const ColumnMap&>(nested(2));
    ASSERT_EQ(map.get_offsets()[0], 1);
    EXPECT_EQ(nullable_int_at(map.get_values(), 0), 9);
}

TEST(JsonReaderTest, ChildlessPartialPreservesWholeSubtrees) {
    ObjectPool pool;
    const auto number = make_nullable(std::make_shared<DataTypeInt32>());
    const auto item =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {number}, Strings {"x"}));
    const auto array = make_nullable(std::make_shared<DataTypeArray>(number));
    const auto map = make_nullable(
            std::make_shared<DataTypeMap>(std::make_shared<DataTypeString>(), number));
    const auto payload = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {number, item, array, map}, Strings {"unused", "s", "a", "m"}));
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, item, "root"),
                                        make_test_slot(&pool, 1, 1, payload, "payload")};
    const auto path = write_json_file(
            "whole_subtrees.jsonl",
            R"({"root":{"x":3},"payload":{"unused":0,"s":{"x":5},"a":[7],"m":{"k":9}}})"
            "\n"
            R"({"root":null,"payload":null})"
            "\n");
    auto params = json_scan_params();
    auto range = file_range(path);
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_LOCAL;
    auto desc = file_description(path.string());
    RuntimeProfile profile("whole_subtrees");
    MockRuntimeState state;
    JsonReader reader(properties, desc, nullptr, &profile, &params, range, slots);
    ASSERT_TRUE(reader.init(&state).ok());
    auto request = std::make_shared<FileScanRequest>();
    FileScanRequestBuilder builder(request.get());
    ASSERT_TRUE(builder.add_non_predicate_column(LocalColumnIndex::partial_local(0)).ok());
    auto fields = LocalColumnIndex::partial_local(1);
    fields.children = {LocalColumnIndex::partial_local(1), LocalColumnIndex::partial_local(2),
                       LocalColumnIndex::partial_local(3)};
    ASSERT_TRUE(builder.add_non_predicate_column(fields).ok());
    ASSERT_TRUE(reader.open(request).ok());

    Block block;
    block.insert({item, "root"});
    block.insert({make_nullable(std::make_shared<DataTypeStruct>(DataTypes {item, array, map},
                                                                 Strings {"s", "a", "m"})),
                  "payload"});
    size_t rows = 0;
    bool eof = false;
    const auto status = reader.get_block(&block, &rows, &eof);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(rows, 2);
    const auto& root = block.get_by_position(0).get_nullable_column();
    EXPECT_TRUE(root.is_null_at(1));
    EXPECT_EQ(nullable_int_at(
                      assert_cast<const ColumnStruct&>(root.get_nested_column()).get_column(0), 0),
              3);
    expect_whole_payload_children(block.get_by_position(1).get_nullable_column());
}

TEST(JsonReaderTest, PartialStructProjectionFiltersByProjectedChildOrdinal) {
    ObjectPool pool;
    auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto payload_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {int_type, int_type}, Strings {"hidden", "kept"}));
    auto note_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, payload_type, "payload"),
                                        make_test_slot(&pool, 1, 1, note_type, "note")};
    const auto file_path = write_json_file("partial_struct_projection.jsonl",
                                           R"({"payload":{"hidden":100,"kept":1}})"
                                           "\n"
                                           R"({"payload":{"hidden":2,"kept":7},"note":null})"
                                           "\n");
    auto params = json_scan_params();
    auto range = file_range(file_path);
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_LOCAL;
    auto desc = file_description(file_path.string());
    RuntimeProfile profile("json_partial_struct_projection");
    MockRuntimeState state;
    JsonReader reader(properties, desc, nullptr, &profile, &params, range, slots);
    ASSERT_TRUE(reader.init(&state).ok());

    auto request = std::make_shared<FileScanRequest>();
    auto payload = LocalColumnIndex::partial_local(0);
    payload.children.push_back(LocalColumnIndex::local(1));
    ASSERT_TRUE(FileScanRequestBuilder(request.get()).add_predicate_column(payload).ok());
    request->reject_invalid_rows = true;
    request->track_missing_fields = true;
    ASSERT_TRUE(
            FileScanRequestBuilder(request.get()).add_non_predicate_column(LocalColumnId(1)).ok());
    request->conjuncts = {prepared_conjunct(
            &state, std::make_shared<NullableIntGreaterThanExpr>(0, 5, /*child=*/0))};
    ASSERT_TRUE(reader.open(request).ok());

    const auto projected_type =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"kept"}));
    Block block;
    block.insert({projected_type->create_column(), projected_type, "payload"});
    block.insert({note_type, "note"});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader.get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 1);
    ASSERT_EQ(block.rows(), 1);
    const auto& root = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& tuple = assert_cast<const ColumnStruct&>(root.get_nested_column());
    ASSERT_EQ(tuple.tuple_size(), 1);
    EXPECT_TRUE(block.get_by_position(0).type->equals(*projected_type));
    EXPECT_EQ(nullable_int_at(tuple.get_column(0), 0), 7);
    EXPECT_EQ(reader.missing_fields().at(LocalColumnId(1)), (std::vector<uint8_t> {0}));
    EXPECT_FALSE(eof);
}

TEST(JsonReaderTest, SynthesizesComplexFileSchemaFromSlotTypes) {
    ObjectPool pool;
    auto slots = build_complex_slots(&pool);
    const auto file_path = write_json_file("complex_schema.jsonl", "{}\n");
    auto params = json_scan_params();
    auto range = file_range(file_path);
    auto system_properties = std::make_shared<io::FileSystemProperties>();
    system_properties->system_type = TFileType::FILE_LOCAL;
    auto desc = file_description(file_path.string());
    RuntimeProfile profile("json_v2_reader_complex_schema_test");
    MockRuntimeState state;
    JsonReader reader(system_properties, desc, nullptr, &profile, &params, range, slots);

    ASSERT_TRUE(reader.init(&state).ok());
    std::vector<ColumnDefinition> schema;
    ASSERT_TRUE(reader.get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    EXPECT_EQ(schema[0].name, "nickname");
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_STRING);

    ASSERT_EQ(schema[1].children.size(), 1);
    EXPECT_EQ(schema[1].children[0].name, "element");
    EXPECT_EQ(schema[1].children[0].local_id, 0);
    EXPECT_EQ(remove_nullable(schema[1].children[0].type)->get_primitive_type(), TYPE_INT);

    ASSERT_EQ(schema[2].children.size(), 2);
    EXPECT_EQ(schema[2].children[0].name, "key");
    EXPECT_EQ(schema[2].children[1].name, "value");
    EXPECT_EQ(remove_nullable(schema[2].children[0].type)->get_primitive_type(), TYPE_STRING);
    EXPECT_EQ(remove_nullable(schema[2].children[1].type)->get_primitive_type(), TYPE_STRING);

    ASSERT_EQ(schema[3].children.size(), 2);
    EXPECT_EQ(schema[3].children[0].name, "name");
    EXPECT_EQ(schema[3].children[1].name, "scores");
    EXPECT_EQ(remove_nullable(schema[3].children[0].type)->get_primitive_type(), TYPE_STRING);
    ASSERT_EQ(schema[3].children[1].children.size(), 1);
    EXPECT_EQ(schema[3].children[1].children[0].name, "element");
    EXPECT_EQ(remove_nullable(schema[3].children[1].children[0].type)->get_primitive_type(),
              TYPE_INT);
}

TEST(JsonReaderTest, RejectsInvalidFileScanRequestsBeforeOpeningFile) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    const auto file_path = write_json_file("invalid_request.jsonl", "{}\n");
    auto params = json_scan_params();
    auto range = file_range(file_path);
    auto system_properties = std::make_shared<io::FileSystemProperties>();
    system_properties->system_type = TFileType::FILE_LOCAL;
    auto desc = file_description(file_path.string());
    RuntimeProfile profile("json_v2_reader_invalid_request_test");
    MockRuntimeState state;
    JsonReader reader(system_properties, desc, nullptr, &profile, &params, range, slots);
    ASSERT_TRUE(reader.init(&state).ok());

    auto unknown_column_request = std::make_shared<FileScanRequest>();
    unknown_column_request->local_positions.emplace(LocalColumnId(9), LocalIndex(0));
    auto status = reader.open(unknown_column_request);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("unknown local column id 9"), std::string::npos);

    auto invalid_position_request = std::make_shared<FileScanRequest>();
    invalid_position_request->local_positions.emplace(LocalColumnId(0), LocalIndex(2));
    status = reader.open(invalid_position_request);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("invalid block position 2"), std::string::npos);

    auto missing_position_request = std::make_shared<FileScanRequest>();
    missing_position_request->local_positions.emplace(LocalColumnId(0), LocalIndex(1));
    missing_position_request->local_positions.emplace(LocalColumnId(1), LocalIndex(1));
    status = reader.open(missing_position_request);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("misses block position 0"), std::string::npos);

    std::vector<ColumnDefinition> schema;
    ASSERT_TRUE(reader.get_schema(&schema).ok());
    auto block = make_block(schema, {0});
    size_t rows = 0;
    bool eof = false;
    status = reader.get_block(&block, &rows, &eof);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("reader is not open"), std::string::npos);
}

TEST(JsonReaderTest, LoadRejectsMalformedRecordsAndPreservesFieldPresence) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("load_missing.jsonl",
                            "not-json\n"
                            R"({"id":1})"
                            "\n"
                            R"({"id":2,"name":null})"
                            "\n"
                            R"({"id":3,"name":"ok"})"
                            "\n",
                            json_scan_params(), slots, {1, 0}, true, false, true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    ASSERT_EQ(result.rows, 3);
    EXPECT_EQ(result.rejected_rows, 1);
    EXPECT_TRUE(result.block.get_by_position(0).column->is_null_at(0));
    EXPECT_TRUE(result.block.get_by_position(0).column->is_null_at(1));
    EXPECT_EQ(result.missing_fields.at(LocalColumnId(1)), (std::vector<uint8_t> {1, 0, 0}));
    EXPECT_TRUE(result.second_status.ok());
    EXPECT_TRUE(result.second_eof);
}

TEST(JsonReaderTest, LoadRejectsUnmatchedArrayElementWithoutLosingSiblings) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("load_array.json",
                            R"([{"id":1,"name":"a"},{"unknown":2},{"id":3,"name":"c"}])",
                            json_scan_params(false, true), slots, {0, 1}, true, false, true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    EXPECT_EQ(result.rows, 2);
    EXPECT_EQ(result.rejected_rows, 1);
    EXPECT_TRUE(result.second_eof);
}

TEST(JsonReaderTest, ReturnsErrorForMalformedJsonByDefault) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("malformed_strict.jsonl",
                            "not-json\n"
                            R"({"id":11,"name":"judy"})"
                            "\n",
                            json_scan_params(), slots, {0, 1});

    EXPECT_FALSE(result.status.ok());
}

TEST(JsonReaderTest, IgnoresMalformedJsonAsNullRowsWhenConfigured) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("ignore_malformed.jsonl",
                            "not-json\n"
                            R"({"id":11,"name":"judy"})"
                            "\n",
                            json_scan_params(true, false, "", "", true), slots, {0, 1});

    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.rows, 2);
    EXPECT_TRUE(nullable_is_null_at(*result.block.get_by_position(0).column, 0));
    EXPECT_TRUE(nullable_is_null_at(*result.block.get_by_position(1).column, 0));
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 1), 11);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 1), "judy");
}

TEST(JsonReaderTest, IgnoredMalformedNestedArrayDoesNotPopulateFollowingEmptyArray) {
    for (const auto& paths : {std::string(), std::string(R"(["$.a"])")}) {
        SCOPED_TRACE(paths);
        ObjectPool pool;
        auto inner = make_nullable(
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>())));
        auto type = make_nullable(std::make_shared<DataTypeArray>(inner));
        std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, type, "a")};
        auto result =
                read_once("ignored_nested_array.jsonl",
                          R"({"a":[[1],2]})"
                          "\n"
                          R"({"a":[]})"
                          "\n",
                          json_scan_params(true, false, paths, "", true), slots, {0}, false, true);
        ASSERT_TRUE(result.status.ok()) << result.status;
        ASSERT_EQ(result.rows, 2);
        const auto& nullable =
                assert_cast<const ColumnNullable&>(*result.block.get_by_position(0).column);
        EXPECT_TRUE(nullable.is_null_at(0));
        EXPECT_FALSE(nullable.is_null_at(1));
        const auto& array = assert_cast<const ColumnArray&>(nullable.get_nested_column());
        EXPECT_EQ(array.get_offsets()[0], 0);
        EXPECT_EQ(array.get_offsets()[1], 0);
    }
}

TEST(JsonReaderTest, IgnoredMalformedMapDoesNotPopulateFollowingEmptyMap) {
    for (const auto& paths : {std::string(), std::string(R"(["$.m"])")}) {
        SCOPED_TRACE(paths);
        ObjectPool pool;
        auto values = make_nullable(
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>())));
        auto type = make_nullable(std::make_shared<DataTypeMap>(
                make_nullable(std::make_shared<DataTypeString>()), values));
        std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, type, "m")};
        auto result =
                read_once("ignored_map.jsonl",
                          R"({"m":{"good":[1],"bad":2}})"
                          "\n"
                          R"({"m":{}})"
                          "\n",
                          json_scan_params(true, false, paths, "", true), slots, {0}, false, true);
        ASSERT_TRUE(result.status.ok()) << result.status;
        ASSERT_EQ(result.rows, 2);
        const auto& nullable =
                assert_cast<const ColumnNullable&>(*result.block.get_by_position(0).column);
        EXPECT_TRUE(nullable.is_null_at(0));
        EXPECT_FALSE(nullable.is_null_at(1));
        const auto& map = assert_cast<const ColumnMap&>(nullable.get_nested_column());
        EXPECT_EQ(map.get_offsets()[0], 0);
        EXPECT_EQ(map.get_offsets()[1], 0);
    }
}

TEST(JsonReaderTest, SkipsEmptyJsonLine) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    auto result = read_once("empty_line.jsonl",
                            "\n"
                            R"({"id":15,"name":"nancy"})"
                            "\n",
                            json_scan_params(), slots, {0, 1});

    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    ASSERT_EQ(result.rows, 1);
    EXPECT_EQ(nullable_int_at(*result.block.get_by_position(0).column, 0), 15);
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 0), "nancy");
}

// Scenario: JSON, Native, CSV, and Hive text all share the same file-local filter order:
// delete conjuncts run first, ordinary conjuncts run second, and only ordinary conjuncts contribute
// to IOContext::predicate_filtered_rows. This guards the JSON caller of the shared helper because
// CSV/Text already assert the optional profile-counter path.
TEST(JsonReaderTest, AppliesDeleteAndNormalConjunctsWithPredicateFilterAccounting) {
    ObjectPool pool;
    auto slots = build_slots(&pool);
    const auto file_path = write_json_file("filters.jsonl", R"({"id":1,"name":"alice"})"
                                                            "\n"
                                                            R"({"id":2,"name":"bob"})"
                                                            "\n"
                                                            R"({"id":3,"name":"carol"})"
                                                            "\n");
    auto params = json_scan_params();
    auto range = file_range(file_path);
    auto system_properties = std::make_shared<io::FileSystemProperties>();
    system_properties->system_type = TFileType::FILE_LOCAL;
    auto desc = file_description(file_path.string());
    RuntimeProfile profile("json_v2_reader_filter_test");
    MockRuntimeState state;
    auto io_ctx = std::make_shared<io::IOContext>();
    JsonReader reader(system_properties, desc, io_ctx, &profile, &params, range, slots);

    ASSERT_TRUE(reader.init(&state).ok());
    std::vector<ColumnDefinition> schema;
    ASSERT_TRUE(reader.get_schema(&schema).ok());

    auto request = std::make_shared<FileScanRequest>();
    request->local_positions.emplace(LocalColumnId(0), LocalIndex(0));
    request->local_positions.emplace(LocalColumnId(1), LocalIndex(1));
    request->delete_conjuncts = {
            prepared_conjunct(&state, std::make_shared<NullableIntGreaterThanExpr>(0, 2))};
    request->conjuncts = {
            prepared_conjunct(&state, std::make_shared<NullableIntGreaterThanExpr>(0, 1))};
    ASSERT_TRUE(reader.open(request).ok());

    auto block = make_block(schema, {0, 1});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader.get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(nullable_int_at(*block.get_by_position(0).column, 0), 2);
    EXPECT_EQ(nullable_string_at(*block.get_by_position(1).column, 0), "bob");
    EXPECT_EQ(io_ctx->predicate_filtered_rows, 1);
}

// Partition-only scans have no file-local output columns, but still need one logical row per
// accepted JSON record so NativeTableReader can materialize the partition constants.
TEST(JsonReaderTest, EmptyFileProjectionPreservesRows) {
    ObjectPool pool;
    const auto slots = build_slots(&pool);
    for (const auto& source_slots : {slots, std::vector<SlotDescriptor*> {}}) {
        auto result = read_once("empty_projection.jsonl", "{\"id\":1}\n\n{}\n{\"id\":3}\n",
                                json_scan_params(), source_slots, {}, true, true);
        ASSERT_TRUE(result.status.ok()) << result.status;
        EXPECT_EQ(result.block.columns(), 0);
        EXPECT_EQ(result.rows, 3);
        EXPECT_FALSE(result.eof);
        EXPECT_TRUE(result.second_status.ok());
        EXPECT_EQ(result.second_rows, 0);
        EXPECT_TRUE(result.second_eof);
    }
}

TEST(JsonReaderTest, EmptyFileProjectionPreservesOuterArrayRows) {
    auto result = read_once("empty_projection_array.json", R"([{"id":1},{},{"id":3}])",
                            json_scan_params(false, true), {}, {}, true, true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    EXPECT_EQ(result.rows, 3);
    EXPECT_TRUE(result.second_status.ok());
    EXPECT_TRUE(result.second_eof);
}

TEST(JsonReaderTest, EmptyFileProjectionPreservesJsonRootRows) {
    auto result = read_once("empty_projection_root.jsonl",
                            "{\"payload\":{\"id\":1}}\n{\"payload\":{\"id\":2}}\n",
                            json_scan_params(true, false, "", "$.payload"), {}, {}, true, true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    EXPECT_EQ(result.rows, 2);
    EXPECT_TRUE(result.second_status.ok());
    EXPECT_TRUE(result.second_eof);
}

TEST(JsonReaderTest, EmptyFileProjectionHonorsJsonPaths) {
    ObjectPool pool;
    const auto slots = build_slots(&pool);
    auto result = read_once("empty_projection_jsonpaths.jsonl",
                            "{\"payload\":{\"id\":1}}\n{\"other\":2}\n{\"payload\":{\"id\":3}}\n",
                            json_scan_params(true, false, R"(["$.payload.id","$.payload.user"])"),
                            slots, {}, true, true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    EXPECT_EQ(result.rows, 2);
    EXPECT_TRUE(result.second_status.ok());
    EXPECT_TRUE(result.second_eof);
}

TEST(JsonReaderTest, EmptyFileProjectionPreservesRootJsonPathRows) {
    auto result = read_once("empty_projection_root_path.jsonl", "{\"id\":1}\n{}\n",
                            json_scan_params(true, false, R"(["$."])"), {}, {}, true, true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    EXPECT_EQ(result.rows, 2);
    EXPECT_TRUE(result.second_eof);
}

TEST(JsonReaderTest, EmptyFileProjectionPreservesRootedArrayJsonPathRows) {
    auto result = read_once("empty_projection_rooted_array.json",
                            R"({"rows":[{"payload":{"id":1}},{"other":2},{"payload":{"id":3}}]})",
                            json_scan_params(false, true, R"(["$.payload.id"])", "$.rows"), {}, {},
                            true, true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    EXPECT_EQ(result.rows, 2);
    EXPECT_TRUE(result.second_status.ok());
    EXPECT_TRUE(result.second_eof);
}

TEST(JsonReaderTest, EmptyFileProjectionPreservesMalformedNullRows) {
    auto result = read_once("empty_projection_malformed.jsonl", "not-json\n{\"id\":1}\n",
                            json_scan_params(true, false, "", "", true), {}, {}, true, true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    EXPECT_EQ(result.rows, 2);
    EXPECT_TRUE(result.second_status.ok());
    EXPECT_TRUE(result.second_eof);

    auto strict = read_once("empty_projection_strict.jsonl", "not-json\n", json_scan_params(), {},
                            {}, false, true);
    EXPECT_FALSE(strict.status.ok());
}

TEST(JsonReaderTest, EmptyFileProjectionPreservesEmptyInput) {
    for (const std::string content : {"", "\n", "[]\n"}) {
        auto result = read_once("empty_projection_empty.jsonl", content,
                                json_scan_params(true, true), {}, {}, false, true);
        ASSERT_TRUE(result.status.ok()) << result.status;
        EXPECT_EQ(result.rows, 0);
        EXPECT_TRUE(result.eof);
    }
}

TEST(JsonReaderTest, EmptyFileProjectionHonorsBatchSize) {
    const auto path = write_json_file("empty_projection_batches.jsonl",
                                      "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n"
                                      "{\"id\":4}\n{\"id\":5}\n");
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_LOCAL;
    auto desc = file_description(path.string());
    auto params = json_scan_params();
    RuntimeProfile profile("json_empty_projection_batches");
    MockRuntimeState state;
    state._batch_size = 2;
    JsonReader reader(properties, desc, std::make_shared<io::IOContext>(), &profile, &params,
                      file_range(path), {});
    ASSERT_TRUE(reader.init(&state).ok());
    ASSERT_TRUE(reader.open(std::make_shared<FileScanRequest>()).ok());
    for (const size_t expected_rows : {2, 2, 1, 0}) {
        Block block;
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader.get_block(&block, &rows, &eof).ok());
        EXPECT_EQ(block.columns(), 0);
        EXPECT_EQ(rows, expected_rows);
        EXPECT_EQ(eof, expected_rows == 0);
    }
}

TEST(JsonReaderTest, EmptyFileProjectionMaterializesPartitionRows) {
    const auto path =
            write_json_file("partition_only.jsonl", "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n");
    auto params = json_scan_params();
    const std::vector<SlotDescriptor*> file_slots;
    ColumnDefinition partition;
    partition.identifier = Field::create_field<TYPE_STRING>("dt");
    partition.local_id = 0;
    partition.name = "dt";
    partition.type = std::make_shared<DataTypeString>();
    partition.is_partition_key = true;
    RuntimeProfile profile("json_partition_only");
    MockRuntimeState state;
    state._batch_size = 2;
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({.projected_columns = {partition},
                             .conjuncts = {},
                             .format = FileFormat::JSON,
                             .scan_params = &params,
                             .io_ctx = std::make_shared<io::IOContext>(),
                             .runtime_state = &state,
                             .scanner_profile = &profile,
                             .file_slot_descs = &file_slots})
                        .ok());
    SplitReadOptions split;
    split.current_range = file_range(path);
    split.current_split_format = FileFormat::JSON;
    split.partition_values.emplace("dt", Field::create_field<TYPE_STRING>("p1"));
    ASSERT_TRUE(reader.prepare_split(split).ok());
    bool eos = false;
    for (const size_t expected_rows : {2, 1, 0}) {
        Block block({{partition.type->create_column(), partition.type, partition.name}});
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        ASSERT_EQ(block.rows(), expected_rows);
        EXPECT_EQ(eos, expected_rows == 0);
        const auto column = block.get_by_position(0).column->convert_to_full_column_if_const();
        for (size_t row = 0; row < expected_rows; ++row) {
            EXPECT_EQ(column->get_data_at(row).to_string(), "p1");
        }
    }
    EXPECT_TRUE(reader.close().ok());
}

TEST(JsonReaderTest, SimdjsonJsonbSubtreesAndOverlappingPaths) {
    ObjectPool pool;
    auto jsonb = make_nullable(std::make_shared<DataTypeJsonb>());
    auto string = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, jsonb, "payload"),
                                        make_test_slot(&pool, 1, 1, string, "first"),
                                        make_test_slot(&pool, 2, 2, string, "second"),
                                        make_test_slot(&pool, 3, 3, jsonb, "copy")};
    auto result = read_once(
            "simdjson_jsonb_paths.jsonl",
            R"({"payload":{"text":"a\nb","large":18446744073709551616}})"
            "\n"
            R"({"payload":{"text":"next","array":[true,null,{}]}})"
            "\n",
            json_scan_params(true, false,
                             R"(["$.payload","$.payload.text","$.payload.text","$.payload"])"),
            slots, {0, 1, 2, 3});
    ASSERT_TRUE(result.status.ok()) << result.status;
    ASSERT_EQ(result.rows, 2);
    for (size_t i = 0; i < result.rows; ++i) {
        EXPECT_EQ(nullable_string_at(*result.block.get_by_position(0).column, i),
                  nullable_string_at(*result.block.get_by_position(3).column, i));
        EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, i),
                  nullable_string_at(*result.block.get_by_position(2).column, i));
    }
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(1).column, 0), "a\nb");
    JsonBinaryValue expected;
    ASSERT_TRUE(expected.from_json_string(R"({"text":"a\nb","large":18446744073709551616})").ok());
    EXPECT_EQ(nullable_string_at(*result.block.get_by_position(0).column, 0),
              std::string(expected.value(), expected.size()));
}

namespace {

using MissingFieldMap = std::map<LocalColumnId, std::vector<uint8_t>>;

void expect_nullable_int_col(const IColumn& col,
                             const std::vector<std::optional<int32_t>>& expected) {
    ASSERT_EQ(col.size(), expected.size());
    for (size_t row = 0; row < expected.size(); ++row) {
        if (!expected[row].has_value()) {
            EXPECT_TRUE(nullable_is_null_at(col, row)) << "row=" << row;
        } else {
            EXPECT_FALSE(nullable_is_null_at(col, row)) << "row=" << row;
            EXPECT_EQ(nullable_int_at(col, row), *expected[row]) << "row=" << row;
        }
    }
}

void expect_nullable_string_col(const IColumn& col,
                                const std::vector<std::optional<std::string>>& expected) {
    ASSERT_EQ(col.size(), expected.size());
    for (size_t row = 0; row < expected.size(); ++row) {
        if (!expected[row].has_value()) {
            EXPECT_TRUE(nullable_is_null_at(col, row)) << "row=" << row;
        } else {
            EXPECT_FALSE(nullable_is_null_at(col, row)) << "row=" << row;
            EXPECT_EQ(nullable_string_at(col, row), *expected[row]) << "row=" << row;
        }
    }
}

struct JsonReaderHarness {
    TFileScanRangeParams params;
    TFileRangeDesc range;
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> desc;
    RuntimeProfile profile {"json_reader_harness"};
    MockRuntimeState state;
    std::shared_ptr<io::IOContext> io_ctx = std::make_shared<io::IOContext>();
    std::vector<ColumnDefinition> schema;
    std::unique_ptr<JsonReader> reader;

    void open(const std::string& file_name, const std::string& content,
              TFileScanRangeParams scan_params, const std::vector<SlotDescriptor*>& slots,
              const std::vector<int32_t>& requested_ids, bool reject_invalid = false,
              bool track_missing = false) {
        const auto file_path = write_json_file(file_name, content);
        params = std::move(scan_params);
        range = file_range(file_path);
        properties = std::make_shared<io::FileSystemProperties>();
        properties->system_type = TFileType::FILE_LOCAL;
        desc = file_description(file_path.string());
        reader = std::make_unique<JsonReader>(properties, desc, io_ctx, &profile, &params, range,
                                              slots);
        ASSERT_TRUE(reader->init(&state).ok());
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<FileScanRequest>();
        request->reject_invalid_rows = reject_invalid;
        request->track_missing_fields = track_missing;
        for (size_t i = 0; i < requested_ids.size(); ++i) {
            request->local_positions.emplace(LocalColumnId(requested_ids[i]), LocalIndex(i));
        }
        ASSERT_TRUE(reader->open(request).ok());
    }
};

void read_all_batches(JsonReaderHarness& h, const std::vector<int32_t>& ids,
                      size_t* first_batch_rows, size_t* total_rows) {
    *first_batch_rows = 0;
    *total_rows = 0;
    bool eof = false;
    while (!eof) {
        auto block = make_block(h.schema, ids);
        size_t rows = 0;
        ASSERT_TRUE(h.reader->get_block(&block, &rows, &eof).ok());
        if (*first_batch_rows == 0 && rows > 0) {
            *first_batch_rows = rows;
        }
        *total_rows += rows;
    }
}

void read_expected_batch(JsonReaderHarness& h, const std::vector<int32_t>& ids,
                         size_t expected_rows, bool expected_eof, Block* block) {
    *block = make_block(h.schema, ids);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(h.reader->get_block(block, &rows, &eof).ok());
    ASSERT_EQ(rows, expected_rows);
    EXPECT_EQ(eof, expected_eof);
}

DataTypePtr make_struct16_array_type() {
    auto int64_type = make_nullable(std::make_shared<DataTypeInt64>());
    DataTypes field_types(16, int64_type);
    Strings field_names;
    field_names.reserve(16);
    for (int i = 0; i < 16; ++i) {
        field_names.push_back("f" + std::to_string(i));
    }
    return make_nullable(std::make_shared<DataTypeArray>(make_nullable(
            std::make_shared<DataTypeStruct>(std::move(field_types), std::move(field_names)))));
}

} // namespace

TEST(JsonReaderTest, LazyDefaultFillSparseWideSchemaPreservesValuesAndMissingMasks) {
    ObjectPool pool;
    constexpr int kNumCols = 64;
    auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots;
    std::vector<int32_t> requested_ids;
    slots.reserve(kNumCols);
    requested_ids.reserve(kNumCols);
    for (int i = 0; i < kNumCols; ++i) {
        auto type = (i % 2 == 0) ? int_type : str_type;
        slots.push_back(make_test_slot(&pool, i, i, type, "c" + std::to_string(i)));
        requested_ids.push_back(i);
    }

    const std::string content = R"({"c0":10,"c1":"v0","c10":100})"
                                "\n"
                                R"({"c0":20,"c0":999,"c20":200})"
                                "\n"
                                "not-valid-json\n"
                                R"({"c2":202,"c0":30})"
                                "\n"
                                R"({"c0":40,"c1":null,"c10":400})"
                                "\n"
                                R"({"c1":"v4","c0":50})"
                                "\n";

    auto result = read_once("lazy_sparse_wide.jsonl", content, json_scan_params(), slots,
                            requested_ids, /*read_twice=*/true, /*is_hive_table=*/false,
                            /*reject_invalid_rows=*/true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    ASSERT_EQ(result.rows, 5);
    EXPECT_EQ(result.rejected_rows, 1);
    EXPECT_TRUE(result.second_status.ok());
    EXPECT_TRUE(result.second_eof);

    // c0: always present (duplicate key on row 1 keeps first value 20).
    expect_nullable_int_col(*result.block.get_by_position(0).column, {10, 20, 30, 40, 50});
    EXPECT_FALSE(result.missing_fields.contains(LocalColumnId(0)));

    // c1: present, missing, missing, explicit null, present.
    expect_nullable_string_col(*result.block.get_by_position(1).column,
                               {"v0", std::nullopt, std::nullopt, std::nullopt, "v4"});
    EXPECT_EQ(result.missing_fields.at(LocalColumnId(1)), (std::vector<uint8_t> {0, 1, 1, 0, 0}));

    // c2: missing, missing, present, missing, missing.
    expect_nullable_int_col(*result.block.get_by_position(2).column,
                            {std::nullopt, std::nullopt, 202, std::nullopt, std::nullopt});
    EXPECT_EQ(result.missing_fields.at(LocalColumnId(2)), (std::vector<uint8_t> {1, 1, 0, 1, 1}));

    // c63: never present in any row.
    expect_nullable_string_col(
            *result.block.get_by_position(63).column,
            {std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt});
    EXPECT_EQ(result.missing_fields.at(LocalColumnId(63)), (std::vector<uint8_t> {1, 1, 1, 1, 1}));
}

TEST(JsonReaderTest, LazyDefaultFillHiveDuplicateKeyAndIgnoreMalformed) {
    ObjectPool pool;
    auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, int_type, "id"),
                                        make_test_slot(&pool, 1, 1, str_type, "name"),
                                        make_test_slot(&pool, 2, 2, str_type, "extra")};

    const std::string content = R"({"id":1})"
                                "\n"
                                "malformed-line\n"
                                R"({"ID":2,"name":"first","NAME":"last"})"
                                "\n";

    auto result = read_once("lazy_hive_malformed.jsonl", content,
                            json_scan_params(true, false, "", "", /*ignore_malformed=*/true), slots,
                            {0, 1, 2}, /*read_twice=*/true, /*is_hive_table=*/true,
                            /*reject_invalid_rows=*/false);
    ASSERT_TRUE(result.status.ok()) << result.status;
    ASSERT_EQ(result.rows, 3);
    EXPECT_TRUE(result.second_status.ok());
    EXPECT_TRUE(result.second_eof);

    expect_nullable_int_col(*result.block.get_by_position(0).column, {1, std::nullopt, 2});
    expect_nullable_string_col(*result.block.get_by_position(1).column,
                               {std::nullopt, std::nullopt, "last"});
    expect_nullable_string_col(*result.block.get_by_position(2).column,
                               {std::nullopt, std::nullopt, std::nullopt});
}

TEST(JsonReaderTest, LazyDefaultFillMixedNullableAndRequiredColumnsRollback) {
    ObjectPool pool;
    std::vector<SlotDescriptor*> slots {
            make_test_slot(&pool, 0, 0, std::make_shared<DataTypeString>(), "req"),
            make_test_slot(&pool, 1, 1, make_nullable(std::make_shared<DataTypeInt32>()), "opt0"),
            make_test_slot(&pool, 2, 2, make_nullable(std::make_shared<DataTypeString>()), "opt1")};

    const std::string content = R"({"req":"r0","opt0":10})"
                                "\n"
                                R"({"opt0":20,"opt1":"dropped"})"
                                "\n"
                                R"({"req":"r2","opt1":"y"})"
                                "\n";

    auto result = read_once("lazy_mixed_required.jsonl", content, json_scan_params(), slots,
                            {0, 1, 2}, /*read_twice=*/true, /*is_hive_table=*/false,
                            /*reject_invalid_rows=*/true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    ASSERT_EQ(result.rows, 2);
    EXPECT_EQ(result.rejected_rows, 1);

    const auto& req_col = *result.block.get_by_position(0).column;
    EXPECT_EQ(string_at(req_col, 0), "r0");
    EXPECT_EQ(string_at(req_col, 1), "r2");
    expect_nullable_int_col(*result.block.get_by_position(1).column, {10, std::nullopt});
    expect_nullable_string_col(*result.block.get_by_position(2).column, {std::nullopt, "y"});
    EXPECT_EQ(result.missing_fields,
              (MissingFieldMap {{LocalColumnId(1), {0, 1}}, {LocalColumnId(2), {1, 0}}}));
}

TEST(JsonReaderTest, LazyDefaultFillMultiBatchResetsMasks) {
    ObjectPool pool;
    auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, int_type, "c0"),
                                        make_test_slot(&pool, 1, 1, str_type, "c1"),
                                        make_test_slot(&pool, 2, 2, int_type, "c2"),
                                        make_test_slot(&pool, 3, 3, str_type, "c3")};
    const std::string content = R"({"c0":1,"c3":"a"})"
                                "\n"
                                R"({"c0":2,"c1":"b"})"
                                "\n"
                                R"({"c1":"c","c2":30})"
                                "\n"
                                R"({"c0":4,"c1":"d"})"
                                "\n"
                                R"({"c0":5,"c1":"e","c2":50,"c3":"f"})"
                                "\n"
                                R"({"c0":6,"c1":"g","c2":60,"c3":"h"})"
                                "\n";
    JsonReaderHarness h;
    h.state._batch_size = 2;
    ASSERT_NO_FATAL_FAILURE(h.open("lazy_multi_batch_masks.jsonl", content, json_scan_params(),
                                   slots, {0, 1, 2, 3}, /*reject_invalid=*/true,
                                   /*track_missing=*/true));

    Block block;
    // Batch 0 (rows 0..1)
    read_expected_batch(h, {0, 1, 2, 3}, 2, false, &block);
    EXPECT_EQ(h.reader->missing_fields(), (MissingFieldMap {{LocalColumnId(1), {1, 0}},
                                                            {LocalColumnId(2), {1, 1}},
                                                            {LocalColumnId(3), {0, 1}}}));

    // Batch 1 (rows 2..3): c1 present in both rows must not retain batch 0's mask.
    read_expected_batch(h, {0, 1, 2, 3}, 2, false, &block);
    expect_nullable_int_col(*block.get_by_position(0).column, {std::nullopt, 4});
    expect_nullable_string_col(*block.get_by_position(1).column, {"c", "d"});
    EXPECT_EQ(h.reader->missing_fields(), (MissingFieldMap {{LocalColumnId(0), {1, 0}},
                                                            {LocalColumnId(2), {0, 1}},
                                                            {LocalColumnId(3), {1, 1}}}));

    // Batch 2 (rows 4..5): all present -> empty missing_fields(), then EOF.
    read_expected_batch(h, {0, 1, 2, 3}, 2, false, &block);
    EXPECT_TRUE(h.reader->missing_fields().empty());
    read_expected_batch(h, {0, 1, 2, 3}, 0, true, &block);
}

TEST(JsonReaderTest, LazyDefaultFillUntrackedLoadRejectsUnknownWithoutMissingMasks) {
    ObjectPool pool;
    auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, int_type, "c0"),
                                        make_test_slot(&pool, 1, 1, str_type, "c1")};
    auto untracked = read_once("lazy_untracked_missing.jsonl",
                               R"({"c0":10})"
                               "\n"
                               R"({"unknown":99})"
                               "\n"
                               R"({"c1":"ok"})"
                               "\n",
                               json_scan_params(), slots, {0, 1}, /*read_twice=*/true,
                               /*is_hive_table=*/false, /*reject_invalid_rows=*/true,
                               /*track_missing_fields=*/false);
    ASSERT_TRUE(untracked.status.ok()) << untracked.status;
    ASSERT_EQ(untracked.rows, 2);
    EXPECT_EQ(untracked.rejected_rows, 1);
    EXPECT_TRUE(untracked.missing_fields.empty());
    expect_nullable_int_col(*untracked.block.get_by_position(0).column, {10, std::nullopt});
    expect_nullable_string_col(*untracked.block.get_by_position(1).column, {std::nullopt, "ok"});
}

TEST(JsonReaderTest, BlockByteBudgetSplitsJsonpathsRootExpansion) {
    test::set_config(config::enable_adaptive_batch_size, true);
    ObjectPool pool;
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, str_type, "c0"),
                                        make_test_slot(&pool, 1, 1, str_type, "c1"),
                                        make_test_slot(&pool, 2, 2, str_type, "c2"),
                                        make_test_slot(&pool, 3, 3, str_type, "c3")};
    const std::string line = R"({"payload":")" + std::string(200, 'x') + R"("})" + "\n";
    std::string content;
    for (int i = 0; i < 6; ++i) {
        content += line;
    }
    JsonReaderHarness h;
    h.state._query_options.__set_preferred_block_size_bytes(2000);
    ASSERT_NO_FATAL_FAILURE(h.open("byte_budget_jsonpaths_root.jsonl", content,
                                   json_scan_params(true, false, R"(["$","$","$","$"])"), slots,
                                   {0, 1, 2, 3}));
    size_t first_rows = 0;
    size_t total_rows = 0;
    ASSERT_NO_FATAL_FAILURE(read_all_batches(h, {0, 1, 2, 3}, &first_rows, &total_rows));
    EXPECT_GT(first_rows, 0);
    EXPECT_LT(first_rows, 6);
    EXPECT_EQ(total_rows, 6);
}

TEST(JsonReaderTest, BlockByteBudgetUsesPerRowCheckForExpandedArrays) {
    test::set_config(config::enable_adaptive_batch_size, true);
    ObjectPool pool;
    auto int64_type = make_nullable(std::make_shared<DataTypeInt64>());
    std::vector<SlotDescriptor*> slots {
            make_test_slot(&pool, 0, 0, make_struct16_array_type(), "arr"),
            make_test_slot(&pool, 1, 1, int64_type, "extra")};
    std::string content;
    for (int i = 0; i < 10; ++i) {
        content += R"({"arr":[{},{},{},{},{},{},{},{},{},{}]})"
                   "\n";
    }
    // Simple JSON with non-STRING columns keeps per-row exact Block::columns_byte_size() checks:
    // 3 rows reach 4,404 bytes >= 4,380 bytes.
    JsonReaderHarness h;
    h.state._query_options.__set_preferred_block_size_bytes(4380);
    ASSERT_NO_FATAL_FAILURE(
            h.open("byte_budget_expanded_array.jsonl", content, json_scan_params(), slots, {0, 1}));
    size_t first_rows = 0;
    size_t total_rows = 0;
    ASSERT_NO_FATAL_FAILURE(read_all_batches(h, {0, 1}, &first_rows, &total_rows));
    EXPECT_EQ(first_rows, 3);
    EXPECT_EQ(total_rows, 10);
}

TEST(JsonReaderTest, BlockByteBudgetPeriodicSparseStringLoad) {
    test::set_config(config::enable_adaptive_batch_size, true);
    ObjectPool pool;
    constexpr int kNumCols = 64;
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots;
    std::vector<int32_t> ids;
    slots.reserve(kNumCols);
    ids.reserve(kNumCols);
    for (int i = 0; i < kNumCols; ++i) {
        slots.push_back(make_test_slot(&pool, i, i, str_type, "c" + std::to_string(i)));
        ids.push_back(i);
    }
    std::string content;
    for (int i = 0; i < 200; ++i) {
        content += R"({"c0":"v"})"
                   "\n";
    }
    // 64 Nullable(STRING) cols materialize 321B/row (6B for c0 + 63 * 5B lazy defaults) and
    // estimate 10B raw + 320B min metadata = 330B/row. Under a 16,000B budget (threshold 1,000B),
    // periodic mode checks every 4 rows (4 * 330B >= 1,000B) and stops at 52 rows (16,692B),
    // distinguishing it from exact per-row checks (50 rows) and missing min metadata (64 rows).
    JsonReaderHarness h;
    h.state._query_options.__set_preferred_block_size_bytes(16000);
    ASSERT_NO_FATAL_FAILURE(h.open("byte_budget_sparse_string_load.jsonl", content,
                                   json_scan_params(), slots, ids));
    size_t first_rows = 0;
    size_t total_rows = 0;
    ASSERT_NO_FATAL_FAILURE(read_all_batches(h, ids, &first_rows, &total_rows));
    EXPECT_EQ(first_rows, 52);
    EXPECT_EQ(total_rows, 200);
}

TEST(JsonReaderTest, BlockByteBudgetPeriodicNonNullableStringPayloadTrigger) {
    test::set_config(config::enable_adaptive_batch_size, true);
    ObjectPool pool;
    auto str_type = std::make_shared<DataTypeString>();
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, str_type, "c0")};
    const std::string line = R"({"c0":")" + std::string(192, 'x') + R"("})" + "\n";
    std::string content;
    for (int i = 0; i < 80; ++i) {
        content += line;
    }
    // Single non-nullable STRING col: 196B/row materialized (192B chars + 4B offset), 201B raw
    // JSON + 4B min metadata = 205B/row estimated. Under an 8,000B budget (threshold 500B),
    // payload-driven periodic mode checks every 3 rows (3 * 205B >= 500B) and stops at 42 rows
    // (8,232B), distinguishing it from exact per-row checks (41 rows) and 64-row fallback.
    JsonReaderHarness h;
    h.state._query_options.__set_preferred_block_size_bytes(8000);
    ASSERT_NO_FATAL_FAILURE(h.open("byte_budget_non_null_string_payload.jsonl", content,
                                   json_scan_params(), slots, {0}));
    size_t first_rows = 0;
    size_t total_rows = 0;
    ASSERT_NO_FATAL_FAILURE(read_all_batches(h, {0}, &first_rows, &total_rows));
    EXPECT_EQ(first_rows, 42);
    EXPECT_EQ(total_rows, 80);
}

TEST(JsonReaderTest, BlockByteBudgetPeriodicSkipBitmapLoad) {
    test::set_config(config::enable_adaptive_batch_size, true);
    ObjectPool pool;
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    auto bitmap_type = make_nullable(std::make_shared<DataTypeBitMap>());
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, str_type, "c0"),
                                        make_test_slot(&pool, 1, 1, bitmap_type, SKIP_BITMAP_COL)};
    const size_t expected_row_bytes = 6 + sizeof(NullMap::value_type) + sizeof(BitmapValue);
    // Budget = 47 * expected_row_bytes gives threshold = floor(47 * R / 16) = 2.9375 * R.
    // Periodic mode estimates R + 9 bytes/row, checking every 3 rows and stopping at 48 rows,
    // distinguishing it from exact per-row checks (47 rows) and omitted BitmapValue (60+ rows).
    const size_t budget = 47 * expected_row_bytes;
    std::string content;
    for (int i = 0; i < 100; ++i) {
        content += R"({"c0":"v"})"
                   "\n";
    }
    JsonReaderHarness h;
    h.state._query_options.__set_preferred_block_size_bytes(static_cast<int64_t>(budget));
    ASSERT_NO_FATAL_FAILURE(h.open("byte_budget_skip_bitmap_load.jsonl", content,
                                   json_scan_params(), slots, {0, 1}, /*reject_invalid=*/true,
                                   /*track_missing=*/true));
    size_t first_rows = 0;
    size_t total_rows = 0;
    ASSERT_NO_FATAL_FAILURE(read_all_batches(h, {0, 1}, &first_rows, &total_rows));
    EXPECT_EQ(first_rows, 48);
    EXPECT_EQ(total_rows, 100);
}

TEST(JsonReaderTest, BlockByteBudgetMixedEagerAndLazyColumns) {
    test::set_config(config::enable_adaptive_batch_size, true);
    ObjectPool pool;
    constexpr int kNumCols = 64;
    auto int64_type = make_nullable(std::make_shared<DataTypeInt64>());
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots;
    std::vector<int32_t> ids;
    slots.reserve(kNumCols);
    ids.reserve(kNumCols);
    slots.push_back(make_test_slot(&pool, 0, 0, int64_type, "c0"));
    ids.push_back(0);
    for (int i = 1; i < kNumCols; ++i) {
        slots.push_back(make_test_slot(&pool, i, i, str_type, "c" + std::to_string(i)));
        ids.push_back(i);
    }
    std::string content;
    for (int i = 0; i < 100; ++i) {
        content += R"({"c0":1})"
                   "\n";
    }
    // 1 eager Nullable(Int64) (9B/row) + 63 lazy Nullable(STRING) (315B/row) = 324B/row.
    // Per-row _current_block_bytes() stops at 10 rows (3,240B); omitting lazy pending bytes
    // would read all 100 rows (900B), and omitting eager bytes would stop at 11 rows.
    JsonReaderHarness h;
    h.state._query_options.__set_preferred_block_size_bytes(3240);
    ASSERT_NO_FATAL_FAILURE(
            h.open("byte_budget_mixed_eager_lazy.jsonl", content, json_scan_params(), slots, ids));
    size_t first_rows = 0;
    size_t total_rows = 0;
    ASSERT_NO_FATAL_FAILURE(read_all_batches(h, ids, &first_rows, &total_rows));
    EXPECT_EQ(first_rows, 10);
    EXPECT_EQ(total_rows, 100);
}

TEST(JsonReaderTest, NonBitmapSkipBitmapColumnUsesPerRowByteBudget) {
    test::set_config(config::enable_adaptive_batch_size, true);
    ObjectPool pool;
    std::vector<SlotDescriptor*> slots {
            make_test_slot(&pool, 0, 0, make_struct16_array_type(), SKIP_BITMAP_COL)};

    // 30 empty structs * (16 * 9B + 1B) + 8B offset + 1B null flag = 4,359B/row.
    // Under a 16,000B budget, per-row checking stops at 4 rows (17,436B), whereas periodic
    // tracking assuming BitmapValue (297B + 121B raw = 418B/row, threshold 1,000B) would check
    // every 3 rows and overshoot to 6 rows (26,154B).
    std::string line = std::string("{\"") + SKIP_BITMAP_COL + "\":[";
    for (int i = 0; i < 30; ++i) {
        if (i > 0) {
            line += ',';
        }
        line += "{}";
    }
    line += "]}\n";
    std::string content;
    for (int i = 0; i < 10; ++i) {
        content += line;
    }

    JsonReaderHarness h;
    h.state._query_options.__set_preferred_block_size_bytes(16000);
    ASSERT_NO_FATAL_FAILURE(h.open("byte_budget_non_bitmap_skip_col.jsonl", content,
                                   json_scan_params(), slots, {0}));
    size_t first_rows = 0;
    size_t total_rows = 0;
    ASSERT_NO_FATAL_FAILURE(read_all_batches(h, {0}, &first_rows, &total_rows));
    EXPECT_EQ(first_rows, 4);
    EXPECT_EQ(total_rows, 10);
}

TEST(JsonReaderTest, LazyDefaultFillOuterArrayRollback) {
    ObjectPool pool;
    std::vector<SlotDescriptor*> slots {
            make_test_slot(&pool, 0, 0, std::make_shared<DataTypeInt32>(), "req"),
            make_test_slot(&pool, 1, 1, make_nullable(std::make_shared<DataTypeInt32>()), "opt0"),
            make_test_slot(&pool, 2, 2, make_nullable(std::make_shared<DataTypeString>()), "opt1")};
    auto result =
            read_once("lazy_outer_array_rollback.json",
                      R"([{"req":1,"opt0":10},{"opt1":"rollback_me"},{"req":2,"opt1":"kept"}])",
                      json_scan_params(false, /*strip_outer_array=*/true), slots, {0, 1, 2},
                      /*read_twice=*/true, /*is_hive_table=*/false, /*reject_invalid_rows=*/true,
                      /*track_missing_fields=*/true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    ASSERT_EQ(result.rows, 2);
    EXPECT_EQ(result.rejected_rows, 1);
    const auto& req_col = assert_cast<const ColumnInt32&>(*result.block.get_by_position(0).column);
    EXPECT_EQ(req_col.get_element(0), 1);
    EXPECT_EQ(req_col.get_element(1), 2);
    expect_nullable_int_col(*result.block.get_by_position(1).column, {10, std::nullopt});
    expect_nullable_string_col(*result.block.get_by_position(2).column, {std::nullopt, "kept"});
    EXPECT_EQ(result.missing_fields,
              (MissingFieldMap {{LocalColumnId(1), {0, 1}}, {LocalColumnId(2), {1, 0}}}));
}

TEST(JsonReaderTest, LazyDefaultFillHiveDuplicateKeyErrorRollback) {
    ObjectPool pool;
    auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, int_type, "id"),
                                        make_test_slot(&pool, 1, 1, str_type, "note")};
    auto result = read_once("lazy_hive_dup_rollback.jsonl",
                            R"({"id":1})"
                            "\n"
                            R"({"id":2,"ID":"not_an_int","note":"dropped"})"
                            "\n"
                            R"({"id":3,"note":"kept"})"
                            "\n",
                            json_scan_params(), slots, {0, 1}, /*read_twice=*/true,
                            /*is_hive_table=*/true, /*reject_invalid_rows=*/true,
                            /*track_missing_fields=*/true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    ASSERT_EQ(result.rows, 2);
    EXPECT_EQ(result.rejected_rows, 1);
    expect_nullable_int_col(*result.block.get_by_position(0).column, {1, 3});
    expect_nullable_string_col(*result.block.get_by_position(1).column, {std::nullopt, "kept"});
    EXPECT_EQ(result.missing_fields, (MissingFieldMap {{LocalColumnId(1), {1, 0}}}));
}

TEST(JsonReaderTest, LazyDefaultFillHiveDuplicateKeyTracksMissingMask) {
    ObjectPool pool;
    auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<SlotDescriptor*> slots {make_test_slot(&pool, 0, 0, int_type, "id"),
                                        make_test_slot(&pool, 1, 1, str_type, "note")};
    auto result = read_once("lazy_hive_dup_missing_mask.jsonl",
                            R"({"id":1})"
                            "\n"
                            R"({"id":2,"note":"first","NOTE":"last"})"
                            "\n"
                            R"({"id":3})"
                            "\n",
                            json_scan_params(), slots, {0, 1}, /*read_twice=*/true,
                            /*is_hive_table=*/true, /*reject_invalid_rows=*/true,
                            /*track_missing_fields=*/true);
    ASSERT_TRUE(result.status.ok()) << result.status;
    ASSERT_EQ(result.rows, 3);
    EXPECT_EQ(result.rejected_rows, 0);
    expect_nullable_int_col(*result.block.get_by_position(0).column, {1, 2, 3});
    expect_nullable_string_col(*result.block.get_by_position(1).column,
                               {std::nullopt, "last", std::nullopt});
    EXPECT_EQ(result.missing_fields, (MissingFieldMap {{LocalColumnId(1), {1, 0, 1}}}));
}

TEST(JsonReaderTest, RollbackErasesAllZeroMissingMasksForEagerAndLazyColumns) {
    ObjectPool pool;
    // Eager nullable column precedes required column: row 1 fills opt0's missing mask before
    // failing on missing req. Rollback must erase opt0's all-zero mask rather than keeping {0, 0}.
    std::vector<SlotDescriptor*> eager_slots {
            make_test_slot(&pool, 0, 0, make_nullable(std::make_shared<DataTypeInt32>()), "opt0"),
            make_test_slot(&pool, 1, 1, std::make_shared<DataTypeString>(), "req"),
            make_test_slot(&pool, 2, 2, make_nullable(std::make_shared<DataTypeString>()), "opt1")};
    auto eager_result = read_once("lazy_rollback_clears_eager_mask.jsonl",
                                  R"({"opt0":10,"req":"r0","opt1":"a"})"
                                  "\n"
                                  R"({"opt1":"dropped"})"
                                  "\n"
                                  R"({"opt0":30,"req":"r2","opt1":"c"})"
                                  "\n",
                                  json_scan_params(), eager_slots, {0, 1, 2}, /*read_twice=*/true,
                                  /*is_hive_table=*/false, /*reject_invalid_rows=*/true,
                                  /*track_missing_fields=*/true);
    ASSERT_TRUE(eager_result.status.ok()) << eager_result.status;
    ASSERT_EQ(eager_result.rows, 2);
    EXPECT_EQ(eager_result.rejected_rows, 1);
    expect_nullable_int_col(*eager_result.block.get_by_position(0).column, {10, 30});
    EXPECT_EQ(string_at(*eager_result.block.get_by_position(1).column, 0), "r0");
    EXPECT_EQ(string_at(*eager_result.block.get_by_position(1).column, 1), "r2");
    expect_nullable_string_col(*eager_result.block.get_by_position(2).column, {"a", "c"});
    EXPECT_TRUE(eager_result.missing_fields.empty());

    // Multi-element outer-array line: element 1 triggers lazy gap fill for opt1 (creating a
    // {0, 1, 0} mask), then element 2 throws simdjson_error and rolls back the whole line to row 1.
    // Rollback must clear opt1's all-zero lazy mask so missing_fields stays empty.
    std::vector<SlotDescriptor*> lazy_slots {
            make_test_slot(&pool, 0, 0, std::make_shared<DataTypeInt32>(), "req"),
            make_test_slot(&pool, 1, 1, make_nullable(std::make_shared<DataTypeString>()), "opt1")};
    auto lazy_result = read_once("lazy_outer_array_mid_doc_rollback.jsonl",
                                 R"([{"req":1,"opt1":"a"}])"
                                 "\n"
                                 R"([{"req":2},{"req":3,"opt1":"b"},123])"
                                 "\n"
                                 R"([{"req":4,"opt1":"c"}])"
                                 "\n",
                                 json_scan_params(/*read_json_by_line=*/true,
                                                  /*strip_outer_array=*/true),
                                 lazy_slots, {0, 1}, /*read_twice=*/true, /*is_hive_table=*/false,
                                 /*reject_invalid_rows=*/true, /*track_missing_fields=*/true);
    ASSERT_TRUE(lazy_result.status.ok()) << lazy_result.status;
    ASSERT_EQ(lazy_result.rows, 2);
    EXPECT_EQ(lazy_result.rejected_rows, 1);
    const auto& req_col =
            assert_cast<const ColumnInt32&>(*lazy_result.block.get_by_position(0).column);
    EXPECT_EQ(req_col.get_element(0), 1);
    EXPECT_EQ(req_col.get_element(1), 4);
    expect_nullable_string_col(*lazy_result.block.get_by_position(1).column, {"a", "c"});
    EXPECT_TRUE(lazy_result.missing_fields.empty());
}

} // namespace doris::format::json
