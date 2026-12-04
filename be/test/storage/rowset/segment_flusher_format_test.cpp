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

#include <CLucene.h>
#include <CLucene/config/repl_wchar.h>
#include <crc32c/crc32c.h>
#include <fmt/format.h>
#include <gen_cpp/Types_types.h>
#include <google/protobuf/message.h>
#include <gtest/gtest.h>
#include <omp.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <roaring/roaring.hh>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/consts.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_complex.h"
#include "core/column/column_nullable.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/field.h"
#include "core/value/bitmap_value.h"
#include "core/value/hll.h"
#include "core/value/quantile_state.h"
#include "cpp/sync_point.h"
#include "exprs/function/parse/variant_string_parse.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "storage/changelog.h"
#include "storage/data_dir.h"
#include "storage/index/ann/ann_index_reader.h"
#include "storage/index/ann/ann_search_params.h"
#include "storage/index/bloom_filter/bloom_filter_index_reader.h"
#include "storage/index/index_common_impl.h"
#include "storage/index/index_compound_reader.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/analysis/inverted_index_parser.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/index/primary_key_index.h"
#include "storage/iterators.h"
#include "storage/olap_define.h"
#include "storage/options.h"
#include "storage/partial_update_info.h"
#include "storage/rowset/beta_rowset_writer.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset/segment_creator.h"
#include "storage/schema.h"
#include "storage/segment/segment.h"
#include "storage/segment/vertical_segment_writer.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/utils.h"
#include "testutil/creators.h"
#include "testutil/variant_util.h"
#include "util/coding.h"
#include "util/defer_op.h"
#include "util/slice.h"

namespace doris {
namespace {

constexpr std::string_view kTestDir = "./ut_dir/segment_flusher_format_test";
constexpr std::string_view kGoldenDir = "./be/test/storage/test_data/segment_flusher_format";
constexpr std::string_view kGoldenOutputDirEnv = "DORIS_SEGMENT_FLUSHER_GOLDEN_OUTPUT_DIR";
// BE exec version is encoded in the checked-in golden Segments. Change it only when intentionally
// regenerating all golden files.
constexpr int32_t kGoldenBeExecVersion = 10;
constexpr int32_t kChangelogSystemColumnCount = 3;
constexpr size_t kExpectedGoldenCaseCount = 73;
constexpr size_t kExpectedGoldenSegmentCount = 148;
constexpr size_t kExternalIndexRows = 180;
constexpr size_t kAnnDimensions = 4;
constexpr std::array<std::string_view, 6> kGoldenProducerTests {
        "SegmentFlusherFormatTest.WideKeyTableModelsKeepTheirSegmentBytes",
        "SegmentFlusherFormatTest.AllSupportedScalarValueTypesKeepTheirSegmentBytes",
        "SegmentFlusherFormatTest.EmbeddedAndExternalIndexesKeepTheirSegmentBytes",
        "SegmentFlusherFormatTest.ComplexObjectAndVariantValuesKeepTheirSegmentBytes",
        "SegmentFlusherFormatTest.RowStoreAndSegmentCreatorPathsKeepTheirSegmentBytes",
        "SegmentFlusherTransformFormatTest.PartialUpdateAndChangelogPathsKeepTheirSegmentBytes",
};

using GoldenManifest = std::map<std::string, std::set<std::string>>;

struct TypeCase {
    std::string_view name;
    std::string_view storage_type;
    int32_t length;
    int32_t index_length;
    int32_t precision;
    int32_t scale;
    std::array<std::string_view, 3> values;
};

// These are all types accepted by FE as an OLAP key and supported by BE's KeyCoder.
constexpr std::array kKeyTypes {
        TypeCase {"bool", "BOOLEAN", 1, 1, 0, 0, {"0", "1", "1"}},
        TypeCase {"tinyint", "TINYINT", 1, 1, 0, 0, {"-7", "0", "9"}},
        TypeCase {"smallint", "SMALLINT", 2, 2, 0, 0, {"-300", "0", "700"}},
        TypeCase {"int", "INT", 4, 4, 0, 0, {"-30000", "0", "70000"}},
        TypeCase {"bigint", "BIGINT", 8, 8, 0, 0, {"-300000", "0", "700000"}},
        TypeCase {"largeint",
                  "LARGEINT",
                  16,
                  16,
                  0,
                  0,
                  {"-300000000000000000", "0", "700000000000000000"}},
        TypeCase {"date", "DATE", 3, 3, 0, 0, {"1999-12-31", "2024-01-01", "2038-01-19"}},
        TypeCase {"datetime",
                  "DATETIME",
                  8,
                  8,
                  0,
                  0,
                  {"1999-12-31 23:59:59", "2024-01-01 00:00:00", "2038-01-19 03:14:07"}},
        TypeCase {"datev2", "DATEV2", 4, 4, 0, 0, {"1999-12-31", "2024-01-01", "2038-01-19"}},
        TypeCase {"datetimev2",
                  "DATETIMEV2",
                  8,
                  8,
                  0,
                  6,
                  {"1999-12-31 23:59:59.000001", "2024-01-01 00:00:00.123456",
                   "2038-01-19 03:14:07.999999"}},
        TypeCase {"timestamptz",
                  "TIMESTAMPTZ",
                  8,
                  8,
                  0,
                  6,
                  {"1999-12-31 23:59:59.000001 +00:00", "2024-01-01 00:00:00.123456 +00:00",
                   "2038-01-19 03:14:07.999999 +00:00"}},
        TypeCase {"char", "CHAR", 12, 12, 0, 0, {"a", "middle", "zzzz"}},
        TypeCase {"varchar", "VARCHAR", 66, 20, 0, 0, {"a", "middle", "zzzz"}},
        TypeCase {"decimalv2",
                  "DECIMAL",
                  12,
                  12,
                  27,
                  9,
                  {"-123.456789012", "0.000000001", "987.654321098"}},
        TypeCase {"decimal32", "DECIMAL32", 4, 4, 9, 2, {"-123.45", "0.01", "987.65"}},
        TypeCase {"decimal64", "DECIMAL64", 8, 8, 18, 4, {"-123456.7890", "0.0001", "987654.3210"}},
        TypeCase {"decimal128",
                  "DECIMAL128I",
                  16,
                  16,
                  38,
                  9,
                  {"-123456789.123456789", "0.000000001", "987654321.987654321"}},
        TypeCase {"decimal256",
                  "DECIMAL256",
                  32,
                  32,
                  76,
                  18,
                  {"-123456789012345678.123456789012345678", "0.000000000000000001",
                   "987654321098765432.987654321098765432"}},
        TypeCase {"ipv4", "IPV4", 4, 4, 0, 0, {"1.1.1.1", "10.20.30.40", "255.255.255.254"}},
        TypeCase {"ipv6",
                  "IPV6",
                  16,
                  16,
                  0,
                  0,
                  {"::1", "2001:db8::1", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe"}},
};

// FE accepts the five signed integer types and the five date-like types as sequence columns.
constexpr std::array kSequenceTypes {
        kKeyTypes[1], kKeyTypes[2], kKeyTypes[3], kKeyTypes[4], kKeyTypes[5],
        kKeyTypes[6], kKeyTypes[7], kKeyTypes[8], kKeyTypes[9], kKeyTypes[10],
};

constexpr std::array kAdditionalScalarValueTypes {
        TypeCase {"float", "FLOAT", 4, 4, 0, 0, {"-1.25", "0.5", "9.75"}},
        TypeCase {"double", "DOUBLE", 8, 8, 0, 0, {"-1.23456789", "0.00000001", "98765.4321"}},
        TypeCase {"string",
                  "STRING",
                  std::numeric_limits<int32_t>::max(),
                  20,
                  0,
                  0,
                  {"short", "a medium length string", "a string with UTF-8: 中文"}},
        TypeCase {
                "jsonb",
                "JSONB",
                std::numeric_limits<int32_t>::max(),
                std::numeric_limits<int32_t>::max(),
                0,
                0,
                {R"({"a":1})", R"({"array":[1,2],"flag":true})", R"({"nested":{"name":"doris"}})"}},
};

class LocalSegmentFileWriterCreator final : public FileWriterCreator {
public:
    LocalSegmentFileWriterCreator(std::string directory, TabletSchemaSPtr schema)
            : _directory(std::move(directory)), _schema(std::move(schema)) {}

    Status create(uint32_t segment_id, io::FileWriterPtr& file_writer,
                  FileType file_type) override {
        EXPECT_EQ(file_type, FileType::SEGMENT_FILE);
        return io::global_local_filesystem()->create_file(path(segment_id), &file_writer);
    }

    Status create(uint32_t segment_id, IndexFileWriterPtr* file_writer) override {
        const auto storage_format = _schema->get_inverted_index_storage_format();
        std::string index_path_prefix {
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(path(segment_id))};
        io::FileWriterPtr compound_file_writer;
        if (storage_format != InvertedIndexStorageFormatPB::V1) {
            RETURN_IF_ERROR(io::global_local_filesystem()->create_file(
                    segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix),
                    &compound_file_writer));
        }
        *file_writer = std::make_unique<segment_v2::IndexFileWriter>(
                io::global_local_filesystem(), std::move(index_path_prefix), "10002", segment_id,
                storage_format, std::move(compound_file_writer), true, 10001);
        return Status::OK();
    }

    std::string path(uint32_t segment_id) const {
        return fmt::format("{}/segment_{}.dat", _directory, segment_id);
    }

    const std::string& directory() const { return _directory; }

    std::vector<std::string> index_paths(uint32_t segment_id) const {
        if (!_schema->has_inverted_index() && !_schema->has_ann_index()) {
            return {};
        }
        const auto segment_path = path(segment_id);
        const auto index_path_prefix =
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(segment_path);
        if (_schema->get_inverted_index_storage_format() == InvertedIndexStorageFormatPB::V1) {
            const auto indexes = _schema->inverted_indexes();
            std::vector<std::string> paths;
            paths.reserve(indexes.size());
            for (const auto* index : indexes) {
                paths.emplace_back(segment_v2::InvertedIndexDescriptor::get_index_file_path_v1(
                        index_path_prefix, index->index_id(), index->get_index_suffix()));
            }
            return paths;
        }
        return {segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix)};
    }

private:
    std::string _directory;
    TabletSchemaSPtr _schema;
};

class TestSegmentCollector final : public SegmentCollector {
public:
    Status add(uint32_t segment_id, SegmentStatistics& statistics) override {
        segment_ids.push_back(segment_id);
        segment_statistics.push_back(statistics);
        return Status::OK();
    }

    std::vector<uint32_t> segment_ids;
    std::vector<SegmentStatistics> segment_statistics;
};

ColumnPB* add_column(TabletSchemaPB* schema, int32_t unique_id, std::string_view name,
                     const TypeCase& type, bool is_key, bool is_nullable,
                     std::string_view aggregation = "NONE") {
    auto* column = schema->add_column();
    column->set_unique_id(unique_id);
    column->set_name(name.data(), name.size());
    column->set_type(type.storage_type.data(), type.storage_type.size());
    column->set_is_key(is_key);
    column->set_is_nullable(is_nullable);
    column->set_aggregation(aggregation.data(), aggregation.size());
    column->set_length(type.length);
    column->set_index_length(type.index_length);
    column->set_precision(type.precision);
    column->set_frac(type.scale);
    return column;
}

ColumnPB* add_child_column(ColumnPB* parent, int32_t unique_id, std::string_view name,
                           const TypeCase& type, bool is_nullable) {
    auto* column = parent->add_children_columns();
    column->set_unique_id(unique_id);
    column->set_name(name.data(), name.size());
    column->set_type(type.storage_type.data(), type.storage_type.size());
    column->set_is_key(false);
    column->set_is_nullable(is_nullable);
    column->set_aggregation("NONE");
    column->set_length(type.length);
    column->set_index_length(type.index_length);
    column->set_precision(type.precision);
    column->set_frac(type.scale);
    return column;
}

ColumnPB* add_hidden_column(TabletSchemaPB* schema, int32_t unique_id, std::string_view name,
                            const TypeCase& type, std::string_view aggregation,
                            std::string_view default_value) {
    auto* column = add_column(schema, unique_id, name, type, false, false, aggregation);
    column->set_visible(false);
    column->set_default_value(default_value.data(), default_value.size());
    return column;
}

constexpr std::array<size_t, kKeyTypes.size()> kWideKeyTypeOrder {
        3, 0, 1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 13, 14, 15, 16, 17, 18, 19, 12,
};

constexpr std::array<size_t, kKeyTypes.size()> kClusterKeyTypeOrder {
        1, 3, 0, 2, 4, 5, 6, 7, 8, 9, 10, 11, 13, 14, 15, 16, 17, 18, 19, 12,
};

struct WideKeySchemaOptions {
    KeysType keys_type;
    TabletStorageFormatPB storage_format;
    bool nullable_keys;
    bool enable_mow;
    bool without_key = false;
    bool with_cluster_key = false;
    const TypeCase* sequence_type = nullptr;
};

std::array<int32_t, kKeyTypes.size()> add_wide_key_columns(TabletSchemaPB* schema_pb,
                                                           bool nullable_keys) {
    DORIS_CHECK_EQ(schema_pb->column_size(), 0);
    std::array<int32_t, kKeyTypes.size()> uid_by_type_index {};
    for (const auto type_index : kWideKeyTypeOrder) {
        const auto unique_id = schema_pb->column_size();
        uid_by_type_index[type_index] = unique_id;
        add_column(schema_pb, unique_id, fmt::format("k_{}", kKeyTypes[type_index].name),
                   kKeyTypes[type_index], true, nullable_keys);
    }
    return uid_by_type_index;
}

std::set<std::string> wide_key_column_names() {
    std::set<std::string> names;
    for (const auto type_index : kWideKeyTypeOrder) {
        names.emplace(fmt::format("k_{}", kKeyTypes[type_index].name));
    }
    return names;
}

TabletSchemaSPtr create_wide_key_schema(const WideKeySchemaOptions& options) {
    DORIS_CHECK(!options.enable_mow || options.keys_type == UNIQUE_KEYS);
    DORIS_CHECK(!options.without_key || options.keys_type == DUP_KEYS);
    DORIS_CHECK(!options.with_cluster_key ||
                (options.keys_type == UNIQUE_KEYS && options.enable_mow));
    DORIS_CHECK(options.sequence_type == nullptr || options.keys_type == UNIQUE_KEYS);

    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(options.keys_type);
    // This is equivalent to the legal explicit table property "short_key" = "20". VARCHAR is
    // deliberately last, so every supported KeyCoder participates on short-key writer paths.
    schema_pb.set_num_short_key_columns(options.without_key ? 0
                                                            : cast_set<int32_t>(kKeyTypes.size()));
    schema_pb.set_num_rows_per_row_block(2);
    schema_pb.set_compression_type(LZ4F);
    schema_pb.set_storage_format(options.storage_format);

    int32_t next_unique_id = 0;
    std::array<int32_t, kKeyTypes.size()> uid_by_type_index {};
    if (!options.without_key) {
        uid_by_type_index = add_wide_key_columns(&schema_pb, options.nullable_keys);
        next_unique_id = cast_set<int32_t>(kKeyTypes.size());
    }

    const auto value_aggregation = options.keys_type == AGG_KEYS ? "SUM"
                                   : options.keys_type == UNIQUE_KEYS && !options.enable_mow
                                           ? "REPLACE"
                                           : "NONE";
    add_column(&schema_pb, next_unique_id++, "v", kKeyTypes[3], false, true, value_aggregation);
    if (options.with_cluster_key) {
        for (const auto type_index : kClusterKeyTypeOrder) {
            schema_pb.add_cluster_key_uids(uid_by_type_index[type_index]);
        }
    }
    if (options.keys_type == UNIQUE_KEYS) {
        add_hidden_column(&schema_pb, next_unique_id, DELETE_SIGN, kKeyTypes[1], value_aggregation,
                          "0");
        schema_pb.set_delete_sign_idx(next_unique_id++);
        add_hidden_column(&schema_pb, next_unique_id, VERSION_COL, kKeyTypes[4], value_aggregation,
                          "0");
        schema_pb.set_version_col_idx(next_unique_id++);
    }
    if (options.sequence_type != nullptr) {
        auto* sequence = add_hidden_column(&schema_pb, next_unique_id, SEQUENCE_COL,
                                           *options.sequence_type, value_aggregation, "");
        sequence->set_is_nullable(true);
        sequence->clear_default_value();
        schema_pb.set_sequence_col_idx(next_unique_id++);
    }
    schema_pb.set_next_column_unique_id(next_unique_id);

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    return schema;
}

Status append_text_value(Block* block, size_t column_index, std::string_view value) {
    auto& column = block->get_by_position(column_index);
    StringRef text(value.data(), value.size());
    return column.type->from_string(text, column.column->assert_mutable().get());
}

const TypeCase& key_type_from_column_name(std::string_view name) {
    DORIS_CHECK(name.starts_with("k_"));
    const auto type_name = name.substr(2);
    const auto it = std::find_if(kKeyTypes.begin(), kKeyTypes.end(),
                                 [&](const TypeCase& type) { return type.name == type_name; });
    DORIS_CHECK(it != kKeyTypes.end());
    return *it;
}

Result<Block> create_wide_key_block(const TabletSchemaSPtr& schema,
                                    const WideKeySchemaOptions& options, int segment_ordinal) {
    Block block = schema->create_storage_block();
    for (size_t row = 0; row < 3; ++row) {
        const size_t aggregate_value_index = options.keys_type == AGG_KEYS && row == 1 ? 0 : row;
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& column = block.get_by_position(column_index);
            const auto& name = column.name;
            if (name.starts_with("k_")) {
                const auto& key_type = key_type_from_column_name(name);
                if (options.nullable_keys && row == 0) {
                    column.column->assert_mutable()->insert_default();
                    continue;
                }
                size_t value_index = aggregate_value_index;
                if (options.with_cluster_key && key_type.name == "int") {
                    constexpr std::array<size_t, 3> kUnsortedPrimaryKeyOrder {0, 2, 1};
                    value_index = kUnsortedPrimaryKeyOrder[row];
                }
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, key_type.values[value_index]));
            } else if (name == "v") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index,
                        std::to_string(segment_ordinal * 100 + static_cast<int>(row) * 10 + 10)));
            } else if (name == SEQUENCE_COL && row != 1) {
                DORIS_CHECK(options.sequence_type != nullptr);
                RETURN_IF_ERROR_RESULT(append_text_value(&block, column_index,
                                                         options.sequence_type->values[row]));
            } else {
                column.column->assert_mutable()->insert_default();
            }
        }
    }
    return block;
}

TabletSchemaSPtr create_all_scalar_value_schema(TabletStorageFormatPB storage_format,
                                                bool nullable_values, bool with_bloom_filters) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(2);
    schema_pb.set_compression_type(LZ4F);
    schema_pb.set_storage_format(storage_format);
    add_column(&schema_pb, 0, "k", kKeyTypes[3], true, false);

    int32_t unique_id = 1;
    for (const auto& type : kKeyTypes) {
        auto* column = add_column(&schema_pb, unique_id, fmt::format("v_{}", type.name), type,
                                  false, nullable_values);
        column->set_is_bf_column(with_bloom_filters && type.storage_type != "BOOLEAN" &&
                                 type.storage_type != "TINYINT");
        ++unique_id;
    }
    for (const auto& type : kAdditionalScalarValueTypes) {
        auto* column = add_column(&schema_pb, unique_id, fmt::format("v_{}", type.name), type,
                                  false, nullable_values);
        column->set_is_bf_column(with_bloom_filters && type.name == "string");
        ++unique_id;
    }
    if (with_bloom_filters) {
        schema_pb.set_bf_fpp(0.01);
    }

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    return schema;
}

Result<Block> create_all_scalar_value_block(const TabletSchemaSPtr& schema, int segment_ordinal) {
    Block block = schema->create_storage_block();
    for (size_t row = 0; row < 3; ++row) {
        RETURN_IF_ERROR_RESULT(append_text_value(
                &block, 0, std::to_string(segment_ordinal * 10 + static_cast<int>(row))));
        size_t column_index = 1;
        for (const auto& type : kKeyTypes) {
            if (schema->column(column_index).is_nullable() && row == 1) {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            } else {
                RETURN_IF_ERROR_RESULT(append_text_value(&block, column_index,
                                                         type.values[(row + segment_ordinal) % 3]));
            }
            ++column_index;
        }
        for (const auto& type : kAdditionalScalarValueTypes) {
            if (schema->column(column_index).is_nullable() && row == 1) {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            } else {
                RETURN_IF_ERROR_RESULT(append_text_value(&block, column_index,
                                                         type.values[(row + segment_ordinal) % 3]));
            }
            ++column_index;
        }
    }
    return block;
}

TabletSchemaSPtr create_embedded_index_schema(TabletStorageFormatPB storage_format,
                                              bool nullable_values) {
    constexpr TypeCase indexed_string_type {
            "indexed_string", "STRING", std::numeric_limits<int32_t>::max(), 20, 0, 0, {}};
    constexpr TypeCase ngram_varchar_type {"ngram_varchar", "VARCHAR", 258, 20, 0, 0, {}};

    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(2);
    schema_pb.set_compression_type(LZ4F);
    schema_pb.set_storage_format(storage_format);
    schema_pb.set_storage_page_size(4096);
    schema_pb.set_storage_dict_page_size(4096);
    schema_pb.set_bf_fpp(0.01);
    add_column(&schema_pb, 0, "k", kKeyTypes[3], true, false);
    auto* classic_bloom = add_column(&schema_pb, 1, "v_classic_bloom", indexed_string_type, false,
                                     nullable_values);
    classic_bloom->set_is_bf_column(true);
    auto* ngram_bloom =
            add_column(&schema_pb, 2, "v_ngram_bloom", ngram_varchar_type, false, nullable_values);
    ngram_bloom->set_is_bf_column(true);

    auto* ngram_index = schema_pb.add_index();
    ngram_index->set_index_id(10000);
    ngram_index->set_index_name("v_ngram_bloom_idx");
    ngram_index->set_index_type(IndexType::NGRAM_BF);
    ngram_index->add_col_unique_id(2);
    (*ngram_index->mutable_properties())["gram_size"] = "5";
    (*ngram_index->mutable_properties())["bf_size"] = "1024";

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    return schema;
}

Result<Block> create_embedded_index_block(const TabletSchemaSPtr& schema, int segment_ordinal) {
    constexpr size_t kRows = 180;
    constexpr size_t kPayloadSize = 96;
    Block block = schema->create_storage_block();
    for (size_t row = 0; row < kRows; ++row) {
        RETURN_IF_ERROR_RESULT(
                append_text_value(&block, 0, std::to_string(segment_ordinal * kRows + row)));
        if (schema->column(1).is_nullable() && row % 37 == 0) {
            block.get_by_position(1).column->assert_mutable()->insert_default();
            block.get_by_position(2).column->assert_mutable()->insert_default();
            continue;
        }

        std::string classic_value = fmt::format("classic-{}-{}-", segment_ordinal, row);
        std::string ngram_value = fmt::format("ngram-{}-{}-", segment_ordinal, row);
        for (size_t byte = 0; byte < kPayloadSize; ++byte) {
            classic_value.push_back(
                    static_cast<char>('a' + (row * 17 + byte * 11 + segment_ordinal) % 26));
            ngram_value.push_back(
                    static_cast<char>('a' + (row * 7 + byte * 19 + segment_ordinal) % 26));
        }
        RETURN_IF_ERROR_RESULT(append_text_value(&block, 1, classic_value));
        RETURN_IF_ERROR_RESULT(append_text_value(&block, 2, ngram_value));
    }
    return block;
}

TabletSchemaSPtr create_external_inverted_index_schema(InvertedIndexStorageFormatPB storage_format,
                                                       bool nullable_value) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(2);
    schema_pb.set_compression_type(LZ4F);
    schema_pb.set_storage_format(TABLET_STORAGE_FORMAT_V2);
    schema_pb.set_inverted_index_storage_format(storage_format);
    add_column(&schema_pb, 0, "k", kKeyTypes[3], true, false);
    add_column(&schema_pb, 1, "v_inverted", kAdditionalScalarValueTypes[2], false, nullable_value);

    auto* index = schema_pb.add_index();
    index->set_index_id(10001);
    index->set_index_name("v_inverted_idx");
    index->set_index_type(IndexType::INVERTED);
    index->add_col_unique_id(1);
    (*index->mutable_properties())[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_NONE;

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    return schema;
}

Result<Block> create_external_inverted_index_block(const TabletSchemaSPtr& schema,
                                                   int segment_ordinal) {
    Block block = schema->create_storage_block();
    for (size_t row = 0; row < kExternalIndexRows; ++row) {
        RETURN_IF_ERROR_RESULT(append_text_value(
                &block, 0, std::to_string(segment_ordinal * kExternalIndexRows + row)));
        if (schema->column(1).is_nullable() && row % 37 == 0) {
            block.get_by_position(1).column->assert_mutable()->insert_default();
        } else {
            RETURN_IF_ERROR_RESULT(append_text_value(
                    &block, 1, fmt::format("inverted-segment-{}-row-{}", segment_ordinal, row)));
        }
    }
    return block;
}

TabletSchemaSPtr create_ann_index_schema(InvertedIndexStorageFormatPB storage_format) {
    constexpr TypeCase array_type {
            "array", "ARRAY", OLAP_ARRAY_MAX_LENGTH, OLAP_ARRAY_MAX_LENGTH, 0, 0, {}};
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(2);
    schema_pb.set_compression_type(LZ4F);
    schema_pb.set_storage_format(TABLET_STORAGE_FORMAT_V2);
    schema_pb.set_inverted_index_storage_format(storage_format);
    add_column(&schema_pb, 0, "k", kKeyTypes[3], true, false);
    auto* vector = add_column(&schema_pb, 1, "v_ann", array_type, false, false);
    add_child_column(vector, 101, "item", kAdditionalScalarValueTypes[0], false);

    auto* index = schema_pb.add_index();
    index->set_index_id(10002);
    index->set_index_name("v_ann_idx");
    index->set_index_type(IndexType::ANN);
    index->add_col_unique_id(1);
    (*index->mutable_properties())["index_type"] = "hnsw";
    (*index->mutable_properties())["metric_type"] = "l2_distance";
    (*index->mutable_properties())["dim"] = "4";
    (*index->mutable_properties())["max_degree"] = "16";

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    return schema;
}

std::array<float, kAnnDimensions> ann_vector(int segment_ordinal, size_t row) {
    std::array<float, kAnnDimensions> vector;
    for (size_t dimension = 0; dimension < vector.size(); ++dimension) {
        vector[dimension] =
                static_cast<float>(segment_ordinal * kExternalIndexRows * kAnnDimensions +
                                   row * kAnnDimensions + dimension);
    }
    return vector;
}

Result<Block> create_ann_index_block(const TabletSchemaSPtr& schema, int segment_ordinal) {
    Block block = schema->create_storage_block();
    for (size_t row = 0; row < kExternalIndexRows; ++row) {
        RETURN_IF_ERROR_RESULT(append_text_value(
                &block, 0, std::to_string(segment_ordinal * kExternalIndexRows + row)));
        Array vector;
        for (const auto value : ann_vector(segment_ordinal, row)) {
            vector.push_back(Field::create_field<TYPE_FLOAT>(value));
        }
        block.get_by_position(1).column->assert_mutable()->insert(
                Field::create_field<TYPE_ARRAY>(std::move(vector)));
    }
    return block;
}

TabletSchemaSPtr create_complex_value_schema(TabletStorageFormatPB storage_format,
                                             bool nullable_complex_values,
                                             bool with_variant_bloom_filter) {
    constexpr TypeCase array_type {
            "array", "ARRAY", OLAP_ARRAY_MAX_LENGTH, OLAP_ARRAY_MAX_LENGTH, 0, 0, {}};
    constexpr TypeCase map_type {"map", "MAP", OLAP_MAP_MAX_LENGTH, OLAP_MAP_MAX_LENGTH, 0, 0, {}};
    constexpr TypeCase struct_type {
            "struct", "STRUCT", OLAP_STRUCT_MAX_LENGTH, OLAP_STRUCT_MAX_LENGTH, 0, 0, {}};
    constexpr TypeCase hll_type {"hll", "HLL", 16387, 16387, 0, 0, {}};
    constexpr TypeCase bitmap_type {"bitmap", "BITMAP", 16, 16, 0, 0, {}};
    constexpr TypeCase quantile_type {"quantile", "QUANTILE_STATE", 16, 16, 0, 0, {}};
    constexpr TypeCase variant_type {"variant",
                                     "VARIANT",
                                     std::numeric_limits<int32_t>::max(),
                                     std::numeric_limits<int32_t>::max(),
                                     0,
                                     0,
                                     {}};
    constexpr TypeCase agg_state_type {"agg_state", "AGG_STATE", 1, 1, 0, 0, {}};

    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(2);
    schema_pb.set_compression_type(LZ4F);
    schema_pb.set_storage_format(storage_format);
    add_column(&schema_pb, 0, "k", kKeyTypes[3], true, false);

    auto* array = add_column(&schema_pb, 1, "v_array", array_type, false, nullable_complex_values);
    add_child_column(array, 101, "item", kKeyTypes[3], true);

    auto* map = add_column(&schema_pb, 2, "v_map", map_type, false, nullable_complex_values);
    add_child_column(map, 201, "key", kKeyTypes[12], true);
    add_child_column(map, 202, "value", kKeyTypes[3], true);

    auto* structure =
            add_column(&schema_pb, 3, "v_struct", struct_type, false, nullable_complex_values);
    add_child_column(structure, 301, "f_int", kKeyTypes[3], true);
    add_child_column(structure, 302, "f_text", kKeyTypes[12], true);
    auto* nested_array = add_child_column(structure, 303, "f_array", array_type, true);
    add_child_column(nested_array, 304, "item", kKeyTypes[3], true);

    add_column(&schema_pb, 4, "v_hll", hll_type, false, false);
    add_column(&schema_pb, 5, "v_bitmap", bitmap_type, false, false);
    add_column(&schema_pb, 6, "v_quantile", quantile_type, false, false);
    auto* variant =
            add_column(&schema_pb, 7, "v_variant", variant_type, false, nullable_complex_values);
    variant->set_variant_max_subcolumns_count(8);
    variant->set_is_bf_column(with_variant_bloom_filter);
    if (with_variant_bloom_filter) {
        schema_pb.set_bf_fpp(0.01);
    }
    auto add_agg_state_column = [&](int32_t unique_id, std::string_view name,
                                    std::string_view function_name,
                                    const DataTypePtr& result_type) {
        auto* column = add_column(&schema_pb, unique_id, name, agg_state_type, false, false,
                                  function_name);
        column->set_result_is_nullable(false);
        result_type->to_protobuf(column->mutable_agg_state_result_type());
        column->set_be_exec_version(kGoldenBeExecVersion);
        return column;
    };
    auto* count =
            add_agg_state_column(8, "v_agg_count", "count",
                                 DataTypeFactory::instance().create_data_type(TYPE_BIGINT, false));
    add_child_column(count, 801, "arg", kKeyTypes[3], false);
    auto* hll_union =
            add_agg_state_column(9, "v_agg_hll_union", "hll_union",
                                 DataTypeFactory::instance().create_data_type(TYPE_HLL, false));
    add_child_column(hll_union, 901, "arg", hll_type, false);
    auto* array_agg = add_agg_state_column(
            10, "v_agg_array", "array_agg",
            std::make_shared<DataTypeArray>(
                    DataTypeFactory::instance().create_data_type(TYPE_INT, true)));
    add_child_column(array_agg, 1001, "arg", kKeyTypes[3], true);
    auto* map_agg = add_agg_state_column(
            11, "v_agg_map", "map_agg_v2",
            std::make_shared<DataTypeMap>(
                    DataTypeFactory::instance().create_data_type(TYPE_STRING, true),
                    DataTypeFactory::instance().create_data_type(TYPE_INT, true)));
    add_child_column(map_agg, 1101, "key", kKeyTypes[12], true);
    add_child_column(map_agg, 1102, "value", kKeyTypes[3], true);
    auto* bitmap_union =
            add_agg_state_column(12, "v_agg_bitmap_union", "bitmap_union",
                                 DataTypeFactory::instance().create_data_type(TYPE_BITMAP, false));
    add_child_column(bitmap_union, 1201, "arg", bitmap_type, false);

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    return schema;
}

Result<Block> create_complex_value_block(const TabletSchemaSPtr& schema, int segment_ordinal,
                                         bool nullable_complex_values) {
    const std::array<std::string_view, 3> arrays {"[1, null, 3]", "[]", "[-7, 0, 9]"};
    const std::array<std::string_view, 3> maps {R"({"a":1,"b":null})", "{}",
                                                R"({"left":-7,"right":9})"};
    const std::array<std::string_view, 3> structs {
            R"({"f_int":7,"f_text":"x","f_array":[1,null,3]})", "{}",
            R"({"f_int":-9,"f_text":"中文","f_array":[]})"};
    const std::array<std::string_view, 3> variants {
            R"({"a":1,"nested":{"x":"one"}})", R"({"a":2,"array":[1,2]})",
            R"({"different":true,"nested":{"x":"three","y":3.5}})"};

    Block block = schema->create_storage_block();
    for (size_t row = 0; row < 3; ++row) {
        const auto value_index = (row + segment_ordinal) % 3;
        RETURN_IF_ERROR_RESULT(append_text_value(
                &block, 0, std::to_string(segment_ordinal * 10 + static_cast<int>(row))));
        if (nullable_complex_values && row == 1) {
            block.get_by_position(1).column->assert_mutable()->insert_default();
            block.get_by_position(2).column->assert_mutable()->insert_default();
            block.get_by_position(3).column->assert_mutable()->insert_default();
        } else {
            RETURN_IF_ERROR_RESULT(append_text_value(&block, 1, arrays[value_index]));
            RETURN_IF_ERROR_RESULT(append_text_value(&block, 2, maps[value_index]));
            RETURN_IF_ERROR_RESULT(append_text_value(&block, 3, structs[value_index]));
        }

        auto* hll =
                assert_cast<ColumnHLL*>(block.get_by_position(4).column->assert_mutable().get());
        hll->insert_value(HyperLogLog(static_cast<uint64_t>(100 + segment_ordinal * 10 + row)));
        auto* bitmap =
                assert_cast<ColumnBitmap*>(block.get_by_position(5).column->assert_mutable().get());
        bitmap->insert_value(BitmapValue(static_cast<uint64_t>(200 + segment_ordinal * 10 + row)));
        QuantileState quantile;
        quantile.add_value(static_cast<double>(segment_ordinal * 10 + row) + 0.25);
        auto* quantile_column = assert_cast<ColumnQuantileState*>(
                block.get_by_position(6).column->assert_mutable().get());
        quantile_column->insert_value(std::move(quantile));

        auto variant_column = block.get_by_position(7).column->assert_mutable();
        if (nullable_complex_values && row == 1) {
            variant_column->insert_default();
        } else if (nullable_complex_values) {
            auto& nullable = assert_cast<ColumnNullable&>(*variant_column);
            auto& variant = assert_cast<ColumnVariantV2&>(nullable.get_nested_column());
            VariantUtil::insert_json_rows(variant, {std::string(variants[value_index])});
            nullable.get_null_map_column().insert_value(0);
        } else {
            auto& variant = assert_cast<ColumnVariantV2&>(*variant_column);
            VariantUtil::insert_json_rows(variant, {std::string(variants[value_index])});
        }

        const uint64_t count = 300 + segment_ordinal * 10 + row;
        std::string serialized_count(sizeof(count), '\0');
        std::memcpy(serialized_count.data(), &count, sizeof(count));
        block.get_by_position(8).column->assert_mutable()->insert(
                Field::create_field<TYPE_STRING>(String(std::move(serialized_count))));

        HyperLogLog aggregate_hll(static_cast<uint64_t>(400 + segment_ordinal * 10 + row));
        std::string serialized_hll(aggregate_hll.max_serialized_size(), '\0');
        serialized_hll.resize(
                aggregate_hll.serialize(reinterpret_cast<uint8_t*>(serialized_hll.data())));
        block.get_by_position(9).column->assert_mutable()->insert(
                Field::create_field<TYPE_STRING>(String(std::move(serialized_hll))));

        block.get_by_position(10).column->assert_mutable()->insert(Field::create_field<TYPE_ARRAY>(
                Array {Field::create_field<TYPE_INT>(static_cast<int32_t>(1 + row)), Field(),
                       Field::create_field<TYPE_INT>(static_cast<int32_t>(10 + row))}));
        block.get_by_position(11).column->assert_mutable()->insert(Field::create_field<TYPE_MAP>(
                Map {Field::create_field<TYPE_ARRAY>(
                             Array {Field::create_field<TYPE_STRING>(String("a")),
                                    Field::create_field<TYPE_STRING>(String("b"))}),
                     Field::create_field<TYPE_ARRAY>(
                             Array {Field::create_field<TYPE_INT>(static_cast<int32_t>(20 + row)),
                                    Field()})}));
        auto* aggregate_bitmap = assert_cast<ColumnBitmap*>(
                block.get_by_position(12).column->assert_mutable().get());
        aggregate_bitmap->insert_value(
                BitmapValue(static_cast<uint64_t>(500 + segment_ordinal * 10 + row)));
    }
    return block;
}

struct ComplexChangelogSchemas {
    TabletSchemaSPtr source;
    TabletSchemaSPtr changelog;
};

ComplexChangelogSchemas create_complex_changelog_schemas() {
    constexpr TypeCase array_type {.name = "array",
                                   .storage_type = "ARRAY",
                                   .length = OLAP_ARRAY_MAX_LENGTH,
                                   .index_length = OLAP_ARRAY_MAX_LENGTH,
                                   .precision = 0,
                                   .scale = 0,
                                   .values = {}};
    constexpr TypeCase map_type {.name = "map",
                                 .storage_type = "MAP",
                                 .length = OLAP_MAP_MAX_LENGTH,
                                 .index_length = OLAP_MAP_MAX_LENGTH,
                                 .precision = 0,
                                 .scale = 0,
                                 .values = {}};
    constexpr TypeCase struct_type {.name = "struct",
                                    .storage_type = "STRUCT",
                                    .length = OLAP_STRUCT_MAX_LENGTH,
                                    .index_length = OLAP_STRUCT_MAX_LENGTH,
                                    .precision = 0,
                                    .scale = 0,
                                    .values = {}};

    TabletSchemaPB source_pb;
    source_pb.set_keys_type(UNIQUE_KEYS);
    source_pb.set_num_short_key_columns(1);
    source_pb.set_num_rows_per_row_block(2);
    source_pb.set_compression_type(LZ4F);
    source_pb.set_storage_format(TABLET_STORAGE_FORMAT_V2);
    add_column(&source_pb, 0, "k1", kKeyTypes[3], true, false);
    auto* array = add_column(&source_pb, 1, "v_array", array_type, false, false);
    add_child_column(array, 101, "item", kKeyTypes[3], true);
    auto* map = add_column(&source_pb, 2, "v_map", map_type, false, false);
    add_child_column(map, 201, "key", kKeyTypes[12], true);
    add_child_column(map, 202, "value", kKeyTypes[3], true);
    auto* structure = add_column(&source_pb, 3, "v_struct", struct_type, false, false);
    add_child_column(structure, 301, "f_int", kKeyTypes[3], true);
    add_child_column(structure, 302, "f_text", kKeyTypes[12], true);
    add_hidden_column(&source_pb, 4, DELETE_SIGN, kKeyTypes[1], "NONE", "0");
    source_pb.set_delete_sign_idx(4);
    add_hidden_column(&source_pb, 5, VERSION_COL, kKeyTypes[4], "NONE", "0");
    source_pb.set_version_col_idx(5);
    add_hidden_column(&source_pb, 6, COMMIT_TSO_COL, kKeyTypes[4], "NONE", "0");
    source_pb.set_commit_tso_col_idx(6);
    source_pb.set_next_column_unique_id(7);

    TabletSchemaPB changelog_pb;
    changelog_pb.set_keys_type(DUP_KEYS);
    changelog_pb.set_num_short_key_columns(1);
    changelog_pb.set_num_rows_per_row_block(2);
    changelog_pb.set_compression_type(LZ4F);
    changelog_pb.set_storage_format(TABLET_STORAGE_FORMAT_V2);
    for (int cid = 0; cid < 4; ++cid) {
        changelog_pb.add_column()->CopyFrom(source_pb.column(cid));
    }
    for (int cid = 1; cid < 4; ++cid) {
        changelog_pb.mutable_column(cid)->set_is_nullable(true);
    }
    auto* tso = add_column(&changelog_pb, 4, CHANGELOG_TSO_COL, kKeyTypes[4], false, true);
    tso->set_visible(false);
    auto* lsn = add_column(&changelog_pb, 5, CHANGELOG_LSN_COL, kKeyTypes[4], false, false);
    lsn->set_visible(false);
    auto* op = add_column(&changelog_pb, 6, CHANGELOG_OP_COL, kKeyTypes[4], false, false);
    op->set_visible(false);
    changelog_pb.set_next_column_unique_id(7);

    auto source = std::make_shared<TabletSchema>();
    source->init_from_pb(source_pb);
    auto changelog = std::make_shared<TabletSchema>();
    changelog->init_from_pb(changelog_pb);
    return {.source = std::move(source), .changelog = std::move(changelog)};
}

Result<Block> create_complex_changelog_block(
        const TabletSchemaSPtr& schema, int segment_ordinal,
        const std::shared_ptr<PartialUpdateInfo>& partial_update_info = nullptr) {
    const std::array<std::string_view, 3> arrays {"[10,20]", "[]", "[30,null]"};
    const std::array<std::string_view, 3> maps {R"({"a":10,"b":20})", "{}", R"({"c":null})"};
    const std::array<std::string_view, 3> structs {R"({"f_int":10,"f_text":"ten"})", "{}",
                                                   R"({"f_int":30,"f_text":"thirty"})"};
    Block block = partial_update_info == nullptr
                          ? schema->create_storage_block()
                          : schema->create_storage_block(partial_update_info->update_cids);
    for (size_t row = 0; row < 3; ++row) {
        const auto value_index = (row + segment_ordinal) % arrays.size();
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& name = block.get_by_position(column_index).name;
            if (name == "k1") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index,
                        std::to_string(segment_ordinal * 10 + static_cast<int>(row))));
            } else if (name == "v_array") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, arrays[value_index]));
            } else if (name == "v_map") {
                RETURN_IF_ERROR_RESULT(append_text_value(&block, column_index, maps[value_index]));
            } else if (name == "v_struct") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, structs[value_index]));
            } else {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            }
        }
    }
    return block;
}

TabletSchemaSPtr create_row_store_schema(KeysType keys_type = DUP_KEYS, bool enable_mow = false) {
    DORIS_CHECK(!enable_mow || keys_type == UNIQUE_KEYS);
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(keys_type);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(2);
    schema_pb.set_compression_type(LZ4F);
    schema_pb.set_storage_format(TABLET_STORAGE_FORMAT_V2);
    schema_pb.set_store_row_column(true);
    add_column(&schema_pb, 0, "k", kKeyTypes[3], true, false);
    const auto aggregation = keys_type == UNIQUE_KEYS && !enable_mow ? "REPLACE" : "NONE";
    add_column(&schema_pb, 1, "v", kAdditionalScalarValueTypes[2], false, true, aggregation);
    int32_t next_unique_id = 2;
    if (keys_type == UNIQUE_KEYS) {
        add_hidden_column(&schema_pb, next_unique_id, DELETE_SIGN, kKeyTypes[1], aggregation, "0");
        schema_pb.set_delete_sign_idx(next_unique_id++);
    }
    add_hidden_column(&schema_pb, next_unique_id++, BeConsts::ROW_STORE_COL,
                      kAdditionalScalarValueTypes[2], aggregation, "");
    if (keys_type == UNIQUE_KEYS) {
        add_hidden_column(&schema_pb, next_unique_id, VERSION_COL, kKeyTypes[4], aggregation, "0");
        schema_pb.set_version_col_idx(next_unique_id++);
    }
    schema_pb.set_next_column_unique_id(next_unique_id);

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    return schema;
}

Result<Block> create_row_store_block(const TabletSchemaSPtr& schema, int segment_ordinal,
                                     size_t rows = 3, size_t value_size = 40) {
    Block block = schema->create_storage_block();
    for (size_t row = 0; row < rows; ++row) {
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& name = block.get_by_position(column_index).name;
            if (name == "k") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index,
                        std::to_string(segment_ordinal * 100 + static_cast<int>(row))));
            } else if (name == "v") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index,
                        fmt::format("segment-{}-row-{}-{}", segment_ordinal, row,
                                    std::string(value_size, static_cast<char>('a' + row % 26)))));
            } else {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            }
        }
    }
    return block;
}

TabletSchemaSPtr create_variant_row_store_schema() {
    constexpr TypeCase variant_type {"variant",
                                     "VARIANT",
                                     std::numeric_limits<int32_t>::max(),
                                     std::numeric_limits<int32_t>::max(),
                                     0,
                                     0,
                                     {}};
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(2);
    schema_pb.set_compression_type(LZ4F);
    schema_pb.set_storage_format(TABLET_STORAGE_FORMAT_V2);
    schema_pb.set_store_row_column(true);
    add_column(&schema_pb, 0, "k", kKeyTypes[3], true, false);
    auto* variant = add_column(&schema_pb, 1, "v_variant", variant_type, false, false);
    variant->set_variant_max_subcolumns_count(8);
    add_column(&schema_pb, 2, "v", kAdditionalScalarValueTypes[2], false, true);
    add_hidden_column(&schema_pb, 3, BeConsts::ROW_STORE_COL, kAdditionalScalarValueTypes[2],
                      "NONE", "");
    schema_pb.set_next_column_unique_id(4);

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    return schema;
}

Result<Block> create_variant_row_store_block(const TabletSchemaSPtr& schema, int segment_ordinal,
                                             size_t rows = 3, size_t value_size = 40) {
    const std::array<std::string_view, 3> variants {
            R"({"a":1,"nested":{"x":"one"}})", R"({"a":2,"array":[1,2]})",
            R"({"different":true,"nested":{"x":"three","y":3.5}})"};
    Block block = schema->create_storage_block();
    for (size_t row = 0; row < rows; ++row) {
        RETURN_IF_ERROR_RESULT(append_text_value(
                &block, 0, std::to_string(segment_ordinal * 100 + static_cast<int>(row))));
        auto* variant = assert_cast<ColumnVariantV2*>(
                block.get_by_position(1).column->assert_mutable().get());
        VariantUtil::insert_json_rows(*variant,
                                      {std::string(variants[(row + segment_ordinal) % 3])});
        RETURN_IF_ERROR_RESULT(append_text_value(
                &block, 2,
                fmt::format("segment-{}-row-{}-{}", segment_ordinal, row,
                            std::string(value_size, static_cast<char>('a' + row % 26)))));
        block.get_by_position(3).column->assert_mutable()->insert_default();
    }
    return block;
}

struct PartialUpdateSchemaOptions {
    bool flexible;
    bool with_row_store = false;
    bool with_variants = false;
    bool with_sequence = false;
};

TabletSchemaSPtr create_partial_update_schema(const PartialUpdateSchemaOptions& options) {
    DORIS_CHECK(!options.flexible || !options.with_variants);
    constexpr TypeCase bitmap_type {"bitmap", "BITMAP", 16, 16, 0, 0, {}};
    constexpr TypeCase variant_type {"variant",
                                     "VARIANT",
                                     std::numeric_limits<int32_t>::max(),
                                     std::numeric_limits<int32_t>::max(),
                                     0,
                                     0,
                                     {}};
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(UNIQUE_KEYS);
    // See create_wide_key_schema: all twenty key types form one explicit short key.
    schema_pb.set_num_short_key_columns(cast_set<int32_t>(kKeyTypes.size()));
    schema_pb.set_num_rows_per_row_block(2);
    schema_pb.set_compression_type(LZ4F);
    schema_pb.set_storage_format(TABLET_STORAGE_FORMAT_V2);
    schema_pb.set_store_row_column(options.with_row_store);
    add_wide_key_columns(&schema_pb, false);
    int32_t next_unique_id = cast_set<int32_t>(kKeyTypes.size());
    auto* v1 = add_column(&schema_pb, next_unique_id++, "v1", kKeyTypes[3], false, true, "NONE");
    v1->set_default_value("0");
    auto* v2 = add_column(&schema_pb, next_unique_id++, "v2", kKeyTypes[3], false, true, "NONE");
    v2->set_default_value("0");
    if (options.with_variants) {
        for (const auto name : {"v_variant_updated", "v_variant_missing"}) {
            auto* variant = add_column(&schema_pb, next_unique_id++, name, variant_type, false,
                                       name == std::string_view("v_variant_missing"), "NONE");
            variant->set_variant_max_subcolumns_count(8);
        }
    }
    add_hidden_column(&schema_pb, next_unique_id, DELETE_SIGN, kKeyTypes[1], "NONE", "0");
    schema_pb.set_delete_sign_idx(next_unique_id++);
    if (options.with_row_store) {
        add_hidden_column(&schema_pb, next_unique_id++, BeConsts::ROW_STORE_COL,
                          kAdditionalScalarValueTypes[2], "NONE", "");
    }
    add_hidden_column(&schema_pb, next_unique_id, VERSION_COL, kKeyTypes[4], "NONE", "0");
    schema_pb.set_version_col_idx(next_unique_id++);
    if (options.flexible) {
        add_hidden_column(&schema_pb, next_unique_id, SKIP_BITMAP_COL, bitmap_type, "NONE",
                          std::string_view("\0", 1));
        schema_pb.set_skip_bitmap_col_idx(next_unique_id++);
    }
    if (options.with_sequence) {
        auto* sequence = add_hidden_column(&schema_pb, next_unique_id, SEQUENCE_COL, kKeyTypes[3],
                                           "NONE", "");
        sequence->set_is_nullable(true);
        sequence->clear_default_value();
        schema_pb.set_sequence_col_idx(next_unique_id++);
    }
    schema_pb.set_next_column_unique_id(next_unique_id);

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    return schema;
}

Status append_partial_key_value(Block* block, size_t column_index, std::string_view name,
                                int logical_key) {
    if (name == "k_int") {
        return append_text_value(block, column_index, std::to_string(logical_key));
    }
    const auto& key_type = key_type_from_column_name(name);
    return append_text_value(
            block, column_index,
            key_type.values[static_cast<size_t>(logical_key) % key_type.values.size()]);
}

Result<Block> create_fixed_partial_update_block(const TabletSchemaSPtr& schema,
                                                const PartialUpdateInfo& partial_update_info,
                                                int segment_ordinal) {
    const std::array<std::string_view, 3> variants {
            R"({"a":1,"nested":{"x":"one"}})", R"({"a":2,"array":[1,2]})",
            R"({"different":true,"nested":{"x":"three","y":3.5}})"};
    Block block = schema->create_storage_block(partial_update_info.update_cids);
    for (int row = 0; row < 3; ++row) {
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& name = block.get_by_position(column_index).name;
            if (name.starts_with("k_")) {
                RETURN_IF_ERROR_RESULT(append_partial_key_value(&block, column_index, name,
                                                                segment_ordinal * 10 + row));
            } else if (name == "v1") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(100 + segment_ordinal * 10 + row)));
            } else if (name == SEQUENCE_COL) {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(6000 + segment_ordinal * 10 + row)));
            } else if (name == "v_variant_updated") {
                auto* variant = assert_cast<ColumnVariantV2*>(
                        block.get_by_position(column_index).column->assert_mutable().get());
                VariantUtil::insert_json_rows(*variant, {std::string(variants[row])});
            } else {
                return ResultError(
                        Status::InternalError("unexpected fixed partial-update column {}", name));
            }
        }
    }
    return block;
}

Result<Block> create_flexible_partial_update_block(const TabletSchemaSPtr& schema,
                                                   int segment_ordinal) {
    DORIS_CHECK_EQ(schema->num_variant_columns(), 0);
    Block block = schema->create_storage_block();
    auto* skip_bitmap = assert_cast<ColumnBitmap*>(
            block.get_by_position(schema->skip_bitmap_col_idx()).column->assert_mutable().get());
    constexpr std::array<int, 4> key_offsets {0, 0, 1, 2};
    for (size_t row = 0; row < key_offsets.size(); ++row) {
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& name = block.get_by_position(column_index).name;
            if (name.starts_with("k_")) {
                RETURN_IF_ERROR_RESULT(append_partial_key_value(
                        &block, column_index, name, segment_ordinal * 10 + key_offsets[row]));
            } else if (name == "v1") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(100 + segment_ordinal * 10 + row)));
            } else if (name == "v2") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(200 + segment_ordinal * 10 + row)));
            } else if (name == SEQUENCE_COL) {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(6000 + segment_ordinal * 10 + row)));
            } else if (name == DELETE_SIGN) {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, row == 0 ? "1" : "0"));
            } else if (name == BeConsts::ROW_STORE_COL) {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            } else if (name == VERSION_COL) {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            } else if (name != SKIP_BITMAP_COL) {
                return ResultError(Status::InternalError(
                        "unexpected flexible partial-update column {}", name));
            }
        }

        const auto skipped_value_index = schema->field_index(row % 2 == 0 ? "v2" : "v1");
        DCHECK_GE(skipped_value_index, 0);
        BitmapValue skipped_columns;
        skipped_columns.add(static_cast<uint64_t>(
                schema->column(static_cast<size_t>(skipped_value_index)).unique_id()));
        if (row >= 2) {
            skipped_columns.add(
                    static_cast<uint64_t>(schema->column(schema->delete_sign_idx()).unique_id()));
        }
        if (schema->has_sequence_col() && row % 2 == 1) {
            skipped_columns.add(
                    static_cast<uint64_t>(schema->column(schema->sequence_col_idx()).unique_id()));
        }
        skip_bitmap->insert_value(std::move(skipped_columns));
    }
    return block;
}

struct IntegerTabletBlockOptions {
    bool include_changelog_columns = false;
    bool include_existing_key_delete = false;
};

Result<Block> create_integer_tablet_block(const TabletSchemaSPtr& schema, int segment_ordinal,
                                          IntegerTabletBlockOptions options = {}) {
    Block block = schema->create_storage_block();
    for (int row = 0; row < 3; ++row) {
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& name = block.get_by_position(column_index).name;
            if (name == "k1") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(segment_ordinal * 10 + row)));
            } else if (name == "v1") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(100 + segment_ordinal * 10 + row)));
            } else if (name == "v2") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(200 + segment_ordinal * 10 + row)));
            } else if (name == SEQUENCE_COL) {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(6000 + segment_ordinal * 10 + row)));
            } else if (name == CHANGELOG_TSO_COL) {
                DCHECK(options.include_changelog_columns);
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(10000 + segment_ordinal * 10 + row)));
            } else if (name == CHANGELOG_LSN_COL) {
                DCHECK(options.include_changelog_columns);
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(20000 + segment_ordinal * 10 + row)));
            } else if (name == CHANGELOG_OP_COL) {
                DCHECK(options.include_changelog_columns);
                RETURN_IF_ERROR_RESULT(append_text_value(&block, column_index, "0"));
            } else if (name == COMMIT_TSO_COL) {
                RETURN_IF_ERROR_RESULT(append_text_value(&block, column_index, "0"));
            } else if (name == DELETE_SIGN) {
                const bool is_delete =
                        row == 2 || (options.include_existing_key_delete && row == 1);
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, is_delete ? "1" : "0"));
            } else {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            }
        }
    }
    return block;
}

Result<Block> create_changelog_partial_update_block(const TabletSchemaSPtr& schema,
                                                    const PartialUpdateInfo& partial_update_info,
                                                    int segment_ordinal,
                                                    bool stale_first_existing_sequence = false) {
    Block block = schema->create_storage_block(partial_update_info.update_cids);
    for (int row = 0; row < 3; ++row) {
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& name = block.get_by_position(column_index).name;
            if (name == "k1") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(segment_ordinal * 10 + row)));
            } else if (name == "v1") {
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index, std::to_string(7000 + segment_ordinal * 10 + row)));
            } else if (name == SEQUENCE_COL) {
                const int sequence_base = stale_first_existing_sequence && row == 0 ? 4999 : 6000;
                RETURN_IF_ERROR_RESULT(append_text_value(
                        &block, column_index,
                        std::to_string(sequence_base + segment_ordinal * 10 + row)));
            } else {
                return ResultError(
                        Status::InternalError("unexpected fixed partial-update column {}", name));
            }
        }
    }
    return block;
}

Result<Block> create_mow_history_block(const TabletSchemaSPtr& schema) {
    constexpr std::array<int, 4> primary_key_order {0, 1, 10, 11};
    Block block = schema->create_storage_block();
    for (const int key : primary_key_order) {
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& name = block.get_by_position(column_index).name;
            if (name.starts_with("k_")) {
                RETURN_IF_ERROR_RESULT(append_partial_key_value(&block, column_index, name, key));
            } else if (name == "k" || name == "k1") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(key)));
            } else if (name == "v1") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(3000 + key)));
            } else if (name == "v2") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(4000 + key)));
            } else if (name == SEQUENCE_COL) {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(5000 + key)));
            } else if (name == "v_variant_updated" || name == "v_variant_missing") {
                auto variant_column = block.get_by_position(column_index).column->assert_mutable();
                auto history_json = fmt::format("{{\"history\":true,\"key\":{}}}", key);
                if (name == "v_variant_missing") {
                    auto& nullable = assert_cast<ColumnNullable&>(*variant_column);
                    auto& variant = assert_cast<ColumnVariantV2&>(nullable.get_nested_column());
                    VariantUtil::insert_json_rows(variant, {history_json});
                    nullable.get_null_map_column().insert_value(0);
                } else {
                    auto& variant = assert_cast<ColumnVariantV2&>(*variant_column);
                    VariantUtil::insert_json_rows(variant, {history_json});
                }
            } else {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            }
        }
    }
    return block;
}

Result<Block> create_flexible_changelog_update_block(const TabletSchemaSPtr& schema) {
    DORIS_CHECK_GE(schema->skip_bitmap_col_idx(), 0);
    DORIS_CHECK(schema->has_sequence_col());

    constexpr std::array<int, 9> keys {0, 0, 1, 2, 3, 3, 10, 11, 11};
    constexpr std::array<int, 9> v1_values {7000, 0, 0, 7002, 0, 0, 0, 0, 0};
    constexpr std::array<int64_t, 9> v2_values {0, 8000, 8001, 8002, 0, 0, 0, 0, 8011};
    constexpr std::array<int, 9> sequence_values {6000, 0, 6001, 6002, 6003, 6004, 6010, 6011, 0};

    Block block = schema->create_storage_block();
    auto* skip_bitmap = assert_cast<ColumnBitmap*>(
            block.get_by_position(schema->skip_bitmap_col_idx()).column->assert_mutable().get());
    for (size_t row = 0; row < keys.size(); ++row) {
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& name = block.get_by_position(column_index).name;
            if (name == "k1") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(keys[row])));
            } else if (name == "v1") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(v1_values[row])));
            } else if (name == "v2") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(v2_values[row])));
            } else if (name == SEQUENCE_COL) {
                RETURN_IF_ERROR_RESULT(append_text_value(&block, column_index,
                                                         std::to_string(sequence_values[row])));
            } else if (name == DELETE_SIGN) {
                const bool is_delete = row == 4 || row == 6 || row == 7;
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, is_delete ? "1" : "0"));
            } else if (name != SKIP_BITMAP_COL) {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            }
        }

        BitmapValue skipped_columns;
        const auto skip = [&](std::string_view name) {
            const auto column_index = schema->field_index(std::string(name));
            DORIS_CHECK_GE(column_index, 0);
            skipped_columns.add(static_cast<uint64_t>(
                    schema->column(static_cast<size_t>(column_index)).unique_id()));
        };
        if (row == 0 || row == 4 || row == 5 || row == 6 || row == 7) {
            skip("v2");
        }
        if (row == 1 || row == 2 || row == 4 || row == 5 || row == 6 || row == 7 || row == 8) {
            skip("v1");
        }
        if (row == 1 || row == 8) {
            skip(SEQUENCE_COL);
        }
        if (row != 4 && row != 6 && row != 7) {
            skip(DELETE_SIGN);
        }
        skip_bitmap->insert_value(std::move(skipped_columns));
    }
    return block;
}

struct FlexibleSequenceRow {
    int key;
    int v1;
    int64_t v2;
    int sequence;
    bool is_delete;
};

Result<Block> create_flexible_sequence_block(const TabletSchemaSPtr& schema,
                                             const std::vector<FlexibleSequenceRow>& rows) {
    DORIS_CHECK_GE(schema->skip_bitmap_col_idx(), 0);
    DORIS_CHECK(schema->has_sequence_col());

    Block block = schema->create_storage_block();
    auto* skip_bitmap = assert_cast<ColumnBitmap*>(
            block.get_by_position(schema->skip_bitmap_col_idx()).column->assert_mutable().get());
    const auto delete_sign_unique_id = schema->column(schema->delete_sign_idx()).unique_id();
    for (const auto& row : rows) {
        for (size_t column_index = 0; column_index < block.columns(); ++column_index) {
            const auto& name = block.get_by_position(column_index).name;
            if (name == "k1") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(row.key)));
            } else if (name == "v1") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(row.v1)));
            } else if (name == "v2") {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(row.v2)));
            } else if (name == SEQUENCE_COL) {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, std::to_string(row.sequence)));
            } else if (name == DELETE_SIGN) {
                RETURN_IF_ERROR_RESULT(
                        append_text_value(&block, column_index, row.is_delete ? "1" : "0"));
            } else if (name != SKIP_BITMAP_COL) {
                block.get_by_position(column_index).column->assert_mutable()->insert_default();
            }
        }

        BitmapValue skipped_columns;
        if (!row.is_delete) {
            skipped_columns.add(static_cast<uint64_t>(delete_sign_unique_id));
        }
        skip_bitmap->insert_value(std::move(skipped_columns));
    }
    return block;
}

struct ExternalInvertedIndexSignature {
    std::string field;
    std::map<std::string, std::vector<int32_t>> postings;
    std::vector<uint32_t> null_rows;
};

Status read_term_postings(lucene::index::IndexReader* index_reader, lucene::index::Term* term,
                          std::vector<int32_t>* row_ids) {
    segment_v2::TermDocsPtr term_docs;
    segment_v2::ErrorContext error_context;
    try {
        term_docs = segment_v2::make_term_doc_ptr(index_reader, term);
        while (term_docs->next()) {
            row_ids->push_back(term_docs->doc());
        }
    } catch (CLuceneError& error) {
        error_context.eptr = std::current_exception();
        error_context.err_msg =
                fmt::format("failed to decode inverted index postings: {}", error.what());
    }
    FINALLY({ FINALLY_CLOSE(term_docs); })
    return Status::OK();
}

Status read_null_bitmap_signature(segment_v2::DorisCompoundReader* compound_reader,
                                  const std::string& index_path_prefix,
                                  std::vector<uint32_t>* null_rows) {
    std::unique_ptr<lucene::store::IndexInput> null_bitmap_input;
    segment_v2::ErrorContext error_context;
    Status read_status = Status::OK();
    try {
        const auto* null_bitmap_file_name =
                segment_v2::InvertedIndexDescriptor::get_temporary_null_bitmap_file_name();
        if (compound_reader->fileExists(null_bitmap_file_name)) {
            CLuceneError open_error;
            if (!compound_reader->openInput(null_bitmap_file_name, null_bitmap_input, open_error,
                                            4096)) {
                read_status = Status::IOError("failed to open null bitmap in {}: {}",
                                              index_path_prefix, open_error.what());
            } else {
                const auto null_bitmap_size = null_bitmap_input->length();
                if (null_bitmap_size == 0) {
                    read_status = Status::Corruption("empty null bitmap in {}", index_path_prefix);
                } else {
                    std::string null_bitmap_bytes(null_bitmap_size, '\0');
                    null_bitmap_input->readBytes(
                            reinterpret_cast<uint8_t*>(null_bitmap_bytes.data()), null_bitmap_size);
                    const auto null_bitmap =
                            roaring::Roaring::read(null_bitmap_bytes.data(), false);
                    for (const auto row_id : null_bitmap) {
                        null_rows->push_back(row_id);
                    }
                }
            }
        }
    } catch (CLuceneError& error) {
        error_context.eptr = std::current_exception();
        error_context.err_msg = fmt::format("failed to decode null bitmap in {}: {}",
                                            index_path_prefix, error.what());
    }
    FINALLY({ FINALLY_CLOSE(null_bitmap_input); })
    return read_status;
}

Status read_external_inverted_index_signature(const std::string& index_path_prefix,
                                              InvertedIndexStorageFormatPB storage_format,
                                              const TabletIndex* index_meta,
                                              ExternalInvertedIndexSignature* signature) {
    auto index_file_reader = std::make_shared<segment_v2::IndexFileReader>(
            io::global_local_filesystem(), index_path_prefix, storage_format);
    RETURN_IF_ERROR(index_file_reader->init());
    auto compound_reader_result = index_file_reader->open(index_meta);
    if (!compound_reader_result.has_value()) {
        return compound_reader_result.error();
    }
    auto compound_reader = std::move(compound_reader_result).value();

    std::unique_ptr<lucene::index::IndexReader> index_reader;
    std::unique_ptr<lucene::index::TermEnum> terms;
    segment_v2::ErrorContext error_context;
    Status read_status = Status::OK();
    try {
        index_reader.reset(lucene::index::IndexReader::open(compound_reader.get()));
        terms.reset(index_reader->terms());
        while (terms->next()) {
            auto* term = terms->term(false);
            const auto term_field =
                    lucene_wcstoutf8string(term->field(), lenOfString(term->field()));
            if (signature->field.empty()) {
                signature->field = term_field;
            } else if (signature->field != term_field) {
                read_status = Status::Corruption("inverted index {} contains fields {} and {}",
                                                 index_path_prefix, signature->field, term_field);
                break;
            }
            const auto term_text = lucene_wcstoutf8string(term->text(), term->textLength());
            auto& row_ids = signature->postings[term_text];
            read_status = read_term_postings(index_reader.get(), term, &row_ids);
            if (!read_status.ok()) {
                break;
            }
        }

        if (read_status.ok()) {
            read_status = read_null_bitmap_signature(compound_reader.get(), index_path_prefix,
                                                     &signature->null_rows);
        }
    } catch (CLuceneError& error) {
        error_context.eptr = std::current_exception();
        error_context.err_msg = fmt::format("failed to decode inverted index {}: {}",
                                            index_path_prefix, error.what());
    }
    FINALLY({
        FINALLY_CLOSE(terms);
        FINALLY_CLOSE(index_reader);
    })
    return read_status;
}

Status verify_external_inverted_index_contents(const std::string& index_path_prefix,
                                               InvertedIndexStorageFormatPB storage_format,
                                               const TabletSchemaSPtr& schema,
                                               uint32_t segment_id) {
    const auto indexes = schema->inverted_indexs(schema->column(1));
    DORIS_CHECK_EQ(indexes.size(), 1);
    ExternalInvertedIndexSignature signature;
    RETURN_IF_ERROR(read_external_inverted_index_signature(index_path_prefix, storage_format,
                                                           indexes[0], &signature));

    ExternalInvertedIndexSignature expected;
    expected.field = storage_format == InvertedIndexStorageFormatPB::V1
                             ? schema->column(1).name()
                             : std::to_string(schema->column(1).unique_id());
    for (size_t row = 0; row < kExternalIndexRows; ++row) {
        if (schema->column(1).is_nullable() && row % 37 == 0) {
            expected.null_rows.push_back(row);
        } else {
            expected.postings.emplace(fmt::format("inverted-segment-{}-row-{}", segment_id, row),
                                      std::vector<int32_t> {cast_set<int32_t>(row)});
        }
    }

    if (signature.field != expected.field) {
        return Status::Corruption("inverted index segment {} has field {}, expected {}", segment_id,
                                  signature.field, expected.field);
    }
    for (const auto& [term, expected_row_ids] : expected.postings) {
        const auto actual = signature.postings.find(term);
        if (actual == signature.postings.end()) {
            return Status::Corruption("inverted index segment {} is missing term {}", segment_id,
                                      term);
        }
        if (actual->second != expected_row_ids) {
            return Status::Corruption(
                    "inverted index segment {} term {} has row {}, expected {}", segment_id, term,
                    actual->second.empty() ? -1 : actual->second.front(), expected_row_ids.front());
        }
    }
    for (const auto& posting : signature.postings) {
        if (!expected.postings.contains(posting.first)) {
            return Status::Corruption("inverted index segment {} has unexpected term {}",
                                      segment_id, posting.first);
        }
    }
    if (signature.null_rows != expected.null_rows) {
        return Status::Corruption(
                "inverted index segment {} null rows differ: first actual {}, first expected {}",
                segment_id, signature.null_rows.empty() ? -1 : signature.null_rows.front(),
                expected.null_rows.empty() ? -1 : expected.null_rows.front());
    }
    return Status::OK();
}

Status verify_ann_index_contents(const std::string& index_path_prefix,
                                 InvertedIndexStorageFormatPB storage_format,
                                 const TabletSchemaSPtr& schema, uint32_t segment_id) {
    const auto* index_meta = schema->ann_index(schema->column(1));
    DORIS_CHECK(index_meta != nullptr);
    auto index_file_reader = std::make_shared<segment_v2::IndexFileReader>(
            io::global_local_filesystem(), index_path_prefix, storage_format);
    segment_v2::AnnIndexReader index_reader(index_meta, std::move(index_file_reader), "",
                                            segment_id, kExternalIndexRows);
    io::IOContext io_context;
    RETURN_IF_ERROR(index_reader.load_index(&io_context));

    std::vector<uint64_t> top1_row_ids;
    top1_row_ids.reserve(kExternalIndexRows);
    for (size_t row = 0; row < kExternalIndexRows; ++row) {
        const auto query_vector = ann_vector(segment_id, row);
        roaring::Roaring candidates;
        candidates.addRange(0, kExternalIndexRows);
        VectorSearchUserParams user_params;
        user_params.hnsw_ef_search = kExternalIndexRows;
        user_params.hnsw_check_relative_distance = false;
        user_params.hnsw_bounded_queue = false;
        segment_v2::AnnTopNParam param {
                .query_value = query_vector.data(),
                .query_value_size = query_vector.size(),
                .limit = 1,
                ._user_params = user_params,
                .roaring = &candidates,
                .rows_of_segment = kExternalIndexRows,
                .enable_result_cache = false,
        };
        segment_v2::AnnIndexStats stats;
        RETURN_IF_ERROR(index_reader.query(&io_context, &param, &stats));
        if (param.row_ids == nullptr || param.row_ids->size() != 1 || param.distance == nullptr) {
            return Status::Corruption("invalid ANN Top-1 result for segment {} row {}", segment_id,
                                      row);
        }
        const auto result_row_id = param.row_ids->front();
        if (candidates.cardinality() != 1 || !candidates.contains(result_row_id) ||
            param.distance[0] != 0) {
            return Status::Corruption(
                    "invalid ANN Top-1 signature for segment {} row {}: result row {}, distance {}",
                    segment_id, row, result_row_id, param.distance[0]);
        }
        top1_row_ids.push_back(result_row_id);
    }

    std::vector<uint64_t> expected_row_ids(kExternalIndexRows);
    std::iota(expected_row_ids.begin(), expected_row_ids.end(), 0);
    if (top1_row_ids != expected_row_ids) {
        return Status::Corruption("ANN Top-1 row-id signature changed for segment {}", segment_id);
    }
    return Status::OK();
}

Status verify_external_index_contents(const TabletSchemaSPtr& schema, uint32_t segment_id,
                                      const std::string& segment_path,
                                      const std::vector<std::string>& auxiliary_paths) {
    if (!schema->has_inverted_index() && !schema->has_ann_index()) {
        return Status::OK();
    }
    if (auxiliary_paths.size() != 1) {
        return Status::Corruption("segment {} produced {} compound index files", segment_id,
                                  auxiliary_paths.size());
    }

    const std::string index_path_prefix {
            segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(segment_path)};
    const auto storage_format = schema->get_inverted_index_storage_format();
    if (schema->has_inverted_index()) {
        return verify_external_inverted_index_contents(index_path_prefix, storage_format, schema,
                                                       segment_id);
    }
    DORIS_CHECK(schema->has_ann_index());
    return verify_ann_index_contents(index_path_prefix, storage_format, schema, segment_id);
}

struct AuxiliaryFileFingerprint {
    std::string filename;
    std::string bytes;

    bool operator==(const AuxiliaryFileFingerprint& rhs) const {
        // CLucene writes a wall-clock generation into the compound index. Its decoded portable
        // content is compared above; repeat-run equality only anchors the auxiliary manifest.
        return filename == rhs.filename;
    }
};

struct SegmentFingerprint {
    uint32_t segment_id;
    std::string bytes;
    std::vector<AuxiliaryFileFingerprint> auxiliary_files;

    bool operator==(const SegmentFingerprint& rhs) const {
        return segment_id == rhs.segment_id && bytes == rhs.bytes &&
               auxiliary_files == rhs.auxiliary_files;
    }
};

AuxiliaryFileFingerprint auxiliary_file_fingerprint(const std::string& path) {
    std::ifstream input(path, std::ios::binary);
    EXPECT_TRUE(input.is_open()) << path;
    std::string bytes((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
    return {.filename = std::filesystem::path(path).filename().string(), .bytes = std::move(bytes)};
}

SegmentFingerprint fingerprint(uint32_t segment_id, const std::string& path,
                               const std::vector<std::string>& auxiliary_paths) {
    auto segment_file = auxiliary_file_fingerprint(path);
    std::vector<AuxiliaryFileFingerprint> auxiliary_files;
    auxiliary_files.reserve(auxiliary_paths.size());
    for (const auto& auxiliary_path : auxiliary_paths) {
        auxiliary_files.push_back(auxiliary_file_fingerprint(auxiliary_path));
    }
    return {.segment_id = segment_id,
            .bytes = std::move(segment_file.bytes),
            .auxiliary_files = std::move(auxiliary_files)};
}

Result<std::string> read_file_bytes(const std::string& path) {
    std::ifstream input(path, std::ios::binary);
    if (!input.is_open()) {
        return ResultError(Status::IOError("failed to open golden Segment file {}", path));
    }
    return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
}

Status verify_segment_manifest(std::string_view directory, std::string_view case_name,
                               std::string_view manifest_name,
                               const std::vector<uint32_t>& segment_ids) {
    std::set<std::string> expected_files;
    for (const auto segment_id : segment_ids) {
        expected_files.insert(fmt::format("segment_{}.dat", segment_id));
    }
    if (expected_files.size() != segment_ids.size()) {
        return Status::InternalError("duplicate Segment ids generated for {}", case_name);
    }

    std::vector<io::FileInfo> files;
    bool exists = false;
    RETURN_IF_ERROR(io::global_local_filesystem()->list(directory, true, &files, &exists));
    if (!exists) {
        return Status::IOError("missing {} Segment directory for {}", manifest_name, case_name);
    }
    std::set<std::string> actual_files;
    for (const auto& file : files) {
        if (std::string_view(file.file_name).ends_with(".dat")) {
            actual_files.insert(file.file_name);
        }
    }
    if (actual_files != expected_files) {
        return Status::InternalError(
                "{} Segment manifest changed for {}: expected {} files, found {} files",
                manifest_name, case_name, expected_files.size(), actual_files.size());
    }
    return Status::OK();
}

Result<GoldenManifest> read_checked_in_golden_manifest() {
    GoldenManifest manifest;
    std::error_code iteration_error;
    std::filesystem::directory_iterator cases(kGoldenDir, iteration_error);
    if (iteration_error) {
        return ResultError(Status::IOError("failed to list checked-in golden directory: {}",
                                           iteration_error.message()));
    }

    const std::filesystem::directory_iterator end;
    for (; cases != end; cases.increment(iteration_error)) {
        if (iteration_error) {
            return ResultError(Status::IOError("failed to list checked-in golden directory: {}",
                                               iteration_error.message()));
        }
        if (!cases->is_directory(iteration_error)) {
            if (iteration_error) {
                return ResultError(
                        Status::IOError("failed to inspect checked-in golden root entry: {}",
                                        iteration_error.message()));
            }
            continue;
        }

        auto& segment_files = manifest[cases->path().filename().string()];
        std::filesystem::directory_iterator files(cases->path(), iteration_error);
        if (iteration_error) {
            return ResultError(Status::IOError("failed to list checked-in golden case {}: {}",
                                               cases->path().string(), iteration_error.message()));
        }
        for (; files != end; files.increment(iteration_error)) {
            if (iteration_error) {
                return ResultError(Status::IOError("failed to list checked-in golden case {}: {}",
                                                   cases->path().string(),
                                                   iteration_error.message()));
            }
            if (!files->is_regular_file(iteration_error)) {
                if (iteration_error) {
                    return ResultError(
                            Status::IOError("failed to inspect checked-in golden entry {}: {}",
                                            files->path().string(), iteration_error.message()));
                }
                continue;
            }
            const auto filename = files->path().filename().string();
            if (std::string_view(filename).starts_with("segment_") &&
                std::string_view(filename).ends_with(".dat")) {
                segment_files.insert(filename);
            }
        }
    }
    return manifest;
}

Status verify_checked_in_golden_root_manifest() {
    auto manifest_result = read_checked_in_golden_manifest();
    if (!manifest_result.has_value()) {
        return manifest_result.error();
    }
    const auto& manifest = manifest_result.value();
    const auto segment_count = std::accumulate(
            manifest.begin(), manifest.end(), size_t {0},
            [](size_t count, const auto& entry) { return count + entry.second.size(); });
    if (manifest.size() != kExpectedGoldenCaseCount ||
        segment_count != kExpectedGoldenSegmentCount) {
        return Status::InternalError(
                "checked-in golden root manifest changed: expected {} cases and {} Segments, "
                "found {} cases and {} Segments",
                kExpectedGoldenCaseCount, kExpectedGoldenSegmentCount, manifest.size(),
                segment_count);
    }
    return Status::OK();
}

class GoldenCoverageRegistry {
public:
    void begin(bool enabled, GoldenManifest checked_in_manifest) {
        _enabled = enabled;
        _checked_in_manifest = std::move(checked_in_manifest);
        _executed_manifest.clear();
    }

    Status record(std::string_view case_name, const std::vector<uint32_t>& segment_ids) {
        if (!_enabled) {
            return Status::OK();
        }
        std::set<std::string> segment_files;
        for (const auto segment_id : segment_ids) {
            segment_files.insert(fmt::format("segment_{}.dat", segment_id));
        }
        if (segment_files.size() != segment_ids.size()) {
            return Status::InternalError("duplicate Segment ids executed for {}", case_name);
        }

        const auto [entry, inserted] =
                _executed_manifest.emplace(std::string(case_name), segment_files);
        if (!inserted && entry->second != segment_files) {
            return Status::InternalError(
                    "executed Segment manifest changed across repetitions for {}", case_name);
        }
        return Status::OK();
    }

    Status finish() const {
        if (!_enabled || _checked_in_manifest == _executed_manifest) {
            return Status::OK();
        }
        for (const auto& [case_name, segment_files] : _checked_in_manifest) {
            const auto executed = _executed_manifest.find(case_name);
            if (executed == _executed_manifest.end()) {
                return Status::InternalError(
                        "checked-in golden case {} was not executed; its {} Segment files are "
                        "orphaned",
                        case_name, segment_files.size());
            }
            if (executed->second != segment_files) {
                return Status::InternalError(
                        "executed Segment manifest differs from checked-in files for {}",
                        case_name);
            }
        }
        for (const auto& [case_name, segment_files] : _executed_manifest) {
            if (!_checked_in_manifest.contains(case_name)) {
                return Status::InternalError(
                        "executed golden case {} with {} Segments has no checked-in directory",
                        case_name, segment_files.size());
            }
        }
        return Status::InternalError("executed and checked-in golden manifests differ");
    }

private:
    bool _enabled = false;
    GoldenManifest _checked_in_manifest;
    GoldenManifest _executed_manifest;
};

GoldenCoverageRegistry& golden_coverage_registry() {
    static GoldenCoverageRegistry registry;
    return registry;
}

class GoldenCoverageEnvironment : public testing::Environment {
public:
    void SetUp() override {
        auto& registry = golden_coverage_registry();
        registry.begin(false, {});
        if (std::getenv(kGoldenOutputDirEnv.data()) != nullptr) {
            return;
        }

        std::array<bool, kGoldenProducerTests.size()> found {};
        std::array<bool, kGoldenProducerTests.size()> selected {};
        const auto* unit_test = testing::UnitTest::GetInstance();
        for (int suite_index = 0; suite_index < unit_test->total_test_suite_count();
             ++suite_index) {
            const auto* test_suite = unit_test->GetTestSuite(suite_index);
            for (int test_index = 0; test_index < test_suite->total_test_count(); ++test_index) {
                const auto* test_info = test_suite->GetTestInfo(test_index);
                const auto full_name = fmt::format("{}.{}", test_suite->name(), test_info->name());
                const auto producer = std::find(kGoldenProducerTests.begin(),
                                                kGoldenProducerTests.end(), full_name);
                if (producer == kGoldenProducerTests.end()) {
                    continue;
                }
                const auto producer_index =
                        static_cast<size_t>(std::distance(kGoldenProducerTests.begin(), producer));
                found[producer_index] = true;
                selected[producer_index] = test_info->should_run();
            }
        }

        bool missing_producer = false;
        for (size_t index = 0; index < kGoldenProducerTests.size(); ++index) {
            if (!found[index]) {
                ADD_FAILURE() << "missing golden producer test " << kGoldenProducerTests[index];
                missing_producer = true;
            }
        }
        if (missing_producer ||
            !std::all_of(selected.begin(), selected.end(), [](bool value) { return value; })) {
            return;
        }

        auto manifest_result = read_checked_in_golden_manifest();
        if (!manifest_result.has_value()) {
            ADD_FAILURE() << manifest_result.error().to_string();
            return;
        }
        registry.begin(true, std::move(manifest_result).value());
    }

    void TearDown() override {
        const auto status = golden_coverage_registry().finish();
        if (!status.ok()) {
            ADD_FAILURE() << status.to_string();
        }
    }
};

struct LogicalSegmentContents {
    Block block;
    std::vector<std::string> physical_column_metadata;
    std::string normalized_footer_metadata;
    std::vector<std::string> primary_keys;
    std::string primary_key_bloom_payload;
    bool has_primary_key_index = false;
    int64_t primary_key_index_rows = 0;
    std::string min_primary_key;
    std::string max_primary_key;
};

void clear_page_pointer_offsets(google::protobuf::Message* message) {
    const auto* descriptor = message->GetDescriptor();
    const auto* reflection = message->GetReflection();
    if (descriptor == segment_v2::PagePointerPB::descriptor()) {
        const auto* offset = descriptor->FindFieldByName("offset");
        DORIS_CHECK(offset != nullptr);
        reflection->SetUInt64(message, offset, 0);
        return;
    }

    std::vector<const google::protobuf::FieldDescriptor*> fields;
    reflection->ListFields(*message, &fields);
    for (const auto* field : fields) {
        if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
            continue;
        }
        if (field->is_repeated()) {
            for (int index = 0; index < reflection->FieldSize(*message, field); ++index) {
                clear_page_pointer_offsets(
                        reflection->MutableRepeatedMessage(message, field, index));
            }
        } else {
            clear_page_pointer_offsets(reflection->MutableMessage(message, field));
        }
    }
}

void normalize_physical_column_metadata(segment_v2::ColumnMetaPB* column_meta) {
    // Partial update may change the order in which top-level columns are written. Top-level order
    // and page offsets therefore are not part of this oracle, but every physical column and all
    // remaining format metadata must still be present and equal.
    clear_page_pointer_offsets(column_meta);
}

std::string physical_column_metadata_signature(segment_v2::ColumnMetaPB column_meta) {
    normalize_physical_column_metadata(&column_meta);
    return TabletSchema::deterministic_string_serialize(column_meta);
}

Result<segment_v2::SegmentFooterPB> read_segment_footer(const std::string& path) {
    auto bytes_result = read_file_bytes(path);
    if (!bytes_result.has_value()) {
        return unexpected(bytes_result.error());
    }
    const auto& bytes = bytes_result.value();
    constexpr size_t kSegmentTrailerSize = 12;
    if (bytes.size() < kSegmentTrailerSize) {
        return ResultError(Status::Corruption("Segment {} is shorter than its trailer", path));
    }

    const auto* trailer =
            reinterpret_cast<const uint8_t*>(bytes.data() + bytes.size() - kSegmentTrailerSize);
    if (std::memcmp(trailer + 8, segment_v2::k_segment_magic, segment_v2::k_segment_magic_length) !=
        0) {
        return ResultError(Status::Corruption("Segment {} has invalid magic", path));
    }
    const auto footer_length = decode_fixed32_le(trailer);
    if (footer_length > bytes.size() - kSegmentTrailerSize) {
        return ResultError(
                Status::Corruption("Segment {} has invalid footer length {}", path, footer_length));
    }
    const auto footer_offset = bytes.size() - kSegmentTrailerSize - footer_length;
    const auto expected_checksum = decode_fixed32_le(trailer + 4);
    const auto actual_checksum = crc32c::Crc32c(bytes.data() + footer_offset, footer_length);
    if (actual_checksum != expected_checksum) {
        return ResultError(
                Status::Corruption("Segment {} footer checksum mismatch: actual={}, expected={}",
                                   path, actual_checksum, expected_checksum));
    }

    segment_v2::SegmentFooterPB footer;
    if (!footer.ParseFromString(bytes.substr(footer_offset, footer_length))) {
        return ResultError(Status::Corruption("failed to parse Segment footer in {}", path));
    }
    return footer;
}

Result<std::string> normalized_segment_footer_signature(segment_v2::SegmentFooterPB footer) {
    if (footer.has_col_meta_region_start() || footer.column_meta_entries_size() != 0) {
        return ResultError(Status::NotSupported(
                "partial-update footer normalization does not support external column metadata"));
    }

    // Partial update may relocate pages and reorder top-level columns. Preserve every other footer
    // field, including compression, footprints, short-key metadata, and full PK/Bloom metadata.
    clear_page_pointer_offsets(&footer);
    std::vector<std::pair<std::string, segment_v2::ColumnMetaPB>> columns;
    columns.reserve(footer.columns_size());
    for (const auto& column : footer.columns()) {
        columns.emplace_back(TabletSchema::deterministic_string_serialize(column), column);
    }
    std::sort(columns.begin(), columns.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
    footer.clear_columns();
    for (const auto& column : columns) {
        footer.add_columns()->CopyFrom(column.second);
    }
    return TabletSchema::deterministic_string_serialize(footer);
}

Result<std::string> read_primary_key_bloom_payload(
        const std::shared_ptr<segment_v2::Segment>& segment,
        const segment_v2::SegmentFooterPB& footer, const std::string& path,
        OlapReaderStatistics* stats) {
    if (!footer.has_primary_key_index_meta() ||
        !footer.primary_key_index_meta().has_bloom_filter_index() ||
        !footer.primary_key_index_meta().bloom_filter_index().has_bloom_filter_index()) {
        return ResultError(
                Status::Corruption("Segment {} is missing primary-key Bloom metadata", path));
    }

    segment_v2::BloomFilterIndexReader bloom_reader(
            segment->file_reader(),
            footer.primary_key_index_meta().bloom_filter_index().bloom_filter_index());
    RETURN_IF_ERROR_RESULT(bloom_reader.load(false, false, stats));
    std::unique_ptr<segment_v2::BloomFilterIndexIterator> bloom_iterator;
    RETURN_IF_ERROR_RESULT(bloom_reader.new_iterator(&bloom_iterator, stats));
    std::unique_ptr<segment_v2::BloomFilter> bloom_filter;
    RETURN_IF_ERROR_RESULT(bloom_iterator->read_bloom_filter(0, &bloom_filter));
    if (bloom_filter == nullptr || bloom_filter->size() == 0) {
        return ResultError(
                Status::Corruption("Segment {} has an empty primary-key Bloom filter", path));
    }
    return std::string(bloom_filter->data(), bloom_filter->size());
}

bool logical_field_equal(const Field& current, const Field& golden);

bool logical_field_vector_equal(const FieldVector& current, const FieldVector& golden) {
    if (current.size() != golden.size()) {
        return false;
    }
    for (size_t index = 0; index < current.size(); ++index) {
        if (!logical_field_equal(current[index], golden[index])) {
            return false;
        }
    }
    return true;
}

std::string variant_field_json(const VariantField& field) {
    struct StringWriter {
        void write(const char* data, size_t size) { value.append(data, size); }
        std::string value;
    } writer;
    to_json(field.ref(), writer);
    return std::move(writer.value);
}

bool logical_field_equal(const Field& current, const Field& golden) {
    if (current.get_type() != golden.get_type()) {
        return false;
    }
    switch (current.get_type()) {
    case TYPE_NULL:
        return true;
    case TYPE_ARRAY:
        return logical_field_vector_equal(current.get<TYPE_ARRAY>(), golden.get<TYPE_ARRAY>());
    case TYPE_STRUCT:
        return logical_field_vector_equal(current.get<TYPE_STRUCT>(), golden.get<TYPE_STRUCT>());
    case TYPE_MAP:
        return logical_field_vector_equal(current.get<TYPE_MAP>(), golden.get<TYPE_MAP>());
    case TYPE_VARIANT:
        return variant_field_json(current.get<TYPE_VARIANT>()) ==
               variant_field_json(golden.get<TYPE_VARIANT>());
    case TYPE_JSONB: {
        const auto& current_jsonb = current.get<TYPE_JSONB>();
        const auto& golden_jsonb = golden.get<TYPE_JSONB>();
        return current_jsonb.get_size() == golden_jsonb.get_size() &&
               (current_jsonb.get_size() == 0 ||
                std::memcmp(current_jsonb.get_value(), golden_jsonb.get_value(),
                            current_jsonb.get_size()) == 0);
    }
    default:
        return current == golden;
    }
}

Result<LogicalSegmentContents> read_logical_segment(const std::string& path, uint32_t segment_id,
                                                    const TabletSchemaSPtr& schema,
                                                    const RowsetWriterContext& context,
                                                    bool read_primary_keys) {
    std::shared_ptr<segment_v2::Segment> segment;
    RETURN_IF_ERROR_RESULT(segment_v2::Segment::open(
            io::global_local_filesystem(), path, context.tablet_id, segment_id, context.rowset_id,
            schema, io::FileReaderOptions {}, &segment));
    auto footer_result = read_segment_footer(path);
    if (!footer_result.has_value()) {
        return unexpected(footer_result.error());
    }
    auto footer = std::move(footer_result).value();
    auto normalized_footer_result = normalized_segment_footer_signature(footer);
    if (!normalized_footer_result.has_value()) {
        return unexpected(normalized_footer_result.error());
    }

    std::vector<std::string> physical_column_metadata;
    RETURN_IF_ERROR_RESULT(segment->traverse_column_meta_pbs(
            [&](const segment_v2::ColumnMetaPB& persisted_column_meta) {
                physical_column_metadata.push_back(
                        physical_column_metadata_signature(persisted_column_meta));
            }));
    std::sort(physical_column_metadata.begin(), physical_column_metadata.end());

    auto read_schema = std::make_shared<ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    std::unique_ptr<RowwiseIterator> iterator;
    RETURN_IF_ERROR_RESULT(segment->new_iterator(read_schema, read_options, &iterator));

    MutableBlock contents(schema->create_storage_block());
    while (true) {
        Block batch = schema->create_storage_block();
        auto status = iterator->next_batch(&batch);
        if (status.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        RETURN_IF_ERROR_RESULT(status);
        RETURN_IF_ERROR_RESULT(contents.add_rows(&batch, 0, batch.rows()));
    }

    std::vector<std::string> primary_keys;
    int64_t primary_key_index_rows = 0;
    std::string min_primary_key;
    std::string max_primary_key;
    std::string primary_key_bloom_payload;
    if (read_primary_keys) {
        RETURN_IF_ERROR_RESULT(segment->load_pk_index_and_bf(&stats));
        const auto* primary_key_index = segment->get_primary_key_index();
        if (primary_key_index == nullptr) {
            return ResultError(Status::InternalError("missing primary-key index in {}", path));
        }
        primary_key_index_rows = primary_key_index->num_rows();
        if (primary_key_index_rows != static_cast<int64_t>(segment->num_rows())) {
            return ResultError(Status::InternalError(
                    "primary-key index row count mismatch in {}: index={}, segment={}", path,
                    primary_key_index_rows, segment->num_rows()));
        }
        min_primary_key = segment->min_key();
        max_primary_key = segment->max_key();

        size_t sequence_suffix_size = 0;
        if (schema->has_sequence_col()) {
            sequence_suffix_size =
                    static_cast<size_t>(schema->column(schema->sequence_col_idx()).length()) + 1;
        }
        primary_keys.resize(segment->num_rows());
        for (uint32_t row_id = 0; row_id < segment->num_rows(); ++row_id) {
            RETURN_IF_ERROR_RESULT(segment->read_key_by_rowid(row_id, &primary_keys[row_id]));
            const auto& encoded_key = primary_keys[row_id];
            if (encoded_key.size() < sequence_suffix_size) {
                return ResultError(Status::InternalError("invalid encoded primary key in {} row {}",
                                                         path, row_id));
            }

            // read_key_by_rowid() already removes a cluster-key rowid. Strip only the sequence
            // suffix before lookup_row_key(), which validates both Bloom membership and the index.
            const Slice normalized_key(encoded_key.data(),
                                       encoded_key.size() - sequence_suffix_size);
            RowLocation location;
            auto lookup_status =
                    segment->lookup_row_key(normalized_key, schema.get(), /*with_seq_col=*/false,
                                            /*with_rowid=*/false, &location, &stats);
            if (!lookup_status.ok()) {
                return ResultError(Status::InternalError(
                        "primary-key bloom/index lookup failed in {} row {}: {}", path, row_id,
                        lookup_status.to_string()));
            }
        }
        auto bloom_payload_result = read_primary_key_bloom_payload(segment, footer, path, &stats);
        if (!bloom_payload_result.has_value()) {
            return unexpected(bloom_payload_result.error());
        }
        primary_key_bloom_payload = std::move(bloom_payload_result).value();
    }
    return LogicalSegmentContents {
            .block = contents.to_block(),
            .physical_column_metadata = std::move(physical_column_metadata),
            .normalized_footer_metadata = std::move(normalized_footer_result).value(),
            .primary_keys = std::move(primary_keys),
            .primary_key_bloom_payload = std::move(primary_key_bloom_payload),
            .has_primary_key_index = read_primary_keys,
            .primary_key_index_rows = primary_key_index_rows,
            .min_primary_key = std::move(min_primary_key),
            .max_primary_key = std::move(max_primary_key)};
}

Status verify_segment_field(const Block& block, std::string_view column_name, size_t row_id,
                            const Field& expected) {
    const auto position = block.get_position_by_name(std::string(column_name));
    if (position < 0) {
        return Status::InternalError("changelog Segment is missing column {}", column_name);
    }
    Field actual;
    block.get_by_position(position).column->get(row_id, actual);
    if (!logical_field_equal(actual, expected)) {
        return Status::InternalError("changelog Segment column {} row {} has an unexpected value",
                                     column_name, row_id);
    }
    return Status::OK();
}

Result<Block> read_changelog_segment(const TabletSharedPtr& tablet, std::string_view case_name,
                                     uint32_t segment_id) {
    const auto schema = tablet->tablet_schema();
    RowsetWriterContext read_context;
    read_context.tablet_schema = schema;
    read_context.tablet_id = tablet->tablet_id();
    read_context.rowset_id.init(10002);
    auto contents_result = read_logical_segment(
            fmt::format("{}/{}/segment_{}.dat", kTestDir, case_name, segment_id), segment_id,
            schema, read_context, false);
    if (!contents_result.has_value()) {
        return unexpected(contents_result.error());
    }
    auto contents = std::move(contents_result).value();
    return std::move(contents.block);
}

Status verify_changelog_partial_update_segment(const TabletSharedPtr& tablet,
                                               std::string_view case_name, uint32_t segment_id) {
    auto block_result = read_changelog_segment(tablet, case_name, segment_id);
    if (!block_result.has_value()) {
        return block_result.error();
    }
    const auto& block = block_result.value();
    if (block.rows() != 3) {
        return Status::InternalError("{} segment {} has {} rows, expected 3", case_name, segment_id,
                                     block.rows());
    }

    const auto key_base = static_cast<Int32>(segment_id * 10);
    for (size_t row_id = 0; row_id < block.rows(); ++row_id) {
        const auto key = key_base + static_cast<Int32>(row_id);
        const auto operation = row_id < 2 ? static_cast<int64_t>(ChangelogOp::UPDATE)
                                          : static_cast<int64_t>(ChangelogOp::APPEND);
        RETURN_IF_ERROR(
                verify_segment_field(block, "k1", row_id, Field::create_field<TYPE_INT>(key)));
        RETURN_IF_ERROR(verify_segment_field(
                block, "v1", row_id,
                Field::create_field<TYPE_INT>(static_cast<Int32>(7000 + key))));
        if (row_id < 2) {
            RETURN_IF_ERROR(verify_segment_field(
                    block, "v2", row_id,
                    Field::create_field<TYPE_BIGINT>(static_cast<Int64>(4000 + key))));
        } else {
            RETURN_IF_ERROR(verify_segment_field(block, "v2", row_id, Field {}));
        }
        RETURN_IF_ERROR(verify_segment_field(
                block, CHANGELOG_OP_COL, row_id,
                Field::create_field<TYPE_BIGINT>(static_cast<Int64>(operation))));
    }
    return Status::OK();
}

Status verify_complex_changelog_segment(const TabletSharedPtr& tablet, std::string_view case_name,
                                        uint32_t segment_id, const Block& expected) {
    auto block_result = read_changelog_segment(tablet, case_name, segment_id);
    if (!block_result.has_value()) {
        return block_result.error();
    }
    const auto& actual = block_result.value();
    if (actual.rows() != expected.rows()) {
        return Status::InternalError("{} segment {} has {} rows, expected {}", case_name,
                                     segment_id, actual.rows(), expected.rows());
    }
    for (const auto* column_name : {"v_array", "v_map", "v_struct"}) {
        const auto actual_position = actual.get_position_by_name(column_name);
        const auto expected_position = expected.get_position_by_name(column_name);
        if (actual_position < 0 || expected_position < 0) {
            return Status::InternalError("{} segment {} is missing column {}", case_name,
                                         segment_id, column_name);
        }
        for (size_t row = 0; row < expected.rows(); ++row) {
            Field actual_value;
            Field expected_value;
            actual.get_by_position(actual_position).column->get(row, actual_value);
            expected.get_by_position(expected_position).column->get(row, expected_value);
            if (!logical_field_equal(actual_value, expected_value)) {
                return Status::InternalError("{} segment {} column {} row {} has value mismatch",
                                             case_name, segment_id, column_name, row);
            }
        }
    }

    const auto path = fmt::format("{}/{}/segment_{}.dat", kTestDir, case_name, segment_id);
    auto footer_result = read_segment_footer(path);
    if (!footer_result.has_value()) {
        return footer_result.error();
    }
    const auto& footer = footer_result.value();
    for (uint32_t cid = 1; cid <= 3; ++cid) {
        const auto column_meta =
                std::find_if(footer.columns().begin(), footer.columns().end(),
                             [cid](const auto& meta) { return meta.column_id() == cid; });
        if (column_meta == footer.columns().end() || column_meta->children_columns_size() == 0) {
            return Status::InternalError("{} segment {} has incomplete metadata for column {}",
                                         case_name, segment_id, cid);
        }
        const auto& null_meta =
                column_meta->children_columns(column_meta->children_columns_size() - 1);
        if (null_meta.num_rows() != column_meta->num_rows()) {
            return Status::InternalError(
                    "{} segment {} column {} null child has {} rows, expected {}", case_name,
                    segment_id, cid, null_meta.num_rows(), column_meta->num_rows());
        }
    }
    return Status::OK();
}

struct ChangelogBeforeVerificationOptions {
    std::string_view case_name;
};

Status verify_changelog_before_segment(const TabletSharedPtr& tablet, uint32_t segment_id,
                                       const ChangelogBeforeVerificationOptions& options) {
    auto block_result = read_changelog_segment(tablet, options.case_name, segment_id);
    if (!block_result.has_value()) {
        return block_result.error();
    }
    const auto& block = block_result.value();
    if (block.rows() != 3) {
        return Status::InternalError("{} segment {} has {} rows, expected 3", options.case_name,
                                     segment_id, block.rows());
    }

    const auto key_base = static_cast<Int32>(segment_id * 10);
    for (size_t row_id = 0; row_id < block.rows(); ++row_id) {
        const auto key = key_base + static_cast<Int32>(row_id);
        const auto operation = row_id == 0 ? static_cast<int64_t>(ChangelogOp::UPDATE)
                                           : static_cast<int64_t>(ChangelogOp::DELETE);
        RETURN_IF_ERROR(
                verify_segment_field(block, "k1", row_id, Field::create_field<TYPE_INT>(key)));
        RETURN_IF_ERROR(verify_segment_field(
                block, "v1", row_id, Field::create_field<TYPE_INT>(static_cast<Int32>(100 + key))));
        RETURN_IF_ERROR(verify_segment_field(
                block, "v2", row_id,
                Field::create_field<TYPE_BIGINT>(static_cast<Int64>(200 + key))));
        RETURN_IF_ERROR(verify_segment_field(
                block, CHANGELOG_OP_COL, row_id,
                Field::create_field<TYPE_BIGINT>(static_cast<Int64>(operation))));
        if (row_id < 2) {
            RETURN_IF_ERROR(verify_segment_field(
                    block, changelog::build_before_column_name("v1"), row_id,
                    Field::create_field<TYPE_INT>(static_cast<Int32>(3000 + key))));
            RETURN_IF_ERROR(verify_segment_field(
                    block, changelog::build_before_column_name("v2"), row_id,
                    Field::create_field<TYPE_BIGINT>(static_cast<Int64>(4000 + key))));
        } else {
            RETURN_IF_ERROR(verify_segment_field(block, changelog::build_before_column_name("v1"),
                                                 row_id, Field {}));
            RETURN_IF_ERROR(verify_segment_field(block, changelog::build_before_column_name("v2"),
                                                 row_id, Field {}));
        }
    }
    return Status::OK();
}

Status verify_flexible_changelog_segment(const TabletSharedPtr& tablet,
                                         std::string_view case_name) {
    auto block_result = read_changelog_segment(tablet, case_name, 0);
    if (!block_result.has_value()) {
        return block_result.error();
    }
    const auto& block = block_result.value();
    if (block.rows() != 6) {
        return Status::InternalError("{} has {} rows, expected 6", case_name, block.rows());
    }

    constexpr std::array<Int32, 6> keys {0, 1, 2, 3, 10, 11};
    constexpr std::array<Int32, 6> after_v1 {7000, 3001, 7002, 0, 3010, 0};
    constexpr std::array<Int64, 6> after_v2 {8000, 8001, 8002, 0, 4010, 8011};
    constexpr std::array<Int64, 6> operations {
            static_cast<int64_t>(ChangelogOp::UPDATE), static_cast<int64_t>(ChangelogOp::UPDATE),
            static_cast<int64_t>(ChangelogOp::APPEND), static_cast<int64_t>(ChangelogOp::APPEND),
            static_cast<int64_t>(ChangelogOp::DELETE), static_cast<int64_t>(ChangelogOp::UPDATE)};
    constexpr std::array<Int64, 6> lsns {1001, 1002, 1003, 1005, 1006, 1008};
    for (size_t row = 0; row < block.rows(); ++row) {
        RETURN_IF_ERROR(
                verify_segment_field(block, "k1", row, Field::create_field<TYPE_INT>(keys[row])));
        RETURN_IF_ERROR(verify_segment_field(block, "v1", row,
                                             Field::create_field<TYPE_INT>(after_v1[row])));
        RETURN_IF_ERROR(verify_segment_field(
                block, "v2", row,
                row == 3 ? Field {} : Field::create_field<TYPE_BIGINT>(after_v2[row])));
        RETURN_IF_ERROR(verify_segment_field(block, CHANGELOG_OP_COL, row,
                                             Field::create_field<TYPE_BIGINT>(operations[row])));
        RETURN_IF_ERROR(verify_segment_field(block, CHANGELOG_LSN_COL, row,
                                             Field::create_field<TYPE_BIGINT>(lsns[row])));
        if (row == 2 || row == 3) {
            RETURN_IF_ERROR(verify_segment_field(block, changelog::build_before_column_name("v1"),
                                                 row, Field {}));
            RETURN_IF_ERROR(verify_segment_field(block, changelog::build_before_column_name("v2"),
                                                 row, Field {}));
        } else {
            RETURN_IF_ERROR(verify_segment_field(
                    block, changelog::build_before_column_name("v1"), row,
                    Field::create_field<TYPE_INT>(static_cast<Int32>(3000 + keys[row]))));
            RETURN_IF_ERROR(verify_segment_field(
                    block, changelog::build_before_column_name("v2"), row,
                    Field::create_field<TYPE_BIGINT>(static_cast<Int64>(4000 + keys[row]))));
        }
    }
    return Status::OK();
}

Status compare_logical_segments(std::string_view case_name, uint32_t segment_id,
                                const LogicalSegmentContents& current,
                                const LogicalSegmentContents& golden) {
    if (current.physical_column_metadata != golden.physical_column_metadata) {
        return Status::InternalError("physical column metadata changed for {} segment {}",
                                     case_name, segment_id);
    }
    if (current.normalized_footer_metadata != golden.normalized_footer_metadata) {
        return Status::InternalError("Segment footer metadata changed for {} segment {}", case_name,
                                     segment_id);
    }
    if (current.block.columns() != golden.block.columns() ||
        current.block.rows() != golden.block.rows()) {
        return Status::InternalError(
                "logical Segment shape changed for {} segment {}: current={}x{}, golden={}x{}",
                case_name, segment_id, current.block.rows(), current.block.columns(),
                golden.block.rows(), golden.block.columns());
    }
    for (size_t column_id = 0; column_id < current.block.columns(); ++column_id) {
        const auto& current_column = current.block.get_by_position(column_id);
        const auto& golden_column = golden.block.get_by_position(column_id);
        if (current_column.name != golden_column.name ||
            !current_column.type->equals(*golden_column.type)) {
            return Status::InternalError(
                    "logical Segment schema changed for {} segment {} column {}", case_name,
                    segment_id, column_id);
        }
        for (size_t row_id = 0; row_id < current.block.rows(); ++row_id) {
            bool values_equal = false;
            if (current_column.type->get_primitive_type() == TYPE_VARIANT) {
                Field current_value;
                Field golden_value;
                current_column.column->get(row_id, current_value);
                golden_column.column->get(row_id, golden_value);
                values_equal = logical_field_equal(current_value, golden_value);
            } else {
                values_equal = current_column.column->compare_at(row_id, row_id,
                                                                 *golden_column.column, 1) == 0;
            }
            if (!values_equal) {
                return Status::InternalError(
                        "logical Segment value changed for {} segment {} column {} ({}) row {}",
                        case_name, segment_id, column_id, current_column.name, row_id);
            }
        }
    }
    if (current.primary_keys != golden.primary_keys) {
        return Status::InternalError("primary key index changed for {} segment {}", case_name,
                                     segment_id);
    }
    if (current.primary_key_bloom_payload != golden.primary_key_bloom_payload) {
        return Status::InternalError("primary-key Bloom payload changed for {} segment {}",
                                     case_name, segment_id);
    }
    if (current.has_primary_key_index != golden.has_primary_key_index ||
        current.primary_key_index_rows != golden.primary_key_index_rows ||
        current.min_primary_key != golden.min_primary_key ||
        current.max_primary_key != golden.max_primary_key) {
        return Status::InternalError("primary key index metadata changed for {} segment {}",
                                     case_name, segment_id);
    }
    return Status::OK();
}

class SegmentFlusherFormatTest : public testing::Test {
protected:
    Status verify_golden_segments(std::string_view case_name, const TabletSchemaSPtr& schema,
                                  const RowsetWriterContext& context,
                                  const LocalSegmentFileWriterCreator& file_writer_creator,
                                  const std::vector<uint32_t>& segment_ids) const {
        const char* golden_output_dir = std::getenv(kGoldenOutputDirEnv.data());
        if (golden_output_dir != nullptr && std::string_view(golden_output_dir).empty()) {
            return Status::InvalidArgument("{} must not be empty", kGoldenOutputDirEnv);
        }
        RETURN_IF_ERROR(verify_segment_manifest(file_writer_creator.directory(), case_name,
                                                "generated", segment_ids));
        if (case_name.ends_with("_repeat")) {
            return Status::OK();
        }
        if (golden_output_dir != nullptr) {
            std::error_code canonical_error;
            const auto output_root =
                    std::filesystem::weakly_canonical(golden_output_dir, canonical_error);
            if (canonical_error) {
                return Status::IOError("failed to resolve {}: {}", kGoldenOutputDirEnv,
                                       canonical_error.message());
            }
            const auto checked_in_root =
                    std::filesystem::weakly_canonical(kGoldenDir, canonical_error);
            if (canonical_error) {
                return Status::IOError("failed to resolve checked-in golden directory: {}",
                                       canonical_error.message());
            }
            if (io::LocalFileSystem::contain_path(checked_in_root, output_root)) {
                return Status::InvalidArgument("{} must be outside the checked-in golden directory",
                                               kGoldenOutputDirEnv);
            }
            const auto output_case_dir = fmt::format("{}/{}", output_root.string(), case_name);
            RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(
                    output_case_dir, /*failed_if_exists=*/true));
            for (const auto segment_id : segment_ids) {
                RETURN_IF_ERROR(io::global_local_filesystem()->copy_path(
                        file_writer_creator.path(segment_id),
                        fmt::format("{}/segment_{}.dat", output_case_dir, segment_id)));
            }
            return Status::OK();
        }

        RETURN_IF_ERROR(verify_segment_manifest(fmt::format("{}/{}", kGoldenDir, case_name),
                                                case_name, "golden", segment_ids));
        for (const auto segment_id : segment_ids) {
            const auto current_path = file_writer_creator.path(segment_id);
            const auto golden_path =
                    fmt::format("{}/{}/segment_{}.dat", kGoldenDir, case_name, segment_id);
            if (!context.write_changelog_opt().enable && context.partial_update_info != nullptr &&
                context.partial_update_info->is_partial_update()) {
                // Partial update may intentionally change physical column/page order. Compare all
                // stored columns and the primary-key index after reading both Segment files.
                const bool read_primary_keys = context.enable_unique_key_merge_on_write;
                auto current_result = read_logical_segment(current_path, segment_id, schema,
                                                           context, read_primary_keys);
                if (!current_result.has_value()) {
                    return current_result.error();
                }
                auto golden_result = read_logical_segment(golden_path, segment_id, schema, context,
                                                          read_primary_keys);
                if (!golden_result.has_value()) {
                    return golden_result.error();
                }
                RETURN_IF_ERROR(compare_logical_segments(
                        case_name, segment_id, current_result.value(), golden_result.value()));
                continue;
            }

            auto current_result = read_file_bytes(current_path);
            if (!current_result.has_value()) {
                return current_result.error();
            }
            auto golden_result = read_file_bytes(golden_path);
            if (!golden_result.has_value()) {
                return golden_result.error();
            }
            if (current_result.value() != golden_result.value()) {
                return Status::InternalError(
                        "Segment bytes changed for {} segment {}: current size {}, golden size {}",
                        case_name, segment_id, current_result.value().size(),
                        golden_result.value().size());
            }
        }
        return golden_coverage_registry().record(case_name, segment_ids);
    }

    void SetUp() override {
        _saved_compression_threshold_kb = config::segment_compression_threshold_kb;
        _saved_omp_threads_limit = config::omp_threads_limit;
        _saved_omp_max_threads = omp_get_max_threads();
        if (std::getenv(kGoldenOutputDirEnv.data()) == nullptr) {
            ASSERT_TRUE(verify_checked_in_golden_root_manifest().ok());
        }
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(kTestDir).ok());
        std::vector<StorePath> store_paths;
        store_paths.emplace_back(std::string(kTestDir), -1);
        auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(store_paths);
        ASSERT_TRUE(tmp_file_dirs->init().ok());
        ExecEnv::GetInstance()->set_tmp_file_dir(std::move(tmp_file_dirs));
    }

    void TearDown() override {
        config::segment_compression_threshold_kb = _saved_compression_threshold_kb;
        config::omp_threads_limit = _saved_omp_threads_limit;
        omp_set_num_threads(_saved_omp_max_threads);
        ExecEnv::GetInstance()->set_tmp_file_dir(nullptr);
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }

    Result<std::vector<SegmentFingerprint>> flush_blocks(
            std::string_view case_name, const TabletSchemaSPtr& schema, std::vector<Block> blocks,
            bool use_flush_single_block, int32_t compression_threshold_kb = 0,
            DataWriteType write_type = DataWriteType::TYPE_DIRECT,
            bool enable_unique_key_merge_on_write = false,
            const std::function<void(RowsetWriterContext&)>& configure_context = {}) {
        const auto directory = fmt::format("{}/{}", kTestDir, case_name);
        RETURN_IF_ERROR_RESULT(io::global_local_filesystem()->create_directory(directory));

        for (auto& block : blocks) {
            auto columns = block.get_columns();
            MutableColumns cloned_columns;
            cloned_columns.reserve(columns.size());
            for (const auto& column : columns) {
                cloned_columns.push_back(column->clone_resized(block.rows()));
            }
            block.set_columns(std::move(cloned_columns));
        }

        auto file_writer_creator =
                std::make_shared<LocalSegmentFileWriterCreator>(directory, schema);
        auto segment_collector = std::make_shared<TestSegmentCollector>();
        RowsetWriterContext context;
        context.tablet_schema = schema;
        context.tablet_path = directory;
        context.tablet_id = 10001;
        context.rowset_id.init(10002);
        context.max_rows_per_segment = 1024;
        context.write_type = write_type;
        context.enable_unique_key_merge_on_write = enable_unique_key_merge_on_write;
        context.file_writer_creator = file_writer_creator;
        context.segment_collector = segment_collector;
        if (configure_context) {
            configure_context(context);
        }

        config::segment_compression_threshold_kb = compression_threshold_kb;
        std::vector<uint32_t> expected_segment_ids(blocks.size());
        std::iota(expected_segment_ids.begin(), expected_segment_ids.end(), 0);

        auto* sync_point = SyncPoint::get_instance();
        const bool sync_point_was_enabled = sync_point->get_enable();
        sync_point->enable_processing();
        Defer restore_sync_point {[sync_point, sync_point_was_enabled] {
            if (!sync_point_was_enabled) {
                sync_point->disable_processing();
            }
        }};
        std::vector<uint32_t> vertical_segment_ids;
        SyncPoint::CallbackGuard vertical_writer_guard;
        sync_point->set_call_back(
                "SegmentFlusher::write_block_path",
                [&vertical_segment_ids](auto&& args) {
                    auto* segment_id = try_any_cast<uint32_t*>(args[0]);
                    vertical_segment_ids.push_back(*segment_id);
                },
                &vertical_writer_guard);

        SegmentFileCollection segment_files;
        InvertedIndexFileCollection index_files;
        if (use_flush_single_block) {
            SegmentFlusher flusher(context, segment_files, index_files);
            for (size_t segment_id = 0; segment_id < blocks.size(); ++segment_id) {
                RETURN_IF_ERROR_RESULT(flusher.flush_single_block(
                        &blocks[segment_id], static_cast<int32_t>(segment_id)));
            }
            RETURN_IF_ERROR_RESULT(flusher.close());
        } else {
            // The whole-schema single-group shape now exists only on the
            // add_block feed (push load, horizontal compaction merge output,
            // schema change), so that is what produces these cases: one
            // add_block + flush per block keeps one segment per block.
            SegmentCreator creator(context, segment_files, index_files);
            for (auto& block : blocks) {
                RETURN_IF_ERROR_RESULT(creator.add_block(&block));
                RETURN_IF_ERROR_RESULT(creator.flush());
            }
            RETURN_IF_ERROR_RESULT(creator.close());
        }

        if (segment_collector->segment_ids != expected_segment_ids) {
            return ResultError(Status::InternalError("unexpected collected segment ids"));
        }
        const auto expected_vertical_segment_ids =
                use_flush_single_block ? expected_segment_ids : std::vector<uint32_t> {};
        if (vertical_segment_ids != expected_vertical_segment_ids) {
            return ResultError(Status::InternalError(
                    "unexpected Segment writer path for {}: vertical={}, expected {} vertical "
                    "flushes, observed {}",
                    case_name, use_flush_single_block, expected_vertical_segment_ids.size(),
                    vertical_segment_ids.size()));
        }
        std::vector<SegmentFingerprint> fingerprints;
        fingerprints.reserve(blocks.size());
        for (size_t segment_id = 0; segment_id < blocks.size(); ++segment_id) {
            const auto segment_path = file_writer_creator->path(segment_id);
            const auto auxiliary_paths = file_writer_creator->index_paths(segment_id);
            RETURN_IF_ERROR_RESULT(verify_external_index_contents(schema, segment_id, segment_path,
                                                                  auxiliary_paths));
            fingerprints.push_back(fingerprint(segment_id, segment_path, auxiliary_paths));
        }
        RETURN_IF_ERROR_RESULT(verify_golden_segments(case_name, schema, context,
                                                      *file_writer_creator, expected_segment_ids));
        return fingerprints;
    }

    Result<std::vector<SegmentFingerprint>> add_block_with_segment_creator(
            std::string_view case_name, const TabletSchemaSPtr& schema, Block block,
            int32_t max_rows_per_segment, int32_t compression_threshold_kb,
            DataWriteType write_type) {
        const auto directory = fmt::format("{}/{}", kTestDir, case_name);
        RETURN_IF_ERROR_RESULT(io::global_local_filesystem()->create_directory(directory));

        auto columns = block.get_columns();
        MutableColumns cloned_columns;
        cloned_columns.reserve(columns.size());
        for (const auto& column : columns) {
            cloned_columns.push_back(column->clone_resized(block.rows()));
        }
        block.set_columns(std::move(cloned_columns));

        auto file_writer_creator =
                std::make_shared<LocalSegmentFileWriterCreator>(directory, schema);
        auto segment_collector = std::make_shared<TestSegmentCollector>();
        RowsetWriterContext context;
        context.tablet_schema = schema;
        context.tablet_path = directory;
        context.tablet_id = 10001;
        context.rowset_id.init(10002);
        context.max_rows_per_segment = max_rows_per_segment;
        context.write_type = write_type;
        context.file_writer_creator = file_writer_creator;
        context.segment_collector = segment_collector;

        config::segment_compression_threshold_kb = compression_threshold_kb;
        SegmentFileCollection segment_files;
        InvertedIndexFileCollection index_files;
        SegmentCreator creator(context, segment_files, index_files);
        RETURN_IF_ERROR_RESULT(creator.add_block(&block));
        RETURN_IF_ERROR_RESULT(creator.close());

        std::vector<SegmentFingerprint> fingerprints;
        fingerprints.reserve(segment_collector->segment_ids.size());
        for (const auto segment_id : segment_collector->segment_ids) {
            fingerprints.push_back(fingerprint(segment_id, file_writer_creator->path(segment_id),
                                               file_writer_creator->index_paths(segment_id)));
        }
        RETURN_IF_ERROR_RESULT(verify_golden_segments(
                case_name, schema, context, *file_writer_creator, segment_collector->segment_ids));
        return fingerprints;
    }

    Result<std::vector<SegmentFingerprint>> add_block_with_segment_creator_twice(
            std::string_view case_name, const TabletSchemaSPtr& schema, Block block,
            int32_t max_rows_per_segment, int32_t compression_threshold_kb,
            DataWriteType write_type) {
        auto first = add_block_with_segment_creator(case_name, schema, block, max_rows_per_segment,
                                                    compression_threshold_kb, write_type);
        if (!first.has_value()) {
            return unexpected(first.error());
        }
        auto second = add_block_with_segment_creator(fmt::format("{}_repeat", case_name), schema,
                                                     std::move(block), max_rows_per_segment,
                                                     compression_threshold_kb, write_type);
        if (!second.has_value()) {
            return unexpected(second.error());
        }
        if (first.value() != second.value()) {
            return ResultError(
                    Status::InternalError("segment bytes are not deterministic for {}", case_name));
        }
        return first;
    }

    Result<std::vector<SegmentFingerprint>> flush_twice(
            std::string_view case_name, const TabletSchemaSPtr& schema, std::vector<Block> blocks,
            bool use_flush_single_block, int32_t compression_threshold_kb = 0,
            DataWriteType write_type = DataWriteType::TYPE_DIRECT,
            bool enable_unique_key_merge_on_write = false,
            const std::function<void(RowsetWriterContext&)>& configure_context = {}) {
        auto first = flush_blocks(case_name, schema, blocks, use_flush_single_block,
                                  compression_threshold_kb, write_type,
                                  enable_unique_key_merge_on_write, configure_context);
        if (!first.has_value()) {
            return unexpected(first.error());
        }
        auto second = flush_blocks(fmt::format("{}_repeat", case_name), schema, std::move(blocks),
                                   use_flush_single_block, compression_threshold_kb, write_type,
                                   enable_unique_key_merge_on_write, configure_context);
        if (!second.has_value()) {
            return unexpected(second.error());
        }
        if (first.value() != second.value()) {
            return ResultError(
                    Status::InternalError("segment bytes are not deterministic for {}", case_name));
        }
        return first;
    }

    Result<Block> read_direct_segment_block(std::string_view source_name,
                                            const TabletSchemaSPtr& schema, Block block) {
        const auto source_case_name = fmt::format("{}_source_repeat", source_name);
        auto source_result = flush_blocks(source_case_name, schema, {std::move(block)}, false, 0,
                                          DataWriteType::TYPE_DIRECT);
        if (!source_result.has_value()) {
            return unexpected(source_result.error());
        }
        if (source_result.value().size() != 1) {
            return ResultError(Status::InternalError("direct source for {} produced {} Segments",
                                                     source_name, source_result.value().size()));
        }

        RowsetWriterContext read_context;
        read_context.tablet_schema = schema;
        read_context.tablet_id = 10001;
        read_context.rowset_id.init(10002);
        auto contents_result =
                read_logical_segment(fmt::format("{}/{}/segment_0.dat", kTestDir, source_case_name),
                                     0, schema, read_context, false);
        if (!contents_result.has_value()) {
            return unexpected(contents_result.error());
        }
        auto contents = std::move(contents_result).value();

        bool found_row_store = false;
        for (size_t column_id = 0; column_id < schema->num_columns(); ++column_id) {
            const auto& schema_column = schema->column(column_id);
            const auto& block_column = *contents.block.get_by_position(column_id).column;
            if (schema_column.is_row_store_column()) {
                found_row_store = true;
                const auto& row_store = assert_cast<const ColumnString&>(block_column);
                for (size_t row_id = 0; row_id < contents.block.rows(); ++row_id) {
                    if (row_store.get_data_at(row_id).size == 0) {
                        return ResultError(Status::InternalError(
                                "direct source for {} has an empty RowStore at row {}", source_name,
                                row_id));
                    }
                }
            } else if (schema_column.is_variant_type()) {
                const auto& variant = assert_cast<const ColumnVariantV2&>(block_column);
                if (variant.size() != contents.block.rows()) {
                    return ResultError(Status::InternalError(
                            "direct source for {} did not materialize its Variant column",
                            source_name));
                }
            }
        }
        DORIS_CHECK(found_row_store);
        return std::move(contents.block);
    }

private:
    int32_t _saved_compression_threshold_kb = 0;
    int32_t _saved_omp_threads_limit = -1;
    int _saved_omp_max_threads = 1;
};

class SegmentFlusherTransformFormatTest : public SegmentFlusherFormatTest {
protected:
    void SetUp() override {
        SegmentFlusherFormatTest::SetUp();
        _saved_storage_root_path = config::storage_root_path;
        _storage_root_path =
                std::filesystem::absolute(fmt::format("{}/storage", kTestDir)).string();
        config::storage_root_path = _storage_root_path;
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(_storage_root_path).ok());

        EngineOptions options;
        options.store_paths.emplace_back(_storage_root_path, -1);
        auto engine = std::make_unique<StorageEngine>(options);
        _engine = engine.get();
        ASSERT_TRUE(_engine->open().ok());
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));

        _data_dir = std::make_unique<DataDir>(*_engine, _storage_root_path);
        ASSERT_TRUE(_data_dir->update_capacity().ok());
    }

    void TearDown() override {
        _tablets.clear();
        _data_dir.reset();
        _engine = nullptr;
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        config::storage_root_path = _saved_storage_root_path;
        SegmentFlusherFormatTest::TearDown();
    }

    TabletSharedPtr make_mow_tablet(const TabletSchemaSPtr& schema, int64_t tablet_id) {
        auto tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->_tablet_id = tablet_id;
        DORIS_CHECK(tablet_meta->set_partition_id(10).ok());
        tablet_meta->_schema = schema;
        tablet_meta->_enable_unique_key_merge_on_write = true;
        return std::make_shared<Tablet>(*_engine, tablet_meta, _data_dir.get(),
                                        fmt::format("format_ut_{}", tablet_id));
    }

    std::shared_ptr<MowContext> make_mow_context(
            int64_t tablet_id, const std::vector<RowsetSharedPtr>& rowsets = {}) const {
        auto rowset_ids = std::make_shared<RowsetIdUnorderedSet>();
        for (const auto& rowset : rowsets) {
            rowset_ids->insert(rowset->rowset_id());
        }
        return std::make_shared<MowContext>(2, 1, std::move(rowset_ids), rowsets,
                                            std::make_shared<DeleteBitmap>(tablet_id));
    }

    Result<RowsetSharedPtr> write_mow_history(const TabletSharedPtr& tablet,
                                              const TabletSchemaSPtr& schema,
                                              int64_t rowset_numeric_id, Block block) {
        RowsetWriterContext context;
        context.rowset_id.init(rowset_numeric_id);
        context.tablet_id = tablet->tablet_id();
        context.tablet_schema_hash = 1;
        context.partition_id = 10;
        context.rowset_type = BETA_ROWSET;
        context.tablet_path = _storage_root_path;
        context.rowset_state = VISIBLE;
        context.segments_overlap = NONOVERLAPPING;
        context.max_rows_per_segment = 1024;
        context.tablet_schema = schema;
        context.tablet = tablet;
        context.data_dir = tablet->data_dir();
        context.version = {2, 2};
        context.enable_unique_key_merge_on_write = true;
        context.write_type = DataWriteType::TYPE_DIRECT;

        auto writer_result = RowsetFactory::create_rowset_writer(*_engine, context, false);
        if (!writer_result.has_value()) {
            return unexpected(writer_result.error());
        }
        auto writer = std::move(writer_result).value();
        RETURN_IF_ERROR_RESULT(writer->add_block(&block));
        RETURN_IF_ERROR_RESULT(writer->flush());
        RowsetSharedPtr rowset;
        RETURN_IF_ERROR_RESULT(writer->build(rowset));
        // This helper constructs a visible historical rowset without going through publish. Keep
        // its metadata consistent with the publish invariant enforced for TSO-enabled schemas.
        if (schema->is_tso_enabled()) {
            constexpr int64_t kHistoryCommitTso = 100;
            rowset->make_visible(context.version, kHistoryCommitTso);
        }
        return rowset;
    }

    Result<RowsetSharedPtr> write_mow_history(const TabletSharedPtr& tablet,
                                              const TabletSchemaSPtr& schema,
                                              int64_t rowset_numeric_id) {
        auto block_result = create_mow_history_block(schema);
        if (!block_result.has_value()) {
            return unexpected(block_result.error());
        }
        return write_mow_history(tablet, schema, rowset_numeric_id,
                                 std::move(block_result).value());
    }

    struct ChangelogTabletPair {
        TabletSharedPtr source_tablet;
        TabletSharedPtr changelog_tablet;
    };

    ChangelogTabletPair create_changelog_tablets(int64_t tablet_id, bool enable_mow,
                                                 bool include_before_columns = false,
                                                 bool with_sequence = false,
                                                 bool flexible_partial_update = false) {
        DORIS_CHECK(!flexible_partial_update || enable_mow);
        auto request = testutil::create_tablet_request(
                tablet_id, 270068390, 10001, 1,
                enable_mow ? TKeysType::UNIQUE_KEYS : TKeysType::DUP_KEYS,
                {{"k1", TPrimitiveType::INT, true},
                 {"v1", TPrimitiveType::INT, false, true, TAggregationType::NONE},
                 {"v2", TPrimitiveType::BIGINT, false, true, TAggregationType::NONE}});
        if (enable_mow) {
            request.tablet_schema.columns.push_back(testutil::create_tablet_column(
                    {DELETE_SIGN, TPrimitiveType::TINYINT, false, true, TAggregationType::NONE}));
            request.tablet_schema.__set_delete_sign_idx(
                    static_cast<int32_t>(request.tablet_schema.columns.size()) - 1);
            request.tablet_schema.columns.push_back(testutil::create_tablet_column(
                    {VERSION_COL, TPrimitiveType::BIGINT, false, true, TAggregationType::NONE}));
            request.tablet_schema.__set_version_col_idx(
                    static_cast<int32_t>(request.tablet_schema.columns.size()) - 1);
        }
        request.tablet_schema.columns.push_back(testutil::create_tablet_column(
                {COMMIT_TSO_COL, TPrimitiveType::BIGINT, false, true, TAggregationType::NONE}));
        request.tablet_schema.__set_commit_tso_col_idx(
                static_cast<int32_t>(request.tablet_schema.columns.size()) - 1);
        if (with_sequence) {
            auto sequence_column = testutil::create_tablet_column(
                    {SEQUENCE_COL, TPrimitiveType::INT, false, true, TAggregationType::NONE, true});
            request.tablet_schema.columns.push_back(std::move(sequence_column));
            request.tablet_schema.__set_sequence_col_idx(
                    static_cast<int32_t>(request.tablet_schema.columns.size()) - 1);
        }
        if (flexible_partial_update) {
            auto skip_bitmap_column = testutil::create_tablet_column(
                    {SKIP_BITMAP_COL, TPrimitiveType::BITMAP, false, true, TAggregationType::NONE});
            skip_bitmap_column.__set_visible(false);
            skip_bitmap_column.__set_default_value(std::string(1, '\0'));
            request.tablet_schema.columns.push_back(std::move(skip_bitmap_column));
        }
        auto find_source_column = [&](std::string_view name) -> TColumn& {
            auto& columns = request.tablet_schema.columns;
            const auto it =
                    std::find_if(columns.begin(), columns.end(),
                                 [&](const TColumn& column) { return column.column_name == name; });
            DORIS_CHECK(it != columns.end());
            return *it;
        };
        if (flexible_partial_update) {
            find_source_column("v1").__set_default_value("0");
        }
        find_source_column("v2").__set_is_allow_null(true);
        if (enable_mow) {
            find_source_column(DELETE_SIGN).__set_visible(false);
            find_source_column(DELETE_SIGN).__set_default_value("0");
            find_source_column(VERSION_COL).__set_visible(false);
            find_source_column(VERSION_COL).__set_default_value("0");
        }
        find_source_column(COMMIT_TSO_COL).__set_visible(false);
        find_source_column(COMMIT_TSO_COL).__set_default_value("0");
        if (with_sequence) {
            find_source_column(SEQUENCE_COL).__set_visible(false);
        }
        if (enable_mow) {
            request.__set_enable_unique_key_merge_on_write(true);
        }
        testutil::enable_changelog(&request);
        auto changelog_request = request;
        changelog_request.tablet_id = tablet_id + 10000;
        changelog_request.tablet_schema = testutil::create_changelog_tablet_schema(
                request.tablet_schema, request.tablet_schema.schema_hash + 1);
        changelog_request.__set_tablet_role(TTabletRole::TABLET_ROLE_CHANGELOG);
        if (enable_mow) {
            changelog_request.tablet_schema.__set_delete_sign_idx(-1);
            changelog_request.tablet_schema.__set_version_col_idx(-1);
        }
        changelog_request.tablet_schema.__set_commit_tso_col_idx(-1);
        if (with_sequence) {
            changelog_request.tablet_schema.__set_sequence_col_idx(-1);
        }
        auto find_changelog_column = [&](std::string_view name) -> TColumn& {
            auto& columns = changelog_request.tablet_schema.columns;
            const auto it =
                    std::find_if(columns.begin(), columns.end(),
                                 [&](const TColumn& column) { return column.column_name == name; });
            DORIS_CHECK(it != columns.end());
            return *it;
        };
        find_changelog_column("v1").__set_is_allow_null(true);
        find_changelog_column("v2").__set_is_allow_null(true);
        find_changelog_column(CHANGELOG_TSO_COL).__set_is_allow_null(true);
        find_changelog_column(CHANGELOG_TSO_COL).__set_visible(false);
        find_changelog_column(CHANGELOG_LSN_COL).__set_visible(false);
        find_changelog_column(CHANGELOG_OP_COL).__set_visible(false);
        int32_t changelog_tso_idx =
                static_cast<int32_t>(changelog_request.tablet_schema.columns.size()) -
                kChangelogSystemColumnCount;
        if (include_before_columns) {
            auto before_v1 = find_changelog_column("v1");
            before_v1.__set_column_name(changelog::build_before_column_name("v1"));
            before_v1.__set_is_key(false);
            before_v1.__set_is_allow_null(true);
            auto before_v2 = find_changelog_column("v2");
            before_v2.__set_column_name(changelog::build_before_column_name("v2"));
            before_v2.__set_is_key(false);
            before_v2.__set_is_allow_null(true);
            changelog_request.tablet_schema.columns.insert(
                    changelog_request.tablet_schema.columns.begin() + changelog_tso_idx,
                    std::move(before_v2));
            changelog_request.tablet_schema.columns.insert(
                    changelog_request.tablet_schema.columns.begin() + changelog_tso_idx,
                    std::move(before_v1));
            // The golden schema assigned UIDs after inserting BEFORE columns. Assign
            // this fresh fixture's final column order once, preserving the golden bytes.
            auto& columns = changelog_request.tablet_schema.columns;
            for (size_t cid = 0; cid < columns.size(); ++cid) {
                columns[cid].__set_col_unique_id(static_cast<int32_t>(cid));
            }
        }

        RuntimeProfile profile("SegmentFlusherTransformFormatTest");
        EXPECT_TRUE(_engine->create_tablet(request, &profile).ok());
        auto source_tablet = _engine->tablet_manager()->get_tablet(tablet_id);
        EXPECT_NE(source_tablet, nullptr);
        if (flexible_partial_update) {
            // TTabletSchema has no skip-bitmap ordinal. Production flexible-update schemas are
            // persisted as TabletSchemaPB with this field set, so make the test-created schema
            // match that representation before writing any rowset.
            TabletSchemaPB schema_pb;
            source_tablet->tablet_schema()->to_schema_pb(&schema_pb);
            schema_pb.set_skip_bitmap_col_idx(
                    source_tablet->tablet_schema()->field_index(SKIP_BITMAP_COL));
            source_tablet->tablet_meta()->mutable_tablet_schema()->init_from_pb(schema_pb);
        }
        EXPECT_TRUE(_engine->create_tablet(changelog_request, &profile).ok());
        auto changelog_tablet = _engine->tablet_manager()->get_tablet(changelog_request.tablet_id);
        EXPECT_NE(changelog_tablet, nullptr);
        _tablets.push_back(source_tablet);
        _tablets.push_back(changelog_tablet);
        return {source_tablet, changelog_tablet};
    }

    ChangelogTabletPair create_complex_changelog_tablets(const ComplexChangelogSchemas& schemas,
                                                         int64_t tablet_id) {
        auto source_tablet_meta = std::make_shared<TabletMeta>();
        source_tablet_meta->_tablet_id = tablet_id;
        DORIS_CHECK(source_tablet_meta->set_partition_id(10).ok());
        source_tablet_meta->_schema = schemas.source;
        source_tablet_meta->_enable_unique_key_merge_on_write = true;
        auto source_tablet = std::make_shared<Tablet>(*_engine, source_tablet_meta, _data_dir.get(),
                                                      fmt::format("format_ut_{}", tablet_id));

        auto changelog_tablet_meta = std::make_shared<TabletMeta>();
        changelog_tablet_meta->_tablet_id = tablet_id + 10000;
        DORIS_CHECK(changelog_tablet_meta->set_partition_id(10).ok());
        changelog_tablet_meta->_schema = schemas.changelog;
        changelog_tablet_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);
        auto changelog_tablet = std::make_shared<Tablet>(
                *_engine, changelog_tablet_meta, _data_dir.get(),
                fmt::format("format_ut_{}", changelog_tablet_meta->_tablet_id));

        _tablets.push_back(source_tablet);
        _tablets.push_back(changelog_tablet);
        return {source_tablet, changelog_tablet};
    }

    Status flush_changelog_block(
            std::string_view case_name, const TabletSchemaSPtr& schema, Block block,
            const std::function<void(RowsetWriterContext&)>& configure_context) const {
        const auto directory = fmt::format("{}/{}", kTestDir, case_name);
        RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(directory));
        auto file_writer_creator =
                std::make_shared<LocalSegmentFileWriterCreator>(directory, schema);
        RowsetWriterContext context;
        context.tablet_schema = schema;
        context.tablet_path = directory;
        context.tablet_id = 10001;
        context.rowset_id.init(10002);
        context.max_rows_per_segment = 1024;
        context.write_type = DataWriteType::TYPE_DIRECT;
        context.file_writer_creator = file_writer_creator;
        context.segment_collector = std::make_shared<TestSegmentCollector>();
        configure_context(context);

        SegmentFileCollection segment_files;
        InvertedIndexFileCollection index_files;
        SegmentFlusher flusher(context, segment_files, index_files);
        RETURN_IF_ERROR(flusher.flush_single_block(&block, 0));
        return flusher.close();
    }

    Status flush_blocks_without_golden(
            std::string_view case_name, const TabletSchemaSPtr& schema, std::vector<Block> blocks,
            bool enable_unique_key_merge_on_write,
            const std::function<void(RowsetWriterContext&)>& configure_context,
            std::shared_ptr<TestSegmentCollector>* output_collector) const {
        const auto directory = fmt::format("{}/{}", kTestDir, case_name);
        RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(directory));
        auto file_writer_creator =
                std::make_shared<LocalSegmentFileWriterCreator>(directory, schema);
        auto segment_collector = std::make_shared<TestSegmentCollector>();
        RowsetWriterContext context;
        context.tablet_schema = schema;
        context.tablet_path = directory;
        context.tablet_id = 10001;
        context.rowset_id.init(10002);
        context.max_rows_per_segment = 1024;
        context.write_type = DataWriteType::TYPE_DIRECT;
        context.enable_unique_key_merge_on_write = enable_unique_key_merge_on_write;
        context.file_writer_creator = file_writer_creator;
        context.segment_collector = segment_collector;
        configure_context(context);

        auto* sync_point = SyncPoint::get_instance();
        const bool sync_point_was_enabled = sync_point->get_enable();
        sync_point->enable_processing();
        Defer restore_sync_point {[sync_point, sync_point_was_enabled] {
            if (!sync_point_was_enabled) {
                sync_point->disable_processing();
            }
        }};
        std::vector<uint32_t> vertical_segment_ids;
        SyncPoint::CallbackGuard vertical_writer_guard;
        sync_point->set_call_back(
                "SegmentFlusher::write_block_path",
                [&vertical_segment_ids](auto&& args) {
                    vertical_segment_ids.push_back(*try_any_cast<uint32_t*>(args[0]));
                },
                &vertical_writer_guard);

        SegmentFileCollection segment_files;
        InvertedIndexFileCollection index_files;
        SegmentFlusher flusher(context, segment_files, index_files);
        for (size_t segment_id = 0; segment_id < blocks.size(); ++segment_id) {
            RETURN_IF_ERROR(
                    flusher.flush_single_block(&blocks[segment_id], cast_set<int32_t>(segment_id)));
        }
        RETURN_IF_ERROR(flusher.close());
        // flush_single_block always feeds write_block, so every segment fires the sync point
        if (vertical_segment_ids != segment_collector->segment_ids) {
            return Status::InternalError(
                    "unexpected Segment writer path for {}: expected {} write_block flushes, "
                    "observed {}",
                    case_name, segment_collector->segment_ids.size(), vertical_segment_ids.size());
        }
        *output_collector = std::move(segment_collector);
        return Status::OK();
    }

    void configure_partial_update_context(
            RowsetWriterContext& context, const TabletSharedPtr& tablet,
            const std::shared_ptr<PartialUpdateInfo>& partial_update_info,
            const std::vector<RowsetSharedPtr>& history = {}) const {
        context.tablet_id = tablet->tablet_id();
        context.tablet = tablet;
        context.data_dir = tablet->data_dir();
        context.partial_update_info = partial_update_info;
        context.mow_context = make_mow_context(tablet->tablet_id(), history);
        context.is_transient_rowset_writer = false;
    }

    void configure_changelog_context(
            RowsetWriterContext& context, const TabletSharedPtr& source_tablet,
            const TabletSharedPtr& changelog_tablet,
            const std::shared_ptr<PartialUpdateInfo>& partial_update_info = nullptr,
            const std::vector<RowsetSharedPtr>& history = {}, bool need_before = false,
            int64_t rows_per_segment = 3) const {
        context.tablet_id = changelog_tablet->tablet_id();
        context.tablet = changelog_tablet;
        context.data_dir = changelog_tablet->data_dir();
        const bool source_is_transient = partial_update_info == nullptr && history.empty();
        std::shared_ptr<MowContext> source_mow_context;
        if (partial_update_info != nullptr || !history.empty()) {
            source_mow_context = make_mow_context(source_tablet->tablet_id(), history);
        }
        context.write_changelog_opt().enable = true;
        context.allocated_lsn_map = std::make_shared<segment_v2::SegmentAllocatedLsnMap>();
        context.write_changelog_opt().set_need_before(need_before);
        auto& options = context.write_changelog_opt().write_changelog_config();
        options.source.tablet_schema = source_tablet->tablet_schema();
        options.source.base_tablet = source_tablet;
        options.source.partial_update_info = partial_update_info;
        options.source.mow_context = std::move(source_mow_context);
        options.source.is_transient_rowset_writer = source_is_transient;
        options.source.source_write_type = DataWriteType::TYPE_DIRECT;
        ASSERT_TRUE(testutil::resolve_test_changelog_layout(context).ok());
        for (int64_t segment_id = 0; segment_id < 2; ++segment_id) {
            auto lsn_ids = std::make_shared<std::vector<int64_t>>();
            for (int64_t row = 0; row < rows_per_segment; ++row) {
                lsn_ids->push_back(1000 + segment_id * 100 + row);
            }
            context.insert_segment_allocated_lsns(segment_id, std::move(lsn_ids));
        }
    }

    StorageEngine* _engine = nullptr;
    std::unique_ptr<DataDir> _data_dir;
    std::vector<TabletSharedPtr> _tablets;
    std::string _saved_storage_root_path;
    std::string _storage_root_path;
};

TEST_F(SegmentFlusherTransformFormatTest, HorizontalCompactionSealsIndexesAfterPostingsAreWritten) {
    const auto saved_searcher_cache = config::enable_write_index_searcher_cache;
    Defer restore_cache([&] { config::enable_write_index_searcher_cache = saved_searcher_cache; });
    // Verify the physical files even when cache population cannot expose a missing index.
    config::enable_write_index_searcher_cache = false;
    for (auto format : {InvertedIndexStorageFormatPB::V1, InvertedIndexStorageFormatPB::V2,
                        InvertedIndexStorageFormatPB::V3}) {
        SCOPED_TRACE(format);
        auto schema = create_external_inverted_index_schema(format, false);
        auto block_result = create_external_inverted_index_block(schema, 0);
        ASSERT_TRUE(block_result.has_value()) << block_result.error();
        auto block = std::move(block_result).value();
        RowsetWriterContext context;
        context.rowset_id.init(90000 + format);
        context.tablet_id = 10001;
        context.tablet_schema = schema;
        context.tablet_path = _storage_root_path;
        context.rowset_state = VISIBLE;
        context.segments_overlap = NONOVERLAPPING;
        context.version = {0, 3};
        context.write_type = DataWriteType::TYPE_COMPACTION;
        context.compaction_type = ReaderType::READER_FULL_COMPACTION;
        context.columns_to_do_index_compaction.insert(1);
        auto writer_result = RowsetFactory::create_rowset_writer(*_engine, context, false);
        ASSERT_TRUE(writer_result.has_value()) << writer_result.error();
        auto writer = std::move(writer_result).value();
        ASSERT_TRUE(writer->add_block(&block).ok());
        ASSERT_TRUE(writer->flush().ok());

        auto* beta_writer = static_cast<BaseBetaRowsetWriter*>(writer.get());
        ASSERT_EQ(beta_writer->index_file_writers().size(), 1);
        auto* index_file_writer = beta_writer->index_file_writers().at(0).get();
        EXPECT_FALSE(index_file_writer->_closed);
        const auto* index_meta = schema->inverted_indexes().front();
        std::unique_ptr<segment_v2::IndexColumnWriter> index_writer;
        ASSERT_TRUE(segment_v2::IndexColumnWriter::create(&schema->column(1), &index_writer,
                                                          index_file_writer, index_meta)
                            .ok());
        // Like index compaction, supply the postings only after the data segment has flushed.
        const auto& values = assert_cast<const ColumnString&>(*block.get_by_position(1).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            auto value = values.get_data_at(row);
            Slice slice(value.data, value.size);
            ASSERT_TRUE(index_writer->add_values(reinterpret_cast<const uint8_t*>(&slice), 1).ok());
        }
        ASSERT_TRUE(index_writer->finish().ok());
        RowsetSharedPtr rowset;
        auto status = writer->build(rowset);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(rowset->num_rows(), block.rows());
        auto prefix = std::string(segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                context.segment_path(0)));
        status = verify_external_inverted_index_contents(prefix, format, schema, 0);
        ASSERT_TRUE(status.ok()) << status;
        auto path =
                format == InvertedIndexStorageFormatPB::V1
                        ? segment_v2::InvertedIndexDescriptor::get_index_file_path_v1(
                                  prefix, index_meta->index_id(), index_meta->get_index_suffix())
                        : segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(prefix);
        int64_t index_size = 0;
        ASSERT_TRUE(io::global_local_filesystem()->file_size(path, &index_size).ok());
        EXPECT_GT(index_size, 0);
        EXPECT_EQ(rowset->index_disk_size(), index_size);
    }
}

TEST_F(SegmentFlusherTransformFormatTest,
       ChangelogWritesNotNullComplexColumnsToNullableAfterColumns) {
    const auto schemas = create_complex_changelog_schemas();

    // The chain wraps the AFTER values before any writer sees them, so both
    // writers have to persist them. Pin the writer instead of inheriting the
    // config default, which now sends changelog through the vertical one.
    {
        const int64_t id_offset = 100;
        const std::string case_suffix = "_vertical";

        auto full_update_tablets = create_complex_changelog_tablets(schemas, 22005 + id_offset);
        auto full_update_block_result = create_complex_changelog_block(schemas.source, 0);
        ASSERT_TRUE(full_update_block_result.has_value()) << full_update_block_result.error();
        auto full_update_block = std::move(full_update_block_result).value();
        const auto expected_full_update = full_update_block;
        ASSERT_TRUE(flush_changelog_block(
                            fmt::format("complex_changelog_full_update{}", case_suffix),
                            schemas.changelog, std::move(full_update_block),
                            [this, full_update_tablets](RowsetWriterContext& context) {
                                configure_changelog_context(context,
                                                            full_update_tablets.source_tablet,
                                                            full_update_tablets.changelog_tablet);
                            })
                            .ok());
        ASSERT_TRUE(verify_complex_changelog_segment(
                            full_update_tablets.changelog_tablet,
                            fmt::format("complex_changelog_full_update{}", case_suffix), 0,
                            expected_full_update)
                            .ok());

        auto partial_update_tablets = create_complex_changelog_tablets(schemas, 22006 + id_offset);
        auto partial_update_info = std::make_shared<PartialUpdateInfo>();
        ASSERT_TRUE(partial_update_info
                            ->init(partial_update_tablets.source_tablet->tablet_id(), 1,
                                   *schemas.source, UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                                   PartialUpdateNewRowPolicyPB::APPEND,
                                   {"k1", "v_array", "v_map", "v_struct"}, false, 0, 0, "UTC", "")
                            .ok());
        auto partial_update_block_result =
                create_complex_changelog_block(schemas.source, 1, partial_update_info);
        ASSERT_TRUE(partial_update_block_result.has_value()) << partial_update_block_result.error();
        auto partial_update_block = std::move(partial_update_block_result).value();
        const auto expected_partial_update = partial_update_block;
        ASSERT_TRUE(flush_changelog_block(
                            fmt::format("complex_changelog_partial_update{}", case_suffix),
                            schemas.changelog, std::move(partial_update_block),
                            [this, partial_update_tablets,
                             partial_update_info](RowsetWriterContext& context) {
                                configure_changelog_context(context,
                                                            partial_update_tablets.source_tablet,
                                                            partial_update_tablets.changelog_tablet,
                                                            partial_update_info);
                            })
                            .ok());
        ASSERT_TRUE(verify_complex_changelog_segment(
                            partial_update_tablets.changelog_tablet,
                            fmt::format("complex_changelog_partial_update{}", case_suffix), 0,
                            expected_partial_update)
                            .ok());

        auto missing_update_tablets = create_complex_changelog_tablets(schemas, 22007 + id_offset);
        auto history_block_result = create_complex_changelog_block(schemas.source, 0);
        ASSERT_TRUE(history_block_result.has_value()) << history_block_result.error();
        auto history_result =
                write_mow_history(missing_update_tablets.source_tablet, schemas.source, 31011,
                                  std::move(history_block_result).value());
        ASSERT_TRUE(history_result.has_value()) << history_result.error();
        std::vector<RowsetSharedPtr> history {history_result.value()};

        auto missing_update_info = std::make_shared<PartialUpdateInfo>();
        ASSERT_TRUE(missing_update_info
                            ->init(missing_update_tablets.source_tablet->tablet_id(), 1,
                                   *schemas.source, UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                                   PartialUpdateNewRowPolicyPB::APPEND, {"k1", "v_array"}, false, 0,
                                   0, "UTC", "")
                            .ok());
        auto missing_update_block_result =
                create_complex_changelog_block(schemas.source, 0, missing_update_info);
        ASSERT_TRUE(missing_update_block_result.has_value()) << missing_update_block_result.error();
        auto expected_missing_update_result = create_complex_changelog_block(schemas.source, 0);
        ASSERT_TRUE(expected_missing_update_result.has_value())
                << expected_missing_update_result.error();
        ASSERT_TRUE(flush_changelog_block(
                            fmt::format("complex_changelog_missing_update{}", case_suffix),
                            schemas.changelog, std::move(missing_update_block_result).value(),
                            [this, missing_update_tablets, missing_update_info,
                             history](RowsetWriterContext& context) {
                                configure_changelog_context(context,
                                                            missing_update_tablets.source_tablet,
                                                            missing_update_tablets.changelog_tablet,
                                                            missing_update_info, history);
                            })
                            .ok());
        ASSERT_TRUE(verify_complex_changelog_segment(
                            missing_update_tablets.changelog_tablet,
                            fmt::format("complex_changelog_missing_update{}", case_suffix), 0,
                            expected_missing_update_result.value())
                            .ok());
    }
}

TEST_F(SegmentFlusherTransformFormatTest,
       FlexiblePartialUpdateChangelogMaterializesFullBeforeAndAfterRows) {
    const auto tablets = create_changelog_tablets(22008, true, true, true, true);
    ASSERT_NE(tablets.source_tablet, nullptr);
    ASSERT_NE(tablets.changelog_tablet, nullptr);

    auto history_result =
            write_mow_history(tablets.source_tablet, tablets.source_tablet->tablet_schema(), 31012);
    ASSERT_TRUE(history_result.has_value()) << history_result.error();
    std::vector<RowsetSharedPtr> history {history_result.value()};

    auto partial_update_info = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(partial_update_info
                        ->init(tablets.source_tablet->tablet_id(), 1,
                               *tablets.source_tablet->tablet_schema(),
                               UniqueKeyUpdateModePB::UPDATE_FLEXIBLE_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, {}, false, 0, 0, "UTC", "")
                        .ok());
    auto block_result =
            create_flexible_changelog_update_block(tablets.source_tablet->tablet_schema());
    ASSERT_TRUE(block_result.has_value()) << block_result.error();

    constexpr std::string_view case_name = "mow_flexible_partial_changelog";
    auto flush_status = flush_changelog_block(
            case_name, tablets.changelog_tablet->tablet_schema(), std::move(block_result).value(),
            [this, tablets, partial_update_info, history](RowsetWriterContext& context) {
                configure_changelog_context(context, tablets.source_tablet,
                                            tablets.changelog_tablet, partial_update_info, history,
                                            true, 9);
            });
    ASSERT_TRUE(flush_status.ok()) << flush_status;

    const auto verify_status =
            verify_flexible_changelog_segment(tablets.changelog_tablet, case_name);
    ASSERT_TRUE(verify_status.ok()) << verify_status;
}

TEST_F(SegmentFlusherTransformFormatTest,
       FlexiblePartialUpdateChangelogKeepsSequenceLoserAlignedWithBaseRowId) {
    const auto tablets = create_changelog_tablets(22009, true, false, true, true);
    ASSERT_NE(tablets.source_tablet, nullptr);
    ASSERT_NE(tablets.changelog_tablet, nullptr);

    auto history_result =
            write_mow_history(tablets.source_tablet, tablets.source_tablet->tablet_schema(), 31013);
    ASSERT_TRUE(history_result.has_value()) << history_result.error();
    std::vector<RowsetSharedPtr> history {history_result.value()};

    auto partial_update_info = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(partial_update_info
                        ->init(tablets.source_tablet->tablet_id(), 1,
                               *tablets.source_tablet->tablet_schema(),
                               UniqueKeyUpdateModePB::UPDATE_FLEXIBLE_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, {}, false, 0, 0, "UTC", "")
                        .ok());

    const std::vector<FlexibleSequenceRow> rows {
            {.key = 0, .v1 = 9000, .v2 = 9900, .sequence = 4999, .is_delete = false},
            {.key = 1, .v1 = 9001, .v2 = 9901, .sequence = 5000, .is_delete = true},
            {.key = 2, .v1 = 9002, .v2 = 9902, .sequence = 6002, .is_delete = false},
    };
    auto base_block_result =
            create_flexible_sequence_block(tablets.source_tablet->tablet_schema(), rows);
    ASSERT_TRUE(base_block_result.has_value()) << base_block_result.error();
    auto changelog_block_result =
            create_flexible_sequence_block(tablets.source_tablet->tablet_schema(), rows);
    ASSERT_TRUE(changelog_block_result.has_value()) << changelog_block_result.error();

    auto mow_context = make_mow_context(tablets.source_tablet->tablet_id(), history);
    constexpr std::string_view base_case_name = "mow_flexible_sequence_alignment_base";
    std::shared_ptr<TestSegmentCollector> base_collector;
    auto base_flush_status = flush_blocks_without_golden(
            base_case_name, tablets.source_tablet->tablet_schema(),
            {std::move(base_block_result).value()}, true,
            [this, tablets, partial_update_info, history,
             mow_context](RowsetWriterContext& context) {
                configure_partial_update_context(context, tablets.source_tablet,
                                                 partial_update_info, history);
                context.mow_context = mow_context;
            },
            &base_collector);
    ASSERT_TRUE(base_flush_status.ok()) << base_flush_status;
    ASSERT_NE(base_collector, nullptr);
    ASSERT_EQ(base_collector->segment_ids, (std::vector<uint32_t> {0}));
    ASSERT_EQ(base_collector->segment_statistics.size(), 1);
    ASSERT_EQ(base_collector->segment_statistics[0].row_num, 3);

    RowsetId writing_rowset_id;
    writing_rowset_id.init(10002);
    EXPECT_TRUE(mow_context->delete_bitmap->contains(
            {writing_rowset_id, 0, DeleteBitmap::TEMP_VERSION_COMMON}, 0));
    EXPECT_TRUE(mow_context->delete_bitmap->contains(
            {writing_rowset_id, 0, DeleteBitmap::TEMP_VERSION_COMMON}, 1));
    EXPECT_FALSE(mow_context->delete_bitmap->contains(
            {writing_rowset_id, 0, DeleteBitmap::TEMP_VERSION_COMMON}, 2));

    RowsetWriterContext base_read_context;
    base_read_context.tablet_schema = tablets.source_tablet->tablet_schema();
    base_read_context.tablet_id = tablets.source_tablet->tablet_id();
    base_read_context.rowset_id = writing_rowset_id;
    auto base_segment =
            read_logical_segment(fmt::format("{}/{}/segment_0.dat", kTestDir, base_case_name), 0,
                                 tablets.source_tablet->tablet_schema(), base_read_context, true);
    ASSERT_TRUE(base_segment.has_value()) << base_segment.error();
    ASSERT_EQ(base_segment->block.rows(), 3);
    EXPECT_TRUE(verify_segment_field(base_segment->block, "k1", 0,
                                     Field::create_field<TYPE_INT>(Int32(0)))
                        .ok());
    EXPECT_TRUE(verify_segment_field(base_segment->block, "k1", 1,
                                     Field::create_field<TYPE_INT>(Int32(1)))
                        .ok());
    EXPECT_TRUE(verify_segment_field(base_segment->block, "k1", 2,
                                     Field::create_field<TYPE_INT>(Int32(2)))
                        .ok());

    constexpr std::string_view changelog_case_name = "mow_flexible_sequence_alignment_changelog";
    std::shared_ptr<TestSegmentCollector> changelog_collector;
    auto changelog_flush_status = flush_blocks_without_golden(
            changelog_case_name, tablets.changelog_tablet->tablet_schema(),
            {std::move(changelog_block_result).value()}, false,
            [this, tablets, partial_update_info, history,
             mow_context](RowsetWriterContext& context) {
                configure_changelog_context(context, tablets.source_tablet,
                                            tablets.changelog_tablet, partial_update_info, history,
                                            false, 3);
                context.write_changelog_opt().write_changelog_config().source.mow_context =
                        mow_context;
            },
            &changelog_collector);
    ASSERT_TRUE(changelog_flush_status.ok()) << changelog_flush_status;
    ASSERT_NE(changelog_collector, nullptr);
    ASSERT_EQ(changelog_collector->segment_ids, (std::vector<uint32_t> {0}));
    ASSERT_EQ(changelog_collector->segment_statistics.size(), 1);
    ASSERT_EQ(changelog_collector->segment_statistics[0].row_num, 3);

    auto changelog_segment =
            read_changelog_segment(tablets.changelog_tablet, changelog_case_name, 0);
    ASSERT_TRUE(changelog_segment.has_value()) << changelog_segment.error();
    ASSERT_EQ(changelog_segment->rows(), 3);
    EXPECT_TRUE(verify_segment_field(*changelog_segment, "k1", 0,
                                     Field::create_field<TYPE_INT>(Int32(0)))
                        .ok());
    EXPECT_TRUE(verify_segment_field(*changelog_segment, "k1", 1,
                                     Field::create_field<TYPE_INT>(Int32(1)))
                        .ok());
    EXPECT_TRUE(verify_segment_field(*changelog_segment, "k1", 2,
                                     Field::create_field<TYPE_INT>(Int32(2)))
                        .ok());
    EXPECT_TRUE(verify_segment_field(*changelog_segment, CHANGELOG_LSN_COL, 0,
                                     Field::create_field<TYPE_BIGINT>(Int64(1000)))
                        .ok());
    EXPECT_TRUE(verify_segment_field(*changelog_segment, CHANGELOG_OP_COL, 0,
                                     Field::create_field<TYPE_BIGINT>(
                                             Int64(static_cast<int64_t>(ChangelogOp::UPDATE))))
                        .ok());
    EXPECT_TRUE(verify_segment_field(*changelog_segment, CHANGELOG_LSN_COL, 1,
                                     Field::create_field<TYPE_BIGINT>(Int64(1001)))
                        .ok());
    EXPECT_TRUE(verify_segment_field(*changelog_segment, CHANGELOG_OP_COL, 1,
                                     Field::create_field<TYPE_BIGINT>(
                                             Int64(static_cast<int64_t>(ChangelogOp::DELETE))))
                        .ok());
    EXPECT_TRUE(verify_segment_field(*changelog_segment, CHANGELOG_LSN_COL, 2,
                                     Field::create_field<TYPE_BIGINT>(Int64(1002)))
                        .ok());
    EXPECT_TRUE(verify_segment_field(*changelog_segment, CHANGELOG_OP_COL, 2,
                                     Field::create_field<TYPE_BIGINT>(
                                             Int64(static_cast<int64_t>(ChangelogOp::APPEND))))
                        .ok());
}

TEST_F(SegmentFlusherFormatTest, VariantLogicalComparisonPreservesScalarTypes) {
    const auto encode = [](std::string_view json) {
        JsonStringToVariantEncoder encoder({.throw_on_invalid_json = true});
        encoder.add_json({json.data(), json.size()});
        VariantBatchBuilder batch = encoder.finish_batch();
        return Field::create_field<TYPE_VARIANT>(VariantField::from_ref(batch.value_at(0)));
    };
    auto boolean_variant = encode(R"({"different":true})");
    auto integer_variant = encode(R"({"different":1})");
    EXPECT_TRUE(logical_field_equal(boolean_variant, boolean_variant));
    EXPECT_FALSE(logical_field_equal(boolean_variant, integer_variant));
}

TEST_F(SegmentFlusherFormatTest, PhysicalMetadataOracleIgnoresOnlyPageOffsets) {
    segment_v2::ColumnMetaPB column_meta;
    column_meta.set_column_id(7);
    column_meta.set_unique_id(42);
    column_meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_STRING));
    column_meta.set_length(64);
    column_meta.set_encoding(segment_v2::DICT_ENCODING);
    column_meta.mutable_dict_page()->set_offset(100);
    column_meta.mutable_dict_page()->set_size(200);

    auto relocated = column_meta;
    relocated.mutable_dict_page()->set_offset(300);
    EXPECT_EQ(physical_column_metadata_signature(column_meta),
              physical_column_metadata_signature(relocated));

    auto rebound = column_meta;
    rebound.set_column_id(8);
    EXPECT_NE(physical_column_metadata_signature(column_meta),
              physical_column_metadata_signature(rebound));

    auto resized = column_meta;
    resized.mutable_dict_page()->set_size(201);
    EXPECT_NE(physical_column_metadata_signature(column_meta),
              physical_column_metadata_signature(resized));

    auto recoded = column_meta;
    recoded.set_encoding(segment_v2::PLAIN_ENCODING);
    EXPECT_NE(physical_column_metadata_signature(column_meta),
              physical_column_metadata_signature(recoded));
}

// GoogleTest assertions inflate the complexity of each format and codec case.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(SegmentFlusherFormatTest, ReadSegmentsWithDifferentCompressionCodecs) {
    const auto saved_lz4_threshold_kb = config::segment_lz4_threshold_kb;
    const auto saved_fuzzy_mode = config::enable_fuzzy_mode;
    Defer restore_config {[=] {
        config::segment_lz4_threshold_kb = saved_lz4_threshold_kb;
        config::enable_fuzzy_mode = saved_fuzzy_mode;
    }};
    config::segment_lz4_threshold_kb = 16;
    constexpr size_t kThresholdBytes = 16 * 1024;
    constexpr std::array segment_sizes {size_t {1024}, kThresholdBytes - 1, kThresholdBytes};
    constexpr std::array expected_codecs {segment_v2::NO_COMPRESSION, segment_v2::LZ4,
                                          segment_v2::ZSTD};

    for (auto format : {TABLET_STORAGE_FORMAT_V2, TABLET_STORAGE_FORMAT_V3}) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_num_short_key_columns(1);
        schema_pb.set_num_rows_per_row_block(1024);
        schema_pb.set_compression_type(segment_v2::ZSTD);
        schema_pb.set_storage_format(format);
        add_column(&schema_pb, 0, "k", kKeyTypes[3], true, false);
        add_column(&schema_pb, 1, "payload", kAdditionalScalarValueTypes[2], false, false);
        schema_pb.set_next_column_unique_id(2);
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(schema_pb);

        auto make_block = [&](size_t id, std::string_view payload) -> Result<Block> {
            auto block = schema->create_storage_block();
            RETURN_IF_ERROR_RESULT(append_text_value(&block, 0, std::to_string(id)));
            RETURN_IF_ERROR_RESULT(append_text_value(&block, 1, payload));
            return block;
        };
        auto empty_payload_block = make_block(0, "");
        ASSERT_TRUE(empty_payload_block.has_value()) << empty_payload_block.error();
        const auto overhead = empty_payload_block->bytes();

        std::vector<Block> blocks;
        std::vector<std::string> payloads;
        for (size_t id = 0; id < segment_sizes.size(); ++id) {
            ASSERT_GT(segment_sizes[id], overhead);
            constexpr std::string_view kPayloadCharacters = "abc";
            payloads.emplace_back(segment_sizes[id] - overhead, kPayloadCharacters[id]);
            auto block = make_block(id, payloads.back());
            ASSERT_TRUE(block.has_value()) << block.error();
            ASSERT_EQ(block->bytes(), segment_sizes[id]);
            blocks.emplace_back(std::move(block).value());
        }

        RowsetWriterContext read_context;
        read_context.tablet_id = 10001;
        read_context.rowset_id.init(10002);
        for (bool fuzzy_mode : {false, true}) {
            config::enable_fuzzy_mode = fuzzy_mode;
            const auto case_name = fmt::format("mixed_compression_{}_{}_repeat",
                                               static_cast<int>(format), fuzzy_mode);
            auto written =
                    flush_blocks(case_name, schema, blocks, true, /*compression_threshold_kb=*/1);
            ASSERT_TRUE(written.has_value()) << written.error();
            ASSERT_EQ(written->size(), blocks.size());

            for (uint32_t id = 0; id < blocks.size(); ++id) {
                SCOPED_TRACE(fmt::format("format={}, segment={}", static_cast<int>(format), id));
                const auto path = fmt::format("{}/{}/segment_{}.dat", kTestDir, case_name, id);
                std::shared_ptr<segment_v2::Segment> segment;
                auto status = segment_v2::Segment::open(
                        io::global_local_filesystem(), path, read_context.tablet_id, id,
                        read_context.rowset_id, schema, io::FileReaderOptions {}, &segment);
                ASSERT_TRUE(status.ok()) << status;
                size_t columns_checked = 0;
                auto segment_codec = segment_v2::UNKNOWN_COMPRESSION;
                status = segment->traverse_column_meta_pbs(
                        [&](const segment_v2::ColumnMetaPB& meta) {
                            if (columns_checked == 0) {
                                segment_codec = meta.compression();
                            }
                            EXPECT_EQ(meta.compression(), segment_codec);
                            ++columns_checked;
                        });
                ASSERT_TRUE(status.ok()) << status;
                EXPECT_EQ(columns_checked, schema->num_columns());

                if (fuzzy_mode) {
                    EXPECT_NE(segment_codec, segment_v2::UNKNOWN_COMPRESSION);
                } else {
                    EXPECT_EQ(segment_codec, expected_codecs[id]);
                }
                if (!fuzzy_mode && expected_codecs[id] != segment_v2::NO_COMPRESSION) {
                    // The payload is stored in a single Page or dictionary. A whole file
                    // smaller than the payload establishes that it was actually compressed.
                    EXPECT_LT((*written)[id].bytes.size(), payloads[id].size());
                }
                OlapReaderStatistics stats;
                StorageReadOptions read_options(stats);
                auto read_schema = std::make_shared<ReadSchema>(schema->columns());
                std::unique_ptr<RowwiseIterator> iterator;
                status = segment->new_iterator(read_schema, read_options, &iterator);
                ASSERT_TRUE(status.ok()) << status;
                auto values = schema->create_storage_block();
                status = iterator->next_batch(&values);
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_EQ(values.rows(), 1);
                EXPECT_EQ(values.get_by_position(0).column->get_int(0), static_cast<int64_t>(id));
                const auto payload = values.get_by_position(1).column->get_data_at(0);
                EXPECT_EQ(std::string_view(payload.data, payload.size), payloads[id]);
                values.clear_column_data();
                EXPECT_TRUE(iterator->next_batch(&values).is<ErrorCode::END_OF_FILE>());
            }
        }
    }
}

TEST_F(SegmentFlusherFormatTest, WideKeyTableModelsKeepTheirSegmentBytes) {
    auto run_case = [this](std::string_view name, const WideKeySchemaOptions& options,
                           bool use_flush_single_block) -> testing::AssertionResult {
        auto schema = create_wide_key_schema(options);
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result = create_wide_key_block(schema, options, segment_id);
            if (!block_result.has_value()) {
                return testing::AssertionFailure() << block_result.error();
            }
            blocks.push_back(std::move(block_result).value());
        }
        const auto case_name =
                fmt::format("{}_{}_{}_{}", name,
                            options.storage_format == TABLET_STORAGE_FORMAT_V2 ? "v2" : "v3",
                            options.nullable_keys ? "nullable" : "not_nullable",
                            use_flush_single_block ? "vertical" : "horizontal");
        auto result = flush_twice(case_name, schema, std::move(blocks), use_flush_single_block, 0,
                                  DataWriteType::TYPE_DIRECT, options.enable_mow);
        if (!result.has_value()) {
            return testing::AssertionFailure() << result.error();
        }
        return testing::AssertionSuccess();
    };

    struct ModelCase {
        std::string_view name;
        KeysType keys_type;
        bool enable_mow;
        bool with_cluster_key;
        const TypeCase* sequence_type;
        TabletStorageFormatPB horizontal_storage_format;
        bool horizontal_nullable_keys;
    };
    const std::array model_cases {
            ModelCase {"all_keys_dup", DUP_KEYS, false, false, nullptr, TABLET_STORAGE_FORMAT_V2,
                       false},
            ModelCase {"all_keys_agg", AGG_KEYS, false, false, nullptr, TABLET_STORAGE_FORMAT_V3,
                       false},
            ModelCase {"all_keys_unique_mor", UNIQUE_KEYS, false, false, nullptr,
                       TABLET_STORAGE_FORMAT_V2, true},
            ModelCase {"all_keys_unique_mow", UNIQUE_KEYS, true, false, nullptr,
                       TABLET_STORAGE_FORMAT_V3, true},
            ModelCase {"all_keys_unique_mow_sequence", UNIQUE_KEYS, true, false, &kKeyTypes[3],
                       TABLET_STORAGE_FORMAT_V2, false},
            ModelCase {"all_keys_unique_mow_cluster", UNIQUE_KEYS, true, true, nullptr,
                       TABLET_STORAGE_FORMAT_V3, false},
            ModelCase {"all_keys_unique_mow_cluster_sequence", UNIQUE_KEYS, true, true,
                       &kKeyTypes[3], TABLET_STORAGE_FORMAT_V2, true},
    };
    for (const auto& model : model_cases) {
        const WideKeySchemaOptions horizontal_options {
                .keys_type = model.keys_type,
                .storage_format = model.horizontal_storage_format,
                .nullable_keys = model.horizontal_nullable_keys,
                .enable_mow = model.enable_mow,
                .with_cluster_key = model.with_cluster_key,
                .sequence_type = model.sequence_type,
        };
        const WideKeySchemaOptions vertical_options {
                .keys_type = model.keys_type,
                .storage_format = model.horizontal_storage_format == TABLET_STORAGE_FORMAT_V2
                                          ? TABLET_STORAGE_FORMAT_V3
                                          : TABLET_STORAGE_FORMAT_V2,
                .nullable_keys = !model.horizontal_nullable_keys,
                .enable_mow = model.enable_mow,
                .with_cluster_key = model.with_cluster_key,
                .sequence_type = model.sequence_type,
        };
        ASSERT_TRUE(run_case(model.name, horizontal_options, false));
        ASSERT_TRUE(run_case(model.name, vertical_options, true));
    }

    const WideKeySchemaOptions without_key {
            .keys_type = DUP_KEYS,
            .storage_format = TABLET_STORAGE_FORMAT_V3,
            .nullable_keys = false,
            .enable_mow = false,
            .without_key = true,
    };
    ASSERT_TRUE(run_case("dup_without_key", without_key, false));

    for (const auto& sequence_type : kSequenceTypes) {
        if (sequence_type.name == "int") {
            continue;
        }
        const WideKeySchemaOptions options {
                .keys_type = UNIQUE_KEYS,
                .storage_format = TABLET_STORAGE_FORMAT_V2,
                .nullable_keys = false,
                .enable_mow = true,
                .sequence_type = &sequence_type,
        };
        ASSERT_TRUE(
                run_case(fmt::format("all_keys_sequence_{}", sequence_type.name), options, false));
    }
}

TEST_F(SegmentFlusherFormatTest, AllSupportedScalarValueTypesKeepTheirSegmentBytes) {
    struct ScalarCase {
        TabletStorageFormatPB storage_format;
        bool nullable_values;
        bool with_bloom_filters;
        bool use_flush_single_block;
    };
    // Four pairwise cases cover storage format, nullability, writer implementation, and classic
    // Bloom filter generation across every scalar type that supports it.
    constexpr std::array scalar_cases {
            ScalarCase {TABLET_STORAGE_FORMAT_V2, false, false, false},
            ScalarCase {TABLET_STORAGE_FORMAT_V2, true, false, true},
            ScalarCase {TABLET_STORAGE_FORMAT_V3, true, true, false},
            ScalarCase {TABLET_STORAGE_FORMAT_V3, false, false, true},
    };
    for (const auto& scalar_case : scalar_cases) {
        auto schema = create_all_scalar_value_schema(scalar_case.storage_format,
                                                     scalar_case.nullable_values,
                                                     scalar_case.with_bloom_filters);
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result = create_all_scalar_value_block(schema, segment_id);
            ASSERT_TRUE(block_result.has_value()) << block_result.error();
            blocks.push_back(std::move(block_result).value());
        }
        const auto case_name =
                fmt::format("all_scalar_values_{}_{}_{}_{}",
                            scalar_case.storage_format == TABLET_STORAGE_FORMAT_V2 ? "v2" : "v3",
                            scalar_case.nullable_values ? "nullable" : "not_nullable",
                            scalar_case.with_bloom_filters ? "with_bloom" : "without_bloom",
                            scalar_case.use_flush_single_block ? "vertical" : "horizontal");
        auto first = flush_blocks(case_name, schema, blocks, scalar_case.use_flush_single_block);
        ASSERT_TRUE(first.has_value()) << first.error();
        auto second = flush_blocks(case_name + "_repeat", schema, std::move(blocks),
                                   scalar_case.use_flush_single_block);
        ASSERT_TRUE(second.has_value()) << second.error();
        ASSERT_EQ(first.value(), second.value()) << case_name;
    }
}

TEST_F(SegmentFlusherFormatTest, EmbeddedAndExternalIndexesKeepTheirSegmentBytes) {
    struct EmbeddedIndexCase {
        TabletStorageFormatPB storage_format;
        bool nullable_values;
        bool use_flush_single_block;
    };
    constexpr std::array embedded_index_cases {
            EmbeddedIndexCase {TABLET_STORAGE_FORMAT_V2, false, false},
            EmbeddedIndexCase {TABLET_STORAGE_FORMAT_V2, true, true},
            EmbeddedIndexCase {TABLET_STORAGE_FORMAT_V3, true, false},
            EmbeddedIndexCase {TABLET_STORAGE_FORMAT_V3, false, true},
    };
    for (const auto& index_case : embedded_index_cases) {
        auto schema =
                create_embedded_index_schema(index_case.storage_format, index_case.nullable_values);
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result = create_embedded_index_block(schema, segment_id);
            ASSERT_TRUE(block_result.has_value()) << block_result.error();
            blocks.push_back(std::move(block_result).value());
        }
        const auto case_name =
                fmt::format("embedded_bloom_{}_{}_{}",
                            index_case.storage_format == TABLET_STORAGE_FORMAT_V2 ? "v2" : "v3",
                            index_case.nullable_values ? "nullable" : "not_nullable",
                            index_case.use_flush_single_block ? "vertical" : "horizontal");
        auto first = flush_blocks(case_name, schema, blocks, index_case.use_flush_single_block);
        ASSERT_TRUE(first.has_value()) << first.error();
        auto second = flush_blocks(case_name + "_repeat", schema, std::move(blocks),
                                   index_case.use_flush_single_block);
        ASSERT_TRUE(second.has_value()) << second.error();
        ASSERT_EQ(first.value(), second.value()) << case_name;
    }

    constexpr std::array<std::pair<InvertedIndexStorageFormatPB, std::string_view>, 3>
            kInvertedIndexFormats {{{InvertedIndexStorageFormatPB::V1, "v1"},
                                    {InvertedIndexStorageFormatPB::V2, "v2"},
                                    {InvertedIndexStorageFormatPB::V3, "v3"}}};
    struct ExternalIndexCase {
        InvertedIndexStorageFormatPB storage_format;
        std::string_view storage_format_name;
        bool nullable_value;
        bool use_flush_single_block;
    };
    constexpr std::array external_index_cases {
            ExternalIndexCase {InvertedIndexStorageFormatPB::V1, "v1", false, false},
            ExternalIndexCase {InvertedIndexStorageFormatPB::V1, "v1", true, true},
            ExternalIndexCase {InvertedIndexStorageFormatPB::V2, "v2", true, false},
            ExternalIndexCase {InvertedIndexStorageFormatPB::V2, "v2", false, true},
            ExternalIndexCase {InvertedIndexStorageFormatPB::V3, "v3", false, false},
            ExternalIndexCase {InvertedIndexStorageFormatPB::V3, "v3", true, true},
    };
    for (const auto& index_case : external_index_cases) {
        auto schema = create_external_inverted_index_schema(index_case.storage_format,
                                                            index_case.nullable_value);
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result = create_external_inverted_index_block(schema, segment_id);
            ASSERT_TRUE(block_result.has_value()) << block_result.error();
            blocks.push_back(std::move(block_result).value());
        }
        const auto case_name =
                fmt::format("external_inverted_{}_{}_{}", index_case.storage_format_name,
                            index_case.nullable_value ? "nullable" : "not_nullable",
                            index_case.use_flush_single_block ? "vertical" : "horizontal");
        auto result = flush_twice(case_name, schema, std::move(blocks),
                                  index_case.use_flush_single_block);
        ASSERT_TRUE(result.has_value()) << result.error();
        for (const auto& segment : result.value()) {
            ASSERT_EQ(segment.auxiliary_files.size(), 1) << case_name;
            ASSERT_FALSE(segment.auxiliary_files[0].bytes.empty()) << case_name;
        }
    }

    // Faiss HNSW construction uses OpenMP above 100 vectors. Keep construction single-threaded so
    // the repeat semantic queries exercise a reproducible graph; raw index bytes are not compared.
    config::omp_threads_limit = 1;
    for (const auto& [storage_format, storage_format_name] :
         std::array {kInvertedIndexFormats[1], kInvertedIndexFormats[2]}) {
        auto schema = create_ann_index_schema(storage_format);
        for (const bool use_flush_single_block : {false, true}) {
            std::vector<Block> blocks;
            for (int segment_id = 0; segment_id < 2; ++segment_id) {
                auto block_result = create_ann_index_block(schema, segment_id);
                ASSERT_TRUE(block_result.has_value()) << block_result.error();
                blocks.push_back(std::move(block_result).value());
            }
            const auto case_name = fmt::format("ann_{}_{}", storage_format_name,
                                               use_flush_single_block ? "vertical" : "horizontal");
            auto result = flush_twice(case_name, schema, std::move(blocks), use_flush_single_block);
            ASSERT_TRUE(result.has_value()) << result.error();
            for (const auto& segment : result.value()) {
                ASSERT_EQ(segment.auxiliary_files.size(), 1) << case_name;
                ASSERT_FALSE(segment.auxiliary_files[0].bytes.empty()) << case_name;
            }
        }
    }
}

TEST_F(SegmentFlusherFormatTest, InlineVariantIndexesCountTowardSizeWithoutPreloading) {
    auto schema = create_complex_value_schema(TABLET_STORAGE_FORMAT_V3,
                                              /*nullable_complex_values=*/false,
                                              /*with_variant_bloom_filter=*/true);
    auto block = create_complex_value_block(schema, /*segment_id=*/0, /*nullable_values=*/false);
    ASSERT_TRUE(block.has_value()) << block.error();
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(io::global_local_filesystem()
                        ->create_file(fmt::format("{}/inline_variant_indexes.dat", kTestDir),
                                      &file_writer)
                        .ok());

    RowsetWriterContext context;
    context.tablet_schema = schema;
    context.write_type = DataWriteType::TYPE_DIRECT;
    segment_v2::VerticalSegmentWriterOptions opts;
    opts.rowset_ctx = &context;
    segment_v2::VerticalSegmentWriter writer(file_writer.get(), 0, schema, nullptr, nullptr, opts,
                                             nullptr);
    ASSERT_TRUE(writer.write_block(&block.value(), 0, block.value().rows()).ok());
    const uint64_t tail_start = file_writer->bytes_appended();
    uint64_t index_size = 0;
    ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
    const uint64_t footer_start = file_writer->bytes_appended();
    EXPECT_GT(index_size, footer_start - tail_start);

    uint64_t segment_size = 0;
    segment_v2::SegmentIndexFileCacheInfo preload;
    ASSERT_TRUE(writer.finalize_footer(&segment_size, &preload).ok());
    ASSERT_EQ(preload.index_ranges.size(), 2);
    EXPECT_EQ(preload.index_ranges[0].offset, tail_start);
    EXPECT_EQ(preload.index_ranges[0].size, footer_start - tail_start);
    EXPECT_EQ(preload.index_ranges[1].offset, footer_start);
    EXPECT_EQ(preload.index_ranges[1].size, segment_size - footer_start);
}

TEST_F(SegmentFlusherFormatTest, ComplexObjectAndVariantValuesKeepTheirSegmentBytes) {
    constexpr int32_t kNoCompressionThresholdKb = 1'000'000;
    struct ComplexCase {
        TabletStorageFormatPB storage_format;
        bool nullable_values;
        bool with_variant_bloom_filter;
        bool use_flush_single_block;
        // only flush_single_block honours segment_compression_threshold_kb
        bool compressed;
    };
    constexpr std::array complex_cases {
            ComplexCase {TABLET_STORAGE_FORMAT_V2, false, false, false, true},
            ComplexCase {TABLET_STORAGE_FORMAT_V2, false, true, false, true},
            ComplexCase {TABLET_STORAGE_FORMAT_V2, true, false, true, true},
            ComplexCase {TABLET_STORAGE_FORMAT_V2, true, true, true, false},
            ComplexCase {TABLET_STORAGE_FORMAT_V3, false, false, true, false},
            ComplexCase {TABLET_STORAGE_FORMAT_V3, false, true, true, true},
            ComplexCase {TABLET_STORAGE_FORMAT_V3, true, false, false, true},
            ComplexCase {TABLET_STORAGE_FORMAT_V3, true, true, false, true},
    };
    for (const auto& complex_case : complex_cases) {
        ASSERT_TRUE(complex_case.use_flush_single_block || complex_case.compressed)
                << "the add_block feed never disables compression";
        auto schema = create_complex_value_schema(complex_case.storage_format,
                                                  complex_case.nullable_values,
                                                  complex_case.with_variant_bloom_filter);
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result =
                    create_complex_value_block(schema, segment_id, complex_case.nullable_values);
            ASSERT_TRUE(block_result.has_value()) << block_result.error();
            blocks.push_back(std::move(block_result).value());
        }
        const auto compression_threshold_kb =
                complex_case.compressed ? 0 : kNoCompressionThresholdKb;
        const auto case_name =
                fmt::format("complex_{}_{}_{}_{}_{}",
                            complex_case.storage_format == TABLET_STORAGE_FORMAT_V2 ? "v2" : "v3",
                            complex_case.nullable_values ? "nullable" : "not_nullable",
                            complex_case.with_variant_bloom_filter ? "with_variant_bloom"
                                                                   : "without_variant_bloom",
                            complex_case.use_flush_single_block ? "vertical" : "horizontal",
                            complex_case.compressed ? "compressed" : "uncompressed");
        auto first = flush_blocks(case_name, schema, blocks, complex_case.use_flush_single_block,
                                  compression_threshold_kb);
        ASSERT_TRUE(first.has_value()) << first.error();
        auto second = flush_blocks(case_name + "_repeat", schema, std::move(blocks),
                                   complex_case.use_flush_single_block, compression_threshold_kb);
        ASSERT_TRUE(second.has_value()) << second.error();
        ASSERT_EQ(first.value(), second.value()) << case_name;
    }
}

TEST_F(SegmentFlusherFormatTest, RowStoreAndSegmentCreatorPathsKeepTheirSegmentBytes) {
    auto run_plain_row_store_case = [this](std::string_view case_name,
                                           const TabletSchemaSPtr& schema, DataWriteType write_type,
                                           bool use_flush_single_block,
                                           bool enable_mow) -> testing::AssertionResult {
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result = create_row_store_block(schema, segment_id);
            if (!block_result.has_value()) {
                return testing::AssertionFailure() << block_result.error();
            }
            auto block = std::move(block_result).value();
            // TYPE_DEFAULT and compaction preserve an existing RowStore column. Feed them Blocks
            // read from source Segments so the test exercises the actual path.
            if (write_type == DataWriteType::TYPE_DEFAULT ||
                write_type == DataWriteType::TYPE_COMPACTION) {
                auto direct_block = read_direct_segment_block(
                        fmt::format("{}_{}", case_name, segment_id), schema, std::move(block));
                if (!direct_block.has_value()) {
                    return testing::AssertionFailure() << direct_block.error();
                }
                block = std::move(direct_block).value();
            }
            blocks.push_back(std::move(block));
        }
        auto result = flush_twice(case_name, schema, std::move(blocks), use_flush_single_block, 0,
                                  write_type, enable_mow);
        if (!result.has_value()) {
            return testing::AssertionFailure() << result.error();
        }
        return testing::AssertionSuccess();
    };

    struct RowStoreWriteCase {
        DataWriteType write_type;
        bool use_flush_single_block;
    };
    constexpr std::array write_cases {
            RowStoreWriteCase {DataWriteType::TYPE_DEFAULT, false},
            RowStoreWriteCase {DataWriteType::TYPE_DIRECT, true},
            RowStoreWriteCase {DataWriteType::TYPE_SCHEMA_CHANGE, false},
            RowStoreWriteCase {DataWriteType::TYPE_COMPACTION, true},
    };
    auto schema = create_row_store_schema();
    for (const auto& write_case : write_cases) {
        const auto case_name =
                fmt::format("row_store_dup_{}_{}", static_cast<int>(write_case.write_type),
                            write_case.use_flush_single_block ? "vertical" : "horizontal");
        ASSERT_TRUE(run_plain_row_store_case(case_name, schema, write_case.write_type,
                                             write_case.use_flush_single_block, false));
    }
    auto mor_schema = create_row_store_schema(UNIQUE_KEYS, false);
    ASSERT_TRUE(run_plain_row_store_case("row_store_unique_mor_1_horizontal", mor_schema,
                                         DataWriteType::TYPE_DIRECT, false, false));
    auto mow_schema = create_row_store_schema(UNIQUE_KEYS, true);
    ASSERT_TRUE(run_plain_row_store_case("row_store_unique_mow_vertical", mow_schema,
                                         DataWriteType::TYPE_DIRECT, true, true));

    auto block_result = create_row_store_block(schema, 0, 5);
    ASSERT_TRUE(block_result.has_value()) << block_result.error();
    auto add_block_result = add_block_with_segment_creator_twice(
            "row_store_segment_creator", schema, std::move(block_result).value(), 2, 0,
            DataWriteType::TYPE_DIRECT);
    ASSERT_TRUE(add_block_result.has_value()) << add_block_result.error();
    ASSERT_EQ(add_block_result.value().size(), 3);

    auto variant_row_store_schema = create_variant_row_store_schema();
    for (const auto& write_case : write_cases) {
        const auto case_name =
                fmt::format("variant_row_store_{}_{}", static_cast<int>(write_case.write_type),
                            write_case.use_flush_single_block ? "vertical" : "horizontal");
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto variant_block =
                    create_variant_row_store_block(variant_row_store_schema, segment_id);
            ASSERT_TRUE(variant_block.has_value()) << variant_block.error();
            auto block = std::move(variant_block).value();
            if (write_case.write_type == DataWriteType::TYPE_DEFAULT ||
                write_case.write_type == DataWriteType::TYPE_COMPACTION) {
                auto direct_block =
                        read_direct_segment_block(fmt::format("{}_{}", case_name, segment_id),
                                                  variant_row_store_schema, std::move(block));
                ASSERT_TRUE(direct_block.has_value()) << direct_block.error();
                block = std::move(direct_block).value();
            }
            blocks.push_back(std::move(block));
        }
        auto result = flush_twice(case_name, variant_row_store_schema, std::move(blocks),
                                  write_case.use_flush_single_block, 0, write_case.write_type);
        ASSERT_TRUE(result.has_value()) << result.error();
    }

    auto variant_block = create_variant_row_store_block(variant_row_store_schema, 0, 5);
    ASSERT_TRUE(variant_block.has_value()) << variant_block.error();
    auto variant_add_block_result = add_block_with_segment_creator_twice(
            "variant_row_store_segment_creator", variant_row_store_schema,
            std::move(variant_block).value(), 2, 0, DataWriteType::TYPE_DIRECT);
    ASSERT_TRUE(variant_add_block_result.has_value()) << variant_add_block_result.error();
    ASSERT_EQ(variant_add_block_result.value().size(), 3);
}

TEST_F(SegmentFlusherTransformFormatTest, PartialUpdateAndChangelogPathsKeepTheirSegmentBytes) {
    // Partial update and changelog loads only flush through write_block, so that
    // is the feed these cases pin. The vertical baselines were recorded from
    // the legacy in-writer fill.
    constexpr std::array kFlexiblePartialFlushModes {true};
    auto record = [](Result<std::vector<SegmentFingerprint>> result) {
        if (!result.has_value()) {
            return testing::AssertionFailure() << result.error();
        }
        return testing::AssertionSuccess();
    };

    auto fixed_schema = create_partial_update_schema({.flexible = false});
    auto fixed_tablet = make_mow_tablet(fixed_schema, 21001);
    auto fixed_history_result = write_mow_history(fixed_tablet, fixed_schema, 31001);
    ASSERT_TRUE(fixed_history_result.has_value()) << fixed_history_result.error();
    std::vector<RowsetSharedPtr> fixed_history {fixed_history_result.value()};
    auto fixed_partial_update = std::make_shared<PartialUpdateInfo>();
    auto fixed_update_columns = wide_key_column_names();
    fixed_update_columns.emplace("v1");
    ASSERT_TRUE(fixed_partial_update
                        ->init(fixed_tablet->tablet_id(), 1, *fixed_schema,
                               UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, fixed_update_columns, false, 0,
                               0, "UTC", "")
                        .ok());
    for (const bool use_flush_single_block : {true}) {
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result = create_fixed_partial_update_block(
                    fixed_schema, *fixed_partial_update, segment_id);
            ASSERT_TRUE(block_result.has_value()) << block_result.error();
            blocks.push_back(std::move(block_result).value());
        }
        const auto case_name =
                fmt::format("fixed_partial_{}", use_flush_single_block ? "vertical" : "horizontal");
        ASSERT_TRUE(record(flush_twice(case_name, fixed_schema, std::move(blocks),
                                       use_flush_single_block, 0, DataWriteType::TYPE_DIRECT, true,
                                       [this, fixed_tablet, fixed_partial_update,
                                        fixed_history](RowsetWriterContext& context) {
                                           configure_partial_update_context(context, fixed_tablet,
                                                                            fixed_partial_update,
                                                                            fixed_history);
                                       })));
    }

    auto flexible_schema = create_partial_update_schema({.flexible = true});
    auto flexible_tablet = make_mow_tablet(flexible_schema, 21002);
    auto flexible_history_result = write_mow_history(flexible_tablet, flexible_schema, 31002);
    ASSERT_TRUE(flexible_history_result.has_value()) << flexible_history_result.error();
    std::vector<RowsetSharedPtr> flexible_history {flexible_history_result.value()};
    auto flexible_partial_update = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(flexible_partial_update
                        ->init(flexible_tablet->tablet_id(), 1, *flexible_schema,
                               UniqueKeyUpdateModePB::UPDATE_FLEXIBLE_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, {}, false, 0, 0, "UTC", "")
                        .ok());
    for (const bool use_flush_single_block : kFlexiblePartialFlushModes) {
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result = create_flexible_partial_update_block(flexible_schema, segment_id);
            ASSERT_TRUE(block_result.has_value()) << block_result.error();
            blocks.push_back(std::move(block_result).value());
        }
        const auto case_name = fmt::format("flexible_partial_{}",
                                           use_flush_single_block ? "vertical" : "horizontal");
        ASSERT_TRUE(record(flush_twice(case_name, flexible_schema, std::move(blocks),
                                       use_flush_single_block, 0, DataWriteType::TYPE_DIRECT, true,
                                       [this, flexible_tablet, flexible_partial_update,
                                        flexible_history](RowsetWriterContext& context) {
                                           configure_partial_update_context(
                                                   context, flexible_tablet,
                                                   flexible_partial_update, flexible_history);
                                       })));
    }

    auto sequence_fixed_schema =
            create_partial_update_schema({.flexible = false, .with_sequence = true});
    auto sequence_fixed_tablet = make_mow_tablet(sequence_fixed_schema, 21006);
    auto sequence_fixed_history_result =
            write_mow_history(sequence_fixed_tablet, sequence_fixed_schema, 31008);
    ASSERT_TRUE(sequence_fixed_history_result.has_value()) << sequence_fixed_history_result.error();
    std::vector<RowsetSharedPtr> sequence_fixed_history {sequence_fixed_history_result.value()};
    auto run_fixed_sequence_case = [&](std::string_view sequence_case,
                                       const std::set<std::string>& update_columns) {
        auto partial_update = std::make_shared<PartialUpdateInfo>();
        auto status = partial_update->init(
                sequence_fixed_tablet->tablet_id(), 1, *sequence_fixed_schema,
                UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS, PartialUpdateNewRowPolicyPB::APPEND,
                update_columns, false, 0, 0, "UTC", "");
        if (!status.ok()) {
            return testing::AssertionFailure() << status;
        }
        for (const bool use_flush_single_block : {true}) {
            std::vector<Block> blocks;
            for (int segment_id = 0; segment_id < 2; ++segment_id) {
                auto block_result = create_fixed_partial_update_block(sequence_fixed_schema,
                                                                      *partial_update, segment_id);
                if (!block_result.has_value()) {
                    return testing::AssertionFailure() << block_result.error();
                }
                blocks.push_back(std::move(block_result).value());
            }
            const auto case_name = fmt::format("{}_{}", sequence_case,
                                               use_flush_single_block ? "vertical" : "horizontal");
            auto recorded = record(flush_twice(
                    case_name, sequence_fixed_schema, std::move(blocks), use_flush_single_block, 0,
                    DataWriteType::TYPE_DIRECT, true,
                    [this, sequence_fixed_tablet, partial_update,
                     sequence_fixed_history](RowsetWriterContext& context) {
                        configure_partial_update_context(context, sequence_fixed_tablet,
                                                         partial_update, sequence_fixed_history);
                    }));
            if (!recorded) {
                return recorded;
            }
        }
        return testing::AssertionSuccess();
    };
    auto sequence_omitted_columns = wide_key_column_names();
    sequence_omitted_columns.emplace("v1");
    ASSERT_TRUE(
            run_fixed_sequence_case("fixed_partial_without_sequence", sequence_omitted_columns));

    auto sequence_flexible_schema = create_partial_update_schema(
            {.flexible = true, .with_row_store = true, .with_sequence = true});
    auto sequence_flexible_tablet = make_mow_tablet(sequence_flexible_schema, 21007);
    auto sequence_flexible_history_result =
            write_mow_history(sequence_flexible_tablet, sequence_flexible_schema, 31009);
    ASSERT_TRUE(sequence_flexible_history_result.has_value())
            << sequence_flexible_history_result.error();
    std::vector<RowsetSharedPtr> sequence_flexible_history {
            sequence_flexible_history_result.value()};
    auto sequence_flexible_partial_update = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(sequence_flexible_partial_update
                        ->init(sequence_flexible_tablet->tablet_id(), 1, *sequence_flexible_schema,
                               UniqueKeyUpdateModePB::UPDATE_FLEXIBLE_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, {}, false, 0, 0, "UTC", "")
                        .ok());
    for (const bool use_flush_single_block : kFlexiblePartialFlushModes) {
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result =
                    create_flexible_partial_update_block(sequence_flexible_schema, segment_id);
            ASSERT_TRUE(block_result.has_value()) << block_result.error();
            blocks.push_back(std::move(block_result).value());
        }
        const auto case_name = fmt::format("flexible_partial_sequence_row_store_{}",
                                           use_flush_single_block ? "vertical" : "horizontal");
        ASSERT_TRUE(record(
                flush_twice(case_name, sequence_flexible_schema, std::move(blocks),
                            use_flush_single_block, 0, DataWriteType::TYPE_DIRECT, true,
                            [this, sequence_flexible_tablet, sequence_flexible_partial_update,
                             sequence_flexible_history](RowsetWriterContext& context) {
                                configure_partial_update_context(context, sequence_flexible_tablet,
                                                                 sequence_flexible_partial_update,
                                                                 sequence_flexible_history);
                            })));
    }

    auto transform_fixed_schema = create_partial_update_schema({.flexible = false,
                                                                .with_row_store = true,
                                                                .with_variants = true,
                                                                .with_sequence = true});
    auto transform_fixed_tablet = make_mow_tablet(transform_fixed_schema, 21003);
    auto transform_fixed_history_result =
            write_mow_history(transform_fixed_tablet, transform_fixed_schema, 31004);
    ASSERT_TRUE(transform_fixed_history_result.has_value())
            << transform_fixed_history_result.error();
    std::vector<RowsetSharedPtr> transform_fixed_history {transform_fixed_history_result.value()};
    auto transform_fixed_partial_update = std::make_shared<PartialUpdateInfo>();
    auto transform_fixed_update_columns = wide_key_column_names();
    transform_fixed_update_columns.emplace("v1");
    transform_fixed_update_columns.emplace("v_variant_updated");
    transform_fixed_update_columns.emplace(SEQUENCE_COL);
    ASSERT_TRUE(transform_fixed_partial_update
                        ->init(transform_fixed_tablet->tablet_id(), 1, *transform_fixed_schema,
                               UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, transform_fixed_update_columns,
                               false, 0, 0, "UTC", "")
                        .ok());
    for (const bool use_flush_single_block : {true}) {
        std::vector<Block> blocks;
        for (int segment_id = 0; segment_id < 2; ++segment_id) {
            auto block_result = create_fixed_partial_update_block(
                    transform_fixed_schema, *transform_fixed_partial_update, segment_id);
            ASSERT_TRUE(block_result.has_value()) << block_result.error();
            blocks.push_back(std::move(block_result).value());
        }
        const auto case_name = fmt::format("fixed_partial_sequence_variant_row_store_{}",
                                           use_flush_single_block ? "vertical" : "horizontal");
        ASSERT_TRUE(record(
                flush_twice(case_name, transform_fixed_schema, std::move(blocks),
                            use_flush_single_block, 0, DataWriteType::TYPE_DIRECT, true,
                            [this, transform_fixed_tablet, transform_fixed_partial_update,
                             transform_fixed_history](RowsetWriterContext& context) {
                                configure_partial_update_context(context, transform_fixed_tablet,
                                                                 transform_fixed_partial_update,
                                                                 transform_fixed_history);
                            })));
    }

    auto plain_changelog_tablets = create_changelog_tablets(22001, false);
    auto plain_source_tablet = plain_changelog_tablets.source_tablet;
    auto plain_changelog_tablet = plain_changelog_tablets.changelog_tablet;
    ASSERT_NE(plain_source_tablet, nullptr);
    ASSERT_NE(plain_changelog_tablet, nullptr);
    // The chain derives the changelog rows before any writer runs. These baselines
    // came out byte-identical to the ones recorded from the legacy horizontal
    // writer, so they inherit that oracle instead of only pinning today.
    std::vector<Block> plain_changelog_blocks_vertical;
    for (int segment_id = 0; segment_id < 2; ++segment_id) {
        auto block_result =
                create_integer_tablet_block(plain_source_tablet->tablet_schema(), segment_id);
        ASSERT_TRUE(block_result.has_value()) << block_result.error();
        plain_changelog_blocks_vertical.push_back(std::move(block_result).value());
    }
    ASSERT_TRUE(record(flush_twice(
            "plain_changelog_vertical", plain_changelog_tablet->tablet_schema(),
            std::move(plain_changelog_blocks_vertical), true, 0, DataWriteType::TYPE_DIRECT, false,
            [this, plain_source_tablet, plain_changelog_tablet](RowsetWriterContext& context) {
                configure_changelog_context(context, plain_source_tablet, plain_changelog_tablet);
            })));

    auto mow_changelog_tablets = create_changelog_tablets(22002, true);
    auto mow_source_tablet = mow_changelog_tablets.source_tablet;
    auto mow_changelog_tablet = mow_changelog_tablets.changelog_tablet;
    ASSERT_NE(mow_source_tablet, nullptr);
    ASSERT_NE(mow_changelog_tablet, nullptr);
    std::vector<Block> plain_mow_changelog_blocks;
    for (int segment_id = 0; segment_id < 2; ++segment_id) {
        auto block_result =
                create_integer_tablet_block(mow_source_tablet->tablet_schema(), segment_id);
        ASSERT_TRUE(block_result.has_value()) << block_result.error();
        plain_mow_changelog_blocks.push_back(std::move(block_result).value());
    }
    ASSERT_TRUE(record(flush_twice(
            "plain_mow_changelog_vertical", mow_changelog_tablet->tablet_schema(),
            std::move(plain_mow_changelog_blocks), true, 0, DataWriteType::TYPE_DIRECT, false,
            [this, mow_source_tablet, mow_changelog_tablet](RowsetWriterContext& context) {
                configure_changelog_context(context, mow_source_tablet, mow_changelog_tablet);
            })));
    auto changelog_history_result =
            write_mow_history(mow_source_tablet, mow_source_tablet->tablet_schema(), 31003);
    ASSERT_TRUE(changelog_history_result.has_value()) << changelog_history_result.error();
    std::vector<RowsetSharedPtr> changelog_history {changelog_history_result.value()};
    auto changelog_partial_update = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(changelog_partial_update
                        ->init(mow_source_tablet->tablet_id(), 1,
                               *mow_source_tablet->tablet_schema(),
                               UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, {"k1", "v1"}, false, 0, 0,
                               "UTC", "")
                        .ok());
    std::vector<Block> mow_changelog_blocks_vertical;
    for (int segment_id = 0; segment_id < 2; ++segment_id) {
        auto block_result = create_changelog_partial_update_block(
                mow_source_tablet->tablet_schema(), *changelog_partial_update, segment_id);
        ASSERT_TRUE(block_result.has_value()) << block_result.error();
        mow_changelog_blocks_vertical.push_back(std::move(block_result).value());
    }
    ASSERT_TRUE(record(flush_twice(
            "mow_changelog_vertical", mow_changelog_tablet->tablet_schema(),
            std::move(mow_changelog_blocks_vertical), true, 0, DataWriteType::TYPE_DIRECT, false,
            [this, mow_source_tablet, mow_changelog_tablet, changelog_partial_update,
             changelog_history](RowsetWriterContext& context) {
                configure_changelog_context(context, mow_source_tablet, mow_changelog_tablet,
                                            changelog_partial_update, changelog_history);
            })));
    for (uint32_t segment_id = 0; segment_id < 2; ++segment_id) {
        const auto status = verify_changelog_partial_update_segment(
                mow_changelog_tablet, "mow_changelog_vertical", segment_id);
        ASSERT_TRUE(status.ok()) << status;
    }

    auto sequence_changelog_tablets = create_changelog_tablets(22004, true, false, true);
    auto sequence_source_tablet = sequence_changelog_tablets.source_tablet;
    auto sequence_changelog_tablet = sequence_changelog_tablets.changelog_tablet;
    ASSERT_NE(sequence_source_tablet, nullptr);
    ASSERT_NE(sequence_changelog_tablet, nullptr);
    auto sequence_changelog_history_result = write_mow_history(
            sequence_source_tablet, sequence_source_tablet->tablet_schema(), 31010);
    ASSERT_TRUE(sequence_changelog_history_result.has_value())
            << sequence_changelog_history_result.error();
    std::vector<RowsetSharedPtr> sequence_changelog_history {
            sequence_changelog_history_result.value()};
    auto sequence_changelog_partial_update = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(sequence_changelog_partial_update
                        ->init(sequence_source_tablet->tablet_id(), 1,
                               *sequence_source_tablet->tablet_schema(),
                               UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND,
                               {"k1", "v1", std::string(SEQUENCE_COL)}, false, 0, 0, "UTC", "")
                        .ok());
    std::vector<Block> sequence_changelog_blocks;
    for (int segment_id = 0; segment_id < 2; ++segment_id) {
        auto block_result = create_changelog_partial_update_block(
                sequence_source_tablet->tablet_schema(), *sequence_changelog_partial_update,
                segment_id, /*stale_first_existing_sequence=*/true);
        ASSERT_TRUE(block_result.has_value()) << block_result.error();
        sequence_changelog_blocks.push_back(std::move(block_result).value());
    }
    std::vector<std::pair<bool, int>> sequence_lookup_results;
    {
        auto* sync_point = SyncPoint::get_instance();
        const bool sync_point_was_enabled = sync_point->get_enable();
        sync_point->enable_processing();
        Defer restore_sync_point {[sync_point, sync_point_was_enabled] {
            if (!sync_point_was_enabled) {
                sync_point->disable_processing();
            }
        }};
        SyncPoint::CallbackGuard lookup_guard;
        sync_point->set_call_back(
                "BaseTablet::lookup_row_key:found",
                [sequence_source_tablet, sequence_changelog_history,
                 &sequence_lookup_results](auto&& args) {
                    auto* tablet = try_any_cast<BaseTablet*>(args[0]);
                    auto* rowset = try_any_cast<Rowset*>(args[1]);
                    if (tablet != sequence_source_tablet.get() ||
                        rowset != sequence_changelog_history.front().get()) {
                        return;
                    }
                    sequence_lookup_results.emplace_back(try_any_cast<bool>(args[2]),
                                                         try_any_cast<int>(args[3]));
                },
                &lookup_guard);
        ASSERT_TRUE(record(flush_twice(
                "mow_sequence_changelog_vertical", sequence_changelog_tablet->tablet_schema(),
                std::move(sequence_changelog_blocks), true, 0, DataWriteType::TYPE_DIRECT, false,
                [this, sequence_source_tablet, sequence_changelog_tablet,
                 sequence_changelog_partial_update,
                 sequence_changelog_history](RowsetWriterContext& context) {
                    configure_changelog_context(
                            context, sequence_source_tablet, sequence_changelog_tablet,
                            sequence_changelog_partial_update, sequence_changelog_history);
                })));
    }
    ASSERT_EQ(sequence_lookup_results.size(), 8);
    constexpr std::array expected_sequence_lookup_statuses {
            ErrorCode::KEY_ALREADY_EXISTS, ErrorCode::OK,
            ErrorCode::KEY_ALREADY_EXISTS, ErrorCode::OK,
            ErrorCode::KEY_ALREADY_EXISTS, ErrorCode::OK,
            ErrorCode::KEY_ALREADY_EXISTS, ErrorCode::OK,
    };
    for (size_t index = 0; index < sequence_lookup_results.size(); ++index) {
        EXPECT_TRUE(sequence_lookup_results[index].first);
        EXPECT_EQ(sequence_lookup_results[index].second, expected_sequence_lookup_statuses[index]);
    }
    for (uint32_t segment_id = 0; segment_id < 2; ++segment_id) {
        const auto status = verify_changelog_partial_update_segment(
                sequence_changelog_tablet, "mow_sequence_changelog_vertical", segment_id);
        ASSERT_TRUE(status.ok()) << status;
    }

    auto before_changelog_tablets = create_changelog_tablets(22003, true, true);
    auto before_source_tablet = before_changelog_tablets.source_tablet;
    auto before_changelog_tablet = before_changelog_tablets.changelog_tablet;
    ASSERT_NE(before_source_tablet, nullptr);
    ASSERT_NE(before_changelog_tablet, nullptr);
    auto before_changelog_history_result =
            write_mow_history(before_source_tablet, before_source_tablet->tablet_schema(), 31006);
    ASSERT_TRUE(before_changelog_history_result.has_value())
            << before_changelog_history_result.error();
    std::vector<RowsetSharedPtr> before_changelog_history {before_changelog_history_result.value()};
    auto before_upsert_info = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(before_upsert_info
                        ->init(before_source_tablet->tablet_id(), 1,
                               *before_source_tablet->tablet_schema(),
                               UniqueKeyUpdateModePB::UPSERT, PartialUpdateNewRowPolicyPB::APPEND,
                               {}, false, 0, 0, "UTC", "")
                        .ok());
    // The BEFORE columns are the one group the derive builds itself instead of
    // handing through as COW pointers.
    std::vector<Block> before_changelog_blocks_vertical;
    for (int segment_id = 0; segment_id < 2; ++segment_id) {
        auto block_result =
                create_integer_tablet_block(before_source_tablet->tablet_schema(), segment_id,
                                            {.include_existing_key_delete = true});
        ASSERT_TRUE(block_result.has_value()) << block_result.error();
        before_changelog_blocks_vertical.push_back(std::move(block_result).value());
    }
    auto before_vertical_result = flush_twice(
            "mow_changelog_before_vertical", before_changelog_tablet->tablet_schema(),
            before_changelog_blocks_vertical, true, 0, DataWriteType::TYPE_DIRECT, false,
            [this, before_source_tablet, before_changelog_tablet, before_upsert_info,
             before_changelog_history](RowsetWriterContext& context) {
                configure_changelog_context(context, before_source_tablet, before_changelog_tablet,
                                            before_upsert_info, before_changelog_history, true);
            });
    ASSERT_TRUE(before_vertical_result.has_value()) << before_vertical_result.error();
    for (uint32_t segment_id = 0; segment_id < 2; ++segment_id) {
        const auto status =
                verify_changelog_before_segment(before_changelog_tablet, segment_id,
                                                {.case_name = "mow_changelog_before_vertical"});
        ASSERT_TRUE(status.ok()) << status;
    }

    std::vector<Block> compacted_changelog_blocks;
    for (int segment_id = 0; segment_id < 2; ++segment_id) {
        auto block_result =
                create_integer_tablet_block(plain_changelog_tablet->tablet_schema(), segment_id,
                                            {.include_changelog_columns = true});
        ASSERT_TRUE(block_result.has_value()) << block_result.error();
        compacted_changelog_blocks.push_back(std::move(block_result).value());
    }
    ASSERT_TRUE(record(flush_twice(
            "compacted_changelog_vertical", plain_changelog_tablet->tablet_schema(),
            std::move(compacted_changelog_blocks), true, 0, DataWriteType::TYPE_COMPACTION, false,
            [this, plain_source_tablet, plain_changelog_tablet](RowsetWriterContext& context) {
                configure_changelog_context(context, plain_source_tablet, plain_changelog_tablet);
            })));
}

[[maybe_unused]] testing::Environment* const kGoldenCoverageEnvironment =
        testing::AddGlobalTestEnvironment(new GoldenCoverageEnvironment);

} // namespace
} // namespace doris
