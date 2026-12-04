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

#include "format_v2/table/paimon_rust_table_reader.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "cctz/time_zone.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "format_v2/column_data.h"
#include "format_v2/table/paimon_rust_predicate_converter.h"
#include "gen_cpp/PlanNodes_types.h"
#include "io/io_common.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/url_coding.h"

namespace doris::format::paimon {
namespace {

ColumnDefinition make_column(const std::string& name, const DataTypePtr& type,
                             bool is_partition_key = false) {
    ColumnDefinition column;
    column.name = name;
    column.type = type->is_nullable() ? type : make_nullable(type);
    column.is_partition_key = is_partition_key;
    return column;
}

TFileRangeDesc make_rust_range() {
    TFileRangeDesc range;
    TTableFormatFileDesc table_format_params;
    table_format_params.__set_table_format_type("paimon");
    TPaimonFileDesc paimon_params;
    paimon_params.__set_reader_type(TPaimonReaderType::PAIMON_RUST);
    std::string encoded;
    base64_encode("dummy-split-bytes", &encoded);
    paimon_params.__set_paimon_split(encoded);
    table_format_params.__set_paimon_params(paimon_params);
    range.__set_table_format_params(table_format_params);
    return range;
}

TPaimonTableDesc make_table_descriptor() {
    TPaimonTableDesc descriptor;
    descriptor.__set_table_path("/paimon/warehouse/db.db/t");
    descriptor.__set_schema_json("{}");
    descriptor.__set_database_name("db");
    descriptor.__set_table_name("t");
    descriptor.__set_branch("main");
    descriptor.__set_storage_options({});
    return descriptor;
}

void load_wide_fixture(SplitReadOptions* options, TFileScanRangeParams* scan_params) {
    const auto fixture = std::filesystem::path("be/test/exec/test_data/paimon_rust_batch_size");
    const auto read_file = [](const std::filesystem::path& path) {
        std::ifstream input(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    };
    auto split = read_file(fixture / "split.bin");
    const auto placeholder = split.find("__BUCKET__");
    ASSERT_NE(placeholder, std::string::npos);
    ASSERT_GE(placeholder, 2);
    const auto bucket = std::filesystem::canonical(fixture / "bucket-0").string();
    ASSERT_LT(bucket.size(), 65536);
    // The Java DataSplit fixture uses a neutral bucket path, encoded with writeUTF.
    const std::string length = {static_cast<char>(bucket.size() >> 8),
                                static_cast<char>(bucket.size() & 0xff)};
    split.replace(placeholder - 2, 2 + std::string("__BUCKET__").size(), length + bucket);
    std::string encoded;
    base64_encode(split, &encoded);
    options->current_range = make_rust_range();
    options->current_split_format = FileFormat::JNI;
    options->all_runtime_filters_applied = true;
    auto& params = options->current_range.table_format_params.paimon_params;
    scan_params->paimon_table_desc.__set_table_path(std::filesystem::canonical(fixture).string());
    scan_params->paimon_table_desc.__set_schema_json(read_file(fixture / "schema/schema-0"));
    params.__set_paimon_split(encoded);
}

} // namespace

class PaimonRustTableReaderTest : public testing::Test {
protected:
    void SetUp() override {
        _scan_params.__set_paimon_table_desc(make_table_descriptor());
        _query_options.__set_batch_size(3);
        _runtime_state = RuntimeState::create_unique(_query_options, _query_globals);
        _runtime_state->set_query_mem_tracker(MemTrackerLimiter::create_shared(
                MemTrackerLimiter::Type::QUERY, "paimon-rust-reader-test"));
    }

    Status init_reader_with_count(PaimonRustTableReader* reader,
                                  std::vector<GlobalIndex> count_columns) {
        return reader->init({.projected_columns = {_projected_column},
                             .conjuncts = {},
                             .format = FileFormat::JNI,
                             .scan_params = &_scan_params,
                             .io_ctx = nullptr,
                             .runtime_state = _runtime_state.get(),
                             .scanner_profile = nullptr,
                             .push_down_agg_type = TPushAggOp::type::COUNT,
                             .push_down_count_columns = std::move(count_columns)});
    }

    TFileScanRangeParams _scan_params;
    Status init_wide_reader(PaimonRustTableReader* reader, RuntimeProfile* profile,
                            std::shared_ptr<io::IOContext> io_ctx = nullptr) {
        return reader->init(
                {.projected_columns = {_projected_column,
                                       make_column("v", std::make_shared<DataTypeString>())},
                 .conjuncts = {},
                 .format = FileFormat::JNI,
                 .scan_params = &_scan_params,
                 .io_ctx = std::move(io_ctx),
                 .runtime_state = _runtime_state.get(),
                 .scanner_profile = profile});
    }

    Block wide_block() {
        auto value_type = make_nullable(std::make_shared<DataTypeString>());
        return Block({ColumnWithTypeAndName(_projected_column.type->create_column(),
                                            _projected_column.type, "k"),
                      ColumnWithTypeAndName(value_type->create_column(), value_type, "v")});
    }

    TQueryOptions _query_options;
    TQueryGlobals _query_globals;
    std::unique_ptr<RuntimeState> _runtime_state;
    ColumnDefinition _projected_column = make_column("k", std::make_shared<DataTypeInt32>());
};

TEST_F(PaimonRustTableReaderTest, ValidatesRustSplit) {
    PaimonRustTableReader reader;
    // This helper bypasses NativeTableReader::init, which normally assigns _scan_params.
    // Explicitly supply the missing-descriptor case instead of reading an uninitialized pointer.
    reader.TEST_set_scan_params(nullptr);

    // Missing paimon_split.
    auto range = make_rust_range();
    range.table_format_params.paimon_params.__isset.paimon_split = false;
    auto status = reader.TEST_validate_rust_split(range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("missing paimon_split"), std::string::npos) << status;

    // The table is a scan-level descriptor; old per-split metadata is insufficient.
    range = make_rust_range();
    EXPECT_FALSE(reader.TEST_validate_rust_split(range).ok());
    reader.TEST_set_scan_params(&_scan_params);
    _scan_params.__isset.paimon_table_desc = false;
    status = reader.TEST_validate_rust_split(range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("missing scan-level paimon_table_desc"), std::string::npos);
    _scan_params.__isset.paimon_table_desc = true;

    auto& descriptor = _scan_params.paimon_table_desc;
    // Reject missing or empty fields before crossing the FFI boundary.
    for (const auto field : {"table_path", "schema_json", "database_name", "table_name", "branch",
                             "storage_options"}) {
        descriptor = make_table_descriptor();
        const std::string name(field);
        if (name == "table_path") {
            descriptor.__isset.table_path = false;
        } else if (name == "schema_json") {
            descriptor.__set_schema_json("");
        } else if (name == "database_name") {
            descriptor.__isset.database_name = false;
        } else if (name == "table_name") {
            descriptor.__set_table_name("");
        } else if (name == "branch") {
            descriptor.__isset.branch = false;
        } else {
            descriptor.__isset.storage_options = false;
        }
        status = reader.TEST_validate_rust_split(range);
        EXPECT_FALSE(status.ok()) << name;
        EXPECT_NE(status.to_string().find("missing " + name), std::string::npos) << status;
    }
    descriptor = make_table_descriptor();

    // A mismatched reader_type is a protocol error.
    range = make_rust_range();
    range.table_format_params.paimon_params.__set_reader_type(TPaimonReaderType::PAIMON_JNI);
    status = reader.TEST_validate_rust_split(range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("invalid reader_type"), std::string::npos) << status;

    // A complete range validates cleanly.
    EXPECT_TRUE(reader.TEST_validate_rust_split(make_rust_range()).ok());
}

TEST_F(PaimonRustTableReaderTest, AdaptiveBatchSizeBoundsWideStringReads) {
    SplitReadOptions options;
    ASSERT_NO_FATAL_FAILURE(load_wide_fixture(&options, &_scan_params));

    const auto value_column = make_column("v", std::make_shared<DataTypeString>());
    PaimonRustTableReader reader;
    ASSERT_TRUE(reader.init({.projected_columns = {_projected_column, value_column},
                             .conjuncts = {},
                             .format = FileFormat::JNI,
                             .scan_params = &_scan_params,
                             .io_ctx = nullptr,
                             .runtime_state = _runtime_state.get(),
                             .scanner_profile = nullptr})
                        .ok());
    // Doris blocks must follow the latest cap, including while the Rust stream remains open.
    for (const size_t requested : {0, 32, 7}) {
        if (requested != 0) {
            reader.set_batch_size(requested);
        }
        size_t expected = requested == 0 ? 3 : requested;
        bool resized_active_reader = false;
        auto status = reader.prepare_split(options);
        ASSERT_TRUE(status.ok()) << status;
        Block block({ColumnWithTypeAndName(_projected_column.type->create_column(),
                                           _projected_column.type, "k"),
                     ColumnWithTypeAndName(value_column.type->create_column(), value_column.type,
                                           "v")});
        size_t total = 0;
        bool eos = false;
        while (!eos) {
            status = reader.get_block(&block, &eos);
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_LE(block.rows(), expected);
            const auto& keys = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
            const auto& values =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
            for (size_t row = 0; row < block.rows(); ++row) {
                ASSERT_FALSE(keys.is_null_at(row));
                ASSERT_FALSE(values.is_null_at(row));
                EXPECT_EQ(keys.get_nested_column().get_int(row), total + row);
                EXPECT_EQ(values.get_nested_column().get_data_at(row).to_string(),
                          std::string(128 * 1024, 'x'));
            }
            total += block.rows();
            if (requested == 32 && !resized_active_reader && block.rows() > 0) {
                reader.set_batch_size(7);
                expected = 7;
                resized_active_reader = true;
            }
        }
        EXPECT_EQ(total, 65);
        if (requested == 32) {
            EXPECT_TRUE(resized_active_reader);
        }
        ASSERT_TRUE(reader.abort_split().ok());
    }
    ASSERT_TRUE(reader.close().ok());
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): keep one reader's abort/reopen lifecycle together.
TEST_F(PaimonRustTableReaderTest, FailedOpenAndPartialBatchAbortDoNotContaminateTheNextSplit) {
    const auto fixture = std::filesystem::path("be/test/exec/test_data/paimon_rust_batch_size");
    const auto read_file = [](const std::filesystem::path& path) {
        std::ifstream input(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    };
    auto split = read_file(fixture / "split.bin");
    const auto placeholder = split.find("__BUCKET__");
    ASSERT_NE(placeholder, std::string::npos);
    ASSERT_GE(placeholder, 2);
    const auto bucket = std::filesystem::canonical(fixture / "bucket-0").string();
    ASSERT_LT(bucket.size(), 65536);
    const std::string length = {static_cast<char>(bucket.size() >> 8),
                                static_cast<char>(bucket.size() & 0xff)};
    split.replace(placeholder - 2, 2 + std::string("__BUCKET__").size(), length + bucket);
    std::string encoded;
    base64_encode(split, &encoded);
    _scan_params.paimon_table_desc.__set_table_path(std::filesystem::canonical(fixture).string());
    _scan_params.paimon_table_desc.__set_schema_json(read_file(fixture / "schema/schema-0"));

    PaimonRustTableReader reader;
    ASSERT_TRUE(reader.init({.projected_columns = {_projected_column},
                             .conjuncts = {},
                             .format = FileFormat::JNI,
                             .scan_params = &_scan_params,
                             .io_ctx = nullptr,
                             .runtime_state = _runtime_state.get(),
                             .scanner_profile = nullptr})
                        .ok());
    SplitReadOptions options;
    options.current_range = make_rust_range();
    options.current_split_format = FileFormat::JNI;
    options.all_runtime_filters_applied = true;
    ASSERT_FALSE(reader.prepare_split(options).ok());
    ASSERT_TRUE(reader.abort_split().ok());
    options.current_range.table_format_params.paimon_params.__set_paimon_split(encoded);
    ASSERT_TRUE(reader.prepare_split(options).ok());
    // The stream was opened with three rows per batch. Consume only one so abort
    // must release an imported batch whose unread rows belong to the old split.
    reader.set_batch_size(1);
    Block block({ColumnWithTypeAndName(_projected_column.type->create_column(),
                                       _projected_column.type, "k")});
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_EQ(block.rows(), 1);
    ASSERT_FALSE(eos);
    ASSERT_NE(reader._pending_record_batch, nullptr);
    ASSERT_EQ(reader._pending_record_batch_offset, 1);
    ASSERT_TRUE(reader.abort_split().ok());
    ASSERT_EQ(reader._pending_record_batch, nullptr);
    ASSERT_EQ(reader._pending_record_batch_offset, 0);
    ASSERT_TRUE(reader.abort_split().ok());

    reader.set_batch_size(7);
    ASSERT_TRUE(reader.prepare_split(options).ok());
    size_t total = 0;
    eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        ASSERT_LE(block.rows(), 7);
        const auto& keys = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            ASSERT_FALSE(keys.is_null_at(row));
            EXPECT_EQ(keys.get_nested_column().get_int(row), total + row);
        }
        total += block.rows();
    }
    EXPECT_EQ(total, 65);
    ASSERT_TRUE(reader.close().ok());
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(PaimonRustTableReaderTest, ValidatesVectorSplit) {
    PaimonRustTableReader reader;
    reader.TEST_set_scan_params(&_scan_params);

    auto make_vector_range = [] {
        // Vector mode: paimon_split is deliberately an empty string (FE avoids
        // serializing the same DataSplit twice) and the payload is the serialized
        // BucketVectorSearchSplit.
        auto range = make_rust_range();
        range.table_format_params.paimon_params.__set_paimon_split("");
        TPaimonVectorPayload payload;
        payload.__set_payload_type(TPaimonVectorPayloadType::BUCKET_SPLIT_BYTES);
        payload.__set_bytes("PKVSPLIT-dummy");
        range.table_format_params.paimon_params.__set_vector_payload(payload);
        return range;
    };

    // Missing vector_payload: a protocol error, not a fall-through to the empty
    // paimon_split check (whose error text would point the reader at the wrong field).
    auto range = make_vector_range();
    range.table_format_params.paimon_params.__isset.vector_payload = false;
    auto status = reader.TEST_validate_rust_split(range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("missing vector_payload"), std::string::npos) << status;

    // Missing optional payload members must fail before opening the Rust reader.
    range = make_vector_range();
    range.table_format_params.paimon_params.vector_payload.__isset.payload_type = false;
    status = reader.TEST_validate_rust_split(range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("missing payload_type"), std::string::npos) << status;

    range = make_vector_range();
    range.table_format_params.paimon_params.vector_payload.__isset.bytes = false;
    status = reader.TEST_validate_rust_split(range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("missing or empty bytes"), std::string::npos) << status;

    // Empty payload bytes are equally a protocol error.
    range = make_vector_range();
    range.table_format_params.paimon_params.vector_payload.bytes.clear();
    status = reader.TEST_validate_rust_split(range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("missing or empty bytes"), std::string::npos) << status;

    // A complete vector range validates cleanly -- including the empty paimon_split,
    // which the normal path would reject.
    EXPECT_TRUE(reader.TEST_validate_rust_split(make_vector_range()).ok());
}

TEST_F(PaimonRustTableReaderTest, OrdinaryScanKeepsSyntheticDistanceNamedColumn) {
    // __paimon_search_score_to_dis is also a legal Paimon user column name. The
    // synthetic-distance exclusion must therefore apply ONLY to a real vector
    // split: an ordinary rust scan of `SELECT id, __paimon_search_score_to_dis`
    // over a table that really has such a column must keep reading it (skipping
    // it would drop the column from the read projection and fill NULLs through
    // _fill_non_arrow_columns).
    PaimonRustTableReader reader;
    // Projection construction consults scan_params to distinguish SQL and TVF
    // distances. Follow the production lifecycle so that pointer is initialized.
    ASSERT_TRUE(
            reader.init({.projected_columns = {make_column("id", std::make_shared<DataTypeInt32>()),
                                               make_column(kPaimonSearchDistanceColumn,
                                                           std::make_shared<DataTypeString>())},
                         .conjuncts = {},
                         .format = FileFormat::JNI,
                         .scan_params = nullptr,
                         .io_ctx = nullptr,
                         .runtime_state = _runtime_state.get(),
                         .scanner_profile = nullptr})
                    .ok());

    // Ordinary split: the same-named real column rides in the projection.
    TFileRangeDesc ordinary = make_rust_range();
    auto ordinaryColumns = reader.TEST_build_read_columns(ordinary);
    ASSERT_EQ(2u, ordinaryColumns.size());
    EXPECT_EQ("id", ordinaryColumns[0]);
    EXPECT_EQ(kPaimonSearchDistanceColumn, ordinaryColumns[1]);

    // Vector split (empty paimon_split + vector_payload): the synthetic slot is
    // reader-produced by paimon-rust itself, so it must NOT be requested.
    TFileRangeDesc vectorRange = make_rust_range();
    vectorRange.table_format_params.paimon_params.__set_paimon_split("");
    TPaimonVectorPayload payload;
    payload.__set_payload_type(TPaimonVectorPayloadType::BUCKET_SPLIT_BYTES);
    payload.__set_bytes("PKVSPLIT-dummy");
    vectorRange.table_format_params.paimon_params.__set_vector_payload(payload);
    auto vectorColumns = reader.TEST_build_read_columns(vectorRange);
    ASSERT_EQ(1u, vectorColumns.size());
    EXPECT_EQ("id", vectorColumns[0]);
}

// ---------------------------------------------------------------- score -> distance
//
// paimon-rust encodes the distance as a score per metric (see
// convert_distance_to_score in crates/paimon/src/lumina/reader.rs); the reader has
// to undo exactly that so the column means what the Doris function returns. For l2
// the score is 1/(1 + SQUARED distance), hence sqrt(1/score - 1). The reference
// points below are exact in binary floating point.

using ScoreTransform = PaimonRustTableReader::ScoreTransform;
static constexpr auto L2 = ScoreTransform::L2;
static constexpr auto INNER_PRODUCT = ScoreTransform::InnerProduct;

// A one-column block holding `scores` in a (possibly nullable) FLOAT column,
// standing in for what the arrow fill loop leaves in the distance column.
static Block _score_block(const std::vector<float>& scores, bool nullable) {
    DataTypePtr type = std::make_shared<DataTypeFloat32>();
    if (nullable) {
        type = std::make_shared<DataTypeNullable>(type);
    }
    MutableColumnPtr column = type->create_column();
    for (float score : scores) {
        column->insert_data(reinterpret_cast<const char*>(&score), sizeof(float));
    }
    Block block;
    block.insert(ColumnWithTypeAndName(std::move(column), type, kPaimonSearchDistanceColumn));
    return block;
}

// The float at `row` of the block's only column, whether nullable or not.
static float _score_at(const Block& block, size_t row) {
    const auto& column = block.get_by_position(0).column;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(column.get())) {
        return assert_cast<const ColumnFloat32&>(nullable->get_nested_column()).get_data()[row];
    }
    return assert_cast<const ColumnFloat32&>(*column).get_data()[row];
}

TEST_F(PaimonRustTableReaderTest, ConvertScoreToDistanceL2) {
    // score 1.0 -> squared 0 -> distance 0 (an exact hit)
    // score 0.5 -> squared 1 -> distance 1
    // score 0.2 -> squared 4 -> distance 2
    //
    // Keep the score == 1.0 row: it is the legal boundary, sitting immediately next
    // to the score > 1 corruption case below, and 1/1 - 1 is exactly 0 in floating
    // point. A guard phrased as "sqrt(radicand) if radicand > 0, else sentinel"
    // passes every other case here while misreporting exact hits as corrupt.
    Block block = _score_block({1.0F, 0.5F, 0.2F}, /*nullable=*/false);
    PaimonRustTableReader::_convert_score_to_distance(&block, 0, 0, 3, L2);

    EXPECT_FLOAT_EQ(0.0F, _score_at(block, 0));
    EXPECT_FLOAT_EQ(1.0F, _score_at(block, 1));
    EXPECT_FLOAT_EQ(2.0F, _score_at(block, 2));
}

TEST_F(PaimonRustTableReaderTest, ConvertScoreToDistanceClampsCatastrophicCancellation) {
    // The lumina kernel computes squared L2 as ||a||^2 + ||b||^2 - 2<a,b>, which can
    // yield a small negative residual when a ~= b, i.e. score slightly ABOVE 1. That
    // is a near-exact hit, not corruption: it clamps to distance 0. Only a score past
    // kScoreAboveOneTolerance maps to kCorruptScoreDistance.
    Block block = _score_block({1.0F + 1e-4F, 1.0F + 5e-2F}, /*nullable=*/false);
    PaimonRustTableReader::_convert_score_to_distance(&block, 0, 0, 2, L2);

    EXPECT_FLOAT_EQ(0.0F, _score_at(block, 0));
    EXPECT_FLOAT_EQ(PaimonRustTableReader::kCorruptScoreDistance, _score_at(block, 1));
}

TEST_F(PaimonRustTableReaderTest, ConvertScoreToDistanceSkipsRowsBeforeOffset) {
    // Block columns are append-only and a block is reused across get_block calls
    // when a batch is fully filtered out, so rows converted by an earlier call must
    // be left alone. Here rows 0-1 already hold distances; only the two raw scores
    // appended after them may be touched.
    Block block = _score_block({0.0F, 2.0F, 0.5F, 0.2F}, /*nullable=*/false);
    PaimonRustTableReader::_convert_score_to_distance(&block, 0, /*row_offset=*/2,
                                                      /*num_rows=*/2, L2);

    // Untouched: converting again would turn distance 2.0 into sqrt(1/2 - 1) garbage.
    EXPECT_FLOAT_EQ(0.0F, _score_at(block, 0));
    EXPECT_FLOAT_EQ(2.0F, _score_at(block, 1));
    // Converted.
    EXPECT_FLOAT_EQ(1.0F, _score_at(block, 2));
    EXPECT_FLOAT_EQ(2.0F, _score_at(block, 3));
}

TEST_F(PaimonRustTableReaderTest, ConvertScoreToDistanceNullable) {
    // FE declares the score column non-nullable, but the slot decides the actual
    // block column, so the nullable shape must work too: null rows stay null and
    // their payload is not read.
    Block block = _score_block({0.5F, 0.0F, 0.2F}, /*nullable=*/true);
    auto nullable = IColumn::mutate(std::move(block.get_by_position(0).column));
    assert_cast<ColumnNullable*>(nullable.get())->get_null_map_data()[1] = 1;
    block.get_by_position(0).column = std::move(nullable);

    PaimonRustTableReader::_convert_score_to_distance(&block, 0, 0, 3, L2);

    EXPECT_FLOAT_EQ(1.0F, _score_at(block, 0));
    EXPECT_FLOAT_EQ(2.0F, _score_at(block, 2));
    const auto* null_column =
            check_and_get_column<ColumnNullable>(block.get_by_position(0).column.get());
    ASSERT_NE(null_column, nullptr);
    EXPECT_EQ(1, null_column->get_null_map_data()[1]);
}

TEST_F(PaimonRustTableReaderTest, ConvertScoreToDistanceFlagsOutOfRangeScores) {
    // A well-formed index keeps d >= 0 and score in (0, 1], but the distances
    // come out of the closed-source lumina kernel unclamped, and a score of
    // exactly 0 is also REACHABLE from a genuine huge distance: the exact
    // fallback (vector-index.search-mode=full) computes squared L2 in f32, so
    // norms above ~1.8e19 overflow to +inf and 1/(1+d^2) rounds to 0. Every
    // out-of-range case maps to kCorruptScoreDistance (+inf): it sorts LAST in
    // an ASC Top-N, so it can never displace a valid closer row, and it cannot
    // invert the coordinator's final ordering the way a negative sentinel
    // (row 0 beating real finite distances) did.
    Block block = _score_block({0.0F, -1.0F, 1.5F, 0.5F}, /*nullable=*/false);
    PaimonRustTableReader::_convert_score_to_distance(&block, 0, 0, 4, L2);

    EXPECT_FLOAT_EQ(PaimonRustTableReader::kCorruptScoreDistance, _score_at(block, 0));
    EXPECT_FLOAT_EQ(PaimonRustTableReader::kCorruptScoreDistance, _score_at(block, 1));
    EXPECT_FLOAT_EQ(PaimonRustTableReader::kCorruptScoreDistance, _score_at(block, 2));
    // A legal score between the corrupt rows still converts exactly.
    EXPECT_FLOAT_EQ(1.0F, _score_at(block, 3));
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_TRUE(std::isinf(_score_at(block, i))) << "row " << i;
    }
}

TEST_F(PaimonRustTableReaderTest, ConvertScoreToDistanceEmptyBatch) {
    // An empty batch must be a no-op rather than an out-of-range write.
    Block block = _score_block({0.5F}, /*nullable=*/false);
    PaimonRustTableReader::_convert_score_to_distance(&block, 0, /*row_offset=*/1,
                                                      /*num_rows=*/0, L2);
    EXPECT_FLOAT_EQ(0.5F, _score_at(block, 0));
}

TEST_F(PaimonRustTableReaderTest, ConvertScoreToDistanceInnerProductIsIdentity) {
    // For inner_product the score IS the value the Doris function returns, so every
    // row must survive untouched -- including negative and out-of-(0,1] values, which
    // are legal here (an inner product is unbounded) and must NOT be mistaken for
    // the out-of-range l2 scores that get a corruption sentinel.
    Block block = _score_block({0.5F, 0.0F, -3.25F, 42.0F}, /*nullable=*/false);
    PaimonRustTableReader::_convert_score_to_distance(&block, 0, 0, 4, INNER_PRODUCT);

    EXPECT_FLOAT_EQ(0.5F, _score_at(block, 0));
    EXPECT_FLOAT_EQ(0.0F, _score_at(block, 1));
    EXPECT_FLOAT_EQ(-3.25F, _score_at(block, 2));
    EXPECT_FLOAT_EQ(42.0F, _score_at(block, 3));
}

// ---------------------------------------------------------------- metric parsing

TEST_F(PaimonRustTableReaderTest, TvfDistancesPreserveLanceMetricContract) {
    for (bool nullable : {false, true}) {
        auto l2 = _score_block({1.0F, 0.2F, 0.1F}, nullable);
        ScoreTransform transform;
        ASSERT_TRUE(
                PaimonRustTableReader::parse_score_transform(TVectorMetric::L2, &transform, true)
                        .ok());
        PaimonRustTableReader::_convert_score_to_distance(&l2, 0, 0, 3, transform);
        EXPECT_FLOAT_EQ(0.0F, _score_at(l2, 0));
        EXPECT_FLOAT_EQ(4.0F, _score_at(l2, 1));
        EXPECT_FLOAT_EQ(9.0F, _score_at(l2, 2));
        auto dot = _score_block({-2.0F, 0.0F, 3.0F}, nullable);
        ASSERT_TRUE(PaimonRustTableReader::parse_score_transform(TVectorMetric::DOT_PRODUCT,
                                                                 &transform, true)
                            .ok());
        PaimonRustTableReader::_convert_score_to_distance(&dot, 0, 1, 2, transform);
        EXPECT_FLOAT_EQ(-2.0F, _score_at(dot, 0));
        EXPECT_FLOAT_EQ(0.0F, _score_at(dot, 1));
        EXPECT_FLOAT_EQ(-3.0F, _score_at(dot, 2));
    }
}

TEST_F(PaimonRustTableReaderTest, ParseScoreTransformAcceptsSupportedMetrics) {
    ScoreTransform transform = INNER_PRODUCT;
    ASSERT_TRUE(PaimonRustTableReader::parse_score_transform(TVectorMetric::L2, &transform).ok());
    EXPECT_EQ(L2, transform);

    ASSERT_TRUE(PaimonRustTableReader::parse_score_transform(TVectorMetric::DOT_PRODUCT, &transform)
                        .ok());
    EXPECT_EQ(INNER_PRODUCT, transform);
}

TEST_F(PaimonRustTableReaderTest, ParseScoreTransformRejectsUnsupportedMetrics) {
    // Must fail rather than fall back to l2: guessing would sqrt an inner product,
    // or return a cosine score where a distance was promised. v1 does not push
    // cosine down, so seeing it here means FE and BE disagree.
    ScoreTransform transform = L2;
    for (auto metric : {TVectorMetric::COSINE, TVectorMetric::DEFAULT, TVectorMetric::HAMMING}) {
        auto status = PaimonRustTableReader::parse_score_transform(metric, &transform);
        EXPECT_FALSE(status.ok()) << "metric " << static_cast<int>(metric) << " must be rejected";
        EXPECT_NE(status.to_string().find("unsupported distance metric"), std::string::npos)
                << status;
    }
}

// ------------------------------------------------- arrow field -> block column

TEST_F(PaimonRustTableReaderTest, ArrowFieldToBlockColumnRenamesScoreField) {
    // FE names the output column "..._to_dis" because the reader turns the score
    // into a distance, but paimon-rust keeps emitting the Arrow field as
    // "__paimon_search_score". The fill loop silently skips Arrow fields it cannot
    // match, so if this mapping regressed the distance column would come back
    // empty rather than error out -- hence the explicit assertion.
    EXPECT_EQ(kPaimonSearchDistanceColumn,
              PaimonRustTableReader::arrow_field_to_block_column(kPaimonRustScoreField));
    // paimon-rust may return the canonical (any-case) field name.
    EXPECT_EQ(kPaimonSearchDistanceColumn,
              PaimonRustTableReader::arrow_field_to_block_column("__Paimon_Search_Score"));
}

TEST_F(PaimonRustTableReaderTest, ArrowFieldToBlockColumnLowercasesOtherFields) {
    // Ordinary table columns are only case-folded: paimon-rust resolves projections
    // case-insensitively and returns the table's canonical casing, while block
    // columns are FE-normalized to lowercase.
    EXPECT_EQ("is_qt", PaimonRustTableReader::arrow_field_to_block_column("is_QT"));
    EXPECT_EQ("id", PaimonRustTableReader::arrow_field_to_block_column("id"));
    // Not the score field, so it must NOT be rewritten to the distance column.
    EXPECT_EQ("__paimon_search_score_extra",
              PaimonRustTableReader::arrow_field_to_block_column("__paimon_search_score_extra"));
}

TEST_F(PaimonRustTableReaderTest, StructuredReadTypeBindsIdsAndReorderedRoots) {
    SplitReadOptions options;
    ASSERT_NO_FATAL_FAILURE(load_wide_fixture(&options, &_scan_params));
    options.current_range.table_format_params.paimon_params.__set_read_type_json(
            R"([{"id":1,"name":"v","type":"STRING"},{"id":0,"name":"k","type":"INT"}])");
    PaimonRustTableReader reader;
    ASSERT_TRUE(init_wide_reader(&reader, nullptr).ok());
    reader.set_batch_size(2);
    ASSERT_TRUE(reader.prepare_split(options).ok());
    auto block = wide_block();
    bool eos = false;
    auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(block.rows(), 2);
    EXPECT_EQ(block.get_by_position(0).column->get_int(0), 0);
    EXPECT_EQ(block.get_by_position(0).column->get_int(1), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_data_at(0).size, 128 * 1024);
    ASSERT_TRUE(reader.close().ok());
    EXPECT_EQ(_runtime_state->query_mem_tracker()->reserved_consumption(), 0);
}

TEST_F(PaimonRustTableReaderTest, CurrentAuditPrependsRowkindAndKeepsUserColumns) {
    SplitReadOptions options;
    ASSERT_NO_FATAL_FAILURE(load_wide_fixture(&options, &_scan_params));
    auto& params = options.current_range.table_format_params.paimon_params;
    params.__set_audit_read(true);
    params.__set_read_type_json(R"([{"id":0,"name":"k","type":"INT"}])");
    auto rowkind = make_column("rowkind", std::make_shared<DataTypeString>());
    PaimonRustTableReader reader;
    auto status = reader.init({.projected_columns = {rowkind, _projected_column},
                               .conjuncts = {},
                               .format = FileFormat::JNI,
                               .scan_params = &_scan_params,
                               .io_ctx = nullptr,
                               .runtime_state = _runtime_state.get(),
                               .scanner_profile = nullptr});
    ASSERT_TRUE(status.ok()) << status;
    reader.set_batch_size(2);
    ASSERT_TRUE(reader.prepare_split(options).ok());
    Block block {{rowkind.type->create_column(), rowkind.type, "rowkind"},
                 {_projected_column.type->create_column(), _projected_column.type, "k"}};
    bool eos = false;
    status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(block.rows(), 2);
    EXPECT_EQ(block.get_by_position(0).column->get_data_at(0).to_string(), "+I");
    EXPECT_EQ(block.get_by_position(1).column->get_int(1), 1);
    ASSERT_TRUE(reader.close().ok());
    EXPECT_EQ(_runtime_state->query_mem_tracker()->reserved_consumption(), 0);
}

TEST_F(PaimonRustTableReaderTest, PendingBatchCreditSurvivesPartialBlocksAndBalancesEverySplit) {
    SplitReadOptions options;
    ASSERT_NO_FATAL_FAILURE(load_wide_fixture(&options, &_scan_params));
    RuntimeProfile profile("rust-credit-lifecycle");
    PaimonRustTableReader reader;
    ASSERT_TRUE(init_wide_reader(&reader, &profile).ok());
    reader.set_batch_size(32);
    ASSERT_TRUE(reader.prepare_split(options).ok());
    reader.set_batch_size(7);
    auto block = wide_block();
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_EQ(block.rows(), 7);
    auto tracker = _runtime_state->query_mem_tracker();
    EXPECT_GT(tracker->reserved_consumption(), 0);
    const auto pending = profile.get_counter("PendingArrowEstimatedBytes")->value();
    EXPECT_GT(pending, 7 * 128 * 1024);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(profile.get_counter("PendingArrowEstimatedBytes")->value(), pending);
    ASSERT_TRUE(reader.abort_split().ok());
    EXPECT_EQ(tracker->reserved_consumption(), 0);
    EXPECT_EQ(profile.get_counter("ReaderCreditBytes")->value(), 0);
    EXPECT_EQ(profile.get_counter("PendingArrowEstimatedBytes")->value(), 0);
    EXPECT_EQ(profile.get_counter("SdkReservedBytes")->value(), 0);

    reader.set_batch_size(32);
    ASSERT_TRUE(reader.prepare_split(options).ok());
    reader.set_batch_size(7);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    const auto credit = profile.get_counter("ReaderCreditBytes")->value();
    // Advancing while a previous imported batch is only partly consumed must release it.
    ASSERT_TRUE(reader.prepare_split(options).ok());
    EXPECT_EQ(tracker->reserved_consumption(), credit);
    EXPECT_EQ(profile.get_counter("PendingArrowEstimatedBytes")->value(), 0);
    size_t total = 0;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        total += block.rows();
    }
    EXPECT_EQ(total, 65);
    EXPECT_EQ(tracker->reserved_consumption(), 0);
    EXPECT_EQ(profile.get_counter("SdkReservedBytes")->value(), 0);

    tracker->set_limit(1024);
    auto status = reader.prepare_split(options);
    if (status.ok()) {
        status = reader.get_block(&block, &eos);
    }
    EXPECT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    EXPECT_NE(status.to_string().find("code=6"), std::string::npos) << status;
    EXPECT_GT(profile.get_counter("MemoryBudgetRejections")->value(), 0);
    EXPECT_EQ(tracker->reserved_consumption(), 0);
    EXPECT_EQ(profile.get_counter("ReaderCreditBytes")->value(), 0);
    EXPECT_EQ(profile.get_counter("PendingArrowEstimatedBytes")->value(), 0);
    EXPECT_EQ(profile.get_counter("SdkReservedBytes")->value(), 0);
    ASSERT_TRUE(reader.close().ok());
}

DORIS_TEST_CONFIG(PaimonRustTableReaderTest,
                  ImportAndConversionBoundaryFailuresReleaseForeignMemory) {
    config::enable_debug_points = true;
}

TEST_F(PaimonRustTableReaderTest, ImportAndConversionBoundaryFailuresReleaseForeignMemory) {
    SplitReadOptions options;
    ASSERT_NO_FATAL_FAILURE(load_wide_fixture(&options, &_scan_params));
    for (const auto* point : {"PaimonRustTableReader.before_arrow_import",
                              "PaimonRustTableReader.before_arrow_conversion"}) {
        for (bool throws : {false, true}) {
            RuntimeProfile profile("rust-failure-cleanup");
            PaimonRustTableReader reader;
            ASSERT_TRUE(init_wide_reader(&reader, &profile).ok());
            reader.set_batch_size(32);
            ASSERT_TRUE(reader.prepare_split(options).ok());
            reader.set_batch_size(7);
            auto block = wide_block();
            bool eos = false;
            DebugPoints::instance()->add_with_callback(
                    point, std::function<void(Status*)>([&](Status* injected) {
                        if (throws) {
                            throw std::runtime_error("injected foreign batch boundary failure");
                        }
                        *injected =
                                Status::InternalError("injected foreign batch boundary failure");
                    }));
            Defer remove_point {[&] { DebugPoints::instance()->remove(point); }};
            if (throws) {
                EXPECT_THROW(
                        {
                            auto status = reader.get_block(&block, &eos);
                            EXPECT_TRUE(status.ok()) << status;
                        },
                        std::runtime_error);
            } else {
                EXPECT_FALSE(reader.get_block(&block, &eos).ok());
            }
            EXPECT_EQ(_runtime_state->query_mem_tracker()->reserved_consumption(), 0);
            EXPECT_EQ(profile.get_counter("ReaderCreditBytes")->value(), 0);
            EXPECT_EQ(profile.get_counter("PendingArrowEstimatedBytes")->value(), 0);
            EXPECT_EQ(profile.get_counter("SdkReservedBytes")->value(), 0);
            ASSERT_TRUE(reader.close().ok());
        }
    }
}

DORIS_TEST_CONFIG(PaimonRustTableReaderTest, CancellationAndDestructionReleasePendingCredit) {
    config::enable_debug_points = true;
}

TEST_F(PaimonRustTableReaderTest, CancellationAndDestructionReleasePendingCredit) {
    SplitReadOptions options;
    ASSERT_NO_FATAL_FAILURE(load_wide_fixture(&options, &_scan_params));
    RuntimeProfile profile("rust-cancel-cleanup");
    auto io_ctx = std::make_shared<io::IOContext>();
    {
        PaimonRustTableReader reader;
        ASSERT_TRUE(init_wide_reader(&reader, &profile, io_ctx).ok());
        reader.set_batch_size(32);
        ASSERT_TRUE(reader.prepare_split(options).ok());
        reader.set_batch_size(7);
        auto block = wide_block();
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        EXPECT_GT(profile.get_counter("PendingArrowEstimatedBytes")->value(), 0);
        io_ctx->should_stop = true;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        EXPECT_TRUE(eos);
        EXPECT_EQ(_runtime_state->query_mem_tracker()->reserved_consumption(), 0);
        EXPECT_EQ(profile.get_counter("PendingArrowEstimatedBytes")->value(), 0);

        io_ctx->should_stop = false;
        ASSERT_TRUE(reader.prepare_split(options).ok());
        const std::string point = "PaimonRustTableReader.before_arrow_import";
        DebugPoints::instance()->add_with_callback(
                point, std::function<void(Status*)>([&](Status*) { io_ctx->should_stop = true; }));
        Defer restore {[&] { DebugPoints::instance()->remove(point); }};
        // Cancellation observed immediately after synchronous next discards its C Arrow batch.
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        EXPECT_TRUE(eos);
        EXPECT_EQ(_runtime_state->query_mem_tracker()->reserved_consumption(), 0);
    }
    io_ctx->should_stop = false;
    {
        PaimonRustTableReader reader;
        ASSERT_TRUE(init_wide_reader(&reader, &profile, io_ctx).ok());
        reader.set_batch_size(32);
        ASSERT_TRUE(reader.prepare_split(options).ok());
        reader.set_batch_size(7);
        auto block = wide_block();
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        // Early LIMIT/consumer stop can destroy a reader without draining another block.
        EXPECT_GT(_runtime_state->query_mem_tracker()->reserved_consumption(), 0);
    }
    EXPECT_EQ(_runtime_state->query_mem_tracker()->reserved_consumption(), 0);
    EXPECT_EQ(profile.get_counter("ReaderCreditBytes")->value(), 0);
    EXPECT_EQ(profile.get_counter("PendingArrowEstimatedBytes")->value(), 0);
    EXPECT_EQ(profile.get_counter("SdkReservedBytes")->value(), 0);

    PaimonRustTableReader cancelled_reader;
    ASSERT_TRUE(init_wide_reader(&cancelled_reader, &profile).ok());
    cancelled_reader.set_batch_size(32);
    ASSERT_TRUE(cancelled_reader.prepare_split(options).ok());
    cancelled_reader.set_batch_size(7);
    auto cancelled_block = wide_block();
    bool cancelled_eos = false;
    ASSERT_TRUE(cancelled_reader.get_block(&cancelled_block, &cancelled_eos).ok());
    _runtime_state->cancel(Status::Cancelled("cancel retained Rust batch"));
    auto cancelled = cancelled_reader.get_block(&cancelled_block, &cancelled_eos);
    EXPECT_TRUE(cancelled.is<ErrorCode::CANCELLED>()) << cancelled;
    EXPECT_EQ(_runtime_state->query_mem_tracker()->reserved_consumption(), 0);
    EXPECT_EQ(profile.get_counter("ReaderCreditBytes")->value(), 0);
    EXPECT_EQ(profile.get_counter("PendingArrowEstimatedBytes")->value(), 0);
    EXPECT_EQ(profile.get_counter("SdkReservedBytes")->value(), 0);
}

TEST_F(PaimonRustTableReaderTest, TableLevelCountEmitsSyntheticRows) {
    // COUNT(*) with a table-level row count takes the base-class metadata path:
    // prepare_split never opens the rust pipeline and get_block emits synthetic rows.
    PaimonRustTableReader reader;
    ASSERT_TRUE(init_reader_with_count(&reader, std::vector<GlobalIndex> {}).ok());

    SplitReadOptions options;
    options.current_range = make_rust_range();
    options.current_split_format = FileFormat::JNI;
    options.all_runtime_filters_applied = true;
    options.current_range.table_format_params.__set_table_level_row_count(5);
    ASSERT_TRUE(reader.prepare_split(options).ok());
    EXPECT_TRUE(reader.current_split_uses_aggregate_pushdown());

    Block block = Block({ColumnWithTypeAndName(_projected_column.type->create_column(),
                                               _projected_column.type, _projected_column.name)});
    bool eos = false;
    // The base-class count contract emits batches until a call finds remaining==0:
    // batch_size(3) splits 5 rows into 3 + 2, and only the following call reports eos.
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(block.rows(), 3);
    EXPECT_FALSE(eos);

    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(block.rows(), 2);
    EXPECT_FALSE(eos);

    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(block.rows(), 0);
    EXPECT_TRUE(eos);
}

TEST_F(PaimonRustTableReaderTest, TableLevelCountDisabledByConjuncts) {
    // A row predicate makes the metadata shortcut unsafe: the split must not report a
    // metadata count. It proceeds to the rust pipeline instead, which fails on the dummy
    // split bytes of this test range rather than emitting synthetic count rows.
    PaimonRustTableReader reader;
    ASSERT_TRUE(init_reader_with_count(&reader, std::vector<GlobalIndex> {}).ok());

    SplitReadOptions options;
    options.current_range = make_rust_range();
    options.current_split_format = FileFormat::JNI;
    options.all_runtime_filters_applied = true;
    options.current_range.table_format_params.__set_table_level_row_count(5);
    options.conjuncts = VExprContextSPtrs {};
    options.conjuncts->push_back(VExprContext::create_shared(VLiteral::create_shared(
            std::make_shared<DataTypeInt32>(), Field::create_field<TYPE_INT>(1))));

    const auto status = reader.prepare_split(options);
    EXPECT_FALSE(status.ok());
    EXPECT_FALSE(reader.current_split_uses_aggregate_pushdown());

    Block block = Block({ColumnWithTypeAndName(_projected_column.type->create_column(),
                                               _projected_column.type, _projected_column.name)});
    bool eos = false;
    const auto get_block_status = reader.get_block(&block, &eos);
    EXPECT_FALSE(get_block_status.ok());
    EXPECT_NE(get_block_status.to_string().find("paimon-rust reader is not initialized"),
              std::string::npos)
            << get_block_status;
}

TEST_F(PaimonRustTableReaderTest, FailedSplitOpenIsIncludedInRustTotalTime) {
    RuntimeProfile profile("scanner");
    PaimonRustTableReader reader;
    ASSERT_TRUE(reader.init({.projected_columns = {_projected_column},
                             .conjuncts = {},
                             .format = FileFormat::JNI,
                             .scan_params = &_scan_params,
                             .io_ctx = nullptr,
                             .runtime_state = _runtime_state.get(),
                             .scanner_profile = &profile})
                        .ok());
    SplitReadOptions options;
    options.current_range = make_rust_range();
    options.current_split_format = FileFormat::JNI;
    // The invalid split fails during open, before get_block can contribute any time.
    ASSERT_FALSE(reader.prepare_split(options).ok());
    auto* total = profile.get_counter("PaimonRustReader");
    auto* open = profile.get_counter("OpenSplitTime");
    ASSERT_NE(total, nullptr);
    ASSERT_NE(open, nullptr);
    EXPECT_GT(open->value(), 0);
    EXPECT_GE(total->value(), open->value());
}

TEST_F(PaimonRustTableReaderTest, FillsPartitionConstantsForMissingArrowColumns) {
    PaimonRustTableReader reader;
    const auto data_type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto partition_type = make_nullable(std::make_shared<DataTypeString>());
    // The output block matches the projected columns exactly (get_block contract):
    // position 0 is the data column k (absent from the arrow batch -> default fill),
    // position 1 is the partition key dt (materialized from split metadata).
    reader.TEST_set_projected_columns(
            {make_column("k", std::make_shared<DataTypeInt32>()),
             make_column("dt", std::make_shared<DataTypeString>(), /*is_partition_key=*/true)});
    std::map<std::string, Field> partition_values;
    partition_values.emplace("dt", Field::create_field<TYPE_STRING>("2024-01-01"));
    reader.TEST_set_partition_values(std::move(partition_values));

    Block block =
            Block({ColumnWithTypeAndName(data_type->create_column(), data_type, "k"),
                   ColumnWithTypeAndName(partition_type->create_column(), partition_type, "dt")});
    const size_t rows = 4;
    ASSERT_TRUE(reader.TEST_fill_non_arrow_columns(&block, rows).ok());

    // The data column is absent from both the arrow batch and split metadata: filled
    // with defaults.
    EXPECT_EQ(block.get_by_position(0).column->size(), rows);

    // The partition position is a constant column with the split value broadcast
    // to every row.
    const auto& column_with_type = block.get_by_position(1);
    EXPECT_EQ(column_with_type.column->size(), rows);
    const auto* const_column = check_and_get_column<ColumnConst>(*column_with_type.column);
    ASSERT_NE(const_column, nullptr);
    EXPECT_EQ(const_column->size(), rows);
    const auto value_field = const_column->get_field();
    const auto& value = value_field.get<TYPE_STRING>();
    EXPECT_EQ(std::string(value.data(), value.size()), "2024-01-01");
}

TEST_F(PaimonRustTableReaderTest, TruncatesNullablePartitionAndDefaultConstants) {
    _query_options.__set_truncate_char_or_varchar_columns(true);
    _runtime_state = RuntimeState::create_unique(_query_options, _query_globals);
    for (const auto primitive : {PrimitiveType::TYPE_CHAR, PrimitiveType::TYPE_VARCHAR}) {
        for (bool is_null : {false, true}) {
            PaimonRustTableReader reader;
            ASSERT_TRUE(init_reader_with_count(&reader, {}).ok());
            const auto type = make_nullable(std::make_shared<DataTypeString>(3, primitive));
            auto partition = make_column("partition_key", type, true);
            auto default_column = make_column("default_value", type);
            const auto value = is_null ? Field() : Field::create_field<TYPE_STRING>("abcdef");
            default_column.default_expr =
                    VExprContext::create_shared(VLiteral::create_shared(type, value));
            reader.TEST_set_projected_columns({partition, default_column});
            reader.TEST_set_partition_values({{"partition_key", value}});
            Block block({ColumnWithTypeAndName(type->create_column(), type, "partition_key"),
                         ColumnWithTypeAndName(type->create_column(), type, "default_value")});
            ASSERT_TRUE(reader.TEST_fill_non_arrow_columns(&block, 3).ok());
            ASSERT_TRUE(is_column_const(*block.get_by_position(0).column));
            // Split constants wrap nullable data; truncation must preserve both the row count
            // and null map when it materializes that outer wrapper.
            ASSERT_TRUE(reader.TEST_truncate_char_or_varchar_columns(&block).ok());
            ASSERT_EQ(block.rows(), 3);
            for (size_t column = 0; column < 2; ++column) {
                for (size_t row = 0; row < 3; ++row) {
                    Field actual;
                    block.get_by_position(column).column->get(row, actual);
                    if (is_null) {
                        EXPECT_TRUE(actual.is_null());
                    } else {
                        const auto& text = actual.get<TYPE_STRING>();
                        EXPECT_EQ(std::string(text.data(), text.size()), "abc");
                    }
                }
            }
        }
    }
}

TEST_F(PaimonRustTableReaderTest, DirectPathTruncatesBoundedStringColumns) {
    // The pinned rust reader maps paimon CHAR(n)/VARCHAR(n) to lengthless Arrow
    // Utf8, so the direct Arrow path must enforce truncate_char_or_varchar_
    // columns itself: a value written under an old wider schema and read into
    // a column narrowed to VARCHAR(3) truncates to "abc" — the semantics
    // NativeTableReader::materialize_output applies on the normal path, which this
    // direct path bypasses. Unbounded STRING columns and non-string columns
    // stay untouched, and with the option off nothing truncates.
    const auto fill_block = [] {
        const auto varchar3 =
                make_nullable(std::make_shared<DataTypeString>(3, PrimitiveType::TYPE_VARCHAR));
        const auto string_type = make_nullable(std::make_shared<DataTypeString>());
        const auto int_type = std::make_shared<DataTypeInt32>();
        Block block = Block({ColumnWithTypeAndName(varchar3->create_column(), varchar3, "v"),
                             ColumnWithTypeAndName(string_type->create_column(), string_type, "s"),
                             ColumnWithTypeAndName(int_type->create_column(), int_type, "k")});
        for (auto [idx, field] : std::initializer_list<std::pair<size_t, Field>> {
                     {0, Field::create_field<TYPE_STRING>("abcdefghij")},
                     {1, Field::create_field<TYPE_STRING>("0123456789ABCDEF")},
                     {2, Field::create_field<TYPE_INT>(1)},
                     {0, Field::create_field<TYPE_STRING>("ab")},
                     {1, Field::create_field<TYPE_STRING>("xyz")},
                     {2, Field::create_field<TYPE_INT>(2)}}) {
            auto column = IColumn::mutate(block.get_by_position(idx).column);
            column->insert(field);
            block.get_by_position(idx).column = std::move(column);
        }
        return block;
    };
    const auto value_at = [](const Block& block, size_t idx, size_t row) {
        Field field;
        block.get_by_position(idx).column->get(row, field);
        const auto& value = field.get<TYPE_STRING>();
        return std::string(value.data(), value.size());
    };

    // Option off (the SetUp default): historical values return unchanged.
    {
        PaimonRustTableReader reader;
        ASSERT_TRUE(init_reader_with_count(&reader, std::vector<GlobalIndex> {}).ok());
        Block block = fill_block();
        ASSERT_TRUE(reader.TEST_truncate_char_or_varchar_columns(&block).ok());
        EXPECT_EQ(value_at(block, 0, 0), "abcdefghij");
    }

    // Option on: the VARCHAR(3) column truncates to its declared length; the
    // unbounded STRING column and the INT column stay untouched.
    _query_options.__set_truncate_char_or_varchar_columns(true);
    _runtime_state = RuntimeState::create_unique(_query_options, _query_globals);
    {
        PaimonRustTableReader reader;
        ASSERT_TRUE(init_reader_with_count(&reader, std::vector<GlobalIndex> {}).ok());
        Block block = fill_block();
        ASSERT_TRUE(reader.TEST_truncate_char_or_varchar_columns(&block).ok());
        EXPECT_EQ(value_at(block, 0, 0), "abc");
        EXPECT_EQ(value_at(block, 0, 1), "ab");
        EXPECT_EQ(value_at(block, 1, 0), "0123456789ABCDEF");
        EXPECT_EQ(value_at(block, 1, 1), "xyz");
        Field int_field;
        block.get_by_position(2).column->get(0, int_field);
        EXPECT_EQ(int_field.get<TYPE_INT>(), 1);
    }
}

TEST_F(PaimonRustTableReaderTest, MaterializesInSessionTimezone) {
    // TIMESTAMP_LTZ values materialize as session-local civil times: the
    // materialization timezone must come from the session, not a fixed default
    // (epoch 0 reads as 08:00 in a +08:00 session and 00:00 in UTC).
    const auto hour_of_epoch_zero = [](const cctz::time_zone& tz) {
        return tz.lookup(cctz::time_point<cctz::seconds>(std::chrono::seconds(0))).cs.hour();
    };

    PaimonRustTableReader reader;
    _runtime_state->set_timezone("+08:00");
    ASSERT_TRUE(init_reader_with_count(&reader, std::vector<GlobalIndex> {}).ok());
    EXPECT_EQ(hour_of_epoch_zero(reader.TEST_ctz()), 8);

    PaimonRustTableReader utc_reader;
    _runtime_state->set_timezone("UTC");
    ASSERT_TRUE(init_reader_with_count(&utc_reader, std::vector<GlobalIndex> {}).ok());
    EXPECT_EQ(hour_of_epoch_zero(utc_reader.TEST_ctz()), 0);
}

TEST_F(PaimonRustTableReaderTest, OptionLogRendersKeysOnly) {
    // Storage-option values must never reach the log: credential keys arrive
    // under many spellings and cases (AWS_SECRET_KEY, AWS_TOKEN,
    // fs.oss.accessKeySecret, s3.secret-key, ...), and a key-name blocklist
    // that misses one alias leaks the value, so the diagnostics rendering
    // prints key names only.
    const std::map<std::string, std::string> options {
            {"AWS_ACCESS_KEY", "admin"},
            {"AWS_SECRET_KEY", "leak-if-logged-1"},
            {"AWS_TOKEN", "leak-if-logged-2"},
            {"fs.oss.accessKeySecret", "leak-if-logged-3"},
            {"s3.access-key", "leak-if-logged-4"},
            {"s3.secret-key", "leak-if-logged-5"},
            {"s3.endpoint", "http://leak-if-logged-6:19001"},
    };
    const std::string rendered = PaimonRustTableReader::TEST_format_options(options);

    // Every key is rendered, no value and no '=' separator ever is.
    EXPECT_NE(rendered.find("AWS_SECRET_KEY"), std::string::npos);
    EXPECT_NE(rendered.find("fs.oss.accessKeySecret"), std::string::npos);
    EXPECT_NE(rendered.find("s3.secret-key"), std::string::npos);
    EXPECT_EQ(rendered.find('='), std::string::npos);
    for (int i = 1; i <= 6; ++i) {
        EXPECT_EQ(rendered.find("leak-if-logged-" + std::to_string(i)), std::string::npos)
                << rendered;
    }
    EXPECT_EQ(rendered.find("admin"), std::string::npos) << rendered;
}

} // namespace doris::format::paimon
