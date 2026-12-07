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

#include "format_v2/table/fluss_union_lake_reader.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "format/format_common.h"
#include "format_v2/table_reader.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"

namespace doris::format::fluss {
namespace {

using Tail = FlussUnionLakeReader::Tail;

// The lake half, stood in for. Everything about how a paimon split is read is the sibling's answer;
// what this reader adds is only what happens to the block afterwards, which is what these tests are.
class RecordingLakeReader final : public format::TableReader {
public:
    Status prepare_split(const format::SplitReadOptions& options) override {
        prepared_ranges.push_back(options.current_range);
        _current_split_pruned = prune_next_split;
        return Status::OK();
    }

    Status get_block(Block* block, bool* eos) override {
        if (blocks.empty()) {
            *eos = true;
            return Status::OK();
        }
        *eos = false;
        *block = std::move(blocks.front());
        blocks.erase(blocks.begin());
        return Status::OK();
    }

    Status refresh_conjuncts(VExprContextSPtrs conjuncts,
                             std::optional<uint64_t> condition_cache_digest = std::nullopt,
                             bool all_runtime_filters_applied = false,
                             std::shared_ptr<const format::PredicateSnapshot> predicate_snapshot =
                                     nullptr) override {
        ++refresh_calls;
        return format::TableReader::refresh_conjuncts(std::move(conjuncts), condition_cache_digest,
                                                      all_runtime_filters_applied,
                                                      std::move(predicate_snapshot));
    }

    Status close() override {
        closed = true;
        return Status::OK();
    }

    std::vector<TFileRangeDesc> prepared_ranges;
    std::vector<Block> blocks;
    bool prune_next_split = false;
    bool closed = false;
    int refresh_calls = 0;
};

DataTypePtr int_type() {
    return std::make_shared<DataTypeInt32>();
}

DataTypePtr string_type() {
    return std::make_shared<DataTypeString>();
}

format::ColumnDefinition make_column(const std::string& name, DataTypePtr type) {
    format::ColumnDefinition column;
    column.name = name;
    column.type = std::move(type);
    return column;
}

// id (int) / name (string) / amount (int); the primary key is (id, name) unless stated otherwise.
std::vector<format::ColumnDefinition> projected_columns() {
    return {make_column("id", int_type()), make_column("name", string_type()),
            make_column("amount", int_type())};
}

TFileScanRangeParams make_scan_params(std::map<std::string, std::string> fluss_properties) {
    TFileScanRangeParams scan_params;
    scan_params.__set_fluss_properties(std::move(fluss_properties));
    return scan_params;
}

TFileScanRangeParams union_scan_params(const std::string& pk_names = "$aWQ=,$bmFtZQ==",
                                       const std::string& max_tail_rows = "2000000") {
    return make_scan_params({{"fluss.db_name", "db"},
                             {"fluss.table_name", "lake_pk"},
                             {"fluss.union.pk_names_base64", pk_names},
                             {"fluss.union.max_tail_rows", max_tail_rows}});
}

TFileRangeDesc wrapped_lake_split(const std::string& tail) {
    TTableFormatFileDesc table_format_params;
    table_format_params.__set_table_format_type("fluss");
    table_format_params.__set_fluss_params(
            {{"fluss.range_type", "LAKE_SUPPRESS"}, {"fluss.union.tail", tail}});
    TFileRangeDesc range;
    range.__set_table_format_params(std::move(table_format_params));
    range.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    return range;
}

// A lake split of a bucket nothing supersedes: no tail, nothing to suppress, pure delegation.
TFileRangeDesc plain_lake_split() {
    TTableFormatFileDesc table_format_params;
    table_format_params.__set_table_format_type("fluss");
    table_format_params.__set_fluss_params({{"fluss.range_type", "LAKE"}});
    TFileRangeDesc range;
    range.__set_table_format_params(std::move(table_format_params));
    range.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    return range;
}

Status init_reader(FlussUnionLakeReader* reader, TFileScanRangeParams* scan_params,
                   std::vector<format::ColumnDefinition> columns = projected_columns(),
                   RuntimeProfile* scanner_profile = nullptr) {
    return reader->init({
            .projected_columns = std::move(columns),
            .conjuncts = {},
            .format = format::FileFormat::PARQUET,
            .scan_params = scan_params,
            .io_ctx = nullptr,
            .runtime_state = nullptr,
            .scanner_profile = scanner_profile,
    });
}

// Replaces the paimon child after init(), which is where the real one is built and asked what it
// makes of the scan's options.
RecordingLakeReader* install_lake_reader(FlussUnionLakeReader* reader) {
    auto lake_reader = std::make_unique<RecordingLakeReader>();
    auto* raw = lake_reader.get();
    reader->_lake_reader = std::move(lake_reader);
    return raw;
}

Block make_block(const std::vector<int32_t>& ids, const std::vector<std::string>& names,
                 const std::vector<int32_t>& amounts) {
    auto id_column = ColumnInt32::create();
    auto name_column = ColumnString::create();
    auto amount_column = ColumnInt32::create();
    for (size_t row = 0; row < ids.size(); ++row) {
        id_column->insert_value(ids[row]);
        name_column->insert_data(names[row].data(), names[row].size());
        amount_column->insert_value(amounts[row]);
    }
    Block block;
    block.insert({std::move(id_column), int_type(), "id"});
    block.insert({std::move(name_column), string_type(), "name"});
    block.insert({std::move(amount_column), int_type(), "amount"});
    return block;
}

// The tail as this reader receives it: one row per change log record, key columns only, in the order
// FE listed the key.
Block make_key_block(const std::vector<int32_t>& ids, const std::vector<std::string>& names) {
    auto id_column = ColumnInt32::create();
    auto name_column = ColumnString::create();
    for (size_t row = 0; row < ids.size(); ++row) {
        id_column->insert_value(ids[row]);
        name_column->insert_data(names[row].data(), names[row].size());
    }
    Block block;
    block.insert({std::move(id_column), int_type(), "id"});
    block.insert({std::move(name_column), string_type(), "name"});
    return block;
}

std::vector<int32_t> ids_of(const Block& block) {
    std::vector<int32_t> ids;
    const auto& column = assert_cast<const ColumnInt32&>(*block.get_by_position(0).column);
    for (size_t row = 0; row < column.size(); ++row) {
        ids.push_back(column.get_data()[row]);
    }
    return ids;
}

// The second key column, for the cases where the first one alone cannot tell two keys apart.
std::vector<std::string> names_of(const Block& block) {
    std::vector<std::string> names;
    const auto& column = assert_cast<const ColumnString&>(*block.get_by_position(1).column);
    for (size_t row = 0; row < column.size(); ++row) {
        names.emplace_back(column.get_data_at(row).to_string());
    }
    return names;
}

// ------------------------------------------------------------------ the tail descriptor

// The four fields are how a split says which slice of which bucket's log may contradict it. A tail
// read from the wrong bucket suppresses rows nothing has superseded and leaves the superseded ones.
TEST(FlussUnionLakeReaderTest, ParsesTheTailOfBothPartitionedAndUnpartitionedTables) {
    Tail partitioned;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail("1234:3:17:42", &partitioned).ok());
    EXPECT_EQ(partitioned.partition_id, "1234");
    EXPECT_EQ(partitioned.bucket_id, 3);
    EXPECT_EQ(partitioned.start_offset, 17);
    EXPECT_EQ(partitioned.stop_offset, 42);
    EXPECT_EQ(partitioned.spec, "1234:3:17:42");

    Tail unpartitioned;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail(":3:0:9", &unpartitioned).ok());
    // Empty rather than a sentinel number, so that bucket 3 of an unpartitioned table and bucket 3
    // of some partition cannot become one entry in the cache that holds their keys.
    EXPECT_TRUE(unpartitioned.partition_id.empty());
    EXPECT_EQ(unpartitioned.bucket_id, 3);
}

TEST(FlussUnionLakeReaderTest, RefusesATailItCannotReadInFull) {
    Tail tail;
    EXPECT_FALSE(FlussUnionLakeReader::parse_tail("3:0:9", &tail).ok());
    EXPECT_FALSE(FlussUnionLakeReader::parse_tail("1:3:0:9:extra", &tail).ok());
    EXPECT_FALSE(FlussUnionLakeReader::parse_tail("::0:9", &tail).ok());
    EXPECT_FALSE(FlussUnionLakeReader::parse_tail(":bucket:0:9", &tail).ok());
    EXPECT_FALSE(FlussUnionLakeReader::parse_tail("x:3:0:9", &tail).ok());
    EXPECT_FALSE(FlussUnionLakeReader::parse_tail(":3:0:", &tail).ok());
}

// An empty range is never planned: FE leaves a bucket whose lake has caught up with its log
// unwrapped. One arriving here means the two halves were bounded by different offsets, which
// duplicates or loses rows - and suppressing nothing would look exactly like working.
TEST(FlussUnionLakeReaderTest, RefusesATailThatSupersedesNothing) {
    Tail tail;
    EXPECT_FALSE(FlussUnionLakeReader::parse_tail(":3:9:9", &tail).ok());
    EXPECT_FALSE(FlussUnionLakeReader::parse_tail(":3:10:9", &tail).ok());
}

// The range that reads the tail is synthesized here, not planned by FE, so nothing downstream would
// notice it naming the wrong bucket or the wrong offsets. Pinned as a whole map for that reason.
TEST(FlussUnionLakeReaderTest, ReadsTheTailAsABoundedLogRangeOfThatBucket) {
    Tail tail;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail("77:3:17:42", &tail).ok());
    const auto range = FlussUnionLakeReader::tail_scan_range(tail);
    ASSERT_TRUE(range.__isset.table_format_params);
    EXPECT_EQ(range.table_format_params.table_format_type, "fluss");
    EXPECT_EQ(range.format_type, TFileFormatType::FORMAT_JNI);
    const std::map<std::string, std::string> expected {{"fluss.range_type", "LOG"},
                                                       {"fluss.partition_id", "77"},
                                                       {"fluss.bucket_id", "3"},
                                                       {"fluss.log_start_offset", "17"},
                                                       {"fluss.log_stop_offset", "42"}};
    EXPECT_EQ(range.table_format_params.fluss_params, expected);
}

// LOG, not PK_TAIL. The suppression set is every key the tail touched, including the ones it ended
// by deleting: a lake row whose key was deleted has to disappear too, and PK_TAIL - which returns
// the surviving state - would not name it.
TEST(FlussUnionLakeReaderTest, ReadsTheTailAsAWholeChangeLogNotAsItsSurvivingState) {
    Tail tail;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail(":0:0:5", &tail).ok());
    const auto range = FlussUnionLakeReader::tail_scan_range(tail);
    EXPECT_EQ(range.table_format_params.fluss_params.at("fluss.range_type"), "LOG");
}

// An unpartitioned table's bucket is subscribed to by a different fluss call than a partitioned
// one's, chosen by whether the range carries a partition id at all.
TEST(FlussUnionLakeReaderTest, LeavesOutThePartitionIdOfAnUnpartitionedTable) {
    Tail tail;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail(":3:0:9", &tail).ok());
    const auto range = FlussUnionLakeReader::tail_scan_range(tail);
    EXPECT_EQ(range.table_format_params.fluss_params.count("fluss.partition_id"), 0);
}

// ------------------------------------------------------------------ the key columns

// The key columns are the projected ones, reused. FE keeps them in the scan's tuple for this read,
// which is what lets the two halves be compared at all: same tuple, same types, already mapped.
TEST(FlussUnionLakeReaderTest, TakesItsKeyColumnsFromTheProjectionInTheOrderFeListedThem) {
    auto scan_params = union_scan_params("$bmFtZQ==,$aWQ=");
    FlussUnionLakeReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());

    // The key order is FE's, not the projection's: the tail's key block arrives in that same order.
    ASSERT_EQ(reader._key_column_indexes.size(), 2);
    EXPECT_EQ(reader._key_column_indexes[0], 1);
    EXPECT_EQ(reader._key_column_indexes[1], 0);
    ASSERT_EQ(reader._key_columns.size(), 2);
    EXPECT_EQ(reader._key_columns[0].name, "name");
    EXPECT_TRUE(reader._key_columns[0].type->equals(DataTypeString {}));
    EXPECT_EQ(reader._key_columns[1].name, "id");
}

TEST(FlussUnionLakeReaderTest, AcceptsPlainKeyNamesFromAnOlderFe) {
    auto scan_params = make_scan_params({{"fluss.db_name", "db"},
                                         {"fluss.table_name", "lake_pk"},
                                         {"fluss.union.pk_names", "name,id"},
                                         {"fluss.union.max_tail_rows", "2000000"}});
    FlussUnionLakeReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    ASSERT_EQ(reader._key_columns.size(), 2);
    EXPECT_EQ(reader._key_columns[0].name, "name");
    EXPECT_EQ(reader._key_columns[1].name, "id");
}

// A quoted component of a composite key may contain the separator between encoded tokens. The
// ordinary key columns named by its two halves are equal on both lake rows: binding only them as
// the key would initialize successfully but suppress the untouched row as well.
TEST(FlussUnionLakeReaderTest, SuppressesByTheCommaBearingKeyInsteadOfItsNamesakes) {
    auto scan_params = union_scan_params("$cmVnaW9uLGNvZGU=,$cmVnaW9u,$Y29kZQ==");
    FlussUnionLakeReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params,
                            {make_column("region,code", string_type()),
                             make_column("region", string_type()),
                             make_column("code", string_type()), make_column("v", int_type())})
                        .ok());
    ASSERT_EQ(reader._key_columns.size(), 3);
    EXPECT_EQ(reader._key_columns[0].name, "region,code");
    EXPECT_EQ(reader._key_columns[1].name, "region");
    EXPECT_EQ(reader._key_columns[2].name, "code");

    auto* lake = install_lake_reader(&reader);
    auto tail_key = ColumnString::create();
    tail_key->insert_data("key-a", 5);
    auto tail_region = ColumnString::create();
    tail_region->insert_data("same", 4);
    auto tail_code = ColumnString::create();
    tail_code->insert_data("same", 4);
    Block tail_keys;
    tail_keys.insert({std::move(tail_key), string_type(), "region,code"});
    tail_keys.insert({std::move(tail_region), string_type(), "region"});
    tail_keys.insert({std::move(tail_code), string_type(), "code"});
    reader._test_tail_reader = [tail_keys](const Tail&, Block* out) mutable {
        *out = tail_keys;
        return Status::OK();
    };

    ShardedKVCache cache {2};
    format::SplitReadOptions options;
    options.cache = &cache;
    options.current_range = wrapped_lake_split(":0:10:20");
    ASSERT_TRUE(reader.prepare_split(options).ok());

    auto keys = ColumnString::create();
    keys->insert_data("key-a", 5);
    keys->insert_data("key-b", 5);
    auto regions = ColumnString::create();
    regions->insert_data("same", 4);
    regions->insert_data("same", 4);
    auto codes = ColumnString::create();
    codes->insert_data("same", 4);
    codes->insert_data("same", 4);
    auto values = ColumnInt32::create();
    values->insert_value(10);
    values->insert_value(20);
    Block lake_block;
    lake_block.insert({std::move(keys), string_type(), "region,code"});
    lake_block.insert({std::move(regions), string_type(), "region"});
    lake_block.insert({std::move(codes), string_type(), "code"});
    lake_block.insert({std::move(values), int_type(), "v"});
    lake->blocks.push_back(std::move(lake_block));

    Block result;
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&result, &eos).ok());
    ASSERT_EQ(result.rows(), 1);
    const auto& kept = assert_cast<const ColumnString&>(*result.get_by_position(0).column);
    EXPECT_EQ(kept.get_data_at(0).to_string(), "key-b");
}

// The one thing this reader cannot work around. FE promises the key columns are projected whenever
// it plans a union read; if that promise is broken, suppressing nothing returns every superseded
// lake row a second time, and no count or assertion downstream would show it.
TEST(FlussUnionLakeReaderTest, RefusesAScanThatDoesNotProjectAKeyColumn) {
    auto scan_params = union_scan_params("$aWQ=,$bmFtZQ==");
    FlussUnionLakeReader reader;
    const auto status =
            init_reader(&reader, &scan_params,
                        {make_column("id", int_type()), make_column("amount", int_type())});
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("name"), std::string::npos);
}

TEST(FlussUnionLakeReaderTest, RefusesAScanWithoutTheUnionProperties) {
    TFileScanRangeParams no_properties;
    FlussUnionLakeReader without_properties;
    EXPECT_FALSE(init_reader(&without_properties, &no_properties).ok());

    auto no_limit = make_scan_params({{"fluss.union.pk_names_base64", "$aWQ="}});
    FlussUnionLakeReader without_limit;
    EXPECT_FALSE(init_reader(&without_limit, &no_limit).ok());

    auto zero_limit = union_scan_params("$aWQ=", "0");
    FlussUnionLakeReader with_zero_limit;
    EXPECT_FALSE(init_reader(&with_zero_limit, &zero_limit).ok());

    auto negative_limit = union_scan_params("$aWQ=", "-1");
    FlussUnionLakeReader with_negative_limit;
    EXPECT_FALSE(init_reader(&with_negative_limit, &negative_limit).ok());
}

// FE states the union properties only when it plans a primary-key union. A log-table union has no
// keys and nothing to suppress, and its plain LAKE splits are read by this same reader - so their
// absence is a legitimate scan, not a protocol error.
TEST(FlussUnionLakeReaderTest, ScanWithoutKeysReadsPlainLakeSplitsByDelegationAlone) {
    auto scan_params = make_scan_params({{"fluss.db_name", "db"}});
    FlussUnionLakeReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    auto* lake = install_lake_reader(&reader);

    format::SplitReadOptions options;
    options.current_range = plain_lake_split();
    ASSERT_TRUE(reader.prepare_split(options).ok());
    lake->blocks.push_back(make_block({1, 2}, {"a", "b"}, {10, 20}));

    Block block = make_block({}, {}, {});
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(ids_of(block), (std::vector<int32_t> {1, 2}));
}

// The keys were never stated, so a split claiming a tail supersedes part of it cannot be read: the
// superseded rows cannot be identified, and reading on would return every one of them twice.
TEST(FlussUnionLakeReaderTest, RefusesASuppressingSplitWhenTheScanStatedNoKeys) {
    auto scan_params = make_scan_params({{"fluss.db_name", "db"}});
    FlussUnionLakeReader reader;
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    install_lake_reader(&reader);

    format::SplitReadOptions options;
    options.current_range = wrapped_lake_split(":0:10:20");
    const auto status = reader.prepare_split(options);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("fluss.union.pk_names"), std::string::npos);
}

// A COUNT answered from paimon's file metadata would count the rows this reader exists to remove,
// and would do it without ever producing a block to remove them from.
TEST(FlussUnionLakeReaderTest, WithholdsAggregatePushdownFromTheLakeHalf) {
    auto scan_params = union_scan_params();
    FlussUnionLakeReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns(),
                                    .conjuncts = {},
                                    .format = format::FileFormat::PARQUET,
                                    .scan_params = &scan_params,
                                    .io_ctx = nullptr,
                                    .runtime_state = nullptr,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                            })
                        .ok());
    ASSERT_TRUE(reader._lake_reader != nullptr);
    EXPECT_EQ(static_cast<TableReaderRuntime*>(reader._lake_reader.get())->_push_down_agg_type,
              TPushAggOp::type::NONE);
    EXPECT_EQ(reader._push_down_agg_type, TPushAggOp::type::COUNT);
}

// ------------------------------------------------------------------ the suppression

struct SuppressionFixture {
    FlussUnionLakeReader reader;
    TFileScanRangeParams scan_params = union_scan_params();
    ShardedKVCache cache {2};
    RecordingLakeReader* lake = nullptr;
    std::vector<std::string> tails_read;
    RuntimeProfile profile {"fluss_union_lake_reader_test"};

    Status open(Block keys, RuntimeProfile* scanner_profile = nullptr) {
        RETURN_IF_ERROR(init_reader(&reader, &scan_params, projected_columns(), scanner_profile));
        lake = install_lake_reader(&reader);
        reader._test_tail_reader = [this, keys](const Tail& tail, Block* out) mutable {
            tails_read.push_back(tail.spec);
            *out = keys;
            return Status::OK();
        };
        return Status::OK();
    }

    format::SplitReadOptions split(const std::string& tail) {
        format::SplitReadOptions options;
        options.cache = &cache;
        options.current_range = wrapped_lake_split(tail);
        return options;
    }

    format::SplitReadOptions plain_split() {
        format::SplitReadOptions options;
        options.cache = &cache;
        options.current_range = plain_lake_split();
        return options;
    }
};

// The whole point, stated once: a lake row whose key the tail touched is gone, and every other lake
// row is untouched. What the tail ended up saying about those keys arrives separately.
TEST(FlussUnionLakeReaderTest, DropsTheLakeRowsTheTailNamesAndKeepsTheRest) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({2, 4}, {"b", "d"})).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    fixture.lake->blocks.push_back(
            make_block({1, 2, 3, 4}, {"a", "b", "c", "d"}, {10, 20, 30, 40}));

    Block block = make_block({}, {}, {});
    bool eos = false;
    ASSERT_TRUE(fixture.reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(ids_of(block), (std::vector<int32_t> {1, 3}));
    // The block still has the shape its consumer expects; only rows went away.
    EXPECT_EQ(block.columns(), 3);
}

// The same key column values in different rows are not the same key. Comparing one column of a
// composite key would drop rows nothing superseded.
TEST(FlussUnionLakeReaderTest, MatchesOnTheWholeKeyNotOnOneColumnOfIt) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({1}, {"b"})).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    // (1, "a") shares its id with the tail's key and (2, "b") shares its name; neither is that key.
    fixture.lake->blocks.push_back(make_block({1, 2, 1}, {"a", "b", "b"}, {10, 20, 30}));

    Block block = make_block({}, {}, {});
    bool eos = false;
    ASSERT_TRUE(fixture.reader.get_block(&block, &eos).ok());
    EXPECT_EQ(ids_of(block), (std::vector<int32_t> {1, 2}));
}

TEST(FlussUnionLakeReaderTest, LeavesASplitWhoseKeysTheTailNeverTouchedAlone) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({7, 8}, {"g", "h"})).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    fixture.lake->blocks.push_back(make_block({1, 2}, {"a", "b"}, {10, 20}));

    Block block = make_block({}, {}, {});
    bool eos = false;
    ASSERT_TRUE(fixture.reader.get_block(&block, &eos).ok());
    EXPECT_EQ(ids_of(block), (std::vector<int32_t> {1, 2}));
}

// The scanner deals a scanner's splits in whatever order it likes, so a plain LAKE split can arrive
// right after a suppressed one. The predicate the suppressed split built stays cached for its
// bucket's later splits - but it must not touch a split whose bucket nothing supersedes.
TEST(FlussUnionLakeReaderTest, PlainLakeSplitIsNotFilteredByANeighbourBucketsSuppression) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({2}, {"b"})).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());

    ASSERT_TRUE(fixture.reader.prepare_split(fixture.plain_split()).ok());
    // The very rows the previous split's tail names, in the untouched bucket's split.
    fixture.lake->blocks.push_back(make_block({1, 2}, {"a", "b"}, {10, 20}));

    Block block = make_block({}, {}, {});
    bool eos = false;
    ASSERT_TRUE(fixture.reader.get_block(&block, &eos).ok());
    EXPECT_EQ(ids_of(block), (std::vector<int32_t> {1, 2}));
}

TEST(FlussUnionLakeReaderTest, SuppressionResumesOnTheNextSuppressedSplit) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({2}, {"b"})).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.plain_split()).ok());

    // Same bucket again: its predicate was kept through the plain split, so the tail is not reread.
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    EXPECT_EQ(fixture.tails_read, (std::vector<std::string> {":0:10:20"}));
    fixture.lake->blocks.push_back(make_block({1, 2}, {"a", "b"}, {10, 20}));

    Block block = make_block({}, {}, {});
    bool eos = false;
    ASSERT_TRUE(fixture.reader.get_block(&block, &eos).ok());
    EXPECT_EQ(ids_of(block), (std::vector<int32_t> {1}));
}

// One bucket's tail is one read, however many of its splits this BE was given. The read is a network
// round trip to fluss; doing it per split would multiply it by the number of files in the bucket.
TEST(FlussUnionLakeReaderTest, ReadsOneBucketsTailOnceHoweverManySplitsItHas) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({2}, {"b"})).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    EXPECT_EQ(fixture.tails_read, (std::vector<std::string> {":0:10:20"}));
}

// Two buckets, two tails, and each split suppressed by its own. Binding them by bucket is what makes
// the tail small; getting the binding wrong is invisible unless the two tails differ.
TEST(FlussUnionLakeReaderTest, SuppressesEachBucketWithItsOwnTail) {
    FlussUnionLakeReader reader;
    auto scan_params = union_scan_params();
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    auto* lake = install_lake_reader(&reader);
    ShardedKVCache cache {2};
    std::vector<std::string> tails_read;
    reader._test_tail_reader = [&](const Tail& tail, Block* out) {
        tails_read.push_back(tail.spec);
        *out = tail.bucket_id == 0 ? make_key_block({1}, {"a"}) : make_key_block({2}, {"b"});
        return Status::OK();
    };
    const auto split = [&](const std::string& tail) {
        format::SplitReadOptions options;
        options.cache = &cache;
        options.current_range = wrapped_lake_split(tail);
        return options;
    };

    ASSERT_TRUE(reader.prepare_split(split(":0:10:20")).ok());
    lake->blocks.push_back(make_block({1, 2}, {"a", "b"}, {10, 20}));
    Block bucket0 = make_block({}, {}, {});
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&bucket0, &eos).ok());
    EXPECT_EQ(ids_of(bucket0), (std::vector<int32_t> {2}));

    ASSERT_TRUE(reader.prepare_split(split(":1:30:40")).ok());
    lake->blocks.push_back(make_block({1, 2}, {"a", "b"}, {10, 20}));
    Block bucket1 = make_block({}, {}, {});
    ASSERT_TRUE(reader.get_block(&bucket1, &eos).ok());
    EXPECT_EQ(ids_of(bucket1), (std::vector<int32_t> {1}));
    EXPECT_EQ(tails_read, (std::vector<std::string> {":0:10:20", ":1:30:40"}));
}

// ------------------------------------------------------------------ what the union half costs

// The tail read is a network round trip to fluss, and the cache is what keeps it to one per bucket.
// Timing it apart from the lake read is how "reading the lake is slow" is told from "preparing to
// read the lake is slow" - so a split that found its bucket's keys already read must add nothing.
TEST(FlussUnionLakeReaderTest, TimesEachTailItReadsAndNotTheCacheHitThatFollows) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({2}, {"b"}), &fixture.profile).ok());
    auto canned_tail_reader = fixture.reader._test_tail_reader;
    fixture.reader._test_tail_reader = [canned_tail_reader](const Tail& tail, Block* out) {
        // RuntimeProfile timers have a coarser resolution than this in-memory fake read on macOS.
        // Make each actual read observable without changing the cache-hit assertion below.
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        return canned_tail_reader(tail, out);
    };
    auto* tail_timer = fixture.profile.get_counter("FlussUnionTailReadTime");
    ASSERT_NE(tail_timer, nullptr);
    EXPECT_EQ(tail_timer->value(), 0);

    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    const auto after_first_bucket = tail_timer->value();
    EXPECT_GT(after_first_bucket, 0);

    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":1:10:20")).ok());
    const auto after_second_bucket = tail_timer->value();
    EXPECT_GT(after_second_bucket, after_first_bucket);

    // Bucket 0 again, and no longer the predicate this reader holds: it goes to the scan's cache,
    // finds the keys already there, and reads nothing.
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    EXPECT_EQ(fixture.tails_read, (std::vector<std::string> {":0:10:20", ":1:10:20"}));
    EXPECT_EQ(fixture.profile.get_counter("FlussUnionTailCacheHitCount")->value(), 1);
    EXPECT_EQ(tail_timer->value(), after_second_bucket);
}

// What the suppression itself costs, per block, growing with the lake half's rows rather than with
// the tail. It is a detail of the block finalization it happens inside, not a rival to it: the
// established FinalizeBlockTime keeps counting it, so its own meaning does not change.
TEST(FlussUnionLakeReaderTest, TimesTheSuppressionAsAPartOfBlockFinalization) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({2, 4}, {"b", "d"}), &fixture.profile).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    fixture.lake->blocks.push_back(
            make_block({1, 2, 3, 4}, {"a", "b", "c", "d"}, {10, 20, 30, 40}));
    auto* suppress_timer = fixture.profile.get_counter("FlussUnionSuppressTime");
    ASSERT_NE(suppress_timer, nullptr);
    EXPECT_EQ(suppress_timer->value(), 0);

    Block block = make_block({}, {}, {});
    bool eos = false;
    ASSERT_TRUE(fixture.reader.get_block(&block, &eos).ok());

    EXPECT_EQ(fixture.profile.get_counter("FlussUnionSuppressedRows")->value(), 2);
    EXPECT_GT(suppress_timer->value(), 0);
    ASSERT_NE(fixture.profile.get_counter("FinalizeBlockTime"), nullptr);
    EXPECT_GE(fixture.profile.get_counter("FinalizeBlockTime")->value(), suppress_timer->value());
}

// The limit exists because a BE is a long-lived process shared by every query on it. Both halves of
// one table count the same thing - change log records over the same offsets - so a table that is
// over the limit is over it on both sides rather than in whichever half ran first.
TEST(FlussUnionLakeReaderTest, RefusesATailLargerThanTheConfiguredLimit) {
    SuppressionFixture over_limit;
    over_limit.scan_params = union_scan_params("$aWQ=,$bmFtZQ==", "2");
    ASSERT_TRUE(over_limit.open(make_key_block({1, 2, 3}, {"a", "b", "c"})).ok());
    const auto status = over_limit.reader.prepare_split(over_limit.split(":0:10:20"));
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("max_tail_rows"), std::string::npos);

    SuppressionFixture at_limit;
    at_limit.scan_params = union_scan_params("$aWQ=,$bmFtZQ==", "3");
    ASSERT_TRUE(at_limit.open(make_key_block({1, 2, 3}, {"a", "b", "c"})).ok());
    EXPECT_TRUE(at_limit.reader.prepare_split(at_limit.split(":0:10:20")).ok());
}

// A tail that reaches this BE in several batches is one tail. Accumulating it batch by batch is
// what keeps the limit from being reached only after the whole of an oversized tail is in memory.
TEST(FlussUnionLakeReaderTest, AccumulatesATailThatArrivesInSeveralBatches) {
    FlussUnionLakeReader reader;
    auto scan_params = union_scan_params();
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    Tail tail;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail(":0:10:20", &tail).ok());

    std::vector<Block> batches {make_key_block({1}, {"a"}), make_key_block({}, {}),
                                make_key_block({3}, {"c"})};
    size_t delivered = 0;
    FlussUnionLakeReader::SuppressionKeys keys;
    ASSERT_TRUE(reader._accumulate_tail_keys(
                              tail,
                              [&](Block* batch, bool* eos) {
                                  if (delivered < batches.size()) {
                                      *batch = batches[delivered++];
                                  }
                                  *eos = delivered >= batches.size();
                                  return Status::OK();
                              },
                              &keys)
                        .ok());
    EXPECT_EQ(keys.keys.rows(), 2);
    EXPECT_EQ(keys.records, 2);
    EXPECT_NE(keys.hash_index, nullptr);
    EXPECT_EQ(ids_of(keys.keys), (std::vector<int32_t> {1, 3}));
}

// A tail names a key once per record it wrote about it -- an update alone writes two -- and what the
// scan then holds for its whole life, once per bucket per partition, is that block. Suppression asks
// only whether a key is in the set, so the repeats are retained for nothing. The record count is kept
// beside them because it, not the retained size, is what the limit counts.
TEST(FlussUnionLakeReaderTest, RetainsEachTailKeyOnceHoweverOftenTheTailNamesIt) {
    FlussUnionLakeReader reader;
    auto scan_params = union_scan_params();
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    Tail tail;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail(":0:10:20", &tail).ok());

    // Key 1 updated twice (four change-log records), key 3 written once.
    std::vector<Block> batches {make_key_block({1, 1}, {"a", "a"}),
                                make_key_block({1, 1, 3}, {"a", "a", "c"})};
    size_t delivered = 0;
    FlussUnionLakeReader::SuppressionKeys keys;
    ASSERT_TRUE(reader._accumulate_tail_keys(
                              tail,
                              [&](Block* batch, bool* eos) {
                                  if (delivered < batches.size()) {
                                      *batch = batches[delivered++];
                                  }
                                  *eos = delivered >= batches.size();
                                  return Status::OK();
                              },
                              &keys)
                        .ok());

    EXPECT_EQ(keys.records, 5);
    EXPECT_EQ(keys.keys.rows(), 2);
    EXPECT_NE(keys.hash_index, nullptr);
    EXPECT_EQ(ids_of(keys.keys), (std::vector<int32_t> {1, 3}));
}

// Only whole key rows are duplicates. A dedup that compared the first key column alone would collapse
// two different composite keys into one, and every lake row carrying the one it dropped would survive
// a suppression that was supposed to remove it.
TEST(FlussUnionLakeReaderTest, KeysThatShareOnlyPartOfACompositeKeyAreBothRetained) {
    FlussUnionLakeReader reader;
    auto scan_params = union_scan_params();
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    Tail tail;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail(":0:10:20", &tail).ok());

    std::vector<Block> batches {make_key_block({1, 1, 1}, {"a", "b", "a"})};
    size_t delivered = 0;
    FlussUnionLakeReader::SuppressionKeys keys;
    ASSERT_TRUE(reader._accumulate_tail_keys(
                              tail,
                              [&](Block* batch, bool* eos) {
                                  if (delivered < batches.size()) {
                                      *batch = batches[delivered++];
                                  }
                                  *eos = delivered >= batches.size();
                                  return Status::OK();
                              },
                              &keys)
                        .ok());

    EXPECT_EQ(keys.records, 3);
    EXPECT_EQ(keys.keys.rows(), 2);
    EXPECT_EQ(ids_of(keys.keys), (std::vector<int32_t> {1, 1}));
    EXPECT_EQ(names_of(keys.keys), (std::vector<std::string> {"a", "b"}));
}

// A split that says nothing about which tail supersedes it cannot be read: reading it as-is returns
// the superseded rows a second time.
TEST(FlussUnionLakeReaderTest, RefusesALakeSplitWithNoTailBoundToIt) {
    FlussUnionLakeReader reader;
    auto scan_params = union_scan_params();
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    install_lake_reader(&reader);
    ShardedKVCache cache {2};

    const auto prepare = [&](TFileRangeDesc range) {
        format::SplitReadOptions options;
        options.cache = &cache;
        options.current_range = std::move(range);
        return reader.prepare_split(options);
    };

    TFileRangeDesc no_params;
    EXPECT_FALSE(prepare(no_params).ok());

    TTableFormatFileDesc empty_fluss_params;
    empty_fluss_params.__set_table_format_type("fluss");
    empty_fluss_params.__set_fluss_params({});
    TFileRangeDesc without_tail;
    without_tail.__set_table_format_params(empty_fluss_params);
    EXPECT_FALSE(prepare(without_tail).ok());

    // A range of fluss's own log can only reach this reader through a dispatch bug, and reading it
    // as a lake split - suppressed or plain - would be silently wrong either way.
    TTableFormatFileDesc wrong_type;
    wrong_type.__set_table_format_type("fluss");
    wrong_type.__set_fluss_params({{"fluss.range_type", "LOG"}, {"fluss.union.tail", ":0:10:20"}});
    TFileRangeDesc not_a_suppression;
    not_a_suppression.__set_table_format_params(wrong_type);
    EXPECT_FALSE(prepare(not_a_suppression).ok());

    TTableFormatFileDesc no_tail_key;
    no_tail_key.__set_table_format_type("fluss");
    no_tail_key.__set_fluss_params({{"fluss.range_type", "LAKE_SUPPRESS"}});
    TFileRangeDesc suppression_without_tail;
    suppression_without_tail.__set_table_format_params(no_tail_key);
    EXPECT_FALSE(prepare(suppression_without_tail).ok());
}

// Reading a suppressed split's block with no suppression built would return the superseded rows.
// This is the state that a future refactor could reach by accident, so it fails rather than passing
// the block through.
TEST(FlussUnionLakeReaderTest, RefusesToReturnABlockWithNoSuppressionBuilt) {
    FlussUnionLakeReader reader;
    auto scan_params = union_scan_params();
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    auto* lake = install_lake_reader(&reader);
    lake->blocks.push_back(make_block({1}, {"a"}, {10}));
    // The state itself, not a path that reaches it: the split claims suppression, none was built.
    reader._current_split_suppressed = true;

    Block block = make_block({}, {}, {});
    bool eos = false;
    EXPECT_FALSE(reader.get_block(&block, &eos).ok());
}

// A pruned split returns no rows, so its bucket's tail is not worth a network round trip.
TEST(FlussUnionLakeReaderTest, DoesNotReadTheTailOfAPrunedSplit) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({1}, {"a"})).ok());
    fixture.lake->prune_next_split = true;
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    EXPECT_TRUE(fixture.tails_read.empty());
    EXPECT_TRUE(fixture.reader.current_split_pruned());
}

// Every split reaches the sibling exactly as it was planned - its path, its byte extent, its paimon
// payload. Rewriting any of it here would reshape a read this reader has no business reshaping.
TEST(FlussUnionLakeReaderTest, ForwardsTheSplitToTheSiblingUntouched) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({1}, {"a"})).ok());
    auto range = wrapped_lake_split(":0:10:20");
    range.__set_path("/warehouse/db.db/lake_pk/bucket-0/data-1.parquet");
    range.__set_start_offset(4);
    range.__set_size(1024);
    format::SplitReadOptions options;
    options.cache = &fixture.cache;
    options.current_range = range;
    ASSERT_TRUE(fixture.reader.prepare_split(options).ok());

    ASSERT_EQ(fixture.lake->prepared_ranges.size(), 1);
    EXPECT_EQ(fixture.lake->prepared_ranges[0], range);
}

TEST(FlussUnionLakeReaderTest, ForwardsLateConjunctsToTheLakeReader) {
    FlussUnionLakeReader reader;
    auto scan_params = union_scan_params();
    ASSERT_TRUE(init_reader(&reader, &scan_params).ok());
    auto* lake = install_lake_reader(&reader);

    const auto snapshot = reader._predicate_snapshot;
    ASSERT_NE(snapshot, nullptr);
    ASSERT_TRUE(reader.refresh_conjuncts({}, std::nullopt, false, snapshot).ok());
    EXPECT_EQ(lake->_predicate_snapshot, snapshot);
    EXPECT_EQ(lake->refresh_calls, 1);
}

TEST(FlussUnionLakeReaderTest, DoesNotHoldTheCacheShardLockWhileReadingATail) {
    ShardedKVCache cache {1};
    auto scan_params = union_scan_params();
    FlussUnionLakeReader first;
    FlussUnionLakeReader second;
    ASSERT_TRUE(init_reader(&first, &scan_params).ok());
    ASSERT_TRUE(init_reader(&second, &scan_params).ok());
    install_lake_reader(&first);
    install_lake_reader(&second);

    std::mutex mutex;
    std::condition_variable cv;
    bool first_reading = false;
    bool release_first = false;
    bool second_reading = false;
    first._test_tail_reader = [&](const Tail&, Block* out) {
        std::unique_lock<std::mutex> lock(mutex);
        first_reading = true;
        cv.notify_all();
        cv.wait(lock, [&] { return release_first; });
        *out = make_key_block({1}, {"a"});
        return Status::OK();
    };
    second._test_tail_reader = [&](const Tail&, Block* out) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            second_reading = true;
        }
        cv.notify_all();
        *out = make_key_block({2}, {"b"});
        return Status::OK();
    };

    auto options = [&](const std::string& tail) {
        format::SplitReadOptions value;
        value.cache = &cache;
        value.current_range = wrapped_lake_split(tail);
        return value;
    };
    Status first_status;
    Status second_status;
    std::thread first_thread([&] { first_status = first.prepare_split(options(":0:10:20")); });
    bool first_entered;
    {
        std::unique_lock<std::mutex> lock(mutex);
        first_entered = cv.wait_for(lock, std::chrono::seconds(2), [&] { return first_reading; });
        if (!first_entered) {
            release_first = true;
        }
    }
    if (!first_entered) {
        cv.notify_all();
        first_thread.join();
        FAIL() << "the first tail reader did not start";
    }
    std::thread second_thread([&] { second_status = second.prepare_split(options(":1:10:20")); });
    bool entered_while_first_blocked;
    {
        std::unique_lock<std::mutex> lock(mutex);
        entered_while_first_blocked =
                cv.wait_for(lock, std::chrono::seconds(1), [&] { return second_reading; });
        release_first = true;
    }
    cv.notify_all();
    first_thread.join();
    second_thread.join();

    EXPECT_TRUE(entered_while_first_blocked)
            << "network reads for different tails must not serialize on the cache shard";
    EXPECT_TRUE(first_status.ok()) << first_status.to_string();
    EXPECT_TRUE(second_status.ok()) << second_status.to_string();
}

TEST(FlussUnionLakeReaderTest, ClosesTheLakeHalf) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({1}, {"a"})).ok());
    ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:10:20")).ok());
    ASSERT_TRUE(fixture.reader.close().ok());
    EXPECT_TRUE(fixture.lake->closed);
    EXPECT_TRUE(fixture.reader._suppression == nullptr);
}

} // namespace
// Every test uses the production fast paths, including the scan-local compatibility cache.
TEST(FlussUnionLakeReaderTest, FastIntegerKeysHandleSortedAndUnsortedBatches) {
    for (const std::vector<int32_t>& ids : {std::vector<int32_t> {1, 2, 3, 4}, {4, 2, 1, 3}}) {
        auto params = union_scan_params("$aWQ=");
        FlussUnionLakeReader reader;
        ASSERT_TRUE(init_reader(&reader, &params).ok());
        auto* lake = install_lake_reader(&reader);
        auto key = ColumnInt32::create();
        key->insert_value(2);
        key->insert_value(4);
        Block keys;
        keys.insert({std::move(key), int_type(), "id"});
        reader._test_tail_reader = [keys](const Tail&, Block* out) {
            *out = keys;
            return Status::OK();
        };
        ShardedKVCache cache {2};
        format::SplitReadOptions options;
        options.cache = &cache;
        options.current_range = wrapped_lake_split(":0:100:110");
        ASSERT_TRUE(reader.prepare_split(options).ok());
        ASSERT_NE(nullptr, reader._fast_keys);
        lake->blocks.push_back(make_block(ids, {"a", "b", "c", "d"}, {10, 20, 30, 40}));
        Block result;
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&result, &eos).ok());
        std::vector<int32_t> expected;
        for (auto id : ids) {
            if (id != 2 && id != 4) {
                expected.push_back(id);
            }
        }
        EXPECT_EQ(expected, ids_of(result));
    }
}

TEST(FlussUnionLakeReaderTest, ProcessCacheReusesOnlyTheSameVersionedTail) {
    static std::atomic<int64_t> next_table_id {901};
    const auto table_id = next_table_id.fetch_add(2);
    SuppressionFixture first;
    first.scan_params.fluss_properties["fluss.table_id"] = std::to_string(table_id);
    first.scan_params.fluss_properties["fluss.schema_id"] = "1";
    ASSERT_TRUE(first.open(make_key_block({2}, {"b"})).ok());
    ASSERT_TRUE(first.reader.prepare_split(first.split(":0:120:130")).ok());
    EXPECT_EQ(1, first.tails_read.size());
    ASSERT_NE(nullptr, first.reader._packed_keys);

    SuppressionFixture hit;
    hit.scan_params = first.scan_params;
    ASSERT_TRUE(hit.open(make_key_block({3}, {"c"})).ok());
    ASSERT_TRUE(hit.reader.prepare_split(hit.split(":0:120:130")).ok());
    EXPECT_TRUE(hit.tails_read.empty());
    hit.lake->blocks.push_back(make_block({1, 2, 3}, {"a", "b", "c"}, {10, 20, 30}));
    Block result;
    bool eos = false;
    ASSERT_TRUE(hit.reader.get_block(&result, &eos).ok());
    EXPECT_EQ((std::vector<int32_t> {1, 3}), ids_of(result));

    SuppressionFixture recreated;
    recreated.scan_params = first.scan_params;
    recreated.scan_params.fluss_properties["fluss.table_id"] = std::to_string(table_id + 1);
    ASSERT_TRUE(recreated.open(make_key_block({3}, {"c"})).ok());
    ASSERT_TRUE(recreated.reader.prepare_split(recreated.split(":0:120:130")).ok());
    EXPECT_EQ(1, recreated.tails_read.size());
    Tail tail;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail(":0:120:130", &tail).ok());
    EXPECT_NE(first.reader._tail_cache_key(tail), recreated.reader._tail_cache_key(tail));
    ASSERT_TRUE(first.reader.close().ok());
    EXPECT_NE(nullptr, hit.reader._current_keys);
}

static std::string colliding_tail_spec(const FlussUnionLakeReader& reader, const Tail& warm) {
    const auto stripe = std::hash<std::string>()(reader._tail_cache_key(warm)) % 32;
    for (int bucket = 1; bucket <= 65536; ++bucket) {
        Tail candidate = warm;
        candidate.bucket_id = bucket;
        candidate.spec = candidate.partition_id + ":" + std::to_string(bucket) + ":" +
                         std::to_string(candidate.start_offset) + ":" +
                         std::to_string(candidate.stop_offset);
        if (std::hash<std::string>()(reader._tail_cache_key(candidate)) % 32 == stripe) {
            return candidate.spec;
        }
    }
    return {};
}

static void expect_cached_tail_suppression(SuppressionFixture& fixture) {
    fixture.lake->blocks.push_back(make_block({1, 2, 3}, {"a", "b", "c"}, {10, 20, 30}));
    Block result;
    bool eos = false;
    ASSERT_TRUE(fixture.reader.get_block(&result, &eos).ok());
    EXPECT_EQ((std::vector<int32_t> {1, 3}), ids_of(result));
}

TEST(FlussUnionLakeReaderTest, ProcessCacheHitDoesNotWaitForACollidingTailLoad) {
    SuppressionFixture warm;
    static std::atomic<int64_t> next_table_id {4901};
    warm.scan_params.fluss_properties["fluss.table_id"] =
            std::to_string(next_table_id.fetch_add(1));
    warm.scan_params.fluss_properties["fluss.schema_id"] = "1";
    ASSERT_TRUE(warm.open(make_key_block({2}, {"b"})).ok());
    const std::string warm_spec = ":0:120:130";
    Tail warm_tail;
    ASSERT_TRUE(FlussUnionLakeReader::parse_tail(warm_spec, &warm_tail).ok());
    const auto cold_spec = colliding_tail_spec(warm.reader, warm_tail);
    ASSERT_FALSE(cold_spec.empty());
    ASSERT_TRUE(warm.reader.prepare_split(warm.split(warm_spec)).ok());

    SuppressionFixture cold;
    SuppressionFixture hit;
    cold.scan_params = hit.scan_params = warm.scan_params;
    ASSERT_TRUE(cold.open(make_key_block({3}, {"c"})).ok());
    ASSERT_TRUE(hit.open(make_key_block({4}, {"d"})).ok());
    std::mutex mutex;
    std::condition_variable cv;
    bool loading = false;
    bool release = false;
    bool hit_finished = false;
    cold.reader._test_tail_reader = [&](const Tail& tail, Block* out) {
        cold.tails_read.push_back(tail.spec);
        std::unique_lock lock(mutex);
        loading = true;
        cv.notify_all();
        cv.wait(lock, [&] { return release; });
        *out = make_key_block({3}, {"c"});
        return Status::OK();
    };
    Status cold_status;
    Status hit_status;
    std::thread cold_thread(
            [&] { cold_status = cold.reader.prepare_split(cold.split(cold_spec)); });
    bool entered;
    {
        std::unique_lock lock(mutex);
        entered = cv.wait_for(lock, std::chrono::seconds(5), [&] { return loading; });
    }
    std::thread hit_thread([&] {
        hit_status = hit.reader.prepare_split(hit.split(warm_spec));
        std::lock_guard lock(mutex);
        hit_finished = true;
        cv.notify_all();
    });
    bool hit_before_release;
    {
        std::unique_lock lock(mutex);
        hit_before_release =
                cv.wait_for(lock, std::chrono::seconds(2), [&] { return hit_finished; });
        release = true;
    }
    cv.notify_all();
    cold_thread.join();
    hit_thread.join();
    ASSERT_TRUE(entered);
    EXPECT_TRUE(hit_before_release) << "a cached tail must bypass another tail's network load";
    EXPECT_TRUE(cold_status.ok()) << cold_status.to_string();
    EXPECT_TRUE(hit_status.ok()) << hit_status.to_string();
    EXPECT_TRUE(hit.tails_read.empty());
    EXPECT_EQ(1, cold.tails_read.size());
    expect_cached_tail_suppression(hit);
}

TEST(FlussUnionLakeReaderTest, ReleasesProcessTailEntriesDuringExecEnvCacheTeardown) {
    static std::atomic<int64_t> next_table_id {5901};
    std::weak_ptr<const EqualityDeleteHashIndex> retained;
    {
        SuppressionFixture fixture;
        fixture.scan_params.fluss_properties["fluss.table_id"] =
                std::to_string(next_table_id.fetch_add(1));
        fixture.scan_params.fluss_properties["fluss.schema_id"] = "1";
        ASSERT_TRUE(fixture.open(make_key_block({2}, {"b"})).ok());
        ASSERT_TRUE(fixture.reader.prepare_split(fixture.split(":0:120:130")).ok());
        retained = fixture.reader._current_keys->hash_index;
    }
    EXPECT_FALSE(retained.expired());
    auto* env = ExecEnv::GetInstance();
    env->destroy_fluss_union_tail_cache();
    EXPECT_EQ(nullptr, env->get_fluss_union_tail_cache());
    EXPECT_TRUE(retained.expired()) << "tail columns must be freed before CacheManager teardown";
    env->init_fluss_union_tail_cache();
}

TEST(FlussUnionLakeReaderTest, PackedCompositeKeysPreserveFieldBoundaries) {
    auto one = ColumnString::create();
    auto two = ColumnString::create();
    one->insert_data("ab", 2);
    one->insert_data("a", 1);
    two->insert_data("c", 1);
    two->insert_data("bc", 2);
    Block keys;
    keys.insert({std::move(one), string_type(), "a"});
    keys.insert({std::move(two), string_type(), "b"});
    auto packed = FlussUnionLakeReader::build_packed_keys(keys);
    ASSERT_NE(nullptr, packed);
    EXPECT_EQ(2, packed->keys.size());
    EXPECT_EQ(nullptr, FlussUnionLakeReader::build_int_keys(keys));
}

TEST(FlussUnionLakeReaderTest, RetainsLegacyKeysAfterScanCacheDestruction) {
    SuppressionFixture fixture;
    ASSERT_TRUE(fixture.open(make_key_block({2}, {"b"})).ok());
    auto cache = std::make_unique<ShardedKVCache>(1);
    auto options = fixture.split(":0:10:20");
    options.cache = cache.get();
    ASSERT_TRUE(fixture.reader.prepare_split(options).ok());
    std::weak_ptr<const FlussUnionLakeReader::SuppressionKeys> retained =
            fixture.reader._current_keys;
    cache.reset();
    ASSERT_FALSE(retained.expired());

    fixture.lake->blocks.push_back(make_block({1, 2}, {"a", "b"}, {10, 20}));
    Block block = make_block({}, {}, {});
    bool eos = false;
    ASSERT_TRUE(fixture.reader.get_block(&block, &eos).ok());
    EXPECT_EQ(ids_of(block), (std::vector<int32_t> {1}));
    ASSERT_TRUE(fixture.reader.close().ok());
    EXPECT_TRUE(retained.expired());
}

} // namespace doris::format::fluss
