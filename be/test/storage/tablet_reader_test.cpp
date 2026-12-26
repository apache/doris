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

#include "storage/tablet/tablet_reader.h"

#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "storage/delete/delete_handler.h"
#include "storage/olap_scan_common.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/beta_rowset_reader.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/schema.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"

namespace doris {

class TabletReaderTest : public testing::Test {
protected:
    static TabletSchemaSPtr create_schema(
            const std::vector<std::pair<std::string, int32_t>>& name_and_uid,
            KeysType keys_type = KeysType::DUP_KEYS) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(keys_type);
        bool first = true;
        for (const auto& [name, uid] : name_and_uid) {
            auto* col = schema_pb.add_column();
            col->set_unique_id(uid);
            col->set_name(name);
            col->set_type("INT");
            col->set_is_key(first);
            col->set_is_nullable(!first);
            first = false;
        }
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(schema_pb);
        return schema;
    }

    // Build a DeleteHandler initialized with a single delete-predicate rowset.
    static void init_delete_handler(DeleteHandler& handler, const TabletSchemaSPtr& schema,
                                    const DeletePredicatePB& delete_predicate,
                                    ReadSchemaSPtr* read_schema) {
        auto rs_meta = std::make_shared<RowsetMeta>();
        rs_meta->set_tablet_schema(schema);
        rs_meta->set_version(Version(2, 2));
        rs_meta->set_delete_predicate(delete_predicate);
        *read_schema = std::make_shared<ReadSchema>(schema->columns());
        std::vector<TabletColumn> dropped_columns;
        ASSERT_TRUE(handler.init({rs_meta}, /*version=*/100, *read_schema, &dropped_columns).ok());
        (*read_schema)->append_dropped_columns(std::move(dropped_columns));
    }

    // Give `reader` a tablet with the given keys type. Its only key column is k1.
    static void init_tablet(StorageEngine& engine, TabletReader& reader, KeysType keys_type,
                            bool enable_mow) {
        auto tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->set_enable_unique_key_merge_on_write(enable_mow);
        reader._tablet = std::make_shared<Tablet>(engine, std::move(tablet_meta), nullptr);
        reader._tablet_schema = create_schema({{"k1", 10}, {"v1", 12}}, keys_type);
        reader._read_schema = std::make_shared<ReadSchema>(reader._tablet_schema->columns());
    }

    // Set up the order-by key columns for a storage TopN that sorts by the first
    // `num_prefix_columns` key columns.
    static Status init_storage_topn(TabletReader& reader, size_t num_prefix_columns) {
        TabletReader::ReaderParams params;
        params.read_orderby_key_num_prefix_columns = num_prefix_columns;
        params.read_orderby_key_limit = 10;
        return reader._init_orderby_keys_param(params);
    }
};

// The delete columns (resolved by the delete handler to read-schema ordinals) are mapped to their
// column unique ids and stripped from all_access_paths; unrelated columns keep their paths.
TEST_F(TabletReaderTest, remove_delete_columns_from_access_paths) {
    auto schema = create_schema({{"k1", 10}, {"k2", 11}, {"v1", 12}, {"v2", 13}, {"v4", 15}});

    DeletePredicatePB delete_predicate;
    auto* p1 = delete_predicate.add_sub_predicates_v2(); // k1 -> erase 10
    p1->set_column_name("k1");
    p1->set_column_unique_id(10);
    p1->set_op("=");
    p1->set_cond_value("1");
    auto* p2 = delete_predicate.add_sub_predicates_v2(); // v1 -> erase 12
    p2->set_column_name("v1");
    p2->set_column_unique_id(12);
    p2->set_op("=");
    p2->set_cond_value("2");
    auto* in1 = delete_predicate.add_in_predicates(); // k2 IN (...) -> erase 11
    in1->set_column_name("k2");
    in1->set_column_unique_id(11);
    in1->set_is_not_in(false);
    in1->add_values("3");
    in1->add_values("4");

    DeleteHandler handler;
    ReadSchemaSPtr read_schema;
    init_delete_handler(handler, schema, delete_predicate, &read_schema);

    std::map<int32_t, TColumnAccessPaths> access_paths;
    for (int32_t uid : {10, 11, 12, 13, 15}) {
        access_paths[uid] = TColumnAccessPaths {};
    }

    TabletReader::remove_delete_columns_from_access_paths(handler, *read_schema, access_paths);

    EXPECT_EQ(size_t(2), access_paths.size());
    EXPECT_EQ(size_t(1), access_paths.count(13)) << "non-delete column must keep its access path";
    EXPECT_EQ(size_t(1), access_paths.count(15)) << "non-delete column must keep its access path";
    for (int32_t uid : {10, 11, 12}) {
        EXPECT_EQ(size_t(0), access_paths.count(uid)) << "delete column " << uid << " not erased";
    }
}

// A delete condition whose column has no access path leaves the map untouched.
TEST_F(TabletReaderTest, remove_delete_columns_keeps_unrelated_paths) {
    auto schema = create_schema({{"k1", 10}, {"v1", 12}});

    DeletePredicatePB delete_predicate;
    auto* p1 = delete_predicate.add_sub_predicates_v2();
    p1->set_column_name("k1");
    p1->set_column_unique_id(10);
    p1->set_op("=");
    p1->set_cond_value("1");

    DeleteHandler handler;
    ReadSchemaSPtr read_schema;
    init_delete_handler(handler, schema, delete_predicate, &read_schema);

    std::map<int32_t, TColumnAccessPaths> access_paths;
    access_paths[12] = TColumnAccessPaths {};
    access_paths[15] = TColumnAccessPaths {};

    TabletReader::remove_delete_columns_from_access_paths(handler, *read_schema, access_paths);

    EXPECT_EQ(size_t(2), access_paths.size());
}

TEST_F(TabletReaderTest, initializes_unbounded_key_ranges) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    for (const auto& [name, uid] :
         std::vector<std::pair<std::string, int32_t>> {{"k1", 10}, {"k2", 11}}) {
        auto* col = schema_pb.add_column();
        col->set_unique_id(uid);
        col->set_name(name);
        col->set_type("INT");
        col->set_is_key(true);
        col->set_is_nullable(false);
    }
    auto two_key_schema = std::make_shared<TabletSchema>();
    two_key_schema->init_from_pb(schema_pb);

    auto tuple1 = [](int32_t a) {
        OlapTuple t;
        t.add_field(Field::create_field<TYPE_INT>(a));
        return t;
    };
    auto tuple2 = [](int32_t a, int32_t b) {
        OlapTuple t;
        t.add_field(Field::create_field<TYPE_INT>(a));
        t.add_field(Field::create_field<TYPE_INT>(b));
        return t;
    };

    // Unbounded single-column ranges preserve per-range inclusivity flags.
    {
        RawKeyRange upper_only {.lower = std::nullopt,
                                .upper = tuple1(10),
                                .include_lower = false,
                                .include_upper = true};
        RawKeyRange lower_only {.lower = tuple1(20),
                                .upper = std::nullopt,
                                .include_lower = true,
                                .include_upper = false};
        TabletReader::ReaderParams params;
        params.key_ranges = {&upper_only, &lower_only};

        TabletReader reader;
        reader._tablet_schema = two_key_schema;
        ASSERT_TRUE(reader._init_keys_param(params).ok());
        ASSERT_EQ(reader._bound_key_ranges.size(), 2);
        EXPECT_FALSE(reader._bound_key_ranges[0].has_lower());
        EXPECT_TRUE(reader._bound_key_ranges[0].has_upper());
        EXPECT_FALSE(reader._bound_key_ranges[0].include_lower);
        EXPECT_TRUE(reader._bound_key_ranges[0].include_upper);
        EXPECT_TRUE(reader._bound_key_ranges[1].has_lower());
        EXPECT_FALSE(reader._bound_key_ranges[1].has_upper());
        EXPECT_TRUE(reader._bound_key_ranges[1].include_lower);
        EXPECT_FALSE(reader._bound_key_ranges[1].include_upper);
    }

    // Multiple asymmetric prefix-truncated ranges with matching wider width (2 cols) succeed.
    {
        RawKeyRange r0 {.lower = tuple2(1, 10),
                        .upper = tuple1(1),
                        .include_lower = false,
                        .include_upper = true};
        RawKeyRange r1 {.lower = tuple2(3, 30),
                        .upper = tuple1(3),
                        .include_lower = true,
                        .include_upper = true};
        TabletReader::ReaderParams params;
        params.key_ranges = {&r0, &r1};

        TabletReader reader;
        reader._tablet_schema = two_key_schema;
        ASSERT_TRUE(reader._init_keys_param(params).ok());
        ASSERT_EQ(reader._bound_key_ranges.size(), 2);
        EXPECT_EQ(reader._bound_key_ranges[0].lower->field_count(), 2);
        EXPECT_EQ(reader._bound_key_ranges[0].upper->field_count(), 1);
        EXPECT_FALSE(reader._bound_key_ranges[0].include_lower);
        EXPECT_TRUE(reader._bound_key_ranges[0].include_upper);
        EXPECT_EQ(reader._bound_key_ranges[1].lower->field_count(), 2);
        EXPECT_EQ(reader._bound_key_ranges[1].upper->field_count(), 1);
        EXPECT_TRUE(reader._bound_key_ranges[1].include_lower);
    }

    // Mismatched wider widths across ranges, empty bounds, and 0-column tuples return INVALID_ARGUMENT.
    {
        RawKeyRange one_col {.lower = tuple1(1),
                             .upper = tuple1(5),
                             .include_lower = true,
                             .include_upper = true};
        RawKeyRange two_col {.lower = tuple2(10, 1),
                             .upper = tuple2(10, 9),
                             .include_lower = true,
                             .include_upper = true};
        TabletReader::ReaderParams mismatch_params;
        mismatch_params.key_ranges = {&one_col, &two_col};
        TabletReader reader;
        reader._tablet_schema = two_key_schema;
        EXPECT_TRUE(reader._init_keys_param(mismatch_params).is<ErrorCode::INVALID_ARGUMENT>());

        RawKeyRange no_bounds {};
        TabletReader::ReaderParams no_bound_params;
        no_bound_params.key_ranges = {&no_bounds};
        EXPECT_TRUE(reader._init_keys_param(no_bound_params).is<ErrorCode::INVALID_ARGUMENT>());

        RawKeyRange zero_col {.lower = OlapTuple {}, .upper = std::nullopt};
        TabletReader::ReaderParams zero_col_params;
        zero_col_params.key_ranges = {&zero_col};
        EXPECT_TRUE(reader._init_keys_param(zero_col_params).is<ErrorCode::INVALID_ARGUMENT>());
    }

    // Empty ([k, k), (k, k], (k, k)) and inverted (lower > upper) ranges return INVALID_ARGUMENT,
    // while closed point [k, k] and valid asymmetric prefix bounds succeed.
    {
        auto check_single = [&](const TabletSchemaSPtr& schema, const RawKeyRange& r) {
            TabletReader::ReaderParams params;
            params.key_ranges = {&r};
            TabletReader reader;
            reader._tablet_schema = schema;
            return reader._init_keys_param(params);
        };

        EXPECT_TRUE(check_single(two_key_schema, RawKeyRange {tuple1(256), tuple1(256), true, true})
                            .ok());
        EXPECT_TRUE(
                check_single(two_key_schema, RawKeyRange {tuple1(256), tuple1(256), true, false})
                        .is<ErrorCode::INVALID_ARGUMENT>());
        EXPECT_TRUE(
                check_single(two_key_schema, RawKeyRange {tuple1(256), tuple1(256), false, true})
                        .is<ErrorCode::INVALID_ARGUMENT>());
        EXPECT_TRUE(
                check_single(two_key_schema, RawKeyRange {tuple1(256), tuple1(256), false, false})
                        .is<ErrorCode::INVALID_ARGUMENT>());
        EXPECT_TRUE(check_single(two_key_schema, RawKeyRange {tuple1(512), tuple1(256), true, true})
                            .is<ErrorCode::INVALID_ARGUMENT>());

        EXPECT_TRUE(
                check_single(two_key_schema, RawKeyRange {tuple2(1, 10), tuple1(1), true, false})
                        .is<ErrorCode::INVALID_ARGUMENT>());
        EXPECT_TRUE(
                check_single(two_key_schema, RawKeyRange {tuple1(1), tuple2(1, 10), false, true})
                        .is<ErrorCode::INVALID_ARGUMENT>());
        EXPECT_TRUE(check_single(two_key_schema, RawKeyRange {tuple1(1), tuple2(1, 10), true, true})
                            .ok());

        auto make_str_schema = [](const std::string& type, int32_t len) {
            TabletSchemaPB pb;
            pb.set_keys_type(KeysType::DUP_KEYS);
            auto* col = pb.add_column();
            col->set_unique_id(10);
            col->set_name("s");
            col->set_type(type);
            col->set_length(len);
            col->set_index_length(len);
            col->set_is_key(true);
            col->set_is_nullable(false);
            auto s = std::make_shared<TabletSchema>();
            s->init_from_pb(pb);
            return s;
        };
        auto str_tuple = []<PrimitiveType P>(std::string v) {
            OlapTuple t;
            t.add_field(Field::create_field<P>(std::move(v)));
            return t;
        };

        auto varchar_schema = make_str_schema("VARCHAR", 8);
        EXPECT_TRUE(
                check_single(varchar_schema, RawKeyRange {str_tuple.operator()<TYPE_VARCHAR>("a"),
                                                          str_tuple.operator()<TYPE_VARCHAR>(
                                                                  std::string("a\x01", 2)),
                                                          false, true})
                        .ok());
        EXPECT_TRUE(check_single(varchar_schema,
                                 RawKeyRange {str_tuple.operator()<TYPE_VARCHAR>(
                                                      std::string("a\x02", 2)),
                                              str_tuple.operator()<TYPE_VARCHAR>("a"), true, true})
                            .is<ErrorCode::INVALID_ARGUMENT>());

        auto char_schema = make_str_schema("CHAR", 4);
        EXPECT_TRUE(check_single(char_schema, RawKeyRange {str_tuple.operator()<TYPE_CHAR>("a"),
                                                           str_tuple.operator()<TYPE_CHAR>(
                                                                   std::string("a\0", 2)),
                                                           true, false})
                            .ok());
        EXPECT_TRUE(check_single(char_schema, RawKeyRange {str_tuple.operator()<TYPE_CHAR>("a"),
                                                           str_tuple.operator()<TYPE_CHAR>(
                                                                   std::string("a\0", 2)),
                                                           false, false})
                            .ok());
        EXPECT_TRUE(check_single(char_schema,
                                 RawKeyRange {str_tuple.operator()<TYPE_CHAR>("a"),
                                              str_tuple.operator()<TYPE_CHAR>("a"), true, false})
                            .is<ErrorCode::INVALID_ARGUMENT>());

        TabletSchemaPB date_pb;
        date_pb.set_keys_type(DUP_KEYS);
        date_pb.set_num_short_key_columns(1);
        auto* date_col = date_pb.add_column();
        date_col->set_unique_id(1);
        date_col->set_name("dt");
        date_col->set_type("DATE");
        date_col->set_length(3);
        date_col->set_index_length(3);
        date_col->set_is_key(true);
        date_col->set_is_nullable(false);
        auto date_schema = std::make_shared<TabletSchema>();
        date_schema->init_from_pb(date_pb);

        VecDateTimeValue dt_hi;
        dt_hi.unchecked_set_time(2024, 2, 1, 0, 0, 0);
        dt_hi.cast_to_date();
        ColumnValueRange<TYPE_DATE> dt_range("dt", false, -1, -1);
        static_cast<void>(dt_range.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, dt_hi));
        OlapScanKeys scan_keys;
        scan_keys.set_is_convertible(false);
        bool exact_value = true;
        bool eos = false;
        bool should_break = false;
        ASSERT_TRUE(scan_keys.extend_scan_key<TYPE_DATE>(dt_range, 48, &exact_value, &eos,
                                                         &should_break));
        ASSERT_EQ(scan_keys.key_ranges().size(), 1);
        EXPECT_TRUE(check_single(date_schema, scan_keys.key_ranges()[0]).ok());
    }
}

TEST_F(TabletReaderTest, beta_rowset_reader_hashes_key_ranges_without_mutating_shared_digest) {
    auto schema = create_schema({{"k1", 10}, {"v1", 12}});
    auto read_schema = std::make_shared<ReadSchema>(schema->columns());

    auto make_empty_rowset = [&](int64_t version) {
        RowsetMetaPB pb;
        pb.set_rowset_id(0);
        pb.set_rowset_id_v2(fmt::format("020000000000000{}", version));
        pb.set_tablet_id(100);
        pb.set_start_version(version);
        pb.set_end_version(version);
        pb.set_num_rows(0);
        pb.set_num_segments(0);
        pb.set_segments_overlap_pb(NONOVERLAPPING);
        schema->to_schema_pb(pb.mutable_tablet_schema());
        auto meta = std::make_shared<RowsetMeta>();
        meta->init_from_pb(pb);
        return std::shared_ptr<BetaRowset>(new BetaRowset(schema, meta, ""));
    };

    auto rs1 = make_empty_rowset(2);
    auto rs2 = make_empty_rowset(3);

    auto make_bound = [&](std::optional<int32_t> lo, bool inc_lo, std::optional<int32_t> hi,
                          bool inc_hi) {
        BoundKeyRange range;
        range.include_lower = inc_lo;
        range.include_upper = inc_hi;
        if (lo.has_value()) {
            OlapTuple t;
            t.add_field(Field::create_field<TYPE_INT>(*lo));
            EXPECT_TRUE(range.lower.emplace().init(schema, t).ok());
        }
        if (hi.has_value()) {
            OlapTuple t;
            t.add_field(Field::create_field<TYPE_INT>(*hi));
            EXPECT_TRUE(range.upper.emplace().init(schema, t).ok());
        }
        return range;
    };

    constexpr uint64_t kBaseDigest = 0x9e3779b97f4a7c15ULL;
    std::vector<BoundKeyRange> lower_closed;
    lower_closed.push_back(make_bound(10, true, std::nullopt, false));

    RowsetReaderContext shared_ctx;
    shared_ctx.read_schema = read_schema;
    shared_ctx.condition_cache_digest = kBaseDigest;
    shared_ctx.key_ranges = &lower_closed;

    BetaRowsetReader reader1(rs1);
    BetaRowsetReader reader2(rs2);
    std::vector<RowwiseIteratorUPtr> iters1;
    std::vector<RowwiseIteratorUPtr> iters2;
    ASSERT_TRUE(reader1.get_segment_iterators(&shared_ctx, &iters1).ok());
    ASSERT_TRUE(reader2.get_segment_iterators(&shared_ctx, &iters2).ok());

    EXPECT_EQ(shared_ctx.condition_cache_digest, kBaseDigest);
    EXPECT_NE(reader1._read_options.condition_cache_digest, 0);
    EXPECT_NE(reader1._read_options.condition_cache_digest, kBaseDigest);
    EXPECT_EQ(reader1._read_options.condition_cache_digest,
              reader2._read_options.condition_cache_digest);

    auto compute_digest = [&](std::vector<BoundKeyRange> ranges) {
        RowsetReaderContext ctx;
        ctx.read_schema = read_schema;
        ctx.condition_cache_digest = kBaseDigest;
        ctx.key_ranges = &ranges;
        BetaRowsetReader reader(rs1);
        std::vector<RowwiseIteratorUPtr> iters;
        EXPECT_TRUE(reader.get_segment_iterators(&ctx, &iters).ok());
        return reader._read_options.condition_cache_digest;
    };

    std::vector<BoundKeyRange> upper_closed;
    upper_closed.push_back(make_bound(std::nullopt, false, 10, true));
    std::vector<BoundKeyRange> lower_open;
    lower_open.push_back(make_bound(10, false, std::nullopt, false));
    std::vector<BoundKeyRange> full_scan;

    const uint64_t d_lower_closed = reader1._read_options.condition_cache_digest;
    const uint64_t d_upper_closed = compute_digest(std::move(upper_closed));
    const uint64_t d_lower_open = compute_digest(std::move(lower_open));
    const uint64_t d_full_scan = compute_digest(std::move(full_scan));

    std::set<uint64_t> distinct {d_lower_closed, d_upper_closed, d_lower_open, d_full_scan};
    EXPECT_EQ(distinct.size(), 4);
}

// A delete predicate is bound to the historical column identity, not merely its name. This is
// critical for DROP COLUMN x followed by ADD COLUMN x: the old delete must not filter the new x.
TEST_F(TabletReaderTest, delete_predicate_keeps_dropped_same_name_column_identity) {
    auto historical_schema = create_schema({{"k", 10}, {"x", 11}});
    auto current_schema = create_schema({{"k", 10}, {"x", 20}});

    for (bool predicate_has_uid : {true, false}) {
        SCOPED_TRACE(predicate_has_uid ? "predicate with uid" : "legacy predicate without uid");

        DeletePredicatePB delete_predicate;
        if (predicate_has_uid) {
            auto* predicate = delete_predicate.add_sub_predicates_v2();
            predicate->set_column_name("x");
            predicate->set_column_unique_id(11);
            predicate->set_op("=");
            predicate->set_cond_value("7");
        } else {
            delete_predicate.add_sub_predicates("x='7'");
        }

        auto rowset_meta = std::make_shared<RowsetMeta>();
        rowset_meta->set_tablet_schema(historical_schema);
        rowset_meta->set_version(Version(2, 2));
        rowset_meta->set_delete_predicate(delete_predicate);

        auto read_schema = std::make_shared<ReadSchema>(current_schema->columns());
        std::vector<TabletColumn> dropped_columns;
        DeleteHandler handler;
        auto st = handler.init({rowset_meta}, /*version=*/100, read_schema, &dropped_columns);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(1, dropped_columns.size());
        EXPECT_EQ("x", dropped_columns[0].name());
        EXPECT_EQ(11, dropped_columns[0].unique_id());

        read_schema->append_dropped_columns(std::move(dropped_columns));
        EXPECT_EQ(1, read_schema->ordinal_by_uid(20));
        EXPECT_EQ(2, read_schema->ordinal_by_uid(11));

        AndBlockColumnPredicate delete_conditions;
        std::unordered_map<int32_t, std::vector<std::shared_ptr<const ColumnPredicate>>>
                delete_zone_maps;
        handler.get_delete_conditions_after_version(0, &delete_conditions, &delete_zone_maps);

        std::set<std::shared_ptr<const ColumnPredicate>> predicates;
        delete_conditions.get_all_column_predicate(predicates);
        ASSERT_EQ(1, predicates.size());
        EXPECT_EQ(2, (*predicates.begin())->column_id());
        EXPECT_EQ(0, delete_zone_maps.count(1));
        EXPECT_EQ(1, delete_zone_maps.count(2));
    }
}

// DUP and merge-on-write tablets give storage TopN the leading key columns to sort by.
TEST_F(TabletReaderTest, storage_topn_sorts_by_leading_key_columns) {
    StorageEngine engine({});
    TabletReader dup_reader;
    init_tablet(engine, dup_reader, KeysType::DUP_KEYS, /*enable_mow=*/false);
    auto st = init_storage_topn(dup_reader, 1);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(std::vector<uint32_t>({0}), dup_reader._orderby_key_columns);

    TabletReader mow_reader;
    init_tablet(engine, mow_reader, KeysType::UNIQUE_KEYS, /*enable_mow=*/true);
    st = init_storage_topn(mow_reader, 1);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(std::vector<uint32_t>({0}), mow_reader._orderby_key_columns);
}

// Storage TopN without order-by key columns fails at init, instead of aborting the BE
// later in VCollectIterator.
TEST_F(TabletReaderTest, storage_topn_without_orderby_key_columns_fails) {
    StorageEngine engine({});
    // A merge-on-read tablet, such as one read as DUP, sets up no order-by key columns.
    TabletReader mor_reader;
    init_tablet(engine, mor_reader, KeysType::UNIQUE_KEYS, /*enable_mow=*/false);
    auto st = init_storage_topn(mor_reader, 1);
    EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;

    // An empty key prefix leaves nothing to sort by.
    TabletReader dup_reader;
    init_tablet(engine, dup_reader, KeysType::DUP_KEYS, /*enable_mow=*/false);
    st = init_storage_topn(dup_reader, 0);
    EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;

    // Without TopN, a merge-on-read tablet needs no order-by key columns.
    TabletReader plain_reader;
    init_tablet(engine, plain_reader, KeysType::UNIQUE_KEYS, /*enable_mow=*/false);
    st = plain_reader._init_orderby_keys_param(TabletReader::ReaderParams {});
    EXPECT_TRUE(st.ok()) << st;
}
} // namespace doris
