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

#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/internal_service.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>
#include <stdlib.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "core/value/vdatetime_value.h"
#include "cpp/sync_point.h"
#include "exprs/function/cast/cast_to_date_or_datetime_impl.hpp"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/local_file_system.h"
#include "load/delta_writer/delta_writer.h"
#include "load/memtable/memtable_memory_limiter.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/memory/cache_manager.h"
#include "storage/data_dir.h"
#include "storage/index/bloom_filter/bloom_filter.h"
#include "storage/iterators.h"
#include "storage/olap_define.h"
#include "storage/options.h"
#include "storage/row_cursor.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/schema.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_loader.h"
#include "storage/segment/vertical_segment_writer.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_schema_helper.h"
#include "storage/tablet_info.h"
#include "storage/task/engine_publish_version_task.h"
#include "storage/txn/txn_manager.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {
class OlapMeta;

// This is DeltaWriter unit test which used by streaming load.
// And also it should take schema change into account after streaming load.

static StorageEngine* engine_ref = nullptr;

static std::shared_ptr<ReadSchema> create_full_schema(const TabletSchemaSPtr& tablet_schema) {
    size_t num_columns = tablet_schema->num_columns();
    if (num_columns > 0 && tablet_schema->columns().back()->name() == BeConsts::ROW_STORE_COL) {
        --num_columns;
    }

    std::vector<TabletColumnPtr> columns(tablet_schema->columns().begin(),
                                         tablet_schema->columns().begin() + num_columns);
    return std::make_shared<ReadSchema>(std::move(columns));
}

static void set_up() {
    auto st = io::global_local_filesystem()->delete_directory(config::storage_root_path);
    ASSERT_TRUE(st.ok()) << st;
    st = io::global_local_filesystem()->create_directory(config::storage_root_path);
    ASSERT_TRUE(st.ok()) << st;
    std::vector<StorePath> paths;
    paths.emplace_back(config::storage_root_path, -1);

    doris::EngineOptions options;
    options.store_paths = paths;
    auto engine = std::make_unique<StorageEngine>(options);
    engine_ref = engine.get();
    Status s = engine->open();
    ASSERT_TRUE(s.ok()) << s;

    ExecEnv* exec_env = doris::ExecEnv::GetInstance();
    exec_env->set_memtable_memory_limiter(new MemTableMemoryLimiter());
    exec_env->set_storage_engine(std::move(engine));
}

static void tear_down() {
    ExecEnv* exec_env = doris::ExecEnv::GetInstance();
    exec_env->set_memtable_memory_limiter(nullptr);
    engine_ref = nullptr;
    exec_env->set_storage_engine(nullptr);
    EXPECT_EQ(system("rm -rf ./segment_cache_test"), 0);
    static_cast<void>(io::global_local_filesystem()->delete_directory(
            std::string(getenv("DORIS_HOME")) + "/" + UNUSED_PREFIX));
}

static void create_tablet_request_with_sequence_col(int64_t tablet_id, int32_t schema_hash,
                                                    TCreateTabletReq* request,
                                                    bool enable_mow = false) {
    request->tablet_id = tablet_id;
    request->__set_version(1);
    request->partition_id = 30004;
    request->tablet_schema.schema_hash = schema_hash;
    request->tablet_schema.short_key_column_count = 2;
    request->tablet_schema.keys_type = TKeysType::UNIQUE_KEYS;
    request->tablet_schema.storage_type = TStorageType::COLUMN;
    request->tablet_schema.__set_sequence_col_idx(4);
    request->__set_storage_format(TStorageFormat::V2);
    request->__set_enable_unique_key_merge_on_write(enable_mow);

    TColumn k1;
    k1.column_name = "k1";
    k1.__set_is_key(true);
    k1.column_type.type = TPrimitiveType::TINYINT;
    request->tablet_schema.columns.push_back(k1);

    TColumn k2;
    k2.column_name = "k2";
    k2.__set_is_key(true);
    k2.column_type.type = TPrimitiveType::SMALLINT;
    request->tablet_schema.columns.push_back(k2);

    TColumn v1;
    v1.column_name = "v1";
    v1.__set_is_key(false);
    v1.column_type.type = TPrimitiveType::DATETIME;
    v1.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(v1);

    TColumn v2;
    v2.column_name = "v2";
    v2.__set_is_key(false);
    v2.column_type.type = TPrimitiveType::DATEV2;
    v2.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(v2);

    TColumn sequence_col;
    sequence_col.column_name = SEQUENCE_COL;
    sequence_col.__set_is_key(false);
    sequence_col.column_type.type = TPrimitiveType::INT;
    sequence_col.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(sequence_col);
}

static TDescriptorTable create_descriptor_tablet_with_sequence_col() {
    TDescriptorTableBuilder dtb;
    TTupleDescriptorBuilder tuple_builder;

    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_TINYINT).column_name("k1").column_pos(0).build());
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_SMALLINT).column_name("k2").column_pos(1).build());
    tuple_builder.add_slot(TSlotDescriptorBuilder()
                                   .type(TYPE_DATETIME)
                                   .column_name("v1")
                                   .column_pos(2)
                                   .nullable(false)
                                   .build());
    tuple_builder.add_slot(TSlotDescriptorBuilder()
                                   .type(TYPE_DATEV2)
                                   .column_name("v2")
                                   .column_pos(3)
                                   .nullable(false)
                                   .build());
    tuple_builder.add_slot(TSlotDescriptorBuilder()
                                   .type(TYPE_INT)
                                   .column_name(SEQUENCE_COL)
                                   .column_pos(4)
                                   .nullable(false)
                                   .build());
    tuple_builder.add_slot(TSlotDescriptorBuilder()
                                   .type(TYPE_STRING)
                                   .column_name(BeConsts::ROW_STORE_COL)
                                   .column_pos(5)
                                   .nullable(false)
                                   .build());
    tuple_builder.build(&dtb);

    return dtb.desc_tbl();
}

static void generate_data(Block* block, int8_t k1, int16_t k2, int32_t seq) {
    auto columns = std::move(*block).mutate_columns();
    int8_t c1 = k1;
    columns[0]->insert_data((const char*)&c1, sizeof(c1));

    int16_t c2 = k2;
    columns[1]->insert_data((const char*)&c2, sizeof(c2));

    VecDateTimeValue c3;
    {
        CastParameters p;
        CastToDateOrDatetime::from_string_strict_mode<DatelikeParseMode::STRICT,
                                                      DatelikeTargetType::DATE_TIME>(
                {"2020-07-16 19:39:43", 19}, c3, nullptr, p);
    }
    int64_t c3_int = c3.to_int64();
    columns[2]->insert_data((const char*)&c3_int, sizeof(c3_int));

    DateV2Value<DateV2ValueType> c4;
    c4.unchecked_set_time(2022, 6, 6, 0, 0, 0, 0);
    uint32_t c4_int = c4.to_date_int_val();
    columns[3]->insert_data((const char*)&c4_int, sizeof(c4_int));

    int32_t c5 = seq;
    columns[4]->insert_data((const char*)&c5, sizeof(c5));
    columns[5]->insert_default();
    block->set_columns(std::move(columns));
}

class SegmentCacheTest : public ::testing::Test {
public:
    SegmentCacheTest() = default;
    ~SegmentCacheTest() = default;
    static void SetUpTestSuite() { set_up(); }

    static void TearDownTestSuite() { tear_down(); }
};

// The suite's storage engine (set_up()) lives in ./segment_cache_test. No file cache is set up here, so it is
// off: with it on, dropping a tablet looks one up in Rowset::clear_cache().
DORIS_TEST_SUITE_CONFIG(SegmentCacheTest) {
    config::enable_file_cache = false;
    config::min_file_descriptor_number = 100;
    config::storage_root_path = std::filesystem::current_path().string() + "/segment_cache_test";
}

TEST_F(SegmentCacheTest, vec_sequence_col) {
    std::unique_ptr<RuntimeProfile> profile;
    profile = std::make_unique<RuntimeProfile>("CreateTablet");
    TCreateTabletReq request;
    create_tablet_request_with_sequence_col(55555, 270068377, &request, true);
    request.tablet_schema.__set_store_row_column(true);
    TColumn row_store_column;
    row_store_column.column_name = BeConsts::ROW_STORE_COL;
    row_store_column.column_type.type = TPrimitiveType::STRING;
    row_store_column.__set_is_key(false);
    row_store_column.__set_is_allow_null(false);
    row_store_column.__set_aggregation_type(TAggregationType::REPLACE);
    row_store_column.__set_default_value("");
    row_store_column.__set_visible(false);
    request.tablet_schema.columns.push_back(row_store_column);
    Status res = engine_ref->create_tablet(request, profile.get());
    ASSERT_TRUE(res.ok());

    TDescriptorTable tdesc_tbl = create_descriptor_tablet_with_sequence_col();
    ObjectPool obj_pool;
    DescriptorTbl* desc_tbl = nullptr;
    static_cast<void>(DescriptorTbl::create(&obj_pool, tdesc_tbl, &desc_tbl));
    TupleDescriptor* tuple_desc = desc_tbl->get_tuple_descriptor(0);
    auto param = std::make_shared<OlapTableSchemaParam>();

    PUniqueId load_id;
    load_id.set_hi(0);
    load_id.set_lo(0);
    WriteRequest write_req;
    write_req.tablet_id = 55555;
    write_req.schema_hash = 270068377;
    write_req.txn_id = 20003;
    write_req.partition_id = 30003;
    write_req.load_id = load_id;
    write_req.tuple_desc = tuple_desc;
    write_req.slots = &(tuple_desc->slots());
    write_req.is_high_priority = false;
    write_req.table_schema_param = param;
    profile = std::make_unique<RuntimeProfile>("LoadChannels");
    auto delta_writer =
            std::make_unique<DeltaWriter>(*engine_ref, write_req, profile.get(), TUniqueId {});

    Block block;
    for (const auto& slot_desc : tuple_desc->slots()) {
        block.insert(ColumnWithTypeAndName(slot_desc->get_empty_mutable_column(), slot_desc->type(),
                                           slot_desc->col_name()));
    }

    generate_data(&block, 123, 456, 100);
    res = delta_writer->write(&block, TabletAddRowsPayload {.row_idxs = {0}});
    EXPECT_TRUE(res.ok());

    generate_data(&block, 123, 456, 90);
    res = delta_writer->write(&block, TabletAddRowsPayload {.row_idxs = {1}});
    ASSERT_TRUE(res.ok());

    res = delta_writer->close();
    ASSERT_TRUE(res.ok());
    res = delta_writer->wait_flush();
    ASSERT_TRUE(res.ok());
    res = delta_writer->build_rowset();
    ASSERT_TRUE(res.ok());
    res = delta_writer->submit_calc_delete_bitmap_task();
    ASSERT_TRUE(res.ok());
    res = delta_writer->wait_calc_delete_bitmap();
    ASSERT_TRUE(res.ok());
    res = delta_writer->commit_txn();
    ASSERT_TRUE(res.ok());

    // publish version success
    TabletSharedPtr tablet = engine_ref->tablet_manager()->get_tablet(write_req.tablet_id);
    std::cout << "before publish, tablet row nums:" << tablet->num_rows() << std::endl;
    OlapMeta* meta = tablet->data_dir()->get_meta();
    Version version;
    version.first = tablet->get_rowset_with_max_version()->end_version() + 1;
    version.second = tablet->get_rowset_with_max_version()->end_version() + 1;
    std::cout << "start to add rowset version:" << version.first << "-" << version.second
              << std::endl;
    std::map<TabletInfo, RowsetSharedPtr> tablet_related_rs;
    engine_ref->txn_manager()->get_txn_related_tablets(write_req.txn_id, write_req.partition_id,
                                                       &tablet_related_rs);
    ASSERT_EQ(1, tablet_related_rs.size());

    std::cout << "start to publish txn" << std::endl;
    RowsetSharedPtr rowset = tablet_related_rs.begin()->second;
    TabletPublishStatistics pstats;
    std::shared_ptr<TabletTxnInfo> extend_tablet_txn_info_lifetime = nullptr;
    res = engine_ref->txn_manager()->publish_txn(meta, write_req.partition_id, write_req.txn_id,
                                                 write_req.tablet_id,
                                                 tablet_related_rs.begin()->first.tablet_uid,
                                                 version, &pstats, extend_tablet_txn_info_lifetime);
    ASSERT_TRUE(res.ok());
    std::cout << "start to add inc rowset:" << rowset->rowset_id()
              << ", num rows:" << rowset->num_rows() << ", version:" << rowset->version().first
              << "-" << rowset->version().second << std::endl;
    res = tablet->add_inc_rowset(rowset);
    ASSERT_TRUE(res.ok());
    ASSERT_EQ(1, tablet->num_rows());
    std::vector<segment_v2::SegmentSharedPtr> segments;

    BetaRowsetSharedPtr rowset_ptr = std::dynamic_pointer_cast<BetaRowset>(rowset);

    std::mutex lock;
    {
        // Use lock to make sure only this segment can be loaded by SegmentLoader during this test.
        // SegmeentLoader is singleton. Without this lock, multiple segments will be loaded. Result will be wrong.
        std::lock_guard<std::mutex> l(lock);
        SegmentCacheHandle handle;
        // load segments first
        int64_t start_size = SegmentLoader::instance()->cache_mem_usage();
        res = SegmentLoader::instance()->load_segments(rowset_ptr, &handle, true, true);
        ASSERT_TRUE(res.ok());
        EXPECT_EQ(1, rowset->num_segments());
        EXPECT_EQ(1, handle.get_segments().size());
        EXPECT_TRUE(handle.is_inited());
        segment_v2::SegmentSharedPtr segment_ptr = handle.get_segments()[0];

        // load index and bf second
        res = segment_ptr->load_pk_index_and_bf(nullptr);
        ASSERT_TRUE(res.ok());

        // check cache mem usage equals to segment mem usage
        EXPECT_EQ(SegmentLoader::instance()->cache_mem_usage() - start_size,
                  segment_ptr->meta_mem_usage());
    }

    std::atomic<int> segment_load_calls = 0;
    auto* sync_point = SyncPoint::get_instance();
    sync_point->set_call_back("SegmentLoader::load_segments", [&](auto&& args) {
        if (try_any_cast<BetaRowset*>(args[0]) == rowset_ptr.get()) {
            segment_load_calls.fetch_add(1, std::memory_order_relaxed);
        }
    });
    sync_point->enable_processing();
    Defer clear_sync_point([&]() {
        sync_point->clear_call_back("SegmentLoader::load_segments");
        sync_point->disable_processing();
    });

    RowCursor key_cursor;
    ASSERT_TRUE(key_cursor
                        .init_scan_key(tablet->tablet_schema(),
                                       {Field::create_field<TYPE_TINYINT>(int8_t {123}),
                                        Field::create_field<TYPE_SMALLINT>(int16_t {456})})
                        .ok());
    std::string encoded_key;
    key_cursor.encode_key_with_padding<true>(&encoded_key,
                                             tablet->tablet_schema()->num_key_columns(), true);

    std::vector<RowsetSharedPtr> specified_rowsets {rowset};
    std::vector<std::unique_ptr<SegmentCacheHandle>> segment_caches(specified_rowsets.size());
    RowLocation row_location;
    RowsetSharedPtr found_rowset;
    segment_v2::SegmentSharedPtr found_segment;
    OlapReaderStatistics lookup_stats;
    res = tablet->lookup_row_key(encoded_key, nullptr, false, specified_rowsets, &row_location,
                                 version.second, segment_caches, &found_rowset, false, nullptr,
                                 &lookup_stats, nullptr, nullptr, &found_segment);
    ASSERT_TRUE(res.ok()) << res;
    ASSERT_EQ(rowset.get(), found_rowset.get());
    ASSERT_NE(nullptr, segment_caches[0]);
    ASSERT_EQ(segment_caches[0]->get_segments().front().get(), found_segment.get());
    ASSERT_EQ(found_segment->id(), row_location.segment_id);

    const int load_calls_after_key_lookup = segment_load_calls.load(std::memory_order_relaxed);
    ASSERT_EQ(1, load_calls_after_key_lookup);
    std::string row_data;
    res = tablet->lookup_row_data(encoded_key, row_location, found_segment, found_rowset,
                                  lookup_stats, row_data, false);
    ASSERT_TRUE(res.ok()) << res;
    ASSERT_FALSE(row_data.empty());
    EXPECT_EQ(load_calls_after_key_lookup, segment_load_calls.load(std::memory_order_relaxed));

    std::string legacy_row_data;
    res = tablet->lookup_row_data(encoded_key, row_location, found_rowset, lookup_stats,
                                  legacy_row_data, false);
    ASSERT_TRUE(res.ok()) << res;
    EXPECT_EQ(row_data, legacy_row_data);
    EXPECT_EQ(load_calls_after_key_lookup + 1, segment_load_calls.load(std::memory_order_relaxed));

    // The executor drops its key-lookup cache handles before reading row data. Even if
    // the cache entry is then evicted, the returned shared pointer must keep the segment alive.
    segment_caches.clear();
    SegmentLoader::instance()->erase_segments(*rowset->rowset_meta());
    std::string uncached_row_data;
    res = tablet->lookup_row_data(encoded_key, row_location, found_segment, found_rowset,
                                  lookup_stats, uncached_row_data, false);
    ASSERT_TRUE(res.ok()) << res;
    EXPECT_EQ(row_data, uncached_row_data);
    EXPECT_EQ(load_calls_after_key_lookup + 1, segment_load_calls.load(std::memory_order_relaxed));

    // A deleted key must not return a segment for the row-data stage.
    auto delete_bitmap = std::make_shared<DeleteBitmap>(tablet->tablet_id());
    delete_bitmap->add({row_location.rowset_id, row_location.segment_id, version.second},
                       row_location.row_id);
    segment_caches.resize(specified_rowsets.size());
    segment_v2::SegmentSharedPtr deleted_segment;
    res = tablet->lookup_row_key(encoded_key, nullptr, false, specified_rowsets, &row_location,
                                 version.second, segment_caches, nullptr, false, nullptr,
                                 &lookup_stats, delete_bitmap, nullptr, &deleted_segment);
    EXPECT_TRUE(res.is<ErrorCode::KEY_NOT_FOUND>()) << res;
    EXPECT_EQ(nullptr, deleted_segment);

    res = ((BetaRowset*)rowset.get())->load_segments(&segments);
    ASSERT_TRUE(res.ok());
    ASSERT_EQ(1, rowset->num_segments());
    ASSERT_EQ(1, segments.size());

    // read data, verify the data correct
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);

    std::unique_ptr<RowwiseIterator> iter;
    std::shared_ptr<ReadSchema> schema = create_full_schema(rowset->tablet_schema());
    auto s = segments[0]->new_iterator(schema, opts, &iter);
    ASSERT_TRUE(s.ok());
    auto read_block = schema->create_read_block();
    res = iter->next_batch(&read_block);
    ASSERT_TRUE(res.ok()) << res;
    ASSERT_EQ(1, read_block.rows());
    // get the value from sequence column
    auto seq_v = read_block.get_by_position(4).column->get_int(0);
    ASSERT_EQ(100, seq_v);

    res = engine_ref->tablet_manager()->drop_tablet(request.tablet_id, request.replica_id, false);
    ASSERT_TRUE(res.ok());
}

TabletSchemaSPtr create_schema(const std::vector<TabletColumnPtr>& columns, KeysType keys_type);
void build_segment(segment_v2::VerticalSegmentWriterOptions opts, TabletSchemaSPtr build_schema,
                   size_t segment_id, TabletSchemaSPtr query_schema, size_t nrows,
                   std::function<void(size_t rid, int cid, Field& field)> generator,
                   std::shared_ptr<segment_v2::Segment>* res, std::string segment_dir);

namespace {

// Under BE_TEST, CacheManager::register_cache() overwrites same-type entries and
// unregister_cache() is a no-op, so constructing a local SegmentCache leaves
// CacheManager's SEGMENT_CACHE entry dangling once that local cache is destroyed.
// Declare this guard before any local SegmentCache so the local cache is destroyed
// first and the global SegmentLoader cache registration is restored afterwards.
class ScopedGlobalSegmentCacheRegistration {
public:
    ScopedGlobalSegmentCacheRegistration() = default;
    ~ScopedGlobalSegmentCacheRegistration() {
        auto* global_cache = SegmentLoader::instance()->_segment_cache.get();
        if (global_cache != nullptr) {
            CacheManager::instance()->register_cache(global_cache);
        }
    }

    ScopedGlobalSegmentCacheRegistration(const ScopedGlobalSegmentCacheRegistration&) = delete;
    ScopedGlobalSegmentCacheRegistration& operator=(const ScopedGlobalSegmentCacheRegistration&) =
            delete;
};

} // namespace

class SegmentCacheMetaMemUsageTest : public ::testing::Test {
protected:
    static constexpr size_t kNumRows = 16384;

    void SetUp() override {
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->delete_directory(_dir).ok());
        ASSERT_TRUE(fs->create_directory(_dir).ok());
        ExecEnv::GetInstance()->set_storage_engine(
                std::make_unique<StorageEngine>(EngineOptions {}));
    }

    void TearDown() override {
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_dir).ok());
    }

    std::shared_ptr<segment_v2::Segment> build_int_segment(KeysType keys_type,
                                                           FieldAggregationMethod agg_method,
                                                           bool enable_mow, size_t segment_id) {
        auto schema = create_schema(
                {create_int_key(0, false), create_int_value(1, agg_method, false)}, keys_type);
        schema->_num_short_key_columns = 1;

        segment_v2::VerticalSegmentWriterOptions opts;
        opts.enable_unique_key_merge_on_write = enable_mow;

        auto generator = [](size_t rid, int cid, Field& field) {
            field = Field::create_field<TYPE_INT>(static_cast<int32_t>(cid == 0 ? rid : rid * 10));
        };

        std::shared_ptr<segment_v2::Segment> seg;
        build_segment(opts, schema, segment_id, schema, kNumRows, generator, &seg, _dir);
        EXPECT_NE(seg, nullptr);
        return seg;
    }

    static int64_t expected_base_estimate(const TabletSchemaSPtr& schema) {
        return static_cast<int64_t>(sizeof(segment_v2::Segment)) +
               std::min(static_cast<int>(schema->num_columns()),
                        config::max_segment_partial_column_cache_size) *
                       config::estimated_mem_per_column_reader;
    }

    static int64_t expected_short_key_estimate(size_t nrows) {
        return static_cast<int64_t>((nrows + 1023) / 1024 * (36 + 4));
    }

    static int64_t expected_pk_bf_estimate(size_t nrows) {
        return static_cast<int64_t>(segment_v2::BloomFilter::optimal_bit_num(nrows, 0.01) / 8);
    }

    static void expect_global_segment_cache_registered() {
        auto* global_cache = SegmentLoader::instance()->_segment_cache.get();
        ASSERT_NE(global_cache, nullptr);
        EXPECT_EQ(CacheManager::instance()->_caches[CachePolicy::CacheType::SEGMENT_CACHE],
                  global_cache);
    }

    const std::string _dir = "./ut_dir/segment_cache_meta_mem_usage_test";
};

TEST_F(SegmentCacheMetaMemUsageTest, NonMowSegmentsExcludePkBloomFilterCharge) {
    struct Case {
        KeysType keys_type;
        FieldAggregationMethod agg_method;
        size_t segment_id;
    };
    const std::vector<Case> cases = {
            {DUP_KEYS, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, 0},
            {AGG_KEYS, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_SUM, 1},
            {UNIQUE_KEYS, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_REPLACE, 2},
    };

    const int64_t pk_bf_bytes = expected_pk_bf_estimate(kNumRows);
    ASSERT_GT(pk_bf_bytes, 16384);

    for (const auto& tc : cases) {
        auto seg =
                build_int_segment(tc.keys_type, tc.agg_method, /*enable_mow=*/false, tc.segment_id);
        ASSERT_NE(seg, nullptr);
        EXPECT_EQ(seg->_pk_index_meta, nullptr);

        std::shared_ptr<segment_v2::SegmentFooterPB> footer;
        ASSERT_TRUE(seg->_get_segment_footer(footer, nullptr, nullptr).ok());
        EXPECT_TRUE(footer->has_short_key_index_page());

        const int64_t expected = expected_base_estimate(seg->tablet_schema()) +
                                 expected_short_key_estimate(kNumRows);
        EXPECT_EQ(seg->meta_mem_usage(), expected);
        EXPECT_LT(seg->meta_mem_usage(), pk_bf_bytes);

        {
            ScopedGlobalSegmentCacheRegistration restore_registration;
            SegmentCache cache(1024 * 1024 * 1024, 10000);
            SegmentCacheHandle handle;
            const SegmentCache::CacheKey key(seg->rowset_id(), seg->id());
            const size_t handle_bytes = sizeof(LRUHandle) - 1 + key.encode().size();
            cache.insert(key, *new SegmentCache::CacheValue(seg), &handle);
            EXPECT_EQ(cache.get_element_count(), 1);
            EXPECT_EQ(cache.get_usage(), static_cast<int64_t>(handle_bytes + seg->cache_charge()));
            EXPECT_EQ(cache.mem_consumption(),
                      static_cast<int64_t>(handle_bytes + seg->meta_mem_usage()));
        }
        expect_global_segment_cache_registered();
    }
}

TEST_F(SegmentCacheMetaMemUsageTest, MowSegmentKeepsPkBloomFilterAndSkipsUnusedShortKey) {
    auto seg =
            build_int_segment(UNIQUE_KEYS, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_REPLACE,
                              /*enable_mow=*/true, 3);
    ASSERT_NE(seg, nullptr);
    ASSERT_NE(seg->_pk_index_meta, nullptr);

    std::shared_ptr<segment_v2::SegmentFooterPB> footer;
    ASSERT_TRUE(seg->_get_segment_footer(footer, nullptr, nullptr).ok());
    EXPECT_FALSE(footer->has_short_key_index_page());

    const int64_t expected = expected_base_estimate(seg->tablet_schema()) +
                             static_cast<int64_t>(seg->_pk_index_meta->ByteSizeLong()) +
                             expected_pk_bf_estimate(kNumRows);
    EXPECT_EQ(seg->meta_mem_usage(), expected);

    ASSERT_TRUE(seg->load_pk_index_and_bf(nullptr).ok());
    EXPECT_EQ(seg->meta_mem_usage(), expected);

    {
        ScopedGlobalSegmentCacheRegistration restore_registration;
        SegmentCache cache(1024 * 1024 * 1024, 10000);
        SegmentCacheHandle handle;
        const SegmentCache::CacheKey key(seg->rowset_id(), seg->id());
        const size_t handle_bytes = sizeof(LRUHandle) - 1 + key.encode().size();
        cache.insert(key, *new SegmentCache::CacheValue(seg), &handle);
        EXPECT_EQ(cache.get_element_count(), 1);
        EXPECT_EQ(cache.get_usage(), static_cast<int64_t>(handle_bytes + seg->cache_charge()));
        EXPECT_EQ(cache.mem_consumption(),
                  static_cast<int64_t>(handle_bytes + seg->meta_mem_usage()));
    }
    expect_global_segment_cache_registered();
}

TEST_F(SegmentCacheMetaMemUsageTest, MowWithClusterKeyKeepsBothPkBloomFilterAndShortKey) {
    auto schema = create_schema(
            {create_int_key(0, false),
             create_int_value(1, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_REPLACE, false)},
            UNIQUE_KEYS);
    schema->_num_short_key_columns = 1;
    schema->_cluster_key_uids = {1};

    Block block = schema->create_storage_block();
    auto col0 = block.get_by_position(0).column->assert_mutable();
    auto col1 = block.get_by_position(1).column->assert_mutable();
    for (size_t rid = 0; rid < kNumRows; ++rid) {
        auto k = static_cast<int32_t>(rid);
        auto v = static_cast<int32_t>(rid * 10);
        col0->insert_data(reinterpret_cast<const char*>(&k), sizeof(k));
        col1->insert_data(reinterpret_cast<const char*>(&v), sizeof(v));
    }
    block.replace_by_position(0, std::move(col0));
    block.replace_by_position(1, std::move(col1));

    RowsetId rowset_id;
    rowset_id.init(10003);
    const size_t segment_id = 5;
    const std::string path = fmt::format("{}/{}_{}.dat", _dir, rowset_id.to_string(), segment_id);
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(io::global_local_filesystem()->create_file(path, &file_writer).ok());

    RowsetWriterContext rowset_ctx;
    rowset_ctx.tablet_id = 100;
    rowset_ctx.tablet_schema = schema;
    segment_v2::VerticalSegmentWriterOptions opts;
    opts.enable_unique_key_merge_on_write = true;
    opts.rowset_ctx = &rowset_ctx;

    segment_v2::VerticalSegmentWriter writer(file_writer.get(), segment_id, schema, nullptr,
                                             nullptr, opts, nullptr);
    ASSERT_TRUE(writer.write_block(&block, 0, block.rows()).ok());
    uint64_t index_size = 0;
    uint64_t file_size = 0;
    ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
    ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
    ASSERT_TRUE(file_writer->close().ok());

    std::shared_ptr<segment_v2::Segment> seg;
    ASSERT_TRUE(segment_v2::Segment::open(io::global_local_filesystem(), path, 100, segment_id,
                                          rowset_id, schema, io::FileReaderOptions {}, &seg)
                        .ok());
    ASSERT_NE(seg, nullptr);
    ASSERT_NE(seg->_pk_index_meta, nullptr);

    std::shared_ptr<segment_v2::SegmentFooterPB> footer;
    ASSERT_TRUE(seg->_get_segment_footer(footer, nullptr, nullptr).ok());
    EXPECT_TRUE(footer->has_short_key_index_page());

    const int64_t expected = expected_base_estimate(seg->tablet_schema()) +
                             static_cast<int64_t>(seg->_pk_index_meta->ByteSizeLong()) +
                             expected_pk_bf_estimate(kNumRows) +
                             expected_short_key_estimate(kNumRows);
    EXPECT_EQ(seg->meta_mem_usage(), expected);
}

TEST_F(SegmentCacheMetaMemUsageTest, NonMowSegmentRetainedUnderTightCacheBudget) {
    auto seg = build_int_segment(DUP_KEYS, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                 /*enable_mow=*/false, 4);
    ASSERT_NE(seg, nullptr);

    const SegmentCache::CacheKey key(seg->rowset_id(), seg->id());
    const size_t handle_bytes = sizeof(LRUHandle) - 1 + key.encode().size();
    const int64_t pk_bf_bytes = expected_pk_bf_estimate(kNumRows);
    // Compute the per-shard budget independently of seg->cache_charge() so that a
    // regression adding the phantom PK bloom filter estimate fails admission under
    // the exact same cache capacity rather than inflating the budget.
    const size_t shard_budget = static_cast<size_t>(expected_base_estimate(seg->tablet_schema()) +
                                                    expected_short_key_estimate(kNumRows)) +
                                handle_bytes + 4096;
    ASSERT_LT(static_cast<int64_t>(shard_budget), pk_bf_bytes);

    {
        ScopedGlobalSegmentCacheRegistration restore_registration;
        SegmentCache cache(shard_budget * 64, 10000);
        SegmentCacheHandle handle;
        cache.insert(key, *new SegmentCache::CacheValue(seg), &handle);
        EXPECT_EQ(cache.get_element_count(), 1);

        SegmentCacheHandle lookup_handle;
        EXPECT_TRUE(cache.lookup(key, &lookup_handle));
        ASSERT_EQ(lookup_handle.get_segments().size(), 1);
        EXPECT_EQ(lookup_handle.get_segments().front().get(), seg.get());
    }
    expect_global_segment_cache_registered();
}

} // namespace doris
