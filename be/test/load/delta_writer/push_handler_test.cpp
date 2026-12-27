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

#include "load/delta_writer/push_handler.h"

#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "common/config.h"
#include "io/fs/local_file_system.h"
#include "runtime/runtime_profile.h"
#include "storage/options.h"
#include "storage/rowset/rowset.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/txn/txn_manager.h"
#include "testutil/creators.h"
#include "testutil/test_config.h"

namespace doris {

class PushHandlerTest : public testing::Test {
protected:
    static constexpr int64_t kPartitionId = 10001;
    static constexpr int32_t kSchemaHash = 270068395;
    static constexpr int64_t kTabletIndexId = 101;
    static constexpr int64_t kRequestIndexId = 102;

    void SetUp() override {
        const auto& fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->delete_directory(config::storage_root_path).ok());
        ASSERT_TRUE(fs->create_directory(config::storage_root_path).ok());
        EngineOptions options;
        options.store_paths.emplace_back(config::storage_root_path, -1);
        _engine = std::make_unique<StorageEngine>(options);
        const auto st = _engine->open();
        ASSERT_TRUE(st.ok()) << st;
    }

    void TearDown() override {
        _engine.reset();
        EXPECT_TRUE(
                io::global_local_filesystem()->delete_directory(config::storage_root_path).ok());
    }

    static TOlapTableIndex inverted_index_on_v1(int64_t index_id) {
        TOlapTableIndex index;
        index.__set_index_id(index_id);
        index.__set_index_name("idx_" + std::to_string(index_id));
        index.__set_index_type(TIndexType::INVERTED);
        index.__set_columns({"v1"});
        index.__set_column_unique_ids({1});
        return index;
    }

    // Creates a tablet whose schema has the index kTabletIndexId.
    TCreateTabletReq create_tablet(int64_t tablet_id) {
        auto request = testutil::create_tablet_request(
                tablet_id, kSchemaHash, kPartitionId, 1, TKeysType::DUP_KEYS,
                {{.column_name = "k1", .type = TPrimitiveType::INT, .is_key = true},
                 {.column_name = "v1", .type = TPrimitiveType::INT}});
        request.tablet_schema.__set_indexes({inverted_index_on_v1(kTabletIndexId)});
        RuntimeProfile profile("CreateTablet");
        const auto st = _engine->create_tablet(request, &profile);
        EXPECT_TRUE(st.ok()) << st;
        return request;
    }

    // A DELETE on k1 with the table's current columns and schema version.
    static TPushReq delete_request(const TCreateTabletReq& tablet, int64_t txn_id) {
        TCondition condition;
        condition.__set_column_name("k1");
        condition.__set_condition_op("=");
        condition.__set_condition_values({"1"});
        condition.__set_column_unique_id(0);

        TPushReq request;
        request.__set_tablet_id(tablet.tablet_id);
        request.__set_schema_hash(kSchemaHash);
        request.__set_push_type(TPushType::DELETE);
        request.__set_partition_id(kPartitionId);
        request.__set_transaction_id(txn_id);
        request.__set_delete_conditions({condition});
        request.__set_columns_desc(tablet.tablet_schema.columns);
        request.__set_schema_version(5);
        return request;
    }

    // Pushes the DELETE and returns the schema of the rowset it creates.
    TabletSchemaSPtr push_delete(const TPushReq& request) {
        auto tablet = _engine->tablet_manager()->get_tablet(request.tablet_id);
        PushHandler handler(*_engine);
        const auto st = handler.process_streaming_ingestion(tablet, request,
                                                            PushType::PUSH_FOR_DELETE, nullptr);
        EXPECT_TRUE(st.ok()) << st;

        std::map<TabletInfo, RowsetSharedPtr> rowsets;
        _engine->txn_manager()->get_txn_related_tablets(request.transaction_id,
                                                        request.partition_id, &rowsets);
        EXPECT_EQ(rowsets.size(), 1);
        if (rowsets.empty()) {
            return nullptr;
        }
        const auto& rowset = rowsets.begin()->second;
        EXPECT_TRUE(rowset->rowset_meta()->has_delete_predicate());
        return rowset->tablet_schema();
    }

    std::unique_ptr<StorageEngine> _engine;
};

DORIS_TEST_SUITE_CONFIG(PushHandlerTest) {
    config::enable_file_cache = false;
    config::storage_root_path =
            std::filesystem::current_path().string() + "/ut_dir/push_handler_test";
}

TEST_F(PushHandlerTest, DeleteRowsetUsesRequestIndexes) {
    const auto tablet = create_tablet(10020);
    auto request = delete_request(tablet, 20001);
    request.__set_index_list({inverted_index_on_v1(kRequestIndexId)});

    const auto schema = push_delete(request);
    ASSERT_NE(schema, nullptr);
    EXPECT_EQ(schema->schema_version(), 5);
    ASSERT_EQ(schema->inverted_indexes().size(), 1);
    EXPECT_EQ(schema->inverted_indexes()[0]->index_id(), kRequestIndexId);
    EXPECT_EQ(schema->inverted_indexes()[0]->col_unique_ids(), std::vector<int32_t> {1});
}

TEST_F(PushHandlerTest, DeleteRowsetHasNoIndexWhenTableHasNone) {
    const auto tablet = create_tablet(10021);
    auto request = delete_request(tablet, 20002);
    request.__set_index_list({});

    const auto schema = push_delete(request);
    ASSERT_NE(schema, nullptr);
    EXPECT_EQ(schema->schema_version(), 5);
    EXPECT_TRUE(schema->inverted_indexes().empty());
}

// An FE that does not send index_list leaves the tablet's indexes as the only source.
TEST_F(PushHandlerTest, DeleteRowsetKeepsTabletIndexesWithoutIndexList) {
    const auto tablet = create_tablet(10022);
    const auto request = delete_request(tablet, 20003);
    ASSERT_FALSE(request.__isset.index_list);

    const auto schema = push_delete(request);
    ASSERT_NE(schema, nullptr);
    ASSERT_EQ(schema->inverted_indexes().size(), 1);
    EXPECT_EQ(schema->inverted_indexes()[0]->index_id(), kTabletIndexId);
}

} // namespace doris
