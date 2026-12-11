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

#include <brpc/uri.h>
#include <gen_cpp/cloud.pb.h>
#include <gtest/gtest.h>

#include <set>

#include "common/defer.h"
#include "common/logging.h"
#include "cpp/sync_point.h"
#include "meta-service/meta_service_http.h"
#include "meta-store/keys.h"
#include "meta-store/mem_txn_kv.h"
#include "meta-store/versioned_value.h"

using namespace doris::cloud;

int main(int argc, char** argv) {
    if (!doris::cloud::init_glog("http_encode_key_test")) {
        std::cerr << "failed to init glog" << std::endl;
        return -1;
    }
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

TEST(HttpEncodeKeyTest, process_http_encode_key_test) {
    brpc::URI uri;
    HttpResponse http_res;

    // test unsupported key type
    uri.SetQuery("key_type", "foobarkey");
    http_res = process_http_encode_key(uri);
    EXPECT_EQ(http_res.status_code, 400);
    EXPECT_NE(http_res.body.find("key_type not supported"), std::string::npos);

    // test missing argument
    uri.SetQuery("key_type", "MetaRowsetKey");
    http_res = process_http_encode_key(uri);
    EXPECT_EQ(http_res.status_code, 400);
    EXPECT_NE(http_res.body.find("instance_id is not given or empty"), std::string::npos)
            << http_res.body;

    // clang-format off
    std::string unicode_res = R"(┌─────────────────────────────────────────────────────────────────────────────────────── 0. key space: 1
│ ┌───────────────────────────────────────────────────────────────────────────────────── 1. meta
│ │             ┌─────────────────────────────────────────────────────────────────────── 2. gavin-instance
│ │             │                                 ┌───────────────────────────────────── 3. rowset
│ │             │                                 │                 ┌─────────────────── 4. 10086
│ │             │                                 │                 │                 ┌─ 5. 10010
│ │             │                                 │                 │                 │ 
▼ ▼             ▼                                 ▼                 ▼                 ▼ 
01106d657461000110676176696e2d696e7374616e6365000110726f77736574000112000000000000276612000000000000271a
\x01\x10\x6d\x65\x74\x61\x00\x01\x10\x67\x61\x76\x69\x6e\x2d\x69\x6e\x73\x74\x61\x6e\x63\x65\x00\x01\x10\x72\x6f\x77\x73\x65\x74\x00\x01\x12\x00\x00\x00\x00\x00\x00\x27\x66\x12\x00\x00\x00\x00\x00\x00\x27\x1a
)";

    std::string nonunicode_res = R"(/--------------------------------------------------------------------------------------- 0. key space: 1
| /------------------------------------------------------------------------------------- 1. meta
| |             /----------------------------------------------------------------------- 2. gavin-instance
| |             |                                 /------------------------------------- 3. rowset
| |             |                                 |                 /------------------- 4. 10086
| |             |                                 |                 |                 /- 5. 10010
| |             |                                 |                 |                 | 
v v             v                                 v                 v                 v 
01106d657461000110676176696e2d696e7374616e6365000110726f77736574000112000000000000276612000000000000271a
\x01\x10\x6d\x65\x74\x61\x00\x01\x10\x67\x61\x76\x69\x6e\x2d\x69\x6e\x73\x74\x61\x6e\x63\x65\x00\x01\x10\x72\x6f\x77\x73\x65\x74\x00\x01\x12\x00\x00\x00\x00\x00\x00\x27\x66\x12\x00\x00\x00\x00\x00\x00\x27\x1a
)";
    // clang-format on

    // test normal path, with unicode
    uri.SetQuery("instance_id", "gavin-instance");
    uri.SetQuery("tablet_id", "10086");
    uri.SetQuery("version", "10010");
    http_res = process_http_encode_key(uri);
    EXPECT_EQ(http_res.status_code, 200);
    EXPECT_EQ(http_res.body, unicode_res);

    // test normal path, with non-unicode
    uri.SetQuery("unicode", "false");
    http_res = process_http_encode_key(uri);
    EXPECT_EQ(http_res.status_code, 200);
    EXPECT_EQ(http_res.body, nonunicode_res);

    // test empty body branch
    auto sp = doris::SyncPoint::get_instance();
    DORIS_CLOUD_DEFER {
        doris::SyncPoint::get_instance()->clear_all_call_backs();
    };
    sp->set_call_back("process_http_encode_key::empty_body", [](auto&& args) {
        auto* body = doris::try_any_cast<std::string*>(args[0]);
        body->clear();
    });
    sp->enable_processing();

    http_res = process_http_encode_key(uri);
    EXPECT_EQ(http_res.status_code, 400);
    EXPECT_NE(http_res.body.find("failed to decode encoded key"), std::string::npos);
}

struct Input {
    std::string_view key_type;
    std::string_view param;
    std::vector<std::string> key;
    std::function<std::vector<std::string>()> gen_value;
    std::string_view value;

    std::string to_string() {
        std::stringstream ss;
        ss << "key_type=" << key_type << " param=" << param << " key=" << key[0]
           << " value=" << value;
        return ss.str();
    }
};

// clang-format off
static auto test_inputs = std::array {
    Input {
        "InstanceKey",
        "instance_id=gavin-instance",
        {"0110696e7374616e6365000110676176696e2d696e7374616e63650001"},
        []() -> std::vector<std::string> {
            InstanceInfoPB pb;
            pb.set_instance_id("gavin-instance");
            return {pb.SerializeAsString()};
        },
        R"({"instance_id":"gavin-instance"})",
    },
    Input {
        "TxnLabelKey",
        "instance_id=gavin-instance&db_id=10086&label=test-label",
        {"011074786e000110676176696e2d696e7374616e636500011074786e5f6c6162656c000112000000000000276610746573742d6c6162656c0001"},
        []() -> std::vector<std::string> {
            TxnLabelPB pb;
            pb.add_txn_ids(123456789);
            auto val = pb.SerializeAsString();
            uint32_t offset = val.size();
            val.append(10, '\x00'); // 10 bytes for versionstamp
            val.append((const char*)&offset, 4);
            MemTxnKv::gen_version_timestamp(123456790, 0, &val);
            return {val};
        },
        R"({"txn_ids":["123456789"]}
txn_id=126419752960)",
    },
    Input {
        "TxnInfoKey",
        "instance_id=gavin-instance&db_id=10086&txn_id=10010",
        {"011074786e000110676176696e2d696e7374616e636500011074786e5f696e666f000112000000000000276612000000000000271a"},
        []() -> std::vector<std::string> {
            TxnInfoPB pb;
            pb.set_db_id(10086);
            pb.set_txn_id(10010);
            return {pb.SerializeAsString()};
        },
        R"({"db_id":"10086","txn_id":"10010"})",
    },
    Input {
        "TxnIndexKey",
        "instance_id=gavin-instance&txn_id=10086",
        {"011074786e000110676176696e2d696e7374616e636500011074786e5f696e6465780001120000000000002766"},
        []() -> std::vector<std::string> {
            TxnIndexPB pb;
            pb.mutable_tablet_index()->set_db_id(10086);
            return {pb.SerializeAsString()};
        },
        R"({"tablet_index":{"db_id":"10086"}})",
    },
    Input {
        "TxnRunningKey",
        "instance_id=gavin-instance&db_id=10086&txn_id=10010",
        {"011074786e000110676176696e2d696e7374616e636500011074786e5f72756e6e696e67000112000000000000276612000000000000271a"},
        []() -> std::vector<std::string> {
            TxnRunningPB pb;
            pb.add_table_ids(10001);
            return {pb.SerializeAsString()};
        },
        R"({"table_ids":["10001"]})",
    },
    Input {
        "TxnTsoFenceKey",
        "instance_id=gavin-instance",
        {"011074786e000110676176696e2d696e7374616e636500011074736f5f66656e63650001"},
        []() -> std::vector<std::string> {
            TxnTsoFencePB pb;
            pb.set_fence_tso(100);
            return {pb.SerializeAsString()};
        },
        R"({"fence_tso":"100"})",
    },
    Input {
        "PartitionVersionKey",
        "instance_id=gavin-instance&db_id=10086&tbl_id=10010&partition_id=10000",
        {"011076657273696f6e000110676176696e2d696e7374616e6365000110706172746974696f6e000112000000000000276612000000000000271a120000000000002710"},
        []() -> std::vector<std::string> {
            VersionPB pb;
            pb.set_version(10);
            return {pb.SerializeAsString()};
        },
        R"({"version":"10"})",
    },
    Input {
        "TableVersionKey",
        "instance_id=gavin-instance&db_id=10086&tbl_id=10010",
        {"011076657273696f6e000110676176696e2d696e7374616e63650001107461626c65000112000000000000276612000000000000271a"},
        []() -> std::vector<std::string> {
            VersionPB pb;
            pb.set_version(10);
            return {pb.SerializeAsString()};
        },
        R"({"version":"10"})",
    },
    Input {
        "MetaRowsetKey",
        "instance_id=gavin-instance&tablet_id=10086&version=10010",
        {"01106d657461000110676176696e2d696e7374616e6365000110726f77736574000112000000000000276612000000000000271a"},
        []() -> std::vector<std::string> {
            doris::RowsetMetaCloudPB pb;
            pb.set_rowset_id(0);
            pb.set_rowset_id_v2("rowset_id_1");
            pb.set_tablet_id(10086);
            pb.set_start_version(10010);
            pb.set_end_version(10010);
            return {pb.SerializeAsString()};
        },
        R"({"rowset_id":"0","tablet_id":"10086","start_version":"10010","end_version":"10010","rowset_id_v2":"rowset_id_1"})",
    },
    Input {
        "MetaRowsetTmpKey",
        "instance_id=gavin-instance&txn_id=10086&tablet_id=10010",
        {"01106d657461000110676176696e2d696e7374616e6365000110726f777365745f746d70000112000000000000276612000000000000271a"},
        []() -> std::vector<std::string> {
            doris::RowsetMetaCloudPB pb;
            pb.set_rowset_id(0);
            pb.set_rowset_id_v2("rowset_id_1");
            pb.set_tablet_id(10010);
            pb.set_txn_id(10086);
            pb.set_start_version(2);
            pb.set_end_version(2);
            return {pb.SerializeAsString()};
        },
        R"({"rowset_id":"0","tablet_id":"10010","txn_id":"10086","start_version":"2","end_version":"2","rowset_id_v2":"rowset_id_1"})",
    },
    Input {
        "TableStreamOffsetKey",
        "instance_id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_id=30000&stream_id=40000&partition_id=50000",
        {"01106d657461000110676176696e2d696e7374616e63650001107461626c655f73747265616d5f6f66667365740001120000000000002710120000000000004e20120000000000007530120000000000009c4012000000000000c350"},
        []() -> std::vector<std::string> {
            TableStreamOffsetPB pb;
            pb.set_partition_id(50000);
            pb.set_state(TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING);
            pb.set_offset_tso(123);
            pb.set_last_consumption_time_ms(456);
            return {pb.SerializeAsString()};
        },
        R"({"partition_id":"50000","state":"TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING","offset_tso":"123","last_consumption_time_ms":"456"})",
    },
    Input {
        "MetaTabletKey",
        "instance_id=gavin-instance&table_id=10086&index_id=100010&part_id=10000&tablet_id=1008601",
        {"01106d657461000110676176696e2d696e7374616e63650001107461626c657400011200000000000027661200000000000186aa1200000000000027101200000000000f63d9"},
        []() -> std::vector<std::string> {
            doris::TabletMetaCloudPB pb;
            pb.set_table_id(10086);
            pb.set_index_id(100010);
            pb.set_partition_id(10000);
            pb.set_tablet_id(1008601);
            return {pb.SerializeAsString()};
        },
        R"({"table_id":"10086","partition_id":"10000","tablet_id":"1008601","index_id":"100010"})",
    },
    Input {
        "MetaTabletIdxKey",
        "instance_id=gavin-instance&tablet_id=10086",
        {"01106d657461000110676176696e2d696e7374616e63650001107461626c65745f696e6465780001120000000000002766"},
        []() -> std::vector<std::string> {
            TabletIndexPB pb;
            pb.set_table_id(10006);
            pb.set_index_id(100010);
            pb.set_partition_id(10000);
            pb.set_tablet_id(10086);
            return {pb.SerializeAsString()};
        },
        R"({"table_id":"10006","index_id":"100010","partition_id":"10000","tablet_id":"10086"})",
    },
    Input {
        "RecycleIndexKey",
        "instance_id=gavin-instance&index_id=10086",
        {"011072656379636c65000110676176696e2d696e7374616e6365000110696e6465780001120000000000002766"},
        []() -> std::vector<std::string> {
            RecycleIndexPB pb;
            pb.set_creation_time(12345);
            pb.set_table_id(10000);
            return {pb.SerializeAsString()};
        },
        R"({"table_id":"10000","creation_time":"12345"})",
    },
    Input {
        "RecyclePartKey",
        "instance_id=gavin-instance&part_id=10086",
        {"011072656379636c65000110676176696e2d696e7374616e6365000110706172746974696f6e0001120000000000002766"},
        []() -> std::vector<std::string> {
            RecyclePartitionPB pb;
            pb.set_creation_time(12345);
            pb.set_table_id(10000);
            pb.add_index_id(10001);
            return {pb.SerializeAsString()};
        },
        R"({"table_id":"10000","index_id":["10001"],"creation_time":"12345"})",
    },
    Input {
        "RecycleRowsetKey",
        "instance_id=gavin-instance&tablet_id=10086&rowset_id=10010",
        {"011072656379636c65000110676176696e2d696e7374616e6365000110726f7773657400011200000000000027661031303031300001"},
        []() -> std::vector<std::string> {
            RecycleRowsetPB pb;
            pb.set_creation_time(12345);
            auto rs = pb.mutable_rowset_meta();
            rs->set_rowset_id(0);
            rs->set_rowset_id_v2("10010");
            rs->set_tablet_id(10086);
            return {pb.SerializeAsString()};
        },
        R"({"creation_time":"12345","rowset_meta":{"rowset_id":"0","tablet_id":"10086","rowset_id_v2":"10010"}})",
    },
    Input {
        "RecycleTxnKey",
        "instance_id=gavin-instance&db_id=10086&txn_id=10010",
        {"011072656379636c65000110676176696e2d696e7374616e636500011074786e000112000000000000276612000000000000271a"},
        []() -> std::vector<std::string> {
            RecycleTxnPB pb;
            pb.set_label("label_1");
            pb.set_creation_time(12345);
            return {pb.SerializeAsString()};
        },
        R"({"creation_time":"12345","label":"label_1"})",
    },
    Input { // aggregated_stats + full detached_stats, there are 7 KVs in total
        "StatsTabletKey",
        "instance_id=gavin-instance&table_id=10086&index_id=10010&part_id=10000&tablet_id=1008601",
        {
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63d9",
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63d910646174615f73697a650001",
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63d9106e756d5f726f77730001",
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63d9106e756d5f726f77736574730001",
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63d9106e756d5f736567730001",
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63d910696e6465785f73697a650001",
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63d9107365676d656e745f73697a650001",
        },
        []() -> std::vector<std::string> {
            TabletStatsPB pb;
            auto idx = pb.mutable_idx();
            idx->set_table_id(10086);
            idx->set_index_id(100010);
            idx->set_partition_id(10000);
            idx->set_tablet_id(1008601);
            pb.set_data_size(2);
            pb.set_num_rows(10);
            pb.set_num_rowsets(11);
            pb.set_num_segments(12);
            pb.set_index_size(1);
            pb.set_segment_size(1);
            return {pb.SerializeAsString(), {"\x01\x00\x00\x00\x00\x00\x00\x00",8}, {"\x02\x00\x00\x00\x00\x00\x00\x00",8}, {"\x03\x00\x00\x00\x00\x00\x00\x00",8}, {"\x04\x00\x00\x00\x00\x00\x00\x00",8}, {"\x05\x00\x00\x00\x00\x00\x00\x00",8}, {"\x06\x00\x00\x00\x00\x00\x00\x00",8}};
        },
        R"(aggregated_stats: {"idx":{"table_id":"10086","index_id":"100010","partition_id":"10000","tablet_id":"1008601"},"data_size":"2","num_rows":"10","num_rowsets":"11","num_segments":"12","index_size":"1","segment_size":"1"}
detached_stats: {"data_size":"1","num_rows":"2","num_rowsets":"3","num_segments":"4","index_size":"5","segment_size":"6"}
merged_stats: {"idx":{"table_id":"10086","index_id":"100010","partition_id":"10000","tablet_id":"1008601"},"data_size":"3","num_rows":"12","num_rowsets":"14","num_segments":"16","index_size":"6","segment_size":"7"}
)",
    },
    Input { // aggregated_stats + half detached_stats (num_segs == 0, there is num_rowsets detached stats)
        "StatsTabletKey",
        "instance_id=gavin-instance&table_id=10086&index_id=10010&part_id=10000&tablet_id=1008602",
        {
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63da",
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63da106e756d5f726f77736574730001",
        },
        []() -> std::vector<std::string> {
            TabletStatsPB pb;
            auto idx = pb.mutable_idx();
            idx->set_table_id(10086);
            idx->set_index_id(100010);
            idx->set_partition_id(10000);
            idx->set_tablet_id(1008602);
            pb.set_data_size(2);
            pb.set_num_rows(10);
            pb.set_num_rowsets(11);
            pb.set_num_segments(12);
            pb.set_index_size(1);
            pb.set_segment_size(1);
            return {pb.SerializeAsString(), {"\x03\x00\x00\x00\x00\x00\x00\x00",8}};
        },
        R"(aggregated_stats: {"idx":{"table_id":"10086","index_id":"100010","partition_id":"10000","tablet_id":"1008602"},"data_size":"2","num_rows":"10","num_rowsets":"11","num_segments":"12","index_size":"1","segment_size":"1"}
detached_stats: {"data_size":"0","num_rows":"0","num_rowsets":"3","num_segments":"0","index_size":"0","segment_size":"0"}
merged_stats: {"idx":{"table_id":"10086","index_id":"100010","partition_id":"10000","tablet_id":"1008602"},"data_size":"2","num_rows":"10","num_rowsets":"14","num_segments":"12","index_size":"1","segment_size":"1"}
)",
    },
    Input { // aggregated_stats only, the legacy
        "StatsTabletKey",
        "instance_id=gavin-instance&table_id=10086&index_id=10010&part_id=10000&tablet_id=1008603",
        {
            "01107374617473000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63db",
        },
        []() -> std::vector<std::string> {
            TabletStatsPB pb;
            auto idx = pb.mutable_idx();
            idx->set_table_id(10086);
            idx->set_index_id(100010);
            idx->set_partition_id(10000);
            idx->set_tablet_id(1008603);
            pb.set_data_size(2);
            pb.set_num_rows(10);
            pb.set_num_rowsets(11);
            pb.set_num_segments(12);
            pb.set_index_size(1);
            pb.set_segment_size(1);
            return {pb.SerializeAsString()};
        },
        R"(aggregated_stats: {"idx":{"table_id":"10086","index_id":"100010","partition_id":"10000","tablet_id":"1008603"},"data_size":"2","num_rows":"10","num_rowsets":"11","num_segments":"12","index_size":"1","segment_size":"1"}
detached_stats: {"data_size":"0","num_rows":"0","num_rowsets":"0","num_segments":"0","index_size":"0","segment_size":"0"}
merged_stats: {"idx":{"table_id":"10086","index_id":"100010","partition_id":"10000","tablet_id":"1008603"},"data_size":"2","num_rows":"10","num_rowsets":"11","num_segments":"12","index_size":"1","segment_size":"1"}
)",
    },
    Input {
        "JobTabletKey",
        "instance_id=gavin-instance&table_id=10086&index_id=10010&part_id=10000&tablet_id=1008601",
        {"01106a6f62000110676176696e2d696e7374616e63650001107461626c6574000112000000000000276612000000000000271a1200000000000027101200000000000f63d9"},
        []() -> std::vector<std::string> {
            TabletJobInfoPB pb;
            auto idx = pb.mutable_idx();
            idx->set_table_id(10086);
            idx->set_index_id(100010);
            idx->set_partition_id(10000);
            idx->set_tablet_id(1008601);
            auto c = pb.add_compaction();
            c->set_id("compaction_1");
            return {pb.SerializeAsString()};
        },
        R"({"idx":{"table_id":"10086","index_id":"100010","partition_id":"10000","tablet_id":"1008601"},"compaction":[{"id":"compaction_1"}]})",
    },
    Input {
        "CopyJobKey",
        "instance_id=gavin-instance&stage_id=10086&table_id=10010&copy_id=10000&group_id=1008601",
        {"0110636f7079000110676176696e2d696e7374616e63650001106a6f620001103130303836000112000000000000271a10313030303000011200000000000f63d9"},
        []() -> std::vector<std::string> {
            CopyJobPB pb;
            pb.set_stage_type(StagePB::EXTERNAL);
            pb.set_start_time_ms(12345);
            return {pb.SerializeAsString()};
        },
        R"({"stage_type":"EXTERNAL","start_time_ms":"12345"})",
    },
    Input {
        "CopyFileKey",
        "instance_id=gavin-instance&stage_id=10086&table_id=10010&obj_key=10000&obj_etag=1008601",
        {"0110636f7079000110676176696e2d696e7374616e63650001106c6f6164696e675f66696c650001103130303836000112000000000000271a103130303030000110313030383630310001"},
        []() -> std::vector<std::string> {
            CopyFilePB pb;
            pb.set_copy_id("copy_id_1");
            pb.set_group_id(10000);
            return {pb.SerializeAsString()};
        },
        R"({"copy_id":"copy_id_1","group_id":10000})",
    },
    Input {
        "RecycleStageKey",
        "instance_id=gavin-instance&stage_id=10086",
        {"011072656379636c65000110676176696e2d696e7374616e6365000110737461676500011031303038360001"},
        []() -> std::vector<std::string> {
            RecycleStagePB pb;
            pb.set_instance_id("gavin-instance");
            pb.set_reason("reason");
            return {pb.SerializeAsString()};
        },
        R"({"instance_id":"gavin-instance","reason":"reason"})",
    },
    Input {
        "JobRecycleKey",
        "instance_id=gavin-instance",
        {"01106a6f62000110676176696e2d696e7374616e636500011072656379636c650001"},
        []() -> std::vector<std::string> {
            JobRecyclePB pb;
            pb.set_instance_id("gavin-instance");
            pb.set_ip_port("host_1");
            return {pb.SerializeAsString()};
        },
        R"({"instance_id":"gavin-instance","ip_port":"host_1"})",
    },
    Input {
        "RecycleTaskKey",
        "instance_id=gavin-instance&task_name=recycle_packed_files",
        {"01106a6f62000110676176696e2d696e7374616e636500011072656379636c655f7461736b00011072656379636c655f7061636b65645f66696c65730001"},
        []() -> std::vector<std::string> {
            TaskRecyclePB pb;
            pb.set_instance_id("gavin-instance");
            pb.set_ip_port("host_1");
            return {pb.SerializeAsString()};
        },
        R"({"instance_id":"gavin-instance","ip_port":"host_1"})",
    },
    Input {
        "JobCheckKey",
        "instance_id=gavin-instance",
        {"01106a6f62000110676176696e2d696e7374616e6365000110636865636b0001"},
        []() -> std::vector<std::string> {
            JobRecyclePB pb;
            pb.set_instance_id("gavin-instance");
            pb.set_ip_port("host_1");
            return {pb.SerializeAsString()};
        },
        R"({"instance_id":"gavin-instance","ip_port":"host_1"})",
    },
    Input {
        "MetaSchemaKey",
        "instance_id=gavin-instance&index_id=10086&schema_version=10010",
        {"01106d657461000110676176696e2d696e7374616e6365000110736368656d61000112000000000000276612000000000000271a"},
        []() -> std::vector<std::string> {
            doris::TabletSchemaCloudPB pb;
            pb.set_schema_version(10010);
            auto col = pb.add_column();
            col->set_unique_id(6789);
            col->set_name("col_1");
            col->set_type("INT");
            return {pb.SerializeAsString()};
        },
        R"({"column":[{"unique_id":6789,"name":"col_1","type":"INT"}],"schema_version":10010})",
    },
    Input {
        "MetaDeleteBitmap",
        "instance_id=gavin-instance&tablet_id=10086&rowest_id=10010&version=10000&seg_id=1008601",
        {"01106d657461000110676176696e2d696e7374616e636500011064656c6574655f6269746d6170000112000000000000276610313030313000011200000000000027101200000000000f63d9"},
        []() -> std::vector<std::string> {
            return {"abcdefg"};
        },
        "61626364656667",
    },
    Input {
        "MetaDeleteBitmapUpdateLock",
        "instance_id=gavin-instance&table_id=10086&partition_id=10010",
        {"01106d657461000110676176696e2d696e7374616e636500011064656c6574655f6269746d61705f6c6f636b000112000000000000276612000000000000271a"},
        []() -> std::vector<std::string> {
            DeleteBitmapUpdateLockPB pb;
            pb.set_lock_id(12345);
            pb.add_initiators(114115);
            return {pb.SerializeAsString()};
        },
        R"({"lock_id":"12345","initiators":["114115"]})",
    },
    Input {
        "MetaPendingDeleteBitmap",
        "instance_id=gavin-instance&tablet_id=10086",
        {"01106d657461000110676176696e2d696e7374616e636500011064656c6574655f6269746d61705f70656e64696e670001120000000000002766"},
        []() -> std::vector<std::string> {
            PendingDeleteBitmapPB pb;
            pb.add_delete_bitmap_keys("key_1");
            return {pb.SerializeAsString()};
        },
        R"({"delete_bitmap_keys":["a2V5XzE="]})",
    },
    Input {
        "RLJobProgressKey",
        "instance_id=gavin-instance&db_id=10086&job_id=10010",
        {"01106a6f62000110676176696e2d696e7374616e6365000110726f7574696e655f6c6f61645f70726f6772657373000112000000000000276612000000000000271a"},
        []() -> std::vector<std::string> {
            RoutineLoadProgressPB pb;
            auto map = pb.mutable_partition_to_offset();
            map->insert({1000, 1234});
            return {pb.SerializeAsString()};
        },
        R"({"partition_to_offset":{"1000":"1234"}})",
    },
    Input {
        "StorageVaultKey",
        "instance_id=gavin-instance&vault_id=vault-id",
        {"011073746f726167655f7661756c74000110676176696e2d696e7374616e63650001107661756c740001107661756c742d69640001"},
        []() -> std::vector<std::string> {
            StorageVaultPB pb;
            pb.set_id("vault-id");
            pb.set_name("vault-name");
            return {pb.SerializeAsString()};
        },
        R"({"id":"vault-id","name":"vault-name"})",
    },
    Input {
        "MetaSchemaPBDictionaryKey",
        "instance_id=gavin-instance&index_id=10086",
        {"01106d657461000110676176696e2d696e7374616e63650001107461626c65745f736368656d615f70625f646963740001120000000000002766"},
        []() -> std::vector<std::string> {
            doris::SchemaCloudDictionary pb;
            pb.set_current_column_dict_id(1);
            pb.set_current_index_dict_id(2);
            return {pb.SerializeAsString()};
        },
        R"({"current_column_dict_id":"1","current_index_dict_id":"2"})",
    },
    Input {
        "MetaServiceRegistryKey",
        "",
        {"021073797374656d0001106d6574612d7365727669636500011072656769737472790001"},
        []() -> std::vector<std::string> {
            ServiceRegistryPB pb;
            auto i = pb.add_items();
            i->set_host("host_1");
            i->set_ctime_ms(123456);
            return {pb.SerializeAsString()};
        },
        R"({"items":[{"ctime_ms":"123456","host":"host_1"}]})",
    },
    Input {
        "MetaServiceArnInfoKey",
        "",
        {"021073797374656d0001106d6574612d7365727669636500011061726e5f696e666f0001"},
        []() -> std::vector<std::string> {
            RamUserPB pb;
            pb.set_user_id("user_1");
            pb.set_ak("ak");
            pb.set_sk("sk");
            return {pb.SerializeAsString()};
        },
        R"({"user_id":"user_1","ak":"ak","sk":"sk"})",
    },
    Input {
        "MetaServiceEncryptionKey",
        "",
        {"021073797374656d0001106d6574612d73657276696365000110656e6372797074696f6e5f6b65795f696e666f0001"},
        []() -> std::vector<std::string> {
            EncryptionKeyInfoPB pb;
            auto i = pb.add_items();
            i->set_key_id(23456);
            i->set_key("key_1");
            return {pb.SerializeAsString()};
        },
        R"({"items":[{"key_id":"23456","key":"key_1"}]})",
    },
    Input {
        "PackedFileKey",
        "instance_id=gavin-instance&packed_file_path=/path/to/file",
        {"01106d657461000110676176696e2d696e7374616e63650001107061636b65645f66696c650001102f706174682f746f2f66696c650001"},
        []() -> std::vector<std::string> {
            PackedFileInfoPB pb;
            pb.set_resource_id("resource_id");
            pb.set_ref_cnt(5);
            return {pb.SerializeAsString()};
        },
        R"({"ref_cnt":"5","resource_id":"resource_id"})",
    },
};
// clang-format on

TEST(HttpEncodeKeyTest, process_http_encode_key_test_cover_all_template) {
    brpc::URI uri;
    (void)uri.get_query_map(); // initialize query map
    for (auto&& input : test_inputs) {
        std::stringstream url;
        url << "localhost:5000/MetaService/http?key_type=" << input.key_type;
        if (!input.param.empty()) {
            url << "&" << input.param;
        }
        // std::cout << url.str() << std::endl;
        EXPECT_EQ(uri.SetHttpURL(url.str()), 0); // clear and set query string
        auto http_res = process_http_encode_key(uri);
        EXPECT_EQ(http_res.status_code, 200);
        const std::string encoded_key_line = "\n" + input.key[0] + "\n";
        EXPECT_NE(http_res.body.find(encoded_key_line), std::string::npos)
                << "real full text: " << http_res.body << "\nexpect contains: " << input.key[0];
    }
}

TEST(HttpGetValueTest, process_http_get_value_test_cover_all_template) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);
    // Generate kvs
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    for (auto&& input : test_inputs) {
        auto keys = input.key;
        auto vals = input.gen_value();
        EXPECT_EQ(keys.size(), vals.size()) << input.key_type;
        for (int i = 0; i < keys.size(); ++i) {
            txn->put(unhex(keys[i]), vals[i]);
        }
    }
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

    brpc::URI uri;
    (void)uri.get_query_map(); // initialize query map

    auto gen_url = [](const Input& input, bool use_param) {
        std::stringstream url;
        url << "localhost:5000/MetaService/http?key_type=" << input.key_type;
        // Key mode
        if (!use_param) {
            url << "&key=" << input.key[0];
        } else if (!input.param.empty()) {
            url << "&" << input.param;
        }
        return url.str();
    };

    for (auto&& input : test_inputs) {
        auto url = gen_url(input, true);
        // std::cout << url << std::endl;
        ASSERT_EQ(uri.SetHttpURL(url), 0); // clear and set query string
        auto http_res = process_http_get_value(txn_kv.get(), uri);
        EXPECT_EQ(http_res.status_code, 200) << url << " " << input.to_string();
        // std::cout << http_res.body << std::endl;
        EXPECT_EQ(http_res.body, input.value);
        // Key mode
        url = gen_url(input, false);
        // std::cout << url << std::endl;
        ASSERT_EQ(uri.SetHttpURL(url), 0); // clear and set query string
        http_res = process_http_get_value(txn_kv.get(), uri);
        EXPECT_EQ(http_res.status_code, 200) << url << " " << input.to_string();
        // std::cout << http_res.body << std::endl;
        EXPECT_EQ(http_res.body, input.value);
    }
}

// Test data for versioned keys
// clang-format off
static auto versioned_test_inputs = std::array {
    Input {
        "VersionedPartitionVersionKey",
        "instance_id=gavin-instance&partition_id=10086",
        {"031076657273696f6e000110676176696e2d696e7374616e6365000110706172746974696f6e0001120000000000002766"},
        []() -> std::vector<std::string> {
            VersionPB pb;
            pb.set_version(100);
            return {pb.SerializeAsString()};
        },
        R"({"version":"100"})",
    },
    Input {
        "VersionedTableVersionKey",
        "instance_id=gavin-instance&table_id=10086",
        {"031076657273696f6e000110676176696e2d696e7374616e63650001107461626c650001120000000000002766"},
        []() -> std::vector<std::string> {
            return {""};
        },
        "",
    },
    Input {
        "VersionedPartitionIndexKey",
        "instance_id=gavin-instance&partition_id=10086",
        {"0310696e646578000110676176696e2d696e7374616e6365000110706172746974696f6e0001120000000000002766"},
        []() -> std::vector<std::string> {
            PartitionIndexPB pb;
            pb.set_db_id(10000);
            pb.set_table_id(20000);
            return {pb.SerializeAsString()};
        },
        R"({"db_id":"10000","table_id":"20000"})",
    },
    Input {
        "VersionedPartitionInvertedIndexKey",
        "instance_id=gavin-instance&db_id=10000&table_id=20000&partition_id=10086",
        {"0310696e646578000110676176696e2d696e7374616e6365000110706172746974696f6e5f696e7665727465640001120000000000002710120000000000004e20120000000000002766"},
        []() -> std::vector<std::string> {
            return {""};
        },
        "",
    },
    Input {
        "VersionedTabletIndexKey",
        "instance_id=gavin-instance&tablet_id=10086",
        {"0310696e646578000110676176696e2d696e7374616e63650001107461626c65740001120000000000002766"},
        []() -> std::vector<std::string> {
            TabletIndexPB pb;
            pb.set_table_id(20000);
            pb.set_index_id(30000);
            pb.set_partition_id(10086);
            pb.set_tablet_id(10086);
            return {pb.SerializeAsString()};
        },
        R"({"table_id":"20000","index_id":"30000","partition_id":"10086","tablet_id":"10086"})",
    },
    Input {
        "VersionedTabletInvertedIndexKey",
        "instance_id=gavin-instance&db_id=10000&table_id=20000&index_id=30000&partition_id=10086&tablet_id=10087",
        {"0310696e646578000110676176696e2d696e7374616e63650001107461626c65745f696e7665727465640001120000000000002710120000000000004e20120000000000007530120000000000002766120000000000002767"},
        []() -> std::vector<std::string> {
            return {""};
        },
        "",
    },
    Input {
        "VersionedIndexIndexKey",
        "instance_id=gavin-instance&index_id=10086",
        {"0310696e646578000110676176696e2d696e7374616e6365000110696e6465780001120000000000002766"},
        []() -> std::vector<std::string> {
            IndexIndexPB pb;
            pb.set_db_id(10000);
            pb.set_table_id(20000);
            return {pb.SerializeAsString()};
        },
        R"({"db_id":"10000","table_id":"20000"})",
    },
    Input {
        "VersionedIndexInvertedKey",
        "instance_id=gavin-instance&db_id=10000&table_id=20000&index_id=10086",
        {"0310696e646578000110676176696e2d696e7374616e6365000110696e6465785f696e7665727465640001120000000000002710120000000000004e20120000000000002766"},
        []() -> std::vector<std::string> {
            return {""};
        },
        "",
    },
    Input {
        "VersionedTabletLoadStatsKey",
        "instance_id=gavin-instance&tablet_id=10086",
        {"03107374617473000110676176696e2d696e7374616e63650001107461626c65745f6c6f61640001120000000000002766"},
        []() -> std::vector<std::string> {
            TabletStatsPB pb;
            pb.set_data_size(1024);
            pb.set_num_rows(100);
            pb.set_num_rowsets(10);
            pb.set_num_segments(20);
            return {pb.SerializeAsString()};
        },
        R"({"data_size":"1024","num_rows":"100","num_rowsets":"10","num_segments":"20"})",
    },
    Input {
        "VersionedTabletCompactStatsKey",
        "instance_id=gavin-instance&tablet_id=10086",
        {"03107374617473000110676176696e2d696e7374616e63650001107461626c65745f636f6d706163740001120000000000002766"},
        []() -> std::vector<std::string> {
            TabletStatsPB pb;
            pb.set_data_size(2048);
            pb.set_num_rows(200);
            pb.set_num_rowsets(20);
            pb.set_num_segments(40);
            return {pb.SerializeAsString()};
        },
        R"({"data_size":"2048","num_rows":"200","num_rowsets":"20","num_segments":"40"})",
    },
    Input {
        "VersionedMetaPartitionKey",
        "instance_id=gavin-instance&partition_id=10086",
        {"03106d657461000110676176696e2d696e7374616e6365000110706172746974696f6e0001120000000000002766"},
        []() -> std::vector<std::string> {
            return {""};
        },
        "",
    },
    Input {
        "VersionedMetaIndexKey",
        "instance_id=gavin-instance&index_id=10086",
        {"03106d657461000110676176696e2d696e7374616e6365000110696e6465780001120000000000002766"},
        []() -> std::vector<std::string> {
            return {""};
        },
        "",
    },
    Input {
        "VersionedMetaTabletKey",
        "instance_id=gavin-instance&tablet_id=10086",
        {"03106d657461000110676176696e2d696e7374616e63650001107461626c65740001120000000000002766"},
        []() -> std::vector<std::string> {
            doris::TabletMetaCloudPB pb;
            pb.set_table_id(20000);
            pb.set_index_id(30000);
            pb.set_partition_id(10086);
            pb.set_tablet_id(10086);
            return {pb.SerializeAsString()};
        },
        R"({"table_id":"20000","partition_id":"10086","tablet_id":"10086","index_id":"30000"})",
    },
    Input {
        "VersionedMetaSchemaKey",
        "instance_id=gavin-instance&index_id=10086&schema_version=100",
        {"03106d657461000110676176696e2d696e7374616e6365000110736368656d610001120000000000002766120000000000000064"},
        []() -> std::vector<std::string> {
            doris::TabletSchemaCloudPB pb;
            pb.set_schema_version(100);
            auto col = pb.add_column();
            col->set_unique_id(1);
            col->set_name("col_1");
            col->set_type("INT");
            return {pb.SerializeAsString()};
        },
        R"({"column":[{"unique_id":1,"name":"col_1","type":"INT"}],"schema_version":100})",
    },
    Input {
        "VersionedMetaRowsetLoadKey",
        "instance_id=gavin-instance&tablet_id=10086&version=100",
        {"03106d657461000110676176696e2d696e7374616e6365000110726f777365745f6c6f61640001120000000000002766120000000000000064"},
        []() -> std::vector<std::string> {
            doris::RowsetMetaCloudPB pb;
            pb.set_rowset_id(0);
            pb.set_rowset_id_v2("rowset_1");
            pb.set_tablet_id(10086);
            pb.set_start_version(100);
            pb.set_end_version(100);
            return {pb.SerializeAsString()};
        },
        R"({"rowset_id":"0","tablet_id":"10086","start_version":"100","end_version":"100","rowset_id_v2":"rowset_1"})",
    },
    Input {
        "VersionedMetaRowsetCompactKey",
        "instance_id=gavin-instance&tablet_id=10086&version=100",
        {"03106d657461000110676176696e2d696e7374616e6365000110726f777365745f636f6d706163740001120000000000002766120000000000000064"},
        []() -> std::vector<std::string> {
            doris::RowsetMetaCloudPB pb;
            pb.set_rowset_id(0);
            pb.set_rowset_id_v2("rowset_2");
            pb.set_tablet_id(10086);
            pb.set_start_version(100);
            pb.set_end_version(100);
            return {pb.SerializeAsString()};
        },
        R"({"rowset_id":"0","tablet_id":"10086","start_version":"100","end_version":"100","rowset_id_v2":"rowset_2"})",
    },
    Input {
        "VersionedMetaDeleteBitmapKey",
        "instance_id=gavin-instance&tablet_id=10086&rowset_id=rowset_1",
        {"03106d657461000110676176696e2d696e7374616e636500011064656c6574655f6269746d6170000112000000000000276610726f777365745f310001"},
        []() -> std::vector<std::string> {
            DeleteBitmapStoragePB pb;
            pb.set_store_in_fdb(false);
            return {pb.SerializeAsString()};
        },
        R"({"store_in_fdb":false})",
    },
    Input {
        "VersionedTableStreamOffsetKey",
        "instance_id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_id=30000&stream_id=40000&partition_id=50000",
        {"03106d657461000110676176696e2d696e7374616e63650001107461626c655f73747265616d5f6f66667365740001120000000000002710120000000000004e20120000000000007530120000000000009c4012000000000000c350"},
        []() -> std::vector<std::string> {
            TableStreamOffsetPB pb;
            pb.set_partition_id(50000);
            pb.set_state(TABLE_STREAM_OFFSET_CONSUMED);
            pb.set_offset_tso(789);
            pb.set_last_consumption_time_ms(987);
            return {pb.SerializeAsString()};
        },
        R"({"partition_id":"50000","state":"TABLE_STREAM_OFFSET_CONSUMED","offset_tso":"789","last_consumption_time_ms":"987"})",
    },
    Input {
        "VersionedDataRowsetRefCountKey",
        "instance_id=gavin-instance&tablet_id=10086&rowset_id=rowset_1",
        {"031064617461000110676176696e2d696e7374616e6365000110726f777365745f7265665f636f756e74000112000000000000276610726f777365745f310001"},
        []() -> std::vector<std::string> {
            int64_t count = 42;
            std::string value;
            value.resize(sizeof(int64_t));
            std::memcpy(value.data(), &count, sizeof(int64_t));
            return {value};
        },
        "42",
    },
};
// clang-format on

// Keep the HTTP key registries and their golden fixtures in one-to-one correspondence.
TEST(HttpEncodeKeyTest, RegisteredKeyTypesMatchGoldenFixtures) {
    std::set<std::string_view> fixture_key_types;
    for (const auto& input : test_inputs) {
        fixture_key_types.insert(input.key_type);
    }
    const auto supported_key_types = get_supported_http_key_types();
    const std::set<std::string_view> registered_key_types(supported_key_types.begin(),
                                                          supported_key_types.end());
    EXPECT_EQ(fixture_key_types, registered_key_types);

    std::set<std::string_view> versioned_fixture_key_types;
    for (const auto& input : versioned_test_inputs) {
        versioned_fixture_key_types.insert(input.key_type);
    }
    const auto supported_versioned_key_types = get_supported_http_versioned_key_types();
    const std::set<std::string_view> registered_versioned_key_types(
            supported_versioned_key_types.begin(), supported_versioned_key_types.end());
    EXPECT_EQ(versioned_fixture_key_types, registered_versioned_key_types);
}

TEST(HttpEncodeKeyTest, process_http_encode_versioned_key_test) {
    static auto format_fdb_key = [](const std::string& s) {
        std::stringstream r;
        for (size_t i = 0; i < s.size(); ++i) {
            if (!(i % 2)) r << "\\x";
            r << s[i];
        }
        return r.str();
    };
    brpc::URI uri;
    (void)uri.get_query_map(); // initialize query map
    for (auto&& input : versioned_test_inputs) {
        std::stringstream url;
        url << "localhost:5000/MetaService/http?key_type=" << input.key_type;
        if (!input.param.empty()) {
            url << "&" << input.param;
        }
        EXPECT_EQ(uri.SetHttpURL(url.str()), 0); // clear and set query string
        auto http_res = process_http_encode_key(uri);
        EXPECT_EQ(http_res.status_code, 200) << "Failed for key_type: " << input.key_type;
        const std::string encoded_key_line = "\n" + input.key[0] + "\n";
        EXPECT_NE(http_res.body.find(encoded_key_line), std::string::npos)
                << "real full text: " << http_res.body << "\nexpect contains: " << input.key[0]
                << "\n"
                << format_fdb_key(input.key[0]) << "\nkey_type: " << input.key_type
                << "\nurl: " << url.str();
    }
}

TEST(HttpEncodeKeyTest, process_http_encode_versioned_key_with_versionstamp) {
    brpc::URI uri;
    (void)uri.get_query_map();

    // Test encoding a versioned key with versionstamp parameter
    uri.SetQuery("key_type", "VersionedPartitionVersionKey");
    uri.SetQuery("instance_id", "gavin-instance");
    uri.SetQuery("partition_id", "10086");
    // Versionstamp in hex format: 10 bytes
    uri.SetQuery("versionstamp", "00000000000000010001");

    auto http_res = process_http_encode_key(uri);
    EXPECT_EQ(http_res.status_code, 200);
    const std::string encoded_key_line =
            "\n031076657273696f6e000110676176696e2d696e7374616e6365000110706172746974696f6e"
            "00011200000000000027661300000000000000010001ff\n";
    EXPECT_NE(http_res.body.find(encoded_key_line), std::string::npos)
            << "real full text: " << http_res.body << "\nexpect contains: " << encoded_key_line;
}

TEST(HttpGetValueTest, process_http_get_value_versioned_key_test) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    // Prepare test data for versioned keys
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);

    // Test VersionedPartitionIndexKey (non-versioned value)
    std::string partition_index_key =
            unhex("0310696e646578000110676176696e2d696e7374616e6365000110706172746974696f6e00011200"
                  "00000000002766");
    PartitionIndexPB partition_index_pb;
    partition_index_pb.set_db_id(10000);
    partition_index_pb.set_table_id(20000);
    txn->put(partition_index_key, partition_index_pb.SerializeAsString());

    // Test VersionedTabletIndexKey (non-versioned value)
    std::string tablet_index_key =
            unhex("0310696e646578000110676176696e2d696e7374616e63650001107461626c657400011200000000"
                  "00002766");
    TabletIndexPB tablet_index_pb;
    tablet_index_pb.set_table_id(20000);
    tablet_index_pb.set_index_id(30000);
    tablet_index_pb.set_partition_id(10086);
    tablet_index_pb.set_tablet_id(10086);
    txn->put(tablet_index_key, tablet_index_pb.SerializeAsString());

    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

    brpc::URI uri;
    (void)uri.get_query_map();

    // Test getting VersionedPartitionIndexKey
    uri.SetQuery("key_type", "VersionedPartitionIndexKey");
    uri.SetQuery("instance_id", "gavin-instance");
    uri.SetQuery("partition_id", "10086");
    auto http_res = process_http_get_value(txn_kv.get(), uri);
    EXPECT_EQ(http_res.status_code, 200);
    EXPECT_NE(http_res.body.find("\"db_id\":\"10000\""), std::string::npos);
    EXPECT_NE(http_res.body.find("\"table_id\":\"20000\""), std::string::npos);

    // Test getting VersionedTabletIndexKey
    uri.SetQuery("key_type", "VersionedTabletIndexKey");
    uri.SetQuery("tablet_id", "10086");
    http_res = process_http_get_value(txn_kv.get(), uri);
    EXPECT_EQ(http_res.status_code, 200);
    EXPECT_NE(http_res.body.find("\"table_id\":\"20000\""), std::string::npos) << http_res.body;
    EXPECT_NE(http_res.body.find("\"index_id\":\"30000\""), std::string::npos);

    // Test getting VersionedDataRowsetRefCountKey
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    std::string ref_count_key =
            unhex("031064617461000110676176696e2d696e7374616e6365000110726f777365745f7265665f636f75"
                  "6e74000112000000000000276610726f777365745f310001");
    int64_t count = 42;
    std::string count_value;
    count_value.resize(sizeof(int64_t));
    std::memcpy(count_value.data(), &count, sizeof(int64_t));
    txn->put(ref_count_key, count_value);
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

    uri.SetQuery("key_type", "VersionedDataRowsetRefCountKey");
    uri.SetQuery("tablet_id", "10086");
    uri.SetQuery("rowset_id", "rowset_1");
    http_res = process_http_get_value(txn_kv.get(), uri);
    EXPECT_EQ(http_res.status_code, 200);
    EXPECT_EQ(http_res.body, "42");
}

TEST(HttpSetValueTest, process_http_set_value_versioned_key_test) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    brpc::Controller cntl;
    brpc::URI uri;
    (void)uri.get_query_map();

    // Test setting VersionedPartitionIndexKey (non-versioned value)
    uri.SetQuery("key_type", "VersionedPartitionIndexKey");
    uri.SetQuery("instance_id", "gavin-instance");
    uri.SetQuery("partition_id", "10086");
    cntl.http_request().uri() = uri;

    PartitionIndexPB pb;
    pb.set_db_id(10000);
    pb.set_table_id(20000);
    std::string json_body = proto_to_json(pb);
    cntl.request_attachment().append(json_body);

    auto http_res = process_http_set_value(txn_kv.get(), &cntl);
    EXPECT_EQ(http_res.status_code, 200) << http_res.body;

    // Verify the value was set correctly
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    std::string key =
            unhex("0310696e646578000110676176696e2d696e7374616e6365000110706172746974696f6e00011200"
                  "00000000002766");
    std::string value;
    ASSERT_EQ(txn->get(key, &value), TxnErrorCode::TXN_OK);
    PartitionIndexPB retrieved_pb;
    ASSERT_TRUE(retrieved_pb.ParseFromString(value));
    EXPECT_EQ(retrieved_pb.db_id(), 10000);
    EXPECT_EQ(retrieved_pb.table_id(), 20000);

    // Test setting VersionedDataRowsetRefCountKey (int64 value)
    brpc::Controller cntl2;
    brpc::URI uri2;
    (void)uri2.get_query_map();
    uri2.SetQuery("key_type", "VersionedDataRowsetRefCountKey");
    uri2.SetQuery("instance_id", "gavin-instance");
    uri2.SetQuery("tablet_id", "10086");
    uri2.SetQuery("rowset_id", "rowset_1");
    cntl2.http_request().uri() = uri2;
    cntl2.request_attachment().append("42");

    http_res = process_http_set_value(txn_kv.get(), &cntl2);
    EXPECT_EQ(http_res.status_code, 200) << http_res.body;

    // Verify the int64 value was set correctly
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    std::string ref_count_key =
            unhex("031064617461000110676176696e2d696e7374616e6365000110726f777365745f7265665f636f75"
                  "6e74000112000000000000276610726f777365745f310001");
    std::string ref_count_value;
    ASSERT_EQ(txn->get(ref_count_key, &ref_count_value), TxnErrorCode::TXN_OK);
    ASSERT_EQ(ref_count_value.size(), sizeof(int64_t));
    int64_t retrieved_count = 0;
    std::memcpy(&retrieved_count, ref_count_value.data(), sizeof(int64_t));
    EXPECT_EQ(retrieved_count, 42);
}

TEST(HttpTableStreamOffsetTest, get_and_set_latest_and_versioned_offsets) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    TableStreamOffsetPB latest_offset;
    latest_offset.set_partition_id(50000);
    latest_offset.set_state(TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING);
    latest_offset.set_offset_tso(123);

    brpc::Controller latest_controller;
    brpc::URI latest_uri;
    ASSERT_EQ(latest_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=TableStreamOffsetKey&instance_"
                      "id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_id=30000&"
                      "stream_id=40000&partition_id=50000"),
              0);
    latest_controller.http_request().uri() = latest_uri;
    latest_controller.request_attachment().append(proto_to_json(latest_offset));
    auto http_res = process_http_set_value(txn_kv.get(), &latest_controller);
    ASSERT_EQ(http_res.status_code, 200) << http_res.body;

    http_res = process_http_get_value(txn_kv.get(), latest_uri);
    ASSERT_EQ(http_res.status_code, 200) << http_res.body;
    EXPECT_EQ(http_res.body, proto_to_json(latest_offset));

    TableStreamOffsetPB versioned_offset;
    versioned_offset.set_partition_id(50000);
    versioned_offset.set_state(TABLE_STREAM_OFFSET_CONSUMED);
    versioned_offset.set_offset_tso(789);
    versioned_offset.set_last_consumption_time_ms(987);

    brpc::Controller versioned_controller;
    brpc::URI versioned_uri;
    ASSERT_EQ(versioned_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=VersionedTableStreamOffsetKey&"
                      "instance_id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_"
                      "id=30000&stream_id=40000&partition_id=50000&versionstamp="
                      "00000000000000010001"),
              0);
    versioned_controller.http_request().uri() = versioned_uri;
    versioned_controller.request_attachment().append(proto_to_json(versioned_offset));
    http_res = process_http_set_value(txn_kv.get(), &versioned_controller);
    ASSERT_EQ(http_res.status_code, 200) << http_res.body;

    TableStreamOffsetPB newer_versioned_offset = versioned_offset;
    newer_versioned_offset.set_offset_tso(890);
    newer_versioned_offset.set_last_consumption_time_ms(988);
    brpc::Controller newer_versioned_controller;
    brpc::URI newer_versioned_uri;
    ASSERT_EQ(newer_versioned_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=VersionedTableStreamOffsetKey&"
                      "instance_id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_"
                      "id=30000&stream_id=40000&partition_id=50000&versionstamp="
                      "00000000000000020001"),
              0);
    newer_versioned_controller.http_request().uri() = newer_versioned_uri;
    newer_versioned_controller.request_attachment().append(proto_to_json(newer_versioned_offset));
    http_res = process_http_set_value(txn_kv.get(), &newer_versioned_controller);
    ASSERT_EQ(http_res.status_code, 200) << http_res.body;

    brpc::URI versioned_get_uri;
    ASSERT_EQ(versioned_get_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=VersionedTableStreamOffsetKey&"
                      "instance_id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_"
                      "id=30000&stream_id=40000&partition_id=50000"),
              0);
    http_res = process_http_get_value(txn_kv.get(), versioned_get_uri);
    ASSERT_EQ(http_res.status_code, 200) << http_res.body;
    EXPECT_NE(http_res.body.find(proto_to_json(newer_versioned_offset)), std::string::npos);
    EXPECT_NE(http_res.body.find("versionstamp=00000000000000020001"), std::string::npos);

    // Versioned reads use an exclusive snapshot bound. Reading at the second version therefore
    // returns the first value and proves that writing the second version did not overwrite it.
    brpc::URI first_version_get_uri;
    ASSERT_EQ(first_version_get_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=VersionedTableStreamOffsetKey&"
                      "instance_id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_"
                      "id=30000&stream_id=40000&partition_id=50000&versionstamp="
                      "00000000000000020001"),
              0);
    http_res = process_http_get_value(txn_kv.get(), first_version_get_uri);
    ASSERT_EQ(http_res.status_code, 200) << http_res.body;
    EXPECT_NE(http_res.body.find(proto_to_json(versioned_offset)), std::string::npos);
    EXPECT_NE(http_res.body.find("versionstamp=00000000000000010001"), std::string::npos);
}

TEST(HttpTableStreamOffsetTest, reject_missing_offset_key_parameters) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    brpc::URI latest_uri;
    ASSERT_EQ(latest_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=TableStreamOffsetKey&instance_"
                      "id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_id=30000&"
                      "stream_id=40000"),
              0);
    auto http_res = process_http_get_value(txn_kv.get(), latest_uri);
    EXPECT_EQ(http_res.status_code, 400);
    EXPECT_NE(http_res.body.find("partition_id is not given or empty"), std::string::npos);

    TableStreamOffsetPB offset;
    offset.set_partition_id(50000);
    offset.set_state(TABLE_STREAM_OFFSET_CONSUMED);
    offset.set_offset_tso(789);
    brpc::URI versioned_uri;
    ASSERT_EQ(versioned_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=VersionedTableStreamOffsetKey&"
                      "instance_id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_"
                      "id=30000&partition_id=50000&versionstamp=00000000000000010001"),
              0);
    brpc::Controller controller;
    controller.http_request().uri() = versioned_uri;
    controller.request_attachment().append(proto_to_json(offset));
    http_res = process_http_set_value(txn_kv.get(), &controller);
    EXPECT_EQ(http_res.status_code, 400);
    EXPECT_NE(http_res.body.find("stream_id is not given or empty"), std::string::npos);
}

TEST(HttpTableStreamOffsetTest, reject_malformed_offset_values) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    brpc::URI latest_set_uri;
    ASSERT_EQ(latest_set_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=TableStreamOffsetKey&instance_"
                      "id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_id=30000&"
                      "stream_id=40000&partition_id=50000"),
              0);
    brpc::Controller latest_set_controller;
    latest_set_controller.http_request().uri() = latest_set_uri;
    latest_set_controller.request_attachment().append("{not-json");
    auto http_res = process_http_set_value(txn_kv.get(), &latest_set_controller);
    EXPECT_EQ(http_res.status_code, 400);
    EXPECT_NE(http_res.body.find("invalid input json value"), std::string::npos);

    brpc::URI versioned_set_uri;
    ASSERT_EQ(versioned_set_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=VersionedTableStreamOffsetKey&"
                      "instance_id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_"
                      "id=30000&stream_id=40000&partition_id=50000&versionstamp="
                      "00000000000000010001"),
              0);
    brpc::Controller versioned_set_controller;
    versioned_set_controller.http_request().uri() = versioned_set_uri;
    versioned_set_controller.request_attachment().append("{not-json");
    http_res = process_http_set_value(txn_kv.get(), &versioned_set_controller);
    EXPECT_EQ(http_res.status_code, 400);
    EXPECT_NE(http_res.body.find("invalid input json value"), std::string::npos);

    const std::string latest_key =
            table_stream_offset_key({"gavin-instance", 10000, 20000, 30000, 40000, 50000});
    const std::string versioned_key = versioned::table_stream_offset_key(
            {"gavin-instance", 10000, 20000, 30000, 40000, 50000});
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    txn->put(latest_key, "\xff");
    versioned_put(txn.get(), versioned_key, Versionstamp(1, 1), "\xff");
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

    brpc::URI latest_uri;
    ASSERT_EQ(latest_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=TableStreamOffsetKey&instance_"
                      "id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_id=30000&"
                      "stream_id=40000&partition_id=50000"),
              0);
    http_res = process_http_get_value(txn_kv.get(), latest_uri);
    EXPECT_EQ(http_res.status_code, 400);
    EXPECT_NE(http_res.body.find("failed to parse value"), std::string::npos);

    brpc::URI versioned_uri;
    ASSERT_EQ(versioned_uri.SetHttpURL(
                      "localhost:5000/MetaService/http?key_type=VersionedTableStreamOffsetKey&"
                      "instance_id=gavin-instance&base_db_id=10000&base_table_id=20000&stream_db_"
                      "id=30000&stream_id=40000&partition_id=50000"),
              0);
    http_res = process_http_get_value(txn_kv.get(), versioned_uri);
    EXPECT_EQ(http_res.status_code, 400);
    EXPECT_NE(http_res.body.find("failed to parse versioned value"), std::string::npos);
}

TEST(HttpEncodeKeyTest, parse_versionstamp_from_uri_test) {
    brpc::URI uri;
    (void)uri.get_query_map();

    // Test valid versionstamp
    uri.SetQuery("versionstamp", "00000000000000010001");
    uri.SetQuery("key_type", "VersionedPartitionVersionKey");
    uri.SetQuery("instance_id", "test");
    uri.SetQuery("partition_id", "1");

    auto http_res = process_http_encode_key(uri);
    EXPECT_EQ(http_res.status_code, 200);

    // Test invalid versionstamp (wrong size)
    brpc::URI uri2;
    (void)uri2.get_query_map();
    uri2.SetQuery("versionstamp", "0000000000"); // Only 5 bytes, should be 10
    uri2.SetQuery("key_type", "VersionedPartitionVersionKey");
    uri2.SetQuery("instance_id", "test");
    uri2.SetQuery("partition_id", "1");

    http_res = process_http_encode_key(uri2);
    // Should still succeed in encoding the key, versionstamp will be ignored if invalid
    EXPECT_EQ(http_res.status_code, 200);
}
