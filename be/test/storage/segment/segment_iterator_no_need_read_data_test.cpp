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

#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_variant.h"
#include "exec/common/variant_util.h"
#include "gtest/gtest.h"
#include "storage/segment/segment_iterator.h"
#include "storage/tablet/tablet_schema.h"
#include "util/json/path_in_data.h"

namespace doris::segment_v2 {

TEST(SegmentIteratorNoNeedReadDataTest, extracted_variant_count_on_index) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* root = schema_pb.add_column();
    root->set_unique_id(1);
    root->set_name("data");
    root->set_type("VARIANT");
    root->set_is_key(false);
    root->set_is_nullable(true);
    root->set_variant_max_subcolumns_count(3);
    root->set_variant_max_sparse_column_statistics_size(10000);
    root->set_variant_sparse_hash_shard_count(1);

    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    const PathInData path("data", std::vector<std::string> {"items", "content"});
    TabletColumn subcol = variant_util::get_column_by_type(
            make_nullable(std::make_shared<DataTypeVariant>(3)), path.get_path(),
            variant_util::ExtraInfo {.parent_unique_id = 1, .path_info = path});
    tablet_schema->append_column(subcol, TabletSchema::ColumnType::VARIANT);

    const ColumnId subcol_cid = tablet_schema->field_index(*subcol.path_info_ptr());
    ASSERT_GE(subcol_cid, 0);

    std::vector<ColumnId> read_column_ids(tablet_schema->num_columns());
    for (uint32_t cid = 0; cid < read_column_ids.size(); ++cid) {
        read_column_ids[cid] = cid;
    }
    auto read_schema = std::make_shared<Schema>(tablet_schema->columns(), read_column_ids);
    SegmentIterator iter(nullptr, read_schema);
    iter._opts.tablet_schema = tablet_schema;
    iter._opts.push_down_agg_type_opt = TPushAggOp::COUNT_ON_INDEX;
    iter._need_read_data_indices[static_cast<uint32_t>(subcol_cid)] = false;
    iter._output_columns.emplace(1);

    EXPECT_FALSE(iter._need_read_data(subcol_cid));

    iter._opts.push_down_agg_type_opt = TPushAggOp::NONE;
    EXPECT_TRUE(iter._need_read_data(subcol_cid));
}

TEST(SegmentIteratorNoNeedReadDataTest, extracted_variant_filter_only) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* key = schema_pb.add_column();
    key->set_unique_id(1);
    key->set_name("k");
    key->set_type("INT");
    key->set_is_key(true);
    key->set_is_nullable(false);
    auto* root = schema_pb.add_column();
    root->set_unique_id(2);
    root->set_name("data");
    root->set_type("VARIANT");
    root->set_is_key(false);
    root->set_is_nullable(true);
    root->set_variant_max_subcolumns_count(3);
    root->set_variant_max_sparse_column_statistics_size(10000);
    root->set_variant_sparse_hash_shard_count(1);

    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    const PathInData path("data", std::vector<std::string> {"desc"});
    TabletColumn subcol = variant_util::get_column_by_type(
            make_nullable(std::make_shared<DataTypeVariant>(3)), path.get_path(),
            variant_util::ExtraInfo {.parent_unique_id = 2, .path_info = path});
    tablet_schema->append_column(subcol, TabletSchema::ColumnType::VARIANT);

    const ColumnId subcol_cid = tablet_schema->field_index(*subcol.path_info_ptr());
    ASSERT_GE(subcol_cid, 0);

    std::vector<ColumnId> read_column_ids(tablet_schema->num_columns());
    for (uint32_t cid = 0; cid < read_column_ids.size(); ++cid) {
        read_column_ids[cid] = cid;
    }
    auto read_schema = std::make_shared<Schema>(tablet_schema->columns(), read_column_ids);
    SegmentIterator iter(nullptr, read_schema);
    iter._opts.tablet_schema = tablet_schema;
    // The index answered every filter on the subcolumn.
    iter._need_read_data_indices[subcol_cid] = false;

    // No output set: which variants are output is unknown, so the subcolumn is read.
    EXPECT_TRUE(iter._need_read_data(subcol_cid));

    // Only the key is output: the subcolumn is used only by the index-answered filter.
    std::set<int32_t> output_columns {1};
    iter._opts.output_columns = &output_columns;
    iter._output_columns = output_columns;
    EXPECT_FALSE(iter._need_read_data(subcol_cid));

    // A virtual column may read the subcolumn outside the output set.
    iter._virtual_column_exprs.emplace(0, nullptr);
    EXPECT_TRUE(iter._need_read_data(subcol_cid));
    iter._virtual_column_exprs.clear();

    // A column of the same variant is output, and the output set cannot tell which one.
    iter._output_columns.emplace(2);
    EXPECT_TRUE(iter._need_read_data(subcol_cid));
    iter._output_columns.erase(2);

    // A filter the index did not answer still needs the values.
    iter._need_read_data_indices[subcol_cid] = true;
    EXPECT_TRUE(iter._need_read_data(subcol_cid));
}

} // namespace doris::segment_v2
