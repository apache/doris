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

#include <gtest/gtest.h>

#include <memory>

#include "runtime/runtime_state.h"
#include "storage/delete/delete_handler.h"
#include "storage/schema_change/schema_change.h"
#include "storage/tablet/tablet_schema.h"

namespace doris {

class SchemaChangeKeyOrderTest : public testing::Test {
protected:
    static void check_sorting(KeysType keys_type, const char* from, const char* to, bool has_suffix,
                              bool expected_sorting, int from_scale = 0, int to_scale = 0) {
        TabletSchemaPB schema;
        schema.set_keys_type(keys_type);
        auto* prefix = schema.add_column();
        prefix->set_unique_id(0);
        prefix->set_name("prefix");
        prefix->set_is_key(true);
        prefix->set_type("INT");
        auto* key = schema.add_column();
        key->set_unique_id(1);
        key->set_name("key");
        key->set_is_key(true);
        key->set_type(from);
        if (field_is_decimal_type(TabletColumn::get_field_type_by_string(from))) {
            key->set_precision(9);
        }
        key->set_frac(from_scale);
        if (has_suffix) {
            auto* suffix = schema.add_column();
            suffix->CopyFrom(*prefix);
            suffix->set_unique_id(2);
            suffix->set_name("suffix");
        }
        TabletSchema base;
        base.init_from_pb(schema);
        key->set_type(to);
        key->set_frac(to_scale);
        auto target = std::make_shared<TabletSchema>();
        target->init_from_pb(schema);

        DescriptorTbl descriptors;
        DeleteHandler delete_handler;
        SchemaChangeParams params {};
        params.alter_tablet_type = AlterTabletType::SCHEMA_CHANGE;
        params.desc_tbl = &descriptors;
        params.delete_handler = &delete_handler;
        BlockChanger changer(target, descriptors, std::make_shared<RuntimeState>());
        bool sorting = false;
        bool directly = false;
        auto status = SchemaChangeJob::parse_request(params, &base, target.get(), &changer,
                                                      &sorting, &directly);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(expected_sorting, sorting) << from << " -> " << to;
    }
};

TEST_F(SchemaChangeKeyOrderTest, OnlyTrailingDuplicateKeyCanCollapse) {
    check_sorting(DUP_KEYS, "DATETIMEV2", "DATEV2", false, false);
    check_sorting(DUP_KEYS, "DATETIMEV2", "DATEV2", true, true);
    check_sorting(AGG_KEYS, "DATETIMEV2", "DATEV2", false, true);
    check_sorting(UNIQUE_KEYS, "DATETIMEV2", "DATEV2", false, true);
    check_sorting(AGG_KEYS, "DATETIMEV2", "DATETIMEV2", false, true, 6, 3);
    check_sorting(AGG_KEYS, "DECIMAL32", "DECIMAL32", false, true, 3, 2);
}

TEST_F(SchemaChangeKeyOrderTest, NumericOrderDiffersFromLexicalOrder) {
    check_sorting(DUP_KEYS, "VARCHAR", "BIGINT", false, true);
    check_sorting(AGG_KEYS, "VARCHAR", "BIGINT", true, true);
    check_sorting(AGG_KEYS, "BIGINT", "VARCHAR", false, true);
}

TEST_F(SchemaChangeKeyOrderTest, StrictlyIncreasingConversions) {
    check_sorting(AGG_KEYS, "INT", "BIGINT", true, false);
    check_sorting(AGG_KEYS, "DATEV2", "DATETIMEV2", true, false);
    check_sorting(AGG_KEYS, "DATETIMEV2", "DATETIMEV2", true, false, 3, 6);
}

}
