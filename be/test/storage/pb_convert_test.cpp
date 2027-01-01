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

#include "cloud/pb_convert.h"

#include <gen_cpp/olap_file.pb.h>

#include <iostream>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "google/protobuf/message.h"
#include "gtest/gtest.h"

namespace doris {

using namespace doris::cloud;
using namespace google::protobuf;

// RowsetMetaPB <=> RowsetMetaCloudPB
// TabletSchemaPB <=> TabletSchemaCloudPB
// TabletMetaPB <=> TabletMetaCloudPB

// test if 2 PBs have the same declared fields: count and names.
// note that reserved fields are not considered
bool have_same_fields(const google::protobuf::Descriptor* desc1,
                      const google::protobuf::Descriptor* desc2) {
    std::set<std::string> fields1;
    for (int i = 0; i < desc1->field_count(); ++i) {
        fields1.insert(desc1->field(i)->name());
    }
    std::set<std::string> fields2;
    for (int i = 0; i < desc2->field_count(); ++i) {
        fields2.insert(desc2->field(i)->name());
    }
    return fields1 == fields2;
}

// traverse all fields of the given message clear them and set them to a default
// value, after which, all has_xxx() function will return true;
void set_all_fields_to_default(Message* message) {
    const Descriptor* descriptor = message->GetDescriptor();
    const Reflection* reflection = message->GetReflection();

    // set scalar value to the field
    auto set_scalar_type = [](Message* m, const google::protobuf::FieldDescriptor* f,
                              const Reflection* r) {
        switch (f->cpp_type()) {
        case google::protobuf::FieldDescriptor::CPPTYPE_INT32:
            r->SetInt32(m, f, 0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_INT64:
            r->SetInt64(m, f, 0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_UINT32:
            r->SetUInt32(m, f, 0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_UINT64:
            r->SetUInt64(m, f, 0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_DOUBLE:
            r->SetDouble(m, f, 0.0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_FLOAT:
            r->SetFloat(m, f, 0.0f);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_BOOL:
            r->SetBool(m, f, false);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_ENUM:
            r->SetEnum(m, f, f->enum_type()->value(0));
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_STRING: {
            const std::string empty_str;
            r->SetString(m, f, empty_str);
            break;
        }
        default:
            EXPECT_TRUE(false) << "unexpected branch reached";
            break;
        }
    };

    // add a scalar value to the repeated field
    auto add_scalar_type = [](Message* m, const google::protobuf::FieldDescriptor* f,
                              const Reflection* r) {
        switch (f->cpp_type()) {
        case google::protobuf::FieldDescriptor::CPPTYPE_INT32:
            r->AddInt32(m, f, 0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_INT64:
            r->AddInt64(m, f, 0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_UINT32:
            r->AddUInt32(m, f, 0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_UINT64:
            r->AddUInt64(m, f, 0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_DOUBLE:
            r->AddDouble(m, f, 0.0);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_FLOAT:
            r->AddFloat(m, f, 0.0f);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_BOOL:
            r->AddBool(m, f, false);
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_ENUM:
            r->AddEnum(m, f, f->enum_type()->value(0));
            break;
        case google::protobuf::FieldDescriptor::CPPTYPE_STRING: {
            const std::string empty_str;
            r->AddString(m, f, empty_str);
            break;
        }
        default:
            EXPECT_TRUE(false) << "unexpected branch reached";
            break;
        }
    };

    for (int i = 0; i < descriptor->field_count(); ++i) {
        const google::protobuf::FieldDescriptor* field = descriptor->field(i);
        if (field->is_repeated()) { // add an element
            reflection->ClearField(message, field);
            if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
                [[maybe_unused]] Message* sub_message = reflection->AddMessage(message, field);
                // the following has memory issue, however it is no need to set vaule
                // set_all_fields_to_default(sub_message);
            } else {
                add_scalar_type(message, field, reflection);
            }
        } else if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
            Message* sub_message = reflection->MutableMessage(message, field);
            set_all_fields_to_default(sub_message);
        } else {
            set_scalar_type(message, field, reflection);
        }
    }
}

// get all names of fields that are set, despite of the vaules, of the msg
std::set<std::string> get_set_fields(const google::protobuf::Message& msg) {
    std::set<std::string> set_fields;
    const auto* descriptor = msg.GetDescriptor();
    const auto* reflection = msg.GetReflection();
    for (int i = 0; i < descriptor->field_count(); ++i) {
        const auto* field = descriptor->field(i);
        if (field->is_repeated()) {
            if (reflection->FieldSize(msg, field) > 0) {
                set_fields.insert(field->name());
            }
        } else {
            if (reflection->HasField(msg, field)) {
                set_fields.insert(field->name());
            }
        }
    }
    return set_fields;
}

// clang-format off

auto print = [](auto v) { std::stringstream s; for (auto& i : v) s << i << " "; return s.str(); };
auto set_diff = [](auto a, auto b) {
    std::set<std::string> r;
    std::set_difference(a.begin(), a.end(), b.begin(), b.end(), std::inserter(r, r.end()));
    return r;
};

// ensure that PBs need to be converted have identical fields, so that they can
// be inter-converted
TEST(PbConvert, VariantDescFingerprintRoundTrip) {
    RowsetMetaPB local;
    local.set_rowset_id(0);
    const auto legacy_size = local.ByteSizeLong();
    const auto legacy_cloud_size = doris_rowset_meta_to_cloud(local).ByteSizeLong();
    auto* fingerprint = local.mutable_variant_desc_fingerprint();
    fingerprint->set_layout_digest(std::string(32, '\0'));
    fingerprint->set_segment_set_digest(std::string(32, '\xff'));
    const auto expected = fingerprint->SerializeAsString();
    EXPECT_EQ(71, local.ByteSizeLong() - legacy_size);

    auto cloud = doris_rowset_meta_to_cloud(local);
    EXPECT_EQ(71, cloud.ByteSizeLong() - legacy_cloud_size);
    EXPECT_EQ(expected, cloud.variant_desc_fingerprint().SerializeAsString());
    EXPECT_EQ(expected, cloud_rowset_meta_to_doris(cloud).variant_desc_fingerprint().SerializeAsString());

    auto moved_cloud = doris_rowset_meta_to_cloud(std::move(local));
    EXPECT_EQ(expected, moved_cloud.variant_desc_fingerprint().SerializeAsString());
    auto moved_local = cloud_rowset_meta_to_doris(std::move(moved_cloud));
    EXPECT_EQ(expected, moved_local.variant_desc_fingerprint().SerializeAsString());

    RowsetMetaPB legacy_local;
    legacy_local.set_rowset_id(0);
    doris_rowset_meta_to_cloud(&cloud, legacy_local);
    EXPECT_FALSE(cloud.has_variant_desc_fingerprint());
    cloud_rowset_meta_to_doris(&moved_local, std::move(cloud));
    EXPECT_FALSE(moved_local.has_variant_desc_fingerprint());
}

TEST(PbConvert, ensure_identical_fields) {
    EXPECT_EQ(RowsetMetaPB::GetDescriptor()->field_count(), RowsetMetaCloudPB::GetDescriptor()->field_count());
    EXPECT_EQ(TabletSchemaPB::GetDescriptor()->field_count(),
              TabletSchemaCloudPB::GetDescriptor()->field_count());
    EXPECT_EQ(TabletMetaPB::GetDescriptor()->field_count(), TabletMetaCloudPB::GetDescriptor()->field_count());

    EXPECT_TRUE(have_same_fields(RowsetMetaPB::GetDescriptor(), RowsetMetaCloudPB::GetDescriptor()));
    EXPECT_TRUE(have_same_fields(TabletMetaPB::GetDescriptor(), TabletMetaCloudPB::GetDescriptor()));
    EXPECT_TRUE(have_same_fields(TabletSchemaPB::GetDescriptor(), TabletSchemaCloudPB::GetDescriptor()));
}

TEST(PbConvert, ensure_all_fields_converted_correctly) {
    // rowset meta
    RowsetMetaPB rs;
    set_all_fields_to_default(&rs);
    auto rowset_meta_set_fields = get_set_fields(rs);
    EXPECT_EQ(rowset_meta_set_fields.size(), RowsetMetaPB::GetDescriptor()->field_count()) << print(rowset_meta_set_fields);

    RowsetMetaCloudPB rs_cloud;
    set_all_fields_to_default(&rs_cloud);
    auto rowset_meta_cloud_set_fields = get_set_fields(rs_cloud);
    EXPECT_EQ(rowset_meta_cloud_set_fields.size(), RowsetMetaCloudPB::GetDescriptor()->field_count()) << print(rowset_meta_cloud_set_fields);
    EXPECT_EQ(rowset_meta_set_fields.size(), rowset_meta_cloud_set_fields.size());

    RowsetMetaCloudPB rowset_meta_cloud_out;
    doris_rowset_meta_to_cloud(&rowset_meta_cloud_out, rs);
    auto rowset_meta_cloud_out_set_fields = get_set_fields(rowset_meta_cloud_out);
    EXPECT_EQ(rowset_meta_set_fields.size(), rowset_meta_cloud_out_set_fields.size())
        << "doris_rowset_meta_to_cloud() missing output fields,"
        << "\n input_fields=" << print(rowset_meta_set_fields)
        << "\n output_fields=" << print(rowset_meta_cloud_out_set_fields)
        << "\n diff=" << print(set_diff(rowset_meta_set_fields, rowset_meta_cloud_out_set_fields));

    RowsetMetaPB rowset_meta_out;
    cloud_rowset_meta_to_doris(&rowset_meta_out, rs_cloud);
    auto rowset_meta_out_set_fields = get_set_fields(rowset_meta_out);
    EXPECT_EQ(rowset_meta_cloud_set_fields.size(), rowset_meta_out_set_fields.size())
        << "cloud_rowset_meta_to_doris() missing output fields,"
        << "\n input_fields=" << print(rowset_meta_cloud_set_fields)
        << "\n output_fields=" << print(rowset_meta_out_set_fields)
        << "\n diff=" << print(set_diff(rowset_meta_cloud_set_fields, rowset_meta_out_set_fields));

    // tablet schema
    TabletSchemaPB tablet_schema;
    set_all_fields_to_default(&tablet_schema);
    auto tablet_schema_set_fields = get_set_fields(tablet_schema);
    EXPECT_EQ(tablet_schema_set_fields.size(), TabletSchemaPB::GetDescriptor()->field_count()) << print(tablet_schema_set_fields);

    TabletSchemaCloudPB tablet_schema_cloud;
    set_all_fields_to_default(&tablet_schema_cloud);
    auto tablet_schema_cloud_set_fields = get_set_fields(tablet_schema_cloud);
    EXPECT_EQ(tablet_schema_cloud_set_fields.size(), TabletSchemaCloudPB::GetDescriptor()->field_count()) << print(tablet_schema_cloud_set_fields);
    EXPECT_EQ(tablet_schema_set_fields.size(), tablet_schema_cloud_set_fields.size());

    TabletSchemaCloudPB tablet_schema_cloud_out;
    doris_tablet_schema_to_cloud(&tablet_schema_cloud_out, tablet_schema);
    auto tablet_schema_cloud_out_set_fields = get_set_fields(tablet_schema_cloud_out);
    EXPECT_EQ(tablet_schema_set_fields.size(), tablet_schema_cloud_out_set_fields.size())
        << "doris_tablet_schema_to_cloud() missing output fields,"
        << "\n input_fields=" << print(tablet_schema_set_fields)
        << "\n output_fields=" << print(tablet_schema_cloud_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_schema_set_fields, tablet_schema_cloud_out_set_fields));

    TabletSchemaPB tablet_schema_out;
    cloud_tablet_schema_to_doris(&tablet_schema_out, tablet_schema_cloud);
    auto tablet_schema_out_set_fields = get_set_fields(tablet_schema_out);
    EXPECT_EQ(tablet_schema_cloud_set_fields.size(), tablet_schema_out_set_fields.size())
        << "cloud_tablet_schema_to_doris() missing output fields,"
        << "\n input_fields=" << print(tablet_schema_cloud_set_fields)
        << "\n output_fields=" << print(tablet_schema_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_schema_cloud_set_fields, tablet_schema_out_set_fields));

    // tablet meta
    TabletMetaPB tablet_meta;
    set_all_fields_to_default(&tablet_meta);
    auto tablet_meta_set_fields = get_set_fields(tablet_meta);
    EXPECT_EQ(tablet_meta_set_fields.size(), TabletMetaPB::GetDescriptor()->field_count()) << print(tablet_meta_set_fields);
    TabletMetaCloudPB tablet_meta_cloud;
    set_all_fields_to_default(&tablet_meta_cloud);
    auto tablet_meta_cloud_set_fields = get_set_fields(tablet_meta_cloud);
    EXPECT_EQ(tablet_meta_cloud_set_fields.size(), TabletMetaCloudPB::GetDescriptor()->field_count()) << print(tablet_meta_cloud_set_fields);
    EXPECT_EQ(tablet_meta_set_fields.size(), tablet_meta_cloud_set_fields.size());

    TabletMetaCloudPB tablet_meta_cloud_out;
    doris_tablet_meta_to_cloud(&tablet_meta_cloud_out, tablet_meta);
    auto tablet_meta_cloud_out_set_fields = get_set_fields(tablet_meta_cloud_out);
    EXPECT_EQ(tablet_meta_set_fields.size(), tablet_meta_cloud_out_set_fields.size())
        << "doris_tablet_meta_to_cloud() missing output fields,"
        << "\n input_fields=" << print(tablet_meta_set_fields)
        << "\n output_fields=" << print(tablet_meta_cloud_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_meta_set_fields, tablet_meta_cloud_out_set_fields));

    TabletMetaPB tablet_meta_out;
    cloud_tablet_meta_to_doris(&tablet_meta_out, tablet_meta_cloud);
    auto tablet_meta_out_set_fields = get_set_fields(tablet_meta_out);
    EXPECT_EQ(tablet_meta_cloud_set_fields.size(), tablet_meta_out_set_fields.size())
        << "cloud_tablet_meta_to_doris() missing output fields,"
        << "\n input_fields=" << print(tablet_meta_cloud_set_fields)
        << "\n output_fields=" << print(tablet_meta_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_meta_cloud_set_fields, tablet_meta_out_set_fields));
}

TEST(PbConvert, row_ttl_policy_defaults) {
    TabletSchemaPB tablet_schema;
    TabletSchemaCloudPB tablet_schema_cloud;
    doris_tablet_schema_to_cloud(&tablet_schema_cloud, tablet_schema);
    EXPECT_EQ(tablet_schema_cloud.ttl_col_idx(), -1);
    EXPECT_EQ(tablet_schema_cloud.row_ttl_duration_us(), -1);
    EXPECT_EQ(tablet_schema_cloud.row_ttl_time_zone_offset_seconds(), 0);

    tablet_schema.set_row_ttl_time_zone_offset_seconds(0);
    doris_tablet_schema_to_cloud(&tablet_schema_cloud, tablet_schema);
    EXPECT_EQ(tablet_schema_cloud.ttl_col_idx(), -1);
    EXPECT_EQ(tablet_schema_cloud.row_ttl_duration_us(), -1);
    EXPECT_EQ(tablet_schema_cloud.row_ttl_time_zone_offset_seconds(), 0);

    TabletSchemaPB tablet_schema_moved;
    tablet_schema_moved.set_row_ttl_time_zone_offset_seconds(28'800);
    TabletSchemaCloudPB tablet_schema_cloud_moved =
            doris_tablet_schema_to_cloud(std::move(tablet_schema_moved));
    EXPECT_EQ(tablet_schema_cloud_moved.row_ttl_time_zone_offset_seconds(), 28'800);

    TabletSchemaPB tablet_schema_out;
    TabletSchemaCloudPB tablet_schema_cloud_in;
    cloud_tablet_schema_to_doris(&tablet_schema_out, tablet_schema_cloud_in);
    EXPECT_EQ(tablet_schema_out.ttl_col_idx(), -1);
    EXPECT_EQ(tablet_schema_out.row_ttl_duration_us(), -1);
    EXPECT_EQ(tablet_schema_out.row_ttl_time_zone_offset_seconds(), 0);

    tablet_schema_cloud_in.set_row_ttl_time_zone_offset_seconds(-28'800);
    cloud_tablet_schema_to_doris(&tablet_schema_out, tablet_schema_cloud_in);
    EXPECT_EQ(tablet_schema_out.row_ttl_time_zone_offset_seconds(), -28'800);

    TabletSchemaCloudPB tablet_schema_cloud_moved_in;
    tablet_schema_cloud_moved_in.set_row_ttl_time_zone_offset_seconds(0);
    TabletSchemaPB tablet_schema_moved_out =
            cloud_tablet_schema_to_doris(std::move(tablet_schema_cloud_moved_in));
    EXPECT_EQ(tablet_schema_moved_out.row_ttl_time_zone_offset_seconds(), 0);
}

TEST(PbConvert, test_rvalue_overloads) {
    // rowset meta
    RowsetMetaPB rs;
    set_all_fields_to_default(&rs);
    auto rs_set_fields = get_set_fields(rs);

    RowsetMetaCloudPB rs_cloud;
    set_all_fields_to_default(&rs_cloud);
    auto rs_cloud_set_fields = get_set_fields(rs_cloud);
    EXPECT_EQ(rs_set_fields.size(), rs_cloud_set_fields.size());

    RowsetMetaCloudPB rs_cloud_out;
    rs_cloud_out = doris_rowset_meta_to_cloud(std::move(rs));
    auto rs_cloud_out_set_fields = get_set_fields(rs_cloud_out);
    EXPECT_EQ(rs_set_fields.size(), rs_cloud_out_set_fields.size())
        << "doris_rowset_meta_to_cloud() missing output fields,"
        << "\n input_fields=" << print(rs_set_fields)
        << "\n output_fields=" << print(rs_cloud_out_set_fields)
        << "\n diff=" << print(set_diff(rs_set_fields, rs_cloud_out_set_fields));

    RowsetMetaPB rs_out;
    rs_out = cloud_rowset_meta_to_doris(std::move(rs_cloud));
    auto rs_out_set_fields = get_set_fields(rs_out);
    EXPECT_EQ(rs_cloud_set_fields.size(), rs_out_set_fields.size())
        << "cloud_rowset_meta_to_doris() missing output fields,"
        << "\n input_fields=" << print(rs_cloud_set_fields)
        << "\n output_fields=" << print(rs_out_set_fields)
        << "\n diff=" << print(set_diff(rs_cloud_set_fields, rs_out_set_fields));

    // tablet schema
    TabletSchemaPB tablet_schema;
    set_all_fields_to_default(&tablet_schema);
    auto tablet_schema_set_fields = get_set_fields(tablet_schema);

    TabletSchemaCloudPB tablet_schema_cloud;
    set_all_fields_to_default(&tablet_schema_cloud);
    auto tablet_schema_cloud_set_fields = get_set_fields(tablet_schema_cloud);
    EXPECT_EQ(tablet_schema_set_fields.size(), tablet_schema_cloud_set_fields.size());

    TabletSchemaCloudPB tablet_schema_cloud_out;
    tablet_schema_cloud_out = doris_tablet_schema_to_cloud(std::move(tablet_schema));
    auto tablet_schema_cloud_out_set_fields = get_set_fields(tablet_schema_cloud_out);
    EXPECT_EQ(tablet_schema_set_fields.size(), tablet_schema_cloud_out_set_fields.size())
        << "doris_tablet_schema_to_cloud() missing output fields,"
        << "\n input_fields=" << print(tablet_schema_set_fields)
        << "\n output_fields=" << print(tablet_schema_cloud_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_schema_set_fields, tablet_schema_cloud_out_set_fields));

    TabletSchemaPB tablet_schema_out;
    tablet_schema_out = cloud_tablet_schema_to_doris(std::move(tablet_schema_cloud));
    auto tablet_schema_out_set_fields = get_set_fields(tablet_schema_out);
    EXPECT_EQ(tablet_schema_cloud_set_fields.size(), tablet_schema_out_set_fields.size())
        << "cloud_tablet_schema_to_doris() missing output fields,"
        << "\n input_fields=" << print(tablet_schema_cloud_set_fields)
        << "\n output_fields=" << print(tablet_schema_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_schema_cloud_set_fields, tablet_schema_out_set_fields));

    // tablet meta
    TabletMetaPB tablet_meta;
    set_all_fields_to_default(&tablet_meta);
    auto tablet_meta_set_fields = get_set_fields(tablet_meta);

    TabletMetaCloudPB tablet_meta_cloud;
    set_all_fields_to_default(&tablet_meta_cloud);
    auto tablet_meta_cloud_set_fields = get_set_fields(tablet_meta_cloud);
    EXPECT_EQ(tablet_meta_set_fields.size(), tablet_meta_cloud_set_fields.size());

    TabletMetaCloudPB tablet_meta_cloud_out;
    tablet_meta_cloud_out = doris_tablet_meta_to_cloud(std::move(tablet_meta));
    auto tablet_meta_cloud_out_set_fields = get_set_fields(tablet_meta_cloud_out);
    EXPECT_EQ(tablet_meta_set_fields.size(), tablet_meta_cloud_out_set_fields.size())
        << "doris_tablet_meta_to_cloud() missing output fields,"
        << "\n input_fields=" << print(tablet_meta_set_fields)
        << "\n output_fields=" << print(tablet_meta_cloud_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_meta_set_fields, tablet_meta_cloud_out_set_fields));

    TabletMetaPB tablet_meta_out;
    tablet_meta_out = cloud_tablet_meta_to_doris(std::move(tablet_meta_cloud));
    auto tablet_meta_out_set_fields = get_set_fields(tablet_meta_out);
    EXPECT_EQ(tablet_meta_cloud_set_fields.size(), tablet_meta_out_set_fields.size())
        << "cloud_tablet_meta_to_doris() missing output fields,"
        << "\n input_fields=" << print(tablet_meta_cloud_set_fields)
        << "\n output_fields=" << print(tablet_meta_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_meta_cloud_set_fields, tablet_meta_out_set_fields));
}

TEST(PbConvert, test_rowset_segment_group_sizes_conversion) {
    RowsetMetaPB rs;
    rs.set_segments_overlap_pb(NONOVERLAPPING_WITHIN_GROUP);
    rs.add_segment_group_sizes(3);
    rs.add_segment_group_sizes(2);
    rs.add_segment_group_sizes(5);

    RowsetMetaCloudPB rs_cloud;
    doris_rowset_meta_to_cloud(&rs_cloud, rs);
    ASSERT_EQ(rs_cloud.segments_overlap_pb(), NONOVERLAPPING_WITHIN_GROUP);
    ASSERT_EQ(rs_cloud.segment_group_sizes_size(), 3);
    EXPECT_EQ(rs_cloud.segment_group_sizes(0), 3);
    EXPECT_EQ(rs_cloud.segment_group_sizes(1), 2);
    EXPECT_EQ(rs_cloud.segment_group_sizes(2), 5);

    RowsetMetaPB rs_out;
    cloud_rowset_meta_to_doris(&rs_out, rs_cloud);
    ASSERT_EQ(rs_out.segments_overlap_pb(), NONOVERLAPPING_WITHIN_GROUP);
    ASSERT_EQ(rs_out.segment_group_sizes_size(), 3);
    EXPECT_EQ(rs_out.segment_group_sizes(0), 3);
    EXPECT_EQ(rs_out.segment_group_sizes(1), 2);
    EXPECT_EQ(rs_out.segment_group_sizes(2), 5);
}

TEST(PbConvert, test_return_value_overloads) {
    // rowset meta
    RowsetMetaPB rs;
    set_all_fields_to_default(&rs);
    auto rs_set_fields = get_set_fields(rs);
    EXPECT_EQ(rs_set_fields.size(), RowsetMetaPB::GetDescriptor()->field_count());

    RowsetMetaCloudPB rs_cloud;
    set_all_fields_to_default(&rs_cloud);
    auto rs_cloud_set_fields = get_set_fields(rs_cloud);
    EXPECT_EQ(rs_cloud_set_fields.size(), RowsetMetaCloudPB::GetDescriptor()->field_count());
    EXPECT_EQ(rs_set_fields.size(), rs_cloud_set_fields.size());

    RowsetMetaCloudPB rs_cloud_out;
    rs_cloud_out = doris_rowset_meta_to_cloud(std::move(rs));
    auto rs_cloud_out_set_fields = get_set_fields(rs_cloud_out);
    EXPECT_EQ(rs_set_fields.size(), rs_cloud_out_set_fields.size())
        << "doris_rowset_meta_to_cloud() missing output fields,"
        << "\n input_fields=" << print(rs_set_fields)
        << "\n output_fields=" << print(rs_cloud_out_set_fields)
        << "\n diff=" << print(set_diff(rs_set_fields, rs_cloud_out_set_fields));

    RowsetMetaPB rs_out;
    rs_out = cloud_rowset_meta_to_doris(std::move(rs_cloud));
    auto rs_out_set_fields = get_set_fields(rs_out);
    EXPECT_EQ(rs_cloud_set_fields.size(), rs_out_set_fields.size())
        << "cloud_rowset_meta_to_doris() missing output fields,"
        << "\n input_fields=" << print(rs_cloud_set_fields)
        << "\n output_fields=" << print(rs_out_set_fields)
        << "\n diff=" << print(set_diff(rs_cloud_set_fields, rs_out_set_fields));

    // tablet schema
    TabletSchemaPB tablet_schema;
    set_all_fields_to_default(&tablet_schema);
    auto tablet_schema_set_fields = get_set_fields(tablet_schema);
    EXPECT_EQ(tablet_schema_set_fields.size(), TabletSchemaPB::GetDescriptor()->field_count());

    TabletSchemaCloudPB tablet_schema_cloud;
    set_all_fields_to_default(&tablet_schema_cloud);
    auto tablet_schema_cloud_set_fields = get_set_fields(tablet_schema_cloud);
    EXPECT_EQ(tablet_schema_cloud_set_fields.size(), TabletSchemaCloudPB::GetDescriptor()->field_count());
    EXPECT_EQ(tablet_schema_set_fields.size(), tablet_schema_cloud_set_fields.size());

    TabletSchemaCloudPB tablet_schema_cloud_out;
    tablet_schema_cloud_out = doris_tablet_schema_to_cloud(std::move(tablet_schema));
    auto tablet_schema_cloud_out_set_fields = get_set_fields(tablet_schema_cloud_out);
    EXPECT_EQ(tablet_schema_set_fields.size(), tablet_schema_cloud_out_set_fields.size())
        << "doris_tablet_schema_to_cloud() missing output fields,"
        << "\n input_fields=" << print(tablet_schema_set_fields)
        << "\n output_fields=" << print(tablet_schema_cloud_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_schema_set_fields, tablet_schema_cloud_out_set_fields));

    TabletSchemaPB tablet_schema_out;
    tablet_schema_out = cloud_tablet_schema_to_doris(std::move(tablet_schema_cloud));
    auto tablet_schema_out_set_fields = get_set_fields(tablet_schema_out);
    EXPECT_EQ(tablet_schema_cloud_set_fields.size(), tablet_schema_out_set_fields.size())
        << "cloud_tablet_schema_to_doris() missing output fields,"
        << "\n input_fields=" << print(tablet_schema_cloud_set_fields)
        << "\n output_fields=" << print(tablet_schema_out_set_fields)
        << "\n diff=" << print(set_diff(tablet_schema_cloud_set_fields, tablet_schema_out_set_fields));
}

// clang-format on

TEST(PBConvertTest, VariantEscapeTablePolicyRoundTrip) {
    for (bool escaped : {false, true}) {
        TabletSchemaPB schema;
        schema.set_variant_escape_dots_in_keys(escaped);
        const auto cloud = doris_tablet_schema_to_cloud(schema);
        EXPECT_TRUE(cloud.has_variant_escape_dots_in_keys());
        EXPECT_EQ(cloud.variant_escape_dots_in_keys(), escaped);
        const auto restored_schema = cloud_tablet_schema_to_doris(cloud);
        EXPECT_TRUE(restored_schema.has_variant_escape_dots_in_keys());
        EXPECT_EQ(restored_schema.variant_escape_dots_in_keys(), escaped);
        auto moving_schema = schema;
        auto moving_cloud = doris_tablet_schema_to_cloud(std::move(moving_schema));
        EXPECT_TRUE(moving_cloud.has_variant_escape_dots_in_keys());
        EXPECT_EQ(moving_cloud.variant_escape_dots_in_keys(), escaped);
        const auto moved_schema = cloud_tablet_schema_to_doris(std::move(moving_cloud));
        EXPECT_TRUE(moved_schema.has_variant_escape_dots_in_keys());
        EXPECT_EQ(moved_schema.variant_escape_dots_in_keys(), escaped);
    }
}

TEST(PBConvertTest, VariantEscapeTablePolicyAbsent) {
    const TabletSchemaPB schema;
    const auto cloud = doris_tablet_schema_to_cloud(schema);
    EXPECT_FALSE(cloud.has_variant_escape_dots_in_keys());
    EXPECT_FALSE(cloud.variant_escape_dots_in_keys());
    const TabletSchemaCloudPB cloud_schema;
    const auto restored_schema = cloud_tablet_schema_to_doris(cloud_schema);
    EXPECT_FALSE(restored_schema.has_variant_escape_dots_in_keys());
    EXPECT_FALSE(restored_schema.variant_escape_dots_in_keys());

    const auto moving_cloud = doris_tablet_schema_to_cloud(TabletSchemaPB());
    EXPECT_FALSE(moving_cloud.has_variant_escape_dots_in_keys());
    EXPECT_FALSE(moving_cloud.variant_escape_dots_in_keys());
    const auto moving_schema = cloud_tablet_schema_to_doris(TabletSchemaCloudPB());
    EXPECT_FALSE(moving_schema.has_variant_escape_dots_in_keys());
    EXPECT_FALSE(moving_schema.variant_escape_dots_in_keys());
}

} // namespace doris

// vim: et tw=80 ts=4 sw=4 cc=80:
