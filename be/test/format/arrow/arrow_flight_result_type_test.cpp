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

#include <arrow/extension_type.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "core/block/block.h"
#include "core/data_type/data_type.h"
#include "format/arrow/arrow_row_batch.h"
#include "testutil/protocol_sample.h"

namespace doris::arrow_flight_result_type_test {
namespace {

// Writes a field as the sample does: Arrow's name of the type, then the children, "not null", and
// the metadata doris_type in brackets. Arrow's own ToString() has no metadata on one line, and it
// leaves out whether the key and the value of a map can be NULL.
std::string describe_field(const arrow::Field& field);

std::string describe_type(const arrow::DataType& type) {
    if (type.id() == arrow::Type::EXTENSION) {
        const auto& extension = static_cast<const arrow::ExtensionType&>(type);
        return extension.extension_name() + "(" + describe_type(*extension.storage_type()) + ")";
    }
    if (type.num_fields() == 0) {
        return type.ToString();
    }
    std::string children;
    for (const auto& child : type.fields()) {
        children += (children.empty() ? "" : ", ") + child->name() + ": " + describe_field(*child);
    }
    return type.name() + "<" + children + ">";
}

std::string describe_field(const arrow::Field& field) {
    std::string text = describe_type(*field.type());
    if (!field.nullable()) {
        text += " not null";
    }
    if (field.metadata() != nullptr && field.metadata()->Contains("doris_type")) {
        text += " [" + field.metadata()->Get("doris_type").ValueOrDie() + "]";
    }
    return text;
}

} // namespace

// The frontend announces the schema of a query before the query runs, in GetSchema and in Prepare.
// Its FlightResultTypeTest compares what it says with the same file.
TEST(ArrowFlightResultTypeTest, SendsWhatTheFrontendAnnounces) {
    for (const auto& row : test::read_protocol_sample_table(
                 "fe/fe-client-protocol-flight-sql/src/test/resources/protocol-golden/"
                 "flight-result-types.txt")) {
        SCOPED_TRACE(row[0]);
        const DataTypePtr type = test::create_column_type(row[0]);
        Block block;
        block.insert({type->create_column(), type, "c"});
        std::shared_ptr<arrow::Schema> schema;
        const Status status = ArrowFlightSchemaConvertor("Asia/Shanghai")
                                      .get_arrow_schema_from_block(block, &schema);
        EXPECT_EQ(status.ok() ? describe_field(*schema->field(0)) : "refused", row.at(1)) << status;
    }
}

} // namespace doris::arrow_flight_result_type_test
