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

#include "format_v2/paimon/paimon_file_column_builder.h"

#include <gtest/gtest.h>

#include "core/column/column_file.h"
#include "core/data_type/data_type_file.h"
#include "core/data_type_serde/data_type_file_serde.h"
#include "core/string_buffer.hpp"

namespace doris::format::paimon {
TEST(PaimonFileColumnBuilderTest, ContentOutputReadsRemoteAndLocalPayloads) {
    auto type = std::make_shared<DataTypeFile>();
    PaimonFileColumnBuilder builder(type, PaimonBlobOutputMode::CONTENT, 1, 4);
    int reads = 0;
    auto payload = [&](PODArray<char>* bytes) {
        ++reads;
        bytes->resize(1);
        (*bytes)[0] = 'x';
        return Status::OK();
    };
    for (const auto* uri : {"s3://bucket/a", "/tmp/a", "hdfs://nn/b", "FiLe:///tmp/a"}) {
        ASSERT_TRUE(builder.append_file_value({uri, 9, 1}, payload).ok());
    }
    EXPECT_EQ(reads, 4);
    const auto column = builder.finish();
    const auto& files = assert_cast<const ColumnFile&>(*column);
    EXPECT_FALSE(files.has_blob_references());
    for (size_t row = 0; row < files.size(); ++row) {
        EXPECT_TRUE(files.get_column(DataTypeFile::URI_FIELD_INDEX).is_null_at(row));
        EXPECT_TRUE(files.get_column(DataTypeFile::OFFSET_FIELD_INDEX).is_null_at(row));
        EXPECT_TRUE(files.get_column(DataTypeFile::SIZE_FIELD_INDEX).is_null_at(row));
        EXPECT_FALSE(files.get_column(DataTypeFile::INLINE_FIELD_INDEX).is_null_at(row));
        EXPECT_EQ(files.get_column(DataTypeFile::INLINE_FIELD_INDEX)
                          .get_nested_column()
                          .get_data_at(row)
                          .to_string(),
                  "x");
    }
    auto output = ColumnString::create();
    BufferWritable buffer(*output);
    DataTypeSerDe::FormatOptions options;
    ASSERT_TRUE(type->get_serde()->write_column_to_mysql_text(*column, buffer, 0, options));
    buffer.commit();
    EXPECT_EQ(
            output->get_data_at(0).to_string(),
            R"({"uri":null,"offset":null,"size":null,"content_type":null,"checksum":null,"inline":"eA=="})");
}

TEST(PaimonFileColumnBuilderTest, RemoteContentChecksSizeBeforeReading) {
    PaimonFileColumnBuilder builder(std::make_shared<DataTypeFile>(), PaimonBlobOutputMode::CONTENT,
                                    1, 1);
    const auto status = builder.append_file_value({"hdfs://nn/b", 4, 2}, [](PODArray<char>*) {
        ADD_FAILURE() << "Oversized content must fail before opening the payload";
        return Status::InternalError("unexpected read");
    });
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("paimon_blob_max_size=1"), std::string::npos);
}

TEST(PaimonFileColumnBuilderTest, EmptyRemoteContentIsNotNull) {
    PaimonFileColumnBuilder builder(std::make_shared<DataTypeFile>(), PaimonBlobOutputMode::CONTENT,
                                    1, 1);
    int reads = 0;
    ASSERT_TRUE(builder.append_file_value({"s3://bucket/empty", 4, 0},
                                          [&](PODArray<char>* bytes) {
                                              ++reads;
                                              bytes->clear();
                                              return Status::OK();
                                          })
                        .ok());
    EXPECT_EQ(reads, 1);
    const auto column = builder.finish();
    const auto& files = assert_cast<const ColumnFile&>(*column);
    const auto& content = files.get_column(DataTypeFile::INLINE_FIELD_INDEX);
    EXPECT_FALSE(content.is_null_at(0));
    EXPECT_EQ(content.get_nested_column().get_data_at(0).size, 0);
    EXPECT_FALSE(files.has_blob_references());
}

TEST(PaimonFileColumnBuilderTest, PropagatesRemoteContentReadFailure) {
    PaimonFileColumnBuilder builder(std::make_shared<DataTypeFile>(), PaimonBlobOutputMode::CONTENT,
                                    1, 1);
    const auto status = builder.append_file_value({"s3://bucket/a", 4, 1}, [](PODArray<char>*) {
        return Status::IOError("payload unavailable");
    });
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("payload unavailable"), std::string::npos);
    EXPECT_EQ(builder.finish()->size(), 0);
}

TEST(PaimonFileColumnBuilderTest, ExplicitDescriptorsNeverAcquireReadAuthority) {
    PaimonFileColumnBuilder builder(std::make_shared<DataTypeFile>(),
                                    PaimonBlobOutputMode::DESCRIPTOR, 1, 1);
    ASSERT_TRUE(builder.append_file_value({"s3://bucket/a", 0, 100},
                                          [](PODArray<char>*) {
                                              ADD_FAILURE()
                                                      << "Metadata-only FILE must not read content";
                                              return Status::InternalError("unexpected read");
                                          })
                        .ok());
    const auto column = builder.finish();
    EXPECT_FALSE(assert_cast<const ColumnFile&>(*column).has_blob_references());
}
} // namespace doris::format::paimon
