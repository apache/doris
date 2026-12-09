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

#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <array>
#include <memory>
#include <string>

#include "core/data_type/data_type_factory.hpp"
#include "io/fs/local_file_system.h"
#include "storage/iterators.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/tablet/tablet_schema.h"

namespace doris {
namespace {

TEST(VariantLegacySegmentTest, ReadsDoris40CommittedRows) {
    // This is the segment that Doris 4.0 wrote when it committed the rows
    // in wal_variant_v1_40.wal from PR #71029. Column UIDs match that table.
    constexpr auto path = "be/test/storage/variant/test_data/variant_doris40.dat";
    constexpr std::array names {"k", "id", "v1", "note", "v2", "v3", "v4", "tail"};
    constexpr std::array types {"BIGINT",  "INT",     "VARIANT", "VARCHAR",
                                "VARIANT", "VARIANT", "VARIANT", "BIGINT"};
    auto schema = std::make_shared<TabletSchema>();
    for (size_t uid = 0; uid < names.size(); ++uid) {
        ColumnPB pb;
        pb.set_unique_id(static_cast<int32_t>(uid));
        pb.set_name(names[uid]);
        pb.set_type(types[uid]);
        pb.set_is_key(uid == 0);
        pb.set_is_nullable(true);
        schema->append_column(TabletColumn(pb));
    }

    std::shared_ptr<segment_v2::Segment> segment;
    auto status = segment_v2::Segment::open(io::global_local_filesystem(), path, 100, 0,
                                            RowsetId {.version = 1}, schema,
                                            io::FileReaderOptions {}, &segment);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(segment->num_rows(), 2);

    OlapReaderStatistics stats;
    StorageReadOptions read_options;
    read_options.stats = &stats;
    read_options.tablet_schema = schema;
    read_options.io_ctx.reader_type = ReaderType::READER_QUERY;
    segment_v2::ColumnIteratorOptions iterator_options;
    iterator_options.stats = &stats;
    iterator_options.file_reader = segment->file_reader().get();
    constexpr std::array variant_uids {2, 4, 5, 6};
    constexpr std::array keys {"k", "p", "q", "r"};
    for (size_t i = 0; i < variant_uids.size(); ++i) {
        const auto& column = schema->column(variant_uids[i]);
        SCOPED_TRACE(column.name());
        std::unique_ptr<segment_v2::ColumnIterator> iterator;
        status = segment->new_column_iterator(column, &iterator, &read_options);
        ASSERT_TRUE(status.ok()) << status;
        status = iterator->init(iterator_options);
        ASSERT_TRUE(status.ok()) << status;
        status = iterator->seek_to_ordinal(0);
        ASSERT_TRUE(status.ok()) << status;

        auto type = DataTypeFactory::instance().create_data_type(column);
        auto decoded = type->create_column();
        size_t rows = segment->num_rows();
        status = iterator->next_batch(&rows, decoded);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(rows, 2);
        ASSERT_EQ(decoded->size(), rows);
        for (size_t row = 0; row < rows; ++row) {
            const std::string expected =
                    std::string("{\"") + keys[i] + "\":" + std::to_string(91 + row) + "}";
            EXPECT_EQ(type->to_string(*decoded, row), expected);
        }
    }
}

} // namespace
} // namespace doris
