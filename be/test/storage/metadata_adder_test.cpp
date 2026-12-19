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

#include "storage/metadata_adder.h"

#include <gtest/gtest.h>

#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/define_primitive_type.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "storage/index/zone_map/zone_map_index.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/tablet/tablet_schema_helper.h"

namespace doris {

class MetadataAdderTest : public testing::Test {
public:
    const std::string kTestDir = "./ut_dir/metadata_adder_test";

    void SetUp() override {
        std::string filter_str = ::testing::GTEST_FLAG(filter);
        std::cout << "GTEST_FILTER: " << filter_str << std::endl;

        if (filter_str != "MetadataAdderTest.*") {
            GTEST_SKIP() << "Skipping this test when executing concurrently.";
        }

        auto st = io::global_local_filesystem()->delete_directory(kTestDir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(kTestDir);
        ASSERT_TRUE(st.ok()) << st;
    }

    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }

    MetadataAdderTest() = default;
    ~MetadataAdderTest() override = default;
};

template <typename T>
void test_construct_new_obj() {
    int classSize = sizeof(T);
    // Tablet metadata objects that already exist in the process (created before the first test
    // runs) count too, so every check is relative to the total at the start.
    const int64_t base = MetadataAdder<T>::get_all_tablets_size();

    std::cout << "Class Name: " << typeid(T).name() << std::endl;

    // 1 default construct
    {
        T t1;
        ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base + classSize);
        T t2;
        ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base + classSize * 2);
    }

    ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base);
    // 2 copy construct
    {
        T t1;
        T t2 = t1;
        ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base + classSize * 2);
    }

    ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base);

    // 3 move construct
    {
        T t1;
        T t2 = std::move(t1);
        ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base + classSize * 2);
    }

    ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base);

    // 4 copy assignment
    {
        T t1;
        T t2;
        int before_size = MetadataAdder<T>::get_all_tablets_size();
        t1 = t2;
        ASSERT_TRUE(before_size == MetadataAdder<T>::get_all_tablets_size());
        ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base + classSize * 2);
    }

    ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base);

    // 5 move assignment
    {
        T t1;
        T t2;
        int before_size = MetadataAdder<T>::get_all_tablets_size();
        t1 = std::move(t2);
        ASSERT_TRUE(before_size == MetadataAdder<T>::get_all_tablets_size());
        ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base + classSize * 2);
    }

    ASSERT_TRUE(MetadataAdder<T>::get_all_tablets_size() == base);
}

TEST_F(MetadataAdderTest, metadata_adder_test) {
    test_construct_new_obj<TabletSchema>();
    test_construct_new_obj<TabletColumn>();
    test_construct_new_obj<TabletIndex>();
}

TEST_F(MetadataAdderTest, meta_load_with_pb_test) {
    {
        auto fs = io::global_local_filesystem();
        TabletColumnPtr int_column = create_int_key(0);
        const TabletColumn* int_field = int_column.get();
        auto int_data_type_ptr = DataTypeFactory::instance().create_data_type(TYPE_INT, false);

        // 1 load first column
        segment_v2::ColumnIndexMetaPB index_meta1;
        std::string file1 = kTestDir + "/copy_obj1";
        {
            std::unique_ptr<segment_v2::ZoneMapIndexWriter> builder(nullptr);
            static_cast<void>(segment_v2::ZoneMapIndexWriter::create(
                    int_data_type_ptr, int_field, builder, segment_v2::ZoneMapFormat::LEGACY));
            for (int i = 0; i < 100; i++) {
                builder->add_values((const uint8_t*)&i, 1);
            }
            static_cast<void>(builder->flush());
            {
                io::FileWriterPtr file_writer;
                EXPECT_TRUE(fs->create_file(file1, &file_writer).ok());
                EXPECT_TRUE(builder->finish_legacy(file_writer.get(), &index_meta1).ok());
                EXPECT_TRUE(file_writer->close().ok());
            }
        }

        ASSERT_TRUE(MetadataAdder<segment_v2::ZoneMapIndexReader>::get_all_segments_size() == 0);

        io::FileReaderSPtr file_reader;
        EXPECT_TRUE(fs->open_file(file1, &file_reader).ok());
        segment_v2::ZoneMapIndexReader zonemap_col_reader(
                file_reader, index_meta1.zone_map_index().page_zone_maps(), int_data_type_ptr);
        ASSERT_TRUE(zonemap_col_reader.load(true, false).ok());

        int mem_size = zonemap_col_reader.get_metadata_size();

        ASSERT_TRUE(MetadataAdder<segment_v2::ZoneMapIndexReader>::get_all_segments_size() ==
                    mem_size);

        // load second column
        segment_v2::ColumnIndexMetaPB index_meta2;
        TabletColumnPtr varchar_column = create_varchar_key(0);
        const TabletColumn* str_field = varchar_column.get();
        auto str_data_type_ptr = DataTypeFactory::instance().create_data_type(TYPE_VARCHAR, false);

        std::string file2 = kTestDir + "/copy_obj2";
        {
            std::unique_ptr<segment_v2::ZoneMapIndexWriter> builder(nullptr);
            static_cast<void>(segment_v2::ZoneMapIndexWriter::create(
                    str_data_type_ptr, str_field, builder, segment_v2::ZoneMapFormat::LEGACY));
            std::vector<std::string> values1 = {"aaaa", "bbbb", "cccc", "dddd", "eeee", "ffff"};
            for (auto& value : values1) {
                Slice slice(value);
                builder->add_values((const uint8_t*)&slice, 1);
            }
            static_cast<void>(builder->flush());
            {
                io::FileWriterPtr file_writer;
                EXPECT_TRUE(fs->create_file(file2, &file_writer).ok());
                EXPECT_TRUE(builder->finish_legacy(file_writer.get(), &index_meta2).ok());
                EXPECT_TRUE(file_writer->close().ok());
            }
        }

        io::FileReaderSPtr file_reader2;
        EXPECT_TRUE(fs->open_file(file2, &file_reader2).ok());
        segment_v2::ZoneMapIndexReader zonemap_col_reader2(
                file_reader2, index_meta2.zone_map_index().page_zone_maps(), str_data_type_ptr);
        ASSERT_TRUE(zonemap_col_reader2.load(true, false).ok());

        int mem_size2 = zonemap_col_reader2.get_metadata_size();

        ASSERT_TRUE(MetadataAdder<segment_v2::ZoneMapIndexReader>::get_all_segments_size() ==
                    mem_size2 + mem_size);
    }

    ASSERT_TRUE(MetadataAdder<segment_v2::ZoneMapIndexReader>::get_all_segments_size() == 0);
}

}; // namespace doris