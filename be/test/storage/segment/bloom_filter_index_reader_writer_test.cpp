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

#include <gen_cpp/Status_types.h>
#include <gen_cpp/segment_v2.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "common/config.h"
#include "common/status.h"
#include "core/decimal12.h"
#include "core/uint24.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/file_reader_writer_fwd.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "storage/index/bloom_filter/bloom_filter.h"
#include "storage/index/bloom_filter/bloom_filter_index_reader.h"
#include "storage/index/bloom_filter/bloom_filter_index_writer.h"
#include "storage/itoken_extractor.h"
#include "storage/olap_common.h"
#include "storage/types.h"
#include "testutil/datetime_ut_util.h"
#include "testutil/scoped_storage_page_cache.h"
#include "testutil/test_config.h"
#include "util/slice.h"

namespace doris {
namespace segment_v2 {

const std::string dname = "./ut_dir/bloom_filter_index_reader_writer_test";

class BloomFilterIndexReaderWriterTest : public testing::Test {
public:
    void SetUp() override {
        auto st = io::global_local_filesystem()->delete_directory(dname);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(dname);
        ASSERT_TRUE(st.ok()) << st;
    }
    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(dname).ok());
    }
};

template <FieldType type>
Status write_bloom_filter_index_file(const std::string& file_name, const void* values,
                                     size_t value_count, size_t null_count,
                                     ColumnIndexMetaPB* index_meta,
                                     bool use_primary_key_bloom_filter = false, double fpp = 0.05) {
    using CppType = typename StorageTypeTraits<type>::StorageType;
    std::string fname = dname + "/" + file_name;
    auto fs = io::global_local_filesystem();
    {
        size_t expect_size = 0;
        io::FileWriterPtr file_writer;
        RETURN_IF_ERROR(fs->create_file(fname, &file_writer));

        std::unique_ptr<BloomFilterIndexWriter> bloom_filter_index_writer;
        BloomFilterOptions bf_options;
        bf_options.fpp = fpp; // Set the expected FPP
        if (use_primary_key_bloom_filter) {
            RETURN_IF_ERROR(PrimaryKeyBloomFilterIndexWriterImpl::create(
                    bf_options, type, &bloom_filter_index_writer));
        } else {
            RETURN_IF_ERROR(
                    BloomFilterIndexWriter::create(bf_options, type, &bloom_filter_index_writer));
        }

        const CppType* vals = (const CppType*)values;
        for (int i = 0; i < value_count;) {
            size_t num = std::min(1024, (int)value_count - i);
            RETURN_IF_ERROR(bloom_filter_index_writer->add_values(
                    reinterpret_cast<const uint8_t*>(vals + i), num));
            if (i == 2048) {
                // second page
                bloom_filter_index_writer->add_nulls(null_count);
            }
            RETURN_IF_ERROR(bloom_filter_index_writer->flush());
            auto bf_size = BloomFilter::optimal_bit_num(num, fpp) / 8;
            expect_size += bf_size + 1;
            i += 1024;
        }
        if (value_count == 3072) {
            RETURN_IF_ERROR(bloom_filter_index_writer->add_values(
                    reinterpret_cast<const uint8_t*>(vals + 3071), 1));
            auto bf_size = BloomFilter::optimal_bit_num(1, fpp) / 8;
            expect_size += bf_size + 1;
        }
        RETURN_IF_ERROR(bloom_filter_index_writer->finish(file_writer.get(), index_meta));
        EXPECT_TRUE(file_writer->close().ok());
        EXPECT_EQ(BLOOM_FILTER_INDEX, index_meta->type());
        EXPECT_EQ(bf_options.strategy, index_meta->bloom_filter_index().hash_strategy());
        if constexpr (!field_is_slice_type(type)) {
            EXPECT_EQ(expect_size, bloom_filter_index_writer->size());
        }
        if (use_primary_key_bloom_filter) {
            std::cout << "primary key bf size is " << bloom_filter_index_writer->size()
                      << std::endl;
        }
    }
    return Status::OK();
}

void get_bloom_filter_reader_iter(const std::string& file_name, const ColumnIndexMetaPB& meta,
                                  BloomFilterIndexReader** reader,
                                  std::unique_ptr<BloomFilterIndexIterator>* iter) {
    std::string fname = dname + "/" + file_name;
    io::FileReaderSPtr file_reader;
    ASSERT_EQ(io::global_local_filesystem()->open_file(fname, &file_reader), Status::OK());
    *reader = new BloomFilterIndexReader(std::move(file_reader), meta.bloom_filter_index());
    auto st = (*reader)->load(true, false, nullptr);
    EXPECT_TRUE(st.ok());

    st = (*reader)->new_iterator(iter, true, nullptr);
    EXPECT_TRUE(st.ok());
}

template <FieldType Type>
Status test_bloom_filter_index_reader_writer_template(
        const std::string file_name, typename TypeTraits<Type>::CppType* val, size_t num,
        size_t null_num, typename TypeTraits<Type>::CppType* not_exist_value,
        bool is_slice_type = false, bool use_primary_key_bloom_filter = false) {
    using CppType = typename TypeTraits<Type>::CppType;
    ColumnIndexMetaPB meta;
    RETURN_IF_ERROR(write_bloom_filter_index_file<Type>(file_name, val, num, null_num, &meta,
                                                        use_primary_key_bloom_filter));
    {
        BloomFilterIndexReader* reader = nullptr;
        std::unique_ptr<BloomFilterIndexIterator> iter;
        get_bloom_filter_reader_iter(file_name, meta, &reader, &iter);
        EXPECT_EQ(reader->algorithm(), BloomFilterAlgorithmPB::BLOCK_BLOOM_FILTER);
        // page 0
        std::unique_ptr<BloomFilter> bf0;
        RETURN_IF_ERROR(iter->read_bloom_filter(0, &bf0));
        for (int i = 0; i < 1024; ++i) {
            if (is_slice_type) {
                Slice* value = (Slice*)(val + i);
                EXPECT_TRUE(bf0->test_bytes(value->data, value->size));
            } else {
                EXPECT_TRUE(bf0->test_bytes((char*)&val[i], sizeof(CppType)));
            }
        }

        // page 1
        std::unique_ptr<BloomFilter> bf1;
        RETURN_IF_ERROR(iter->read_bloom_filter(1, &bf1));
        for (int i = 1024; i < 2048; ++i) {
            if (is_slice_type) {
                Slice* value = (Slice*)(val + i);
                EXPECT_TRUE(bf1->test_bytes(value->data, value->size));
            } else {
                EXPECT_TRUE(bf1->test_bytes((char*)&val[i], sizeof(CppType)));
            }
        }

        // page 2
        std::unique_ptr<BloomFilter> bf2;
        RETURN_IF_ERROR(iter->read_bloom_filter(2, &bf2));
        for (int i = 2048; i < 3071; ++i) {
            if (is_slice_type) {
                Slice* value = (Slice*)(val + i);
                EXPECT_TRUE(bf2->test_bytes(value->data, value->size));
            } else {
                EXPECT_TRUE(bf2->test_bytes((char*)&val[i], sizeof(CppType)));
            }
        }
        // test nullptr
        EXPECT_TRUE(bf2->test_bytes(nullptr, 1));

        // test non-exist value
        if (is_slice_type) {
            Slice* value = (Slice*)(not_exist_value);
            EXPECT_FALSE(bf0->test_bytes(value->data, value->size));
            EXPECT_FALSE(bf1->test_bytes(value->data, value->size));
            EXPECT_FALSE(bf2->test_bytes(value->data, value->size));
        } else {
            EXPECT_FALSE(bf0->test_bytes((char*)not_exist_value, sizeof(CppType)));
            EXPECT_FALSE(bf1->test_bytes((char*)not_exist_value, sizeof(CppType)));
            EXPECT_FALSE(bf2->test_bytes((char*)not_exist_value, sizeof(CppType)));
        }
        delete reader;
    }
    return Status::OK();
}

TEST_F(BloomFilterIndexReaderWriterTest, test_int) {
    size_t num = 1024 * 3;
    int* val = new int[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 10000 + i + 1;
    }

    std::string file_name = "bloom_filter_int";
    int not_exist_value = 18888;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_INT>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_string) {
    size_t num = 1024 * 3;
    std::vector<std::string> val_strings(num);
    for (size_t i = 0; i < num; ++i) {
        val_strings[i] = "string_test_" + std::to_string(i + 1);
    }
    Slice* val = new Slice[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = Slice(val_strings[i]);
    }

    std::string file_name = "bloom_filter_string";
    Slice not_exist_value("string_test_not_exist");
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_STRING>(
            file_name, val, num, 1, &not_exist_value, true);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_unsigned_int) {
    size_t num = 1024 * 3;
    uint32_t* val = new uint32_t[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = static_cast<uint32_t>(i + 1);
    }

    std::string file_name = "bloom_filter_unsigned_int";
    uint32_t not_exist_value = 0xFFFFFFFF;
    auto st =
            test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_UNSIGNED_INT>(
                    file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_smallint) {
    size_t num = 1024 * 3;
    int16_t* val = new int16_t[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = static_cast<int16_t>(i + 1);
    }

    std::string file_name = "bloom_filter_smallint";
    int16_t not_exist_value = -1;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_SMALLINT>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_bigint) {
    size_t num = 1024 * 3;
    int64_t* val = new int64_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 100000000 + i + 1;
    }

    std::string file_name = "bloom_filter_bigint";
    int64_t not_exist_value = 18888;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_BIGINT>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_largeint) {
    size_t num = 1024 * 3;
    int128_t* val = new int128_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 100000000 + i + 1;
    }

    std::string file_name = "bloom_filter_largeint";
    int128_t not_exist_value = 18888;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_LARGEINT>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_varchar_type) {
    size_t num = 1024 * 3;
    std::string* val = new std::string[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = "prefix_" + std::to_string(i);
    }
    Slice* slices = new Slice[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        slices[i] = Slice(val[i].c_str(), val[i].size());
    }
    std::string file_name = "bloom_filter_varchar";
    Slice not_exist_value("value_not_exist");
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_VARCHAR>(
            file_name, slices, num, 1, &not_exist_value, true);
    EXPECT_TRUE(st.ok());
    delete[] val;
    delete[] slices;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_char) {
    size_t num = 1024 * 3;
    std::string* val = new std::string[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = "prefix_" + std::to_string(10000 + i);
    }
    Slice* slices = new Slice[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        slices[i] = Slice(val[i].c_str(), val[i].size());
    }
    std::string file_name = "bloom_filter_char";
    Slice not_exist_value("char_value_not_exist");
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_CHAR>(
            file_name, slices, num, 1, &not_exist_value, true);
    EXPECT_TRUE(st.ok());
    delete[] val;
    delete[] slices;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_date) {
    size_t num = 1024 * 3;
    uint24_t* val = new uint24_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 10000 + i + 1;
    }

    std::string file_name = "bloom_filter_date";
    uint24_t not_exist_value = 18888;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_DATE>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_datetime) {
    size_t num = 1024 * 3;
    int64_t* val = new int64_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 10000 + i + 1;
    }

    std::string file_name = "bloom_filter_datetime";
    int64_t not_exist_value = 18888;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_DATETIME>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_decimal) {
    size_t num = 1024 * 3;
    decimal12_t* val = new decimal12_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = {i + 1, i + 1};
    }

    std::string file_name = "bloom_filter_decimal";
    decimal12_t not_exist_value = {-1, -1};
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_DECIMAL>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_primary_key_bloom_filter_index_char) {
    size_t num = 1024 * 3;
    std::string* val = new std::string[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = "primary_key_" + std::to_string(10000 + i);
    }
    Slice* slices = new Slice[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        slices[i] = Slice(val[i].c_str(), val[i].size());
    }
    std::string file_name = "primary_key_bloom_filter_index_char";
    Slice not_exist_value("primary_key_not_exist_char");
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_CHAR>(
            file_name, slices, num, 1, &not_exist_value, true, true);
    EXPECT_TRUE(st.ok());
    delete[] val;
    delete[] slices;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_primary_key_bloom_filter_index) {
    size_t num = 1024 * 3;
    std::vector<std::string> val_strings(num);
    for (size_t i = 0; i < num; ++i) {
        val_strings[i] = "primary_key_" + std::to_string(i);
    }
    std::vector<Slice> slices(num);
    for (size_t i = 0; i < num; ++i) {
        slices[i] = Slice(val_strings[i]);
    }

    std::string file_name = "primary_key_bloom_filter_index";
    Slice not_exist_value("primary_key_not_exist");

    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_VARCHAR>(
            file_name, slices.data(), num, 0, &not_exist_value, true, true);
    EXPECT_TRUE(st.ok());
}

TEST_F(BloomFilterIndexReaderWriterTest, test_primary_key_bloom_filter_index_int) {
    size_t num = 1024 * 3;
    int* val = new int[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 10000 + i + 1;
    }

    std::string file_name = "primary_key_bloom_filter_index_int";
    int not_exist_value = 18888;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_INT>(
            file_name, val, num, 1, &not_exist_value, false, true);
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::NOT_IMPLEMENTED_ERROR);
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_datev2) {
    size_t num = 1024 * 3;
    uint32_t base_val = 20210101;
    uint32_t* val = new uint32_t[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = base_val + i; // YYYYMMDD
    }

    std::string file_name = "bloom_filter_datev2";
    uint32_t not_exist_value = base_val - 1;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_DATEV2>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_datetimev2) {
    size_t num = 1024 * 3;
    uint64_t* val = new uint64_t[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = 20210101000000 + i; // YYYYMMDDHHMMSS
    }

    std::string file_name = "bloom_filter_datetimev2";
    uint64_t not_exist_value = 20211231235959;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_DATETIMEV2>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_timestamp_ns_write_read_filter) {
    size_t num = 1024 * 3;
    std::vector<int64_t> values(num);
    for (size_t i = 0; i < num; ++i) {
        values[i] = -1'000'000'000 + static_cast<int64_t>(i);
    }

    const std::string file_name = "bloom_filter_timestamp_ns";
    int64_t not_exist_value = -1'000'000'001;
    auto st =
            test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS>(
                    file_name, values.data(), num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
}

TEST_F(BloomFilterIndexReaderWriterTest, test_timestamp_ns_all_null_page) {
    const std::string file_name = "bloom_filter_timestamp_ns_all_null";
    const std::string file_path = dname + "/" + file_name;
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(io::global_local_filesystem()->create_file(file_path, &file_writer).ok());

    BloomFilterOptions options;
    std::unique_ptr<BloomFilterIndexWriter> writer;
    ASSERT_TRUE(BloomFilterIndexWriter::create(options, FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS,
                                               &writer)
                        .ok());
    writer->add_nulls(1024);
    ASSERT_TRUE(writer->flush().ok());

    ColumnIndexMetaPB meta;
    ASSERT_TRUE(writer->finish(file_writer.get(), &meta).ok());
    ASSERT_TRUE(file_writer->close().ok());

    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, meta, &reader, &iter);
    std::unique_ptr<BloomFilter> bloom_filter;
    ASSERT_TRUE(iter->read_bloom_filter(0, &bloom_filter).ok());
    EXPECT_TRUE(bloom_filter->test_bytes(nullptr, 1));
    delete reader;
}

DORIS_TEST_CONFIG(BloomFilterIndexReaderWriterTest, BloomPagesUseEachIteratorsCachePolicy) {
    config::disable_storage_page_cache = false;
}

TEST_F(BloomFilterIndexReaderWriterTest, BloomPagesUseEachIteratorsCachePolicy) {
    static std::atomic<uint64_t> run_id {0};
    const std::string suffix = std::to_string(run_id.fetch_add(1, std::memory_order_relaxed));

    // Case 1: Reader first loaded without page cache; iterators with use_page_cache=true still
    // warm and hit the page cache, while use_page_cache=false bypasses it.
    {
        ScopedStoragePageCache scoped_cache;
        const std::string file_name = "shared_bloom_cache_policy_uncached_load_" + suffix;
        const int32_t value = 42;
        ColumnIndexMetaPB meta;
        ASSERT_TRUE(write_bloom_filter_index_file<FieldType::OLAP_FIELD_TYPE_INT>(file_name, &value,
                                                                                  1, 0, &meta)
                            .ok());
        io::FileReaderSPtr file_reader;
        ASSERT_TRUE(io::global_local_filesystem()
                            ->open_file(dname + "/" + file_name, &file_reader)
                            .ok());
        BloomFilterIndexReader reader(std::move(file_reader), meta.bloom_filter_index());
        OlapReaderStatistics load_stats;
        ASSERT_TRUE(reader.load(false, false, &load_stats).ok());

        for (int pass = 0; pass < 2; ++pass) {
            OlapReaderStatistics stats;
            std::unique_ptr<BloomFilterIndexIterator> iter;
            std::unique_ptr<BloomFilter> filter;
            ASSERT_TRUE(reader.new_iterator(&iter, true, &stats).ok());
            ASSERT_TRUE(iter->read_bloom_filter(0, &filter).ok());
            EXPECT_EQ(stats.cached_pages_num, pass == 0 ? 0 : 1);
        }

        for (bool use_page_cache : {true, false}) {
            SCOPED_TRACE(use_page_cache);
            OlapReaderStatistics stats;
            std::unique_ptr<BloomFilterIndexIterator> iter;
            std::unique_ptr<BloomFilter> filter;
            ASSERT_TRUE(reader.new_iterator(&iter, use_page_cache, &stats).ok());
            ASSERT_TRUE(iter->read_bloom_filter(0, &filter).ok());
            EXPECT_TRUE(filter->test_bytes(reinterpret_cast<const char*>(&value), sizeof(value)));
            EXPECT_EQ(stats.cached_pages_num, use_page_cache ? 1 : 0);
        }
    }

    // Case 2: Reader first loaded with page cache enabled; iterators with use_page_cache=false
    // must not populate or hit the page cache.
    {
        ScopedStoragePageCache scoped_cache;
        const std::string file_name = "shared_bloom_cache_policy_cached_load_" + suffix;
        const int32_t value = 99;
        ColumnIndexMetaPB meta;
        ASSERT_TRUE(write_bloom_filter_index_file<FieldType::OLAP_FIELD_TYPE_INT>(file_name, &value,
                                                                                  1, 0, &meta)
                            .ok());
        io::FileReaderSPtr file_reader;
        ASSERT_TRUE(io::global_local_filesystem()
                            ->open_file(dname + "/" + file_name, &file_reader)
                            .ok());
        BloomFilterIndexReader reader(std::move(file_reader), meta.bloom_filter_index());
        OlapReaderStatistics load_stats;
        ASSERT_TRUE(reader.load(true, false, &load_stats).ok());

        for (int pass = 0; pass < 2; ++pass) {
            OlapReaderStatistics uncached_stats;
            std::unique_ptr<BloomFilterIndexIterator> iter;
            std::unique_ptr<BloomFilter> filter;
            ASSERT_TRUE(reader.new_iterator(&iter, false, &uncached_stats).ok());
            ASSERT_TRUE(iter->read_bloom_filter(0, &filter).ok());
            EXPECT_TRUE(filter->test_bytes(reinterpret_cast<const char*>(&value), sizeof(value)));
            EXPECT_EQ(uncached_stats.cached_pages_num, 0);
        }

        // First cached read should miss because uncached iterators did not insert the page.
        OlapReaderStatistics first_cached_stats;
        std::unique_ptr<BloomFilterIndexIterator> first_cached_iter;
        std::unique_ptr<BloomFilter> first_filter;
        ASSERT_TRUE(reader.new_iterator(&first_cached_iter, true, &first_cached_stats).ok());
        ASSERT_TRUE(first_cached_iter->read_bloom_filter(0, &first_filter).ok());
        EXPECT_EQ(first_cached_stats.cached_pages_num, 0);

        // Second cached read hits the newly populated page cache entry.
        OlapReaderStatistics second_cached_stats;
        std::unique_ptr<BloomFilterIndexIterator> second_cached_iter;
        std::unique_ptr<BloomFilter> second_filter;
        ASSERT_TRUE(reader.new_iterator(&second_cached_iter, true, &second_cached_stats).ok());
        ASSERT_TRUE(second_cached_iter->read_bloom_filter(0, &second_filter).ok());
        EXPECT_EQ(second_cached_stats.cached_pages_num, 1);
    }
}

TEST_F(BloomFilterIndexReaderWriterTest, test_timestamptz) {
    size_t num = 1024 * 3;
    auto base_dt = make_timestamptz(2025, 11, 14, 14, 37, 30, 999998);
    std::vector<uint64_t> val(num);
    for (size_t i = 0; i < num; ++i) {
        val[i] = base_dt.to_date_int_val() + i * 100000;
    }

    {
        std::string file_name = "bloom_filter_timestamptz";
        auto not_exist_value = base_dt.to_date_int_val() - 1;
        auto st = test_bloom_filter_index_reader_writer_template<
                FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ>(file_name, val.data(), num, 1,
                                                        &not_exist_value);
        EXPECT_TRUE(st.ok());
    }

    // primary key
    {
        std::cout << "test timestamptz primary key bloom filter index\n";
        std::string file_name = "bloom_filter_timestamptz_pk";
        auto not_exist_value = base_dt.to_date_int_val() - 1;
        auto st = test_bloom_filter_index_reader_writer_template<
                FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ>(file_name, val.data(), num, 1,
                                                        &not_exist_value, false, true);
        EXPECT_FALSE(st.ok());
    }
}

TEST_F(BloomFilterIndexReaderWriterTest, test_decimal32) {
    size_t num = 1024 * 3;
    int32_t* val = new int32_t[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = static_cast<int32_t>(i * 100 + 1);
    }

    std::string file_name = "bloom_filter_decimal32";
    int32_t not_exist_value = 99999;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_DECIMAL32>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_decimal64) {
    size_t num = 1024 * 3;
    ;
    int64_t* val = new int64_t[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = static_cast<int64_t>(i * 1000 + 123);
    }

    std::string file_name = "bloom_filter_decimal64";
    int64_t not_exist_value = 9999999;
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_DECIMAL64>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_ipv4) {
    size_t num = 1024 * 3; // 3072
    uint32_t* val = new uint32_t[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = (192 << 24) | (168 << 16) | (i & 0xFFFF);
    }

    std::string file_name = "bloom_filter_ipv4";
    uint32_t not_exist_value = (10 << 24) | (0 << 16) | (0 << 8) | 1; // 10.0.0.1
    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_IPV4>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_decimal128i) {
    size_t num = 1024 * 3;
    int128_t* val = new int128_t[num];

    int128_t base_value = int128_t(1000000000ULL) * int128_t(1000000000ULL);

    for (size_t i = 0; i < num; ++i) {
        val[i] = base_value + int128_t(i);
    }

    std::string file_name = "bloom_filter_decimal128i";
    int128_t not_exist_value = int128_t(9999999999999999999ULL);

    auto st =
            test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_DECIMAL128I>(
                    file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_decimal256) {
    size_t num = 1024 * 3;
    using Decimal256Type = wide::Int256;

    Decimal256Type* val = new Decimal256Type[num];

    Decimal256Type base_value = Decimal256Type(1000000000ULL); // 1e9
    base_value *= Decimal256Type(1000000000ULL);               // base_value = 1e18
    base_value *= Decimal256Type(100000000ULL);                // base_value = 1e26
    base_value *= Decimal256Type(100000000ULL);                // base_value = 1e34
    base_value *= Decimal256Type(10000ULL);                    // base_value = 1e38

    for (size_t i = 0; i < num; ++i) {
        val[i] = base_value + Decimal256Type(i);
    }

    std::string file_name = "bloom_filter_decimal256";

    Decimal256Type not_exist_value = base_value + Decimal256Type(9999999ULL);

    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_DECIMAL256>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_ipv6) {
    size_t num = 1024 * 3;
    uint128_t* val = new uint128_t[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = (uint128_t(0x20010DB800000000) << 64) | uint128_t(i);
    }

    std::string file_name = "bloom_filter_ipv6";
    uint128_t not_exist_value = (uint128_t(0x20010DB800000000) << 64) | uint128_t(999999);

    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_IPV6>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_uuid) {
    size_t num = 1024 * 3;
    uint128_t* val = new uint128_t[num];
    for (size_t i = 0; i < num; ++i) {
        val[i] = (uint128_t(0x01890F5C7B747000) << 64) | uint128_t(i);
    }

    std::string file_name = "bloom_filter_uuid";
    uint128_t not_exist_value = (uint128_t(0x01890F5C7B747000) << 64) | uint128_t(999999);

    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_UUID>(
            file_name, val, num, 1, &not_exist_value);
    EXPECT_TRUE(st.ok());
    delete[] val;
}

template <FieldType type>
Status write_ngram_bloom_filter_index_file(const std::string& file_name, Slice* values,
                                           size_t num_values,
                                           BloomFilterIndexWriter* bf_index_writer,
                                           ColumnIndexMetaPB* meta) {
    auto fs = io::global_local_filesystem();
    std::string fname = dname + "/" + file_name;
    io::FileWriterPtr file_writer;
    Status st = fs->create_file(fname, &file_writer);
    EXPECT_TRUE(st.ok()) << st.to_string();

    size_t i = 0;
    while (i < num_values) {
        size_t num = std::min(static_cast<size_t>(1024), num_values - i);
        st = bf_index_writer->add_values(reinterpret_cast<const uint8_t*>(values + i), num);
        EXPECT_TRUE(st.ok());
        st = bf_index_writer->flush();
        EXPECT_TRUE(st.ok());
        i += num;
    }
    bf_index_writer->add_nulls(1);
    st = bf_index_writer->finish(file_writer.get(), meta);
    EXPECT_TRUE(st.ok()) << "Writer finish status: " << st.to_string();
    EXPECT_TRUE(file_writer->close().ok());

    return Status::OK();
}

Status read_and_test_ngram_bloom_filter_index_file(const std::string& file_name, size_t num_values,
                                                   uint8_t gram_size, uint16_t bf_size,
                                                   const ColumnIndexMetaPB& meta,
                                                   const std::vector<std::string>& test_patterns) {
    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, meta, &reader, &iter);
    EXPECT_EQ(reader->algorithm(), BloomFilterAlgorithmPB::NGRAM_BLOOM_FILTER);

    NgramTokenExtractor extractor(gram_size);
    uint16_t gram_bf_size = bf_size;

    size_t total_pages = (num_values + 1023) / 1024;
    for (size_t page = 0; page < total_pages; ++page) {
        std::unique_ptr<BloomFilter> bf;
        auto st = iter->read_bloom_filter(page, &bf);
        EXPECT_TRUE(st.ok());

        for (const auto& pattern : test_patterns) {
            std::unique_ptr<BloomFilter> query_bf;
            st = BloomFilter::create(NGRAM_BLOOM_FILTER, &query_bf, gram_bf_size);
            EXPECT_TRUE(st.ok());

            if (extractor.string_like_to_bloom_filter(pattern.data(), pattern.size(), *query_bf)) {
                bool contains = bf->contains(*query_bf);
                bool expected = false;
                if ((page == 0 && (pattern == "ngram15" || pattern == "ngram1000")) ||
                    (page == 1 && pattern == "ngram1499")) {
                    expected = true;
                }
                EXPECT_EQ(contains, expected) << "Pattern: " << pattern << ", Page: " << page;
            }
        }
    }

    delete reader;
    return Status::OK();
}

template <FieldType type>
Status test_ngram_bloom_filter_index_reader_writer(const std::string& file_name, Slice* values,
                                                   size_t num_values, uint8_t gram_size,
                                                   uint16_t bf_size) {
    ColumnIndexMetaPB meta;

    BloomFilterOptions bf_options;
    std::unique_ptr<BloomFilterIndexWriter> bf_index_writer;
    RETURN_IF_ERROR(NGramBloomFilterIndexWriterImpl::create(bf_options, type, gram_size, bf_size,
                                                            &bf_index_writer));

    RETURN_IF_ERROR(write_ngram_bloom_filter_index_file<type>(file_name, values, num_values,
                                                              bf_index_writer.get(), &meta));

    std::vector<std::string> test_patterns = {"ngram15", "ngram1000", "ngram1499",
                                              "non-existent-string"};

    RETURN_IF_ERROR(read_and_test_ngram_bloom_filter_index_file(file_name, num_values, gram_size,
                                                                bf_size, meta, test_patterns));

    return Status::OK();
}

TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_bloom_filter) {
    size_t num = 1500;
    std::vector<std::string> val(num);
    for (size_t i = 0; i < num; ++i) {
        val[i] = "ngram" + std::to_string(i);
    }
    std::vector<Slice> slices(num);
    for (size_t i = 0; i < num; ++i) {
        slices[i] = Slice(val[i].data(), val[i].size());
    }

    uint8_t gram_size = 5;
    uint16_t bf_size = 65535;

    auto st = test_ngram_bloom_filter_index_reader_writer<FieldType::OLAP_FIELD_TYPE_VARCHAR>(
            "bloom_filter_ngram_varchar", slices.data(), num, gram_size, bf_size);
    EXPECT_TRUE(st.ok());
    st = test_ngram_bloom_filter_index_reader_writer<FieldType::OLAP_FIELD_TYPE_CHAR>(
            "bloom_filter_ngram_char", slices.data(), num, gram_size, bf_size);
    EXPECT_TRUE(st.ok());
    st = test_ngram_bloom_filter_index_reader_writer<FieldType::OLAP_FIELD_TYPE_STRING>(
            "bloom_filter_ngram_string", slices.data(), num, gram_size, bf_size);
    EXPECT_TRUE(st.ok());
    st = test_ngram_bloom_filter_index_reader_writer<FieldType::OLAP_FIELD_TYPE_INT>(
            "bloom_filter_ngram_string", slices.data(), num, gram_size, bf_size);
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::NOT_IMPLEMENTED_ERROR);
}
void test_ngram_bloom_filter_with_size(uint16_t bf_size) {
    constexpr FieldType type = FieldType::OLAP_FIELD_TYPE_VARCHAR;
    ColumnIndexMetaPB meta;

    BloomFilterOptions bf_options;
    size_t num = 1500;
    std::vector<std::string> val(num);
    for (size_t i = 0; i < num; ++i) {
        val[i] = "ngram" + std::to_string(i);
    }
    std::vector<Slice> slices(num);
    for (size_t i = 0; i < num; ++i) {
        slices[i] = Slice(val[i].data(), val[i].size());
    }
    size_t total_pages = (num + 1024 - 1) / 1024;
    uint8_t gram_size = 5;

    std::unique_ptr<BloomFilterIndexWriter> bf_index_writer;
    auto st = NGramBloomFilterIndexWriterImpl::create(bf_options, type, gram_size, bf_size,
                                                      &bf_index_writer);
    EXPECT_TRUE(st.ok());

    std::string file_name = "bloom_filter_ngram_varchar_size_" + std::to_string(bf_size);
    st = write_ngram_bloom_filter_index_file<type>(file_name, slices.data(), num,
                                                   bf_index_writer.get(), &meta);
    EXPECT_TRUE(st.ok());
    EXPECT_EQ(bf_index_writer->size(), static_cast<uint64_t>(bf_size) * total_pages);
}

TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_bloom_filter_size) {
    std::vector<uint16_t> bf_sizes = {1024, 2048, 4096, 8192, 16384, 32768, 65535};
    for (uint16_t bf_size : bf_sizes) {
        test_ngram_bloom_filter_with_size(bf_size);
    }
}

TEST_F(BloomFilterIndexReaderWriterTest, test_unsupported_type) {
    BloomFilterOptions bf_options;
    std::unique_ptr<BloomFilterIndexWriter> bloom_filter_index_writer;
    auto st = BloomFilterIndexWriter::create(bf_options, FieldType::OLAP_FIELD_TYPE_FLOAT,
                                             &bloom_filter_index_writer);
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::NOT_IMPLEMENTED_ERROR);
}

// Test function for verifying Bloom Filter FPP
void test_bloom_filter_fpp(double expected_fpp) {
    size_t n = 10000;  // Number of elements to insert into the Bloom Filter
    size_t m = 100000; // Number of non-existent elements to test for false positives

    // Generate and insert elements into the Bloom Filter index
    std::vector<int64_t> insert_values;
    for (size_t i = 0; i < n; ++i) {
        int64_t val = static_cast<int64_t>(i);
        insert_values.push_back(val);
    }

    // Write the Bloom Filter index to file
    std::string file_name = "bloom_filter_fpp_test";
    ColumnIndexMetaPB index_meta;
    Status st = write_bloom_filter_index_file<FieldType::OLAP_FIELD_TYPE_BIGINT>(
            file_name, insert_values.data(), n, 0, &index_meta, false, expected_fpp);
    EXPECT_TRUE(st.ok());

    // Read the Bloom Filter index
    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, index_meta, &reader, &iter);

    // Read the Bloom Filter (only one page since we flushed once)
    std::unique_ptr<BloomFilter> bf;
    st = iter->read_bloom_filter(0, &bf);
    EXPECT_TRUE(st.ok());

    // Generate non-existent elements for testing false positive rate
    std::unordered_set<int64_t> inserted_elements(insert_values.begin(), insert_values.end());
    std::unordered_set<int64_t> non_exist_elements;
    std::vector<int64_t> test_values;
    size_t max_value = n + m * 10; // Ensure test values are not in the inserted range
    boost::mt19937_64 rng(12345);  // Seed the random number generator for reproducibility
    std::uniform_int_distribution<int64_t> dist(static_cast<int64_t>(n + 1),
                                                static_cast<int64_t>(max_value));
    while (non_exist_elements.size() < m) {
        int64_t val = dist(rng);
        if (inserted_elements.find(val) == inserted_elements.end()) {
            non_exist_elements.insert(val);
            test_values.push_back(val);
        }
    }

    // Test non-existent elements and count false positives
    size_t fp_count = 0;
    for (const auto& val : test_values) {
        if (bf->test_bytes(reinterpret_cast<const char*>(&val), sizeof(int64_t))) {
            fp_count++;
        }
    }

    // Compute actual false positive probability
    double actual_fpp = static_cast<double>(fp_count) / static_cast<double>(m);
    std::cout << "Expected FPP: " << expected_fpp << ", Actual FPP: " << actual_fpp << std::endl;

    // Verify that actual FPP is within the allowable error range
    EXPECT_LE(actual_fpp, expected_fpp);

    delete reader;
}

// Test case to run FPP tests with multiple expected FPP values
TEST_F(BloomFilterIndexReaderWriterTest, test_bloom_filter_fpp_multiple) {
    std::vector<double> fpp_values = {0.01, 0.02, 0.05};
    for (double fpp : fpp_values) {
        test_bloom_filter_fpp(fpp);
    }
}

TEST_F(BloomFilterIndexReaderWriterTest, test_slice_memory_usage) {
    size_t num = 1024 * 3;
    const size_t slice_size = 256;

    std::vector<char> data_buffer;
    data_buffer.resize(num * slice_size);

    std::vector<Slice> slice_vals(num);
    for (size_t i = 0; i < num; ++i) {
        char* ptr = data_buffer.data() + i * slice_size;
        memset(ptr, 'a' + (i % 26), slice_size);

        slice_vals[i].data = ptr;
        slice_vals[i].size = slice_size;
    }

    std::string not_exist_str = "not_exist_val";
    Slice not_exist_value(not_exist_str);

    auto st = test_bloom_filter_index_reader_writer_template<FieldType::OLAP_FIELD_TYPE_VARCHAR>(
            "bloom_filter_large_slices", slice_vals.data(), num, 1, &not_exist_value, true, false);
    EXPECT_TRUE(st.ok());
}
} // namespace segment_v2
} // namespace doris
