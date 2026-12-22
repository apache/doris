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

// A segment can be handed to VerticalSegmentWriter one column group at a time --
// what compaction does -- or as one whole-schema block through write_block(),
// which is what a load flush does. The two produce the same rows and the same
// key bounds; they do not produce the same bytes, because a group writes its own
// index sections right after its data, so the column group segment interleaves
// the two.
//
// These tests drive both shapes over identical rows, read both segments back and
// check the rows and the primary key index match. They also cover the row store
// column, whose values are generated from whole rows rather than read out of the
// block: write_block() pumps it from its generator in bounded batches.

#include <gen_cpp/segment_v2.pb.h>
#include <gtest/gtest.h>
#include <lz4/lz4.h>

#include <array>
#include <atomic>
#include <fstream>
#include <iterator>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/consts.h"
#include "core/block/block.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "cpp/sync_point.h"
#include "io/fs/local_file_system.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/thread_context.h"
#include "storage/data_dir.h"
#include "storage/index/indexed_column_reader.h"
#include "storage/index/ordinal_page_index.h"
#include "storage/index/primary_key_index.h"
#include "storage/index/short_key_index.h"
#include "storage/iterators.h"
#include "storage/merger.h"
#include "storage/olap_define.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset/unique_rowset_id_generator.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/column_writer.h"
#include "storage/segment/page_handle.h"
#include "storage/segment/page_io.h"
#include "storage/segment/segment.h"
#include "storage/segment/vertical_segment_writer.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/transform/block_transform.h"
#include "storage/utils.h"
#include "testutil/test_config.h"
#include "util/bitmap.h"
#include "util/defer_op.h"
#include "util/slice.h"
#include "util/uid_util.h"

namespace doris::segment_v2 {

static const std::string kSegmentDir = "./ut_dir/segment_writer_write_paths_test";
// Small enough that kNumRows fills several primary key index data pages.
static constexpr int32_t kPrimaryKeyDataPageSize = 1024;
static constexpr size_t kNumRows = 512;
// A short key every 64 rows, so a segment holds several and the later ones come from
// the rows of appends past the first.
static constexpr uint32_t kRowsPerShortKey = 64;
static constexpr int64_t kTabletId = 10000;

namespace {

TabletColumnPtr create_int_key(int32_t id) {
    auto column = std::make_shared<TabletColumn>();
    column->_unique_id = id;
    column->_col_name = std::to_string(id);
    column->_type = FieldType::OLAP_FIELD_TYPE_INT;
    column->_is_key = true;
    column->_is_nullable = false;
    column->_length = 4;
    column->_index_length = 4;
    return column;
}

TabletColumnPtr create_int_value(int32_t id) {
    auto column = std::make_shared<TabletColumn>();
    column->_unique_id = id;
    column->_col_name = std::to_string(id);
    column->_type = FieldType::OLAP_FIELD_TYPE_INT;
    column->_is_key = false;
    column->_is_nullable = true;
    column->_length = 4;
    column->_index_length = 4;
    return column;
}

TabletColumnPtr create_seq_column(int32_t id) {
    auto column = create_int_value(id);
    column->_col_name = SEQUENCE_COL;
    return column;
}

TabletColumn create_child(int32_t id, FieldType type, int32_t length) {
    TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, type,
                        /*is_nullable=*/true);
    column.set_unique_id(id);
    column.set_name(std::to_string(id));
    column.set_length(length);
    column.set_index_length(length);
    return column;
}

TabletColumnPtr create_complex_value(int32_t id, FieldType type, int32_t length,
                                     std::vector<TabletColumn> children) {
    auto column = create_int_value(id);
    column->_type = type;
    column->_length = length;
    column->_index_length = length;
    for (auto& child : children) {
        column->add_sub_column(child);
    }
    return column;
}

bool is_complex(const TabletColumn& column) {
    return column.type() == FieldType::OLAP_FIELD_TYPE_ARRAY ||
           column.type() == FieldType::OLAP_FIELD_TYPE_MAP ||
           column.type() == FieldType::OLAP_FIELD_TYPE_STRUCT;
}

// One key column and two value columns, so a column group split has something
// to split. A sequence column goes last, so the key group it joins holds it at
// another position than the schema does. The complex columns are an ARRAY<INT>,
// a MAP<INT, INT>, a STRUCT<CHAR(4), INT> and an ARRAY<CHAR(4)>.
TabletSchemaSPtr create_schema(KeysType keys_type, bool with_cluster_key,
                               bool with_key_column = true, bool with_seq = false,
                               bool with_complex = false) {
    TabletSchemaSPtr schema = std::make_shared<TabletSchema>();
    if (with_key_column) {
        schema->append_column(*create_int_key(0));
    } else {
        schema->append_column(*create_int_value(0));
    }
    schema->append_column(*create_int_value(1));
    schema->append_column(*create_int_value(2));
    if (with_seq) {
        schema->append_column(*create_seq_column(3));
    }
    if (with_complex) {
        constexpr auto INT = FieldType::OLAP_FIELD_TYPE_INT;
        constexpr auto CHAR = FieldType::OLAP_FIELD_TYPE_CHAR;
        schema->append_column(*create_complex_value(4, FieldType::OLAP_FIELD_TYPE_ARRAY,
                                                    OLAP_ARRAY_MAX_LENGTH,
                                                    {create_child(41, INT, 4)}));
        schema->append_column(
                *create_complex_value(5, FieldType::OLAP_FIELD_TYPE_MAP, OLAP_MAP_MAX_LENGTH,
                                      {create_child(51, INT, 4), create_child(52, INT, 4)}));
        schema->append_column(
                *create_complex_value(6, FieldType::OLAP_FIELD_TYPE_STRUCT, OLAP_STRUCT_MAX_LENGTH,
                                      {create_child(61, CHAR, 4), create_child(62, INT, 4)}));
        schema->append_column(*create_complex_value(7, FieldType::OLAP_FIELD_TYPE_ARRAY,
                                                    OLAP_ARRAY_MAX_LENGTH,
                                                    {create_child(71, CHAR, 4)}));
    }
    schema->_keys_type = keys_type;
    schema->_num_short_key_columns = with_key_column ? 1 : 0;
    if (with_cluster_key) {
        // sort the segment by the first value column instead of the key column
        schema->_cluster_key_uids = {1};
    }
    return schema;
}

// Every fifth row has a NULL sequence value.
bool seq_is_null(size_t row) {
    return row % 5 == 0;
}

// Row `row` of a complex column: NULL every seventh row, otherwise up to two elements, some of
// them NULL, so the offsets, the items and both levels of null bits change from row to row.
Field complex_value(const TabletColumn& column, size_t row) {
    if (row % 7 == 0) {
        return {};
    }
    const auto r = static_cast<int32_t>(row);
    const auto int_item = [](int32_t value) {
        return value % 5 == 0 ? Field() : Field::create_field<TYPE_INT>(value);
    };
    const auto char_item = [](int32_t value) {
        return value % 4 == 0 ? Field()
                              : Field::create_field<TYPE_STRING>(std::to_string(value % 1000));
    };
    switch (column.type()) {
    case FieldType::OLAP_FIELD_TYPE_ARRAY: {
        Array items;
        for (int32_t i = 0; i < r % 3; ++i) {
            items.push_back(column.get_sub_column(0).type() == FieldType::OLAP_FIELD_TYPE_CHAR
                                    ? char_item(r + i)
                                    : int_item(r * 10 + i));
        }
        return Field::create_field<TYPE_ARRAY>(items);
    }
    case FieldType::OLAP_FIELD_TYPE_MAP: {
        Array keys;
        Array values;
        for (int32_t i = 0; i < r % 3; ++i) {
            keys.push_back(Field::create_field<TYPE_INT>(r * 10 + i));
            values.push_back(int_item(r * 100 + i));
        }
        return Field::create_field<TYPE_MAP>(Map {Field::create_field<TYPE_ARRAY>(keys),
                                                  Field::create_field<TYPE_ARRAY>(values)});
    }
    default: {
        Struct fields;
        fields.push_back(char_item(r));
        fields.push_back(int_item(r));
        return Field::create_field<TYPE_STRUCT>(fields);
    }
    }
}

// Rows in the order the segment stores them: the key column descends and the
// first value column ascends, so both are unique and the block is already sorted
// by whichever of them the table sorts by.
Block create_block(const TabletSchemaSPtr& schema, bool sorted_by_value) {
    Block block = schema->create_storage_block();
    auto key_column = block.get_by_position(0).column->assert_mutable();
    auto sort_column = block.get_by_position(1).column->assert_mutable();
    auto plain_column = block.get_by_position(2).column->assert_mutable();
    for (size_t row = 0; row < kNumRows; ++row) {
        auto ascending = static_cast<int32_t>(row);
        auto descending = static_cast<int32_t>(kNumRows - row);
        int32_t key = sorted_by_value ? descending : ascending;
        int32_t sort_value = sorted_by_value ? ascending : descending;
        key_column->insert_data(reinterpret_cast<const char*>(&key), sizeof(int32_t));
        sort_column->insert_data(reinterpret_cast<const char*>(&sort_value), sizeof(int32_t));
        plain_column->insert_data(reinterpret_cast<const char*>(&ascending), sizeof(int32_t));
    }
    block.replace_by_position(0, std::move(key_column));
    block.replace_by_position(1, std::move(sort_column));
    block.replace_by_position(2, std::move(plain_column));
    if (schema->has_sequence_col()) {
        const auto seq_idx = static_cast<size_t>(schema->sequence_col_idx());
        auto seq_column = block.get_by_position(seq_idx).column->assert_mutable();
        for (size_t row = 0; row < kNumRows; ++row) {
            auto seq = static_cast<int32_t>(row);
            if (seq_is_null(row)) {
                seq_column->insert_default();
            } else {
                seq_column->insert_data(reinterpret_cast<const char*>(&seq), sizeof(int32_t));
            }
        }
        block.replace_by_position(seq_idx, std::move(seq_column));
    }
    for (size_t cid = 0; cid < schema->num_columns(); ++cid) {
        if (!is_complex(schema->column(cid))) {
            continue;
        }
        auto values = block.get_by_position(cid).column->assert_mutable();
        for (size_t row = 0; row < kNumRows; ++row) {
            values->insert(complex_value(schema->column(cid), row));
        }
        block.replace_by_position(cid, std::move(values));
    }
    return block;
}

std::string read_file(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    EXPECT_TRUE(in.good()) << "cannot read " << path;
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

// Fills the derived column with one default value per row, in batches, the way
// the row store generator does, and counts the rows it was asked for.
class CountingGenerator : public DerivedColumnGenerator {
public:
    size_t generate(const Block& block, size_t row_pos, size_t max_rows, size_t max_bytes,
                    IColumn* dst) const override {
        EXPECT_GT(max_rows, 0);
        EXPECT_LE(row_pos + max_rows, block.rows());
        for (size_t i = 0; i < max_rows; ++i) {
            dst->insert_default();
        }
        rows_generated += max_rows;
        return max_rows;
    }

    mutable size_t rows_generated = 0;
};

} // namespace

class VerticalSegmentWriterWritePathsTest : public testing::Test {
public:
    void SetUp() override {
        auto fs = io::global_local_filesystem();
        auto st = fs->delete_directory(kSegmentDir);
        ASSERT_TRUE(st.ok() || st.is<ErrorCode::NOT_FOUND>()) << st;
        ASSERT_TRUE(fs->create_directory(kSegmentDir).ok());
    }

    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kSegmentDir).ok());
    }

protected:
    // Makes the primary key index fill several data pages at kNumRows, so the
    // tests cover a segment whose index really is written page by page.
    static void shrink_primary_key_index_pages() {
        test::set_config(config::primary_key_data_page_size, kPrimaryKeyDataPageSize);
    }

    struct WrittenSegment {
        std::string bytes;
        uint32_t row_count = 0;
        std::string min_key;
        std::string max_key;
        uint64_t index_size = 0;
        // what a reader gets back: every row, and every primary key index entry
        // in index order, with the sequence and row id suffixes still attached
        std::string rows;
        std::vector<std::string> primary_key_entries;
        // Clustered MOW tables have both a short key and a primary key index.
        std::vector<std::string> short_key_entries;
        // the primary key index fits in one data page
        bool primary_key_index_single_page = true;
    };

    // The writer keeps a pointer into rowset_ctx, so the holder lives on the
    // heap and never moves.
    struct WriterHolder {
        RowsetWriterContext rowset_ctx;
        VerticalSegmentWriterOptions opts;
        io::FileWriterPtr file_writer;
        std::unique_ptr<VerticalSegmentWriter> writer;
        std::string path;
    };

    std::unique_ptr<WriterHolder> make_writer(const TabletSchemaSPtr& schema, bool mow,
                                              const std::string& name) {
        auto holder = std::make_unique<WriterHolder>();
        holder->path = fmt::format("{}/{}.dat", kSegmentDir, name);
        EXPECT_TRUE(io::global_local_filesystem()
                            ->create_file(holder->path, &holder->file_writer)
                            .ok());
        holder->rowset_ctx.tablet_id = kTabletId;
        holder->rowset_ctx.tablet_schema = schema;
        holder->opts.enable_unique_key_merge_on_write = mow;
        holder->opts.rowset_ctx = &holder->rowset_ctx;
        holder->opts.num_rows_per_block = kRowsPerShortKey;
        holder->writer = std::make_unique<VerticalSegmentWriter>(holder->file_writer.get(),
                                                                 /*segment_id=*/0, schema, nullptr,
                                                                 nullptr, holder->opts, nullptr);
        return holder;
    }

    // Opens the segment the way a reader does and pulls every row out of it,
    // plus the primary key index when the table has one.
    static void read_back(const std::string& path, const TabletSchemaSPtr& schema, bool mow,
                          WrittenSegment* out, std::vector<ColumnMetaPB>* metas = nullptr) {
        UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
        std::shared_ptr<Segment> segment;
        ASSERT_TRUE(Segment::open(io::global_local_filesystem(), path, kTabletId,
                                  /*segment_id=*/0, ids.next_id(), schema, io::FileReaderOptions {},
                                  &segment)
                            .ok());
        if (metas) {
            ASSERT_TRUE(segment->traverse_column_meta_pbs(
                                       [&](const ColumnMetaPB& meta) { metas->push_back(meta); })
                                .ok());
        }
        auto read_schema = std::make_shared<ReadSchema>(schema->columns());
        OlapReaderStatistics stats;
        StorageReadOptions read_options(stats);
        std::unique_ptr<RowwiseIterator> iterator;
        ASSERT_TRUE(segment->new_iterator(read_schema, read_options, &iterator).ok());
        MutableBlock contents(schema->create_storage_block());
        while (true) {
            Block batch = schema->create_storage_block();
            auto st = iterator->next_batch(&batch);
            if (st.is<ErrorCode::END_OF_FILE>()) {
                break;
            }
            ASSERT_TRUE(st.ok()) << st;
            ASSERT_TRUE(contents.add_rows(&batch, 0, batch.rows()).ok());
        }
        Block rows = contents.to_block();
        ASSERT_EQ(rows.rows(), segment->num_rows());
        out->rows = rows.dump_data(0, rows.rows());
        if (mow) {
            ASSERT_TRUE(segment->load_pk_index_and_bf(&stats).ok());
            const auto* pk_index = segment->get_primary_key_index();
            ASSERT_NE(pk_index, nullptr);
            ASSERT_EQ(pk_index->num_rows(), segment->num_rows());
            std::unique_ptr<IndexedColumnIterator> entries;
            ASSERT_TRUE(pk_index->new_iterator(&entries, nullptr).ok());
            auto entry_type = DataTypeFactory::instance().create_data_type(pk_index->type(), 1, 0);
            auto entry_column = entry_type->create_column();
            ASSERT_TRUE(entries->seek_to_ordinal(0).ok());
            size_t num_read = segment->num_rows();
            ASSERT_TRUE(entries->next_batch(&num_read, entry_column).ok());
            ASSERT_EQ(num_read, segment->num_rows());
            for (size_t i = 0; i < num_read; ++i) {
                out->primary_key_entries.push_back(entry_column->get_data_at(i).to_string());
            }
            out->primary_key_index_single_page = segment->_pk_index_meta->primary_key_index()
                                                         .ordinal_index_meta()
                                                         .is_root_data_page();
        }
        auto collect_short_keys = [&](const ShortKeyIndexDecoder& keys) {
            for (uint32_t i = 0; i < keys.num_items(); ++i) {
                out->short_key_entries.push_back(keys.key(i).to_string());
            }
        };
        if (!mow) {
            ASSERT_TRUE(segment->load_index(&stats).ok());
            ASSERT_NE(segment->get_short_key_index(), nullptr);
            collect_short_keys(*segment->get_short_key_index());
        } else if (!schema->cluster_key_uids().empty()) {
            // load_index() only loads the primary key when both indexes are present.
            PageReadOptions opts(io::IOContext {});
            opts.file_reader = segment->_file_reader.get();
            opts.page_pointer = segment->_sk_index_page;
            opts.stats = &stats;
            opts.type = INDEX_PAGE;
            PageHandle handle;
            Slice body;
            PageFooterPB footer;
            ASSERT_TRUE(PageIO::read_and_decompress_page(opts, &handle, &body, &footer).ok());
            ASSERT_EQ(footer.type(), SHORT_KEY_PAGE);
            ShortKeyIndexDecoder short_keys;
            ASSERT_TRUE(short_keys.parse(body, footer.short_key_page_footer()).ok());
            collect_short_keys(short_keys);
        }
    }

    // The row id a cluster key table appends to every primary key index entry:
    // a marker byte, then the row id big-endian.
    static uint32_t rowid_of(const std::string& entry) {
        EXPECT_GE(entry.size(), PrimaryKeyIndexReader::ROW_ID_LENGTH);
        const auto* bytes = reinterpret_cast<const uint8_t*>(entry.data()) + entry.size() - 4;
        return (uint32_t(bytes[0]) << 24) | (uint32_t(bytes[1]) << 16) | (uint32_t(bytes[2]) << 8) |
               uint32_t(bytes[3]);
    }

    static void collect(WriterHolder& holder, const TabletSchemaSPtr& schema, bool mow,
                        WrittenSegment* out) {
        out->row_count = holder.writer->row_count();
        out->min_key = holder.writer->min_encoded_key().to_string();
        out->max_key = holder.writer->max_encoded_key().to_string();
        out->bytes = read_file(holder.path);
        ASSERT_NO_FATAL_FAILURE(read_back(holder.path, schema, mow, out));
    }

    // One group per value column, key columns together in the first group --
    // what compaction hands the writer. Each group's rows arrive in
    // `append_batches` append_block calls.
    void write_by_column_groups(const TabletSchemaSPtr& schema, const Block& block, bool mow,
                                const std::string& name, size_t append_batches,
                                WrittenSegment* out) {
        auto holder = make_writer(schema, mow, name);
        std::vector<std::vector<uint32_t>> column_groups;
        std::vector<uint32_t> key_group_cluster_key_idxes;
        Merger::vertical_split_columns(*schema, &column_groups, &key_group_cluster_key_idxes,
                                       /*num_columns_per_group=*/1);
        for (size_t group = 0; group < column_groups.size(); ++group) {
            const auto& column_ids = column_groups[group];
            ASSERT_TRUE(holder->writer->init(column_ids, /*has_key=*/group == 0).ok());
            Block group_block;
            for (auto cid : column_ids) {
                group_block.insert(block.get_by_position(cid));
            }
            const size_t rows = group_block.rows();
            const size_t batch_rows = (rows + append_batches - 1) / append_batches;
            for (size_t row_pos = 0; row_pos < rows; row_pos += batch_rows) {
                size_t num_rows = std::min(batch_rows, rows - row_pos);
                ASSERT_TRUE(holder->writer->append_block(&group_block, row_pos, num_rows).ok());
            }
            uint64_t group_index_size = 0;
            ASSERT_TRUE(holder->writer->finalize_columns(&group_index_size).ok());
        }
        auto result_row_count = holder->writer->row_count();
        uint64_t segment_file_size = 0;
        ASSERT_TRUE(holder->writer->finalize_footer(&segment_file_size).ok());
        collect(*holder, schema, mow, out);
        ASSERT_EQ(out->row_count, result_row_count);
        ASSERT_EQ(out->bytes.size(), segment_file_size);
    }

    // The whole block in one write_block call: the load flush shape.
    void write_whole_block(const TabletSchemaSPtr& schema, const Block& block, bool mow,
                           const std::string& name, WrittenSegment* out) {
        auto holder = make_writer(schema, mow, name);
        ASSERT_TRUE(holder->writer->write_block(&block, 0, block.rows()).ok());
        uint64_t segment_file_size = 0;
        uint64_t index_size = 0;
        ASSERT_TRUE(holder->writer->finalize_columns(&index_size).ok());
        ASSERT_TRUE(holder->writer->finalize_footer(&segment_file_size).ok());
        collect(*holder, schema, mow, out);
        out->index_size = index_size;
        ASSERT_EQ(out->bytes.size(), segment_file_size);
    }

    void expect_both_shapes_agree(KeysType keys_type, bool mow, bool with_cluster_key,
                                  const std::string& name, size_t append_batches = 1,
                                  bool with_seq = false, bool with_complex = false) {
        auto schema = create_schema(keys_type, with_cluster_key, /*with_key_column=*/true, with_seq,
                                    with_complex);
        Block block = create_block(schema, with_cluster_key);
        WrittenSegment grouped;
        WrittenSegment whole;
        ASSERT_NO_FATAL_FAILURE(write_by_column_groups(schema, block, mow, name + "_groups",
                                                       append_batches, &grouped));
        ASSERT_NO_FATAL_FAILURE(write_whole_block(schema, block, mow, name + "_whole", &whole));
        EXPECT_EQ(grouped.row_count, kNumRows) << name;
        EXPECT_EQ(whole.row_count, kNumRows) << name;
        EXPECT_EQ(grouped.min_key, whole.min_key) << name;
        EXPECT_EQ(grouped.max_key, whole.max_key) << name;
        EXPECT_FALSE(grouped.bytes.empty()) << name;
        // both segments hand a reader back exactly the rows that went in
        EXPECT_EQ(grouped.rows, block.dump_data(0, block.rows())) << name;
        EXPECT_EQ(whole.rows, block.dump_data(0, block.rows())) << name;
        EXPECT_EQ(grouped.primary_key_entries, whole.primary_key_entries) << name;
        EXPECT_EQ(grouped.short_key_entries, whole.short_key_entries) << name;
        if (!mow) {
            EXPECT_EQ(whole.short_key_entries.size(), kNumRows / kRowsPerShortKey) << name;
        }
        if (with_seq) {
            // Entry i holds the i-th smallest key, and its sequence suffix
            // starts after the key marker and the four key bytes.
            ASSERT_EQ(grouped.primary_key_entries.size(), kNumRows) << name;
            for (size_t i = 0; i < kNumRows; ++i) {
                const size_t row = with_cluster_key ? kNumRows - 1 - i : i;
                EXPECT_EQ(static_cast<uint8_t>(grouped.primary_key_entries[i][5]),
                          seq_is_null(row) ? KeyConsts::KEY_NULL_FIRST_MARKER
                                           : KeyConsts::KEY_NORMAL_MARKER)
                        << name << " entry " << i;
            }
        }
        if (with_cluster_key) {
            // The keys run kNumRows..1 down the block, so the i-th smallest key
            // sits in row kNumRows-1-i: every entry must point back at its row.
            ASSERT_EQ(grouped.primary_key_entries.size(), kNumRows) << name;
            for (size_t i = 0; i < kNumRows; ++i) {
                EXPECT_EQ(rowid_of(grouped.primary_key_entries[i]), kNumRows - 1 - i)
                        << name << " entry " << i;
            }
        }
    }

private:
};

TEST_F(VerticalSegmentWriterWritePathsTest, DupKeysColumnGroupsMatchWholeSchema) {
    expect_both_shapes_agree(DUP_KEYS, /*mow=*/false, /*with_cluster_key=*/false, "dup");
}

// Every append after the first hands the writer a row_pos past zero: the short keys
// must come from the rows from row_pos on, not from the start of the block.
TEST_F(VerticalSegmentWriterWritePathsTest, DupKeysSeveralAppendsMatchWholeSchema) {
    expect_both_shapes_agree(DUP_KEYS, /*mow=*/false, /*with_cluster_key=*/false, "dup_appends",
                             /*append_batches=*/3);
}

// From the second append on, each ARRAY, MAP and STRUCT writer gets a row_pos past zero and
// child writers already holding the earlier rows' elements: the offsets, the elements, the
// padded CHAR items and the null bits must carry on from them.
TEST_F(VerticalSegmentWriterWritePathsTest, ComplexColumnsSeveralAppendsMatchWholeSchema) {
    expect_both_shapes_agree(DUP_KEYS, /*mow=*/false, /*with_cluster_key=*/false, "complex_appends",
                             /*append_batches=*/3, /*with_seq=*/false,
                             /*with_complex=*/true);
}

TEST_F(VerticalSegmentWriterWritePathsTest, AggKeysSeveralAppendsMatchWholeSchema) {
    expect_both_shapes_agree(AGG_KEYS, /*mow=*/false, /*with_cluster_key=*/false, "agg_appends",
                             /*append_batches=*/3);
}

TEST_F(VerticalSegmentWriterWritePathsTest, MowColumnGroupsMatchWholeSchema) {
    expect_both_shapes_agree(UNIQUE_KEYS, /*mow=*/true, /*with_cluster_key=*/false, "mow");
}

// The cluster key case buffers its primary keys and sorts them when the key
// group finalizes, so the index pages land wherever that sort runs; the page
// size is turned down so that really is several pages.
TEST_F(VerticalSegmentWriterWritePathsTest, MowWithClusterKeyColumnGroupsMatchWholeSchema) {
    shrink_primary_key_index_pages();
    expect_both_shapes_agree(UNIQUE_KEYS, /*mow=*/true, /*with_cluster_key=*/true,
                             "mow_cluster_key");
}

// Compaction feeds a group one block at a time. Every primary key carries the
// row id of its row, which must keep counting across those calls.
TEST_F(VerticalSegmentWriterWritePathsTest, MowWithClusterKeySeveralAppendsMatchWholeSchema) {
    shrink_primary_key_index_pages();
    expect_both_shapes_agree(UNIQUE_KEYS, /*mow=*/true, /*with_cluster_key=*/true,
                             "mow_cluster_key_appends", /*append_batches=*/3);
}

// Every append after the first hands the writer a row_pos past zero: the keys
// must come from the rows from row_pos on, not from the start of the block.
TEST_F(VerticalSegmentWriterWritePathsTest, MowSeveralAppendsMatchWholeSchema) {
    expect_both_shapes_agree(UNIQUE_KEYS, /*mow=*/true, /*with_cluster_key=*/false, "mow_appends",
                             /*append_batches=*/3);
}

// The key group holds the sequence column right after the key column, not where
// the schema has it; every primary key index entry carries its value as the
// suffix, a NULL one included.
TEST_F(VerticalSegmentWriterWritePathsTest, MowWithSequenceColumnGroupsMatchWholeSchema) {
    expect_both_shapes_agree(UNIQUE_KEYS, /*mow=*/true, /*with_cluster_key=*/false, "mow_seq",
                             /*append_batches=*/3, /*with_seq=*/true);
}

// With cluster keys each primary key index entry carries the sequence value and
// then the row id.
TEST_F(VerticalSegmentWriterWritePathsTest,
       MowWithClusterKeyAndSequenceColumnGroupsMatchWholeSchema) {
    shrink_primary_key_index_pages();
    expect_both_shapes_agree(UNIQUE_KEYS, /*mow=*/true, /*with_cluster_key=*/true,
                             "mow_cluster_key_seq", /*append_batches=*/3, /*with_seq=*/true);
}

// The primary key index really does span several data pages at this row count,
// so the tests above cover a segment whose index is written page by page.
TEST_F(VerticalSegmentWriterWritePathsTest, ClusterKeyPrimaryKeyIndexSpansSeveralDataPages) {
    shrink_primary_key_index_pages();
    auto schema = create_schema(UNIQUE_KEYS, /*with_cluster_key=*/true);
    Block block = create_block(schema, /*sorted_by_value=*/true);
    WrittenSegment whole;
    ASSERT_NO_FATAL_FAILURE(write_whole_block(schema, block, /*mow=*/true, "page_span", &whole));
    EXPECT_GT(whole.index_size, static_cast<uint64_t>(kPrimaryKeyDataPageSize));
    EXPECT_FALSE(whole.primary_key_index_single_page);
}

// The row store column is generated from whole rows, so write_block pumps it
// from its generator in bounded batches instead of reading it from the block.
TEST_F(VerticalSegmentWriterWritePathsTest, GeneratedColumnIsPumpedByWriteBlock) {
    auto schema = create_schema(DUP_KEYS, /*with_cluster_key=*/false);
    Block block = create_block(schema, /*sorted_by_value=*/false);
    auto holder = make_writer(schema, /*mow=*/false, "generated");
    const uint32_t derived_cid = 2;
    auto generator = std::make_shared<CountingGenerator>();
    holder->writer->set_derived_column({derived_cid, generator});
    ASSERT_TRUE(holder->writer->write_block(&block, 0, block.rows()).ok());
    uint64_t segment_file_size = 0;
    uint64_t index_size = 0;
    ASSERT_TRUE(holder->writer->finalize_columns(&index_size).ok());
    ASSERT_TRUE(holder->writer->finalize_footer(&segment_file_size).ok());
    EXPECT_EQ(holder->writer->row_count(), kNumRows);
    EXPECT_EQ(generator->rows_generated, kNumRows);
    EXPECT_GT(segment_file_size, 0);
}

// A duplicate table without key columns gets no key group from
// vertical_split_columns, so the first value group carries has_key=true --
// matching what the whole-schema init() always did. Both shapes must agree.
TEST_F(VerticalSegmentWriterWritePathsTest, KeylessDupColumnGroupsMatchWholeSchema) {
    auto schema = create_schema(DUP_KEYS, /*with_cluster_key=*/false, /*with_key_column=*/false);
    Block block = create_block(schema, /*sorted_by_value=*/false);
    WrittenSegment grouped;
    WrittenSegment whole;
    ASSERT_NO_FATAL_FAILURE(
            write_by_column_groups(schema, block, /*mow=*/false, "keyless_groups", 1, &grouped));
    ASSERT_NO_FATAL_FAILURE(
            write_whole_block(schema, block, /*mow=*/false, "keyless_whole", &whole));
    EXPECT_EQ(grouped.row_count, kNumRows);
    EXPECT_EQ(whole.row_count, kNumRows);
    EXPECT_EQ(grouped.min_key, whole.min_key);
    EXPECT_EQ(grouped.max_key, whole.max_key);
    EXPECT_EQ(grouped.rows, block.dump_data(0, block.rows()));
    EXPECT_EQ(whole.rows, block.dump_data(0, block.rows()));
}

DORIS_TEST_CONFIG(VerticalSegmentWriterWritePathsTest, DenseNullMapWriterBuffers) {
    config::enable_experimental_dense_nullmap = true;
    config::storage_flood_stage_usage_percent = 90;
    config::storage_flood_stage_left_capacity_bytes = 1LL << 30;
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapWriterBuffers) {
    constexpr size_t page_bytes = 65536;
    constexpr size_t rows = page_bytes / sizeof(int32_t);
    auto make_half_null = [](size_t n) {
        auto values = ColumnInt32::create();
        auto nulls = ColumnUInt8::create();
        values->reserve(n);
        nulls->reserve(n);
        for (size_t i = 0; i < n; ++i) {
            values->insert_value(0);
            nulls->insert_value(static_cast<uint8_t>(i & 1));
        }
        return ColumnNullable::create(std::move(values), std::move(nulls));
    };
    auto schema = create_schema(DUP_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->set_storage_page_size(page_bytes);
    StorageEngine engine({});
    DataDir dir(engine, kSegmentDir);

    // 50%-NULL page 0 seals as dense and stays in dense mode for the open tail page.
    {
        auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
        auto& segment = *holder->writer;
        segment._data_dir = &dir;
        ASSERT_TRUE(segment.init({1}, false).ok());
        auto& column = static_cast<ScalarColumnWriter&>(*segment._column_writers.front());
        ASSERT_NE(column._dense_nulls, nullptr);
        ASSERT_EQ(column.get_column_meta()->encoding(), BIT_SHUFFLE);
        auto half = make_half_null(rows);
        ASSERT_TRUE(column.append(*half, 0, rows).ok());
        const size_t scratch = column._dense_buffer_size();
        ASSERT_GE(scratch, page_bytes + rows);

        // The compressed page fits above the watermark. Its scratch buffers would not.
        const size_t headroom = page_bytes / 2;
        dir.set_capacity_for_test(20ULL << 30, (1ULL << 30) + headroom);
        EXPECT_TRUE(dir.reach_capacity_limit(scratch));
        EXPECT_TRUE(segment._check_column_writer_disk_capacity(0).ok());
        EXPECT_GT(segment.max_row_to_add(1), MAX_SEGMENT_SIZE - headroom);
        const auto sealed = column.estimate_buffer_size();
        EXPECT_LT(sealed, headroom);
        // With one more byte than the available margin, the real check must still fail.
        dir.set_capacity_for_test(20ULL << 30, (1ULL << 30) + sealed - 1);
        EXPECT_FALSE(segment._check_column_writer_disk_capacity(0).ok());

        ASSERT_TRUE(column.append(*half, 0, 100).ok());
        EXPECT_GE(column.estimate_buffer_size(), sealed + 100 * sizeof(int32_t) + BitmapSize(100));
        EXPECT_EQ(column._dense_buffer_size(), scratch);
        ASSERT_TRUE(column.finish().ok());
        ASSERT_TRUE(column.write_data().ok());
        EXPECT_EQ(column._dense_buffer_size(), 0);
        EXPECT_LT(holder->file_writer->bytes_appended(), headroom);
        ASSERT_TRUE(holder->file_writer->close().ok());
    }

    // 100%-NULL page 0 triggers compact fallback for page 1, so trailing NULLs do not reserve
    // dense value slots in estimate_buffer_size().
    {
        auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
        auto& segment = *holder->writer;
        segment._data_dir = &dir;
        ASSERT_TRUE(segment.init({1}, false).ok());
        auto& column = static_cast<ScalarColumnWriter&>(*segment._column_writers.front());
        ASSERT_TRUE(column.append_nulls(rows).ok());
        const auto sealed = column.estimate_buffer_size();
        ASSERT_TRUE(column.append_nulls(100).ok());
        EXPECT_LT(column.estimate_buffer_size(), sealed + 100 * sizeof(int32_t));
        ASSERT_TRUE(column.finish().ok());
        ASSERT_TRUE(column.write_data().ok());
        EXPECT_EQ(column._dense_buffer_size(), 0);
        ASSERT_TRUE(holder->file_writer->close().ok());
    }
}

DORIS_TEST_CONFIG(VerticalSegmentWriterWritePathsTest, DenseNullMapFinalAdmission) {
    config::enable_experimental_dense_nullmap = true;
    config::storage_flood_stage_usage_percent = 90;
    config::storage_flood_stage_left_capacity_bytes = 1LL << 30;
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapFinalAdmission) {
    constexpr size_t page_bytes = 65536;
    constexpr size_t rows = page_bytes / sizeof(int32_t);
    auto schema = create_schema(DUP_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->set_storage_page_size(page_bytes);
    schema->_compression_type = NO_COMPRESSION;
    StorageEngine engine({});
    DataDir dir(engine, kSegmentDir);
    for (bool grouped : {false, true}) {
        for (size_t count : {rows - 1, rows}) {
            for (size_t margin : {size_t(1), page_bytes / 2}) {
                auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
                auto& segment = *holder->writer;
                segment._data_dir = &dir;
                ASSERT_TRUE(segment.init({1}, false).ok());
                auto& column = *segment._column_writers.front();
                ASSERT_TRUE(column.append_nulls(count).ok());
                dir.set_capacity_for_test(20ULL << 30, (1ULL << 30) + margin);
                if (count < rows) {
                    EXPECT_GT(column.estimate_buffer_size(), page_bytes / 2);
                }
                auto st = grouped ? segment._finalize_columns_data()
                                  : segment._check_column_writer_disk_capacity(0);
                if (margin == 1) {
                    EXPECT_TRUE(st.is<ErrorCode::DISK_REACH_CAPACITY_LIMIT>()) << st;
                    EXPECT_EQ(holder->file_writer->bytes_appended(), 0);
                } else {
                    ASSERT_TRUE(st.ok()) << st;
                    if (!grouped) {
                        ASSERT_TRUE(segment._finalize_column_writer_and_update_meta(0).ok());
                    }
                    EXPECT_GT(holder->file_writer->bytes_appended(), 0);
                    EXPECT_LT(holder->file_writer->bytes_appended(), margin);
                }
                ASSERT_TRUE(holder->file_writer->close().ok());
            }
        }
    }
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapSealedCapacity) {
    test::set_config(config::enable_experimental_dense_nullmap, true);
    constexpr size_t page_bytes = 65536;
    constexpr size_t rows = page_bytes / sizeof(int32_t);
    auto half = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
    for (size_t i = 0; i < rows; ++i) {
        assert_cast<ColumnInt32&>(half->get_nested_column()).insert_value(0);
        half->get_null_map_data().push_back(static_cast<uint8_t>(i & 1));
    }
    auto schema = create_schema(DUP_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->set_storage_page_size(page_bytes);
    for (auto codec : {NO_COMPRESSION, LZ4F}) {
        schema->_compression_type = codec;
        auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
        ASSERT_TRUE(holder->writer->init({1}, false).ok());
        auto& column = static_cast<ScalarColumnWriter&>(*holder->writer->_column_writers[0]);
        for (int p = 0; p < 4; ++p) {
            ASSERT_TRUE(column.append(*half, 0, rows).ok());
        }
        ASSERT_EQ(column._pages.size(), 4);
        for (const auto& page : column._pages) {
            ASSERT_FALSE(page->data.empty());
            const auto& values = page->data.front();
            EXPECT_LT(values._capacity, page_bytes / 2);
            if (codec == NO_COMPRESSION) {
                ASSERT_EQ(page->data.size(), 2);
                EXPECT_EQ(values._capacity, values.slice().size);
            }
        }
        ASSERT_TRUE(column.finish().ok());
        ASSERT_TRUE(column.write_data().ok());
        EXPECT_TRUE(column._pages.empty());
        ASSERT_TRUE(holder->file_writer->close().ok());

        // An all-NULL stream of 4*rows collapses into 1 dense page + 1 compact page.
        auto null_holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
        ASSERT_TRUE(null_holder->writer->init({1}, false).ok());
        auto& null_col = static_cast<ScalarColumnWriter&>(*null_holder->writer->_column_writers[0]);
        ASSERT_TRUE(null_col.append_nulls(4 * rows).ok());
        ASSERT_EQ(null_col._pages.size(), 1);
        ASSERT_TRUE(null_col.finish().ok());
        ASSERT_EQ(null_col._pages.size(), 2);
        EXPECT_TRUE(null_col._pages[0]->footer.data_page_footer().is_dense_null());
        EXPECT_FALSE(null_col._pages[1]->footer.data_page_footer().is_dense_null());
        ASSERT_TRUE(null_col.write_data().ok());
        ASSERT_TRUE(null_holder->file_writer->close().ok());
    }
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapPageAccounting) {
    test::set_config(config::enable_experimental_dense_nullmap, true);
    constexpr size_t page_bytes = 4096;
    constexpr size_t rows = page_bytes / sizeof(int32_t);
    auto half = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
    for (size_t i = 0; i < rows; ++i) {
        assert_cast<ColumnInt32&>(half->get_nested_column()).insert_value(0);
        half->get_null_map_data().push_back(static_cast<uint8_t>(i & 1));
    }
    // No zone maps or secondary indexes: after the first full page the scratch
    // stays the same, so only the queue and the new pages can grow.
    auto schema = create_schema(AGG_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->set_storage_page_size(page_bytes);
    schema->_compression_type = NO_COMPRESSION;
    for (bool flush : {false, true}) {
        auto tracker = std::make_shared<MemTracker>("dense-flush");
        SCOPED_CONSUME_MEM_TRACKER(tracker);
        auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
        ASSERT_TRUE(holder->writer->init({1}, false).ok());
        auto& column = static_cast<ScalarColumnWriter&>(*holder->writer->_column_writers[0]);
        const auto& pages = column._pages;
        ASSERT_TRUE(column.append(*half, 0, rows).ok());
        ASSERT_EQ(pages.size(), 1);
        const int64_t before = tracker->consumption();
        const size_t capacity = pages.capacity();
        for (int p = 0; p < 16; ++p) {
            ASSERT_TRUE(column.append(*half, 0, rows).ok());
        }
        ASSERT_EQ(pages.size(), 17);
        size_t bytes = (pages.capacity() - capacity) * sizeof(pages.front());
        for (size_t i = 1; i < pages.size(); ++i) {
            const auto& page = *pages[i];
            bytes += sizeof(page) + sizeof(DataPageFooterPB) +
                     page.data.capacity() * sizeof(OwnedSlice);
            for (const auto& data : page.data) {
                bytes += data._capacity;
            }
        }
        EXPECT_EQ(tracker->consumption() - before, bytes);
        if (flush) {
            ASSERT_TRUE(column.finish().ok());
            ASSERT_TRUE(column.write_data().ok());
            EXPECT_EQ(pages.capacity(), 0);
            // The small ordinal index remains until the index write.
            EXPECT_LT(tracker->consumption(), 17 * sizeof(ScalarColumnWriter::Page));
        }
        ASSERT_TRUE(holder->file_writer->close().ok());
        holder.reset();
        EXPECT_EQ(tracker->consumption(), 0);
    }
}

DORIS_TEST_CONFIG(VerticalSegmentWriterWritePathsTest, DenseNullMapOrdinalAdmission) {
    config::enable_experimental_dense_nullmap = true;
    config::storage_flood_stage_usage_percent = 90;
    config::storage_flood_stage_left_capacity_bytes = 1LL << 30;
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapOrdinalAdmission) {
    auto schema = create_schema(AGG_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->set_storage_page_size(4096);
    schema->_compression_type = NO_COMPRESSION;
    StorageEngine engine({});
    DataDir dir(engine, kSegmentDir);
    for (size_t count : {1024, 32 * 1024 - 1}) {
        auto half = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
        for (size_t i = 0; i < count; ++i) {
            assert_cast<ColumnInt32&>(half->get_nested_column()).insert_value(0);
            half->get_null_map_data().push_back(static_cast<uint8_t>(i & 1));
        }
        auto reference = make_writer(schema, false, UniqueId::gen_uid().to_string());
        ASSERT_TRUE(reference->writer->init({1}, false).ok());
        auto& column = *reference->writer->_column_writers.front();
        ASSERT_TRUE(column.append(*half, 0, count).ok());
        ASSERT_TRUE(column.finish().ok());
        const auto estimate = column.estimate_buffer_size();
        ASSERT_TRUE(column.write_data().ok());
        const auto data = reference->file_writer->bytes_appended();
        ASSERT_TRUE(column.write_ordinal_index().ok());
        const auto total = reference->file_writer->bytes_appended();
        ASSERT_TRUE(reference->file_writer->close().ok());
        if (count == 1024) {
            EXPECT_EQ(total, data); // The single pointer lives in column metadata.
            EXPECT_EQ(estimate, data);
            continue;
        }
        ASSERT_GT(total, data);
        EXPECT_GE(estimate, total);
        for (bool grouped : {false, true}) {
            auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
            auto& segment = *holder->writer;
            segment._data_dir = &dir;
            ASSERT_TRUE(segment.init({1}, false).ok());
            ASSERT_TRUE(segment._column_writers.front()->append(*half, 0, count).ok());
            // All data pages fit but only half of the ordinal page fits.
            dir.set_capacity_for_test(20ULL << 30, (1ULL << 30) + data + (total - data) / 2);
            auto st = grouped ? segment._finalize_columns_data()
                              : segment._check_column_writer_disk_capacity(0);
            EXPECT_TRUE(st.is<ErrorCode::DISK_REACH_CAPACITY_LIMIT>()) << st;
            EXPECT_EQ(holder->file_writer->bytes_appended(), 0);
            ASSERT_TRUE(holder->file_writer->close().ok());
        }
    }
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapStreamAllocationFailure) {
    test::set_config(config::enable_experimental_dense_nullmap, true);
    auto schema = create_schema(AGG_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->_compression_type = NO_COMPRESSION;
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    sync->enable_processing();
    Defer restore {[&] {
        if (!enabled) {
            sync->disable_processing();
        }
    }};
    for (bool throws : {false, true}) {
        SyncPoint::CallbackGuard guard;
        sync->set_call_back(
                "Lz4BlockCompression::acquire",
                [&](auto&& args) {
                    // Force a miss even if another test has already populated the pool.
                    *try_any_cast<bool*>(args[0]) = false;
                    *try_any_cast<decltype(&LZ4_createStream)*>(args[1]) =
                            throws ? +[]() -> LZ4_stream_t* { throw std::bad_alloc(); }
                                   : +[]() -> LZ4_stream_t* { return nullptr; };
                },
                &guard);
        auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
        ASSERT_TRUE(holder->writer->init({1}, false).ok());
        auto& column = static_cast<ScalarColumnWriter&>(*holder->writer->_column_writers[0]);
        ASSERT_TRUE(column.append_nulls(64).ok());
        // This exact status selects the reduced batch budget in estimate_batch_size.
        auto st = column.finish();
        EXPECT_TRUE(st.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << st;
        EXPECT_TRUE(column._pages.empty());
        EXPECT_EQ(holder->file_writer->bytes_appended(), 0);
        ASSERT_TRUE(holder->file_writer->close().ok());
    }
}

static bool dense_enabled(const VerticalSegmentWriter& writer, size_t pos) {
    return static_cast<const ScalarColumnWriter&>(*writer._column_writers[pos])._dense_nulls !=
           nullptr;
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapVisibleSequenceSource) {
    test::set_config(config::enable_experimental_dense_nullmap, true);
    // The visible source of function_column.sequence_col is an ordinary value
    // column on the BE. Only the extra stored arbiter is the sequence column.
    auto schema = create_schema(UNIQUE_KEYS, false, true, true);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->mutable_column(3)._visible = false;
    ASSERT_EQ(schema->sequence_col_idx(), 3);
    auto holder = make_writer(schema, true, UniqueId::gen_uid().to_string());
    ASSERT_TRUE(holder->writer->init({1, 3}, false).ok());
    ASSERT_EQ(holder->writer->_footer.columns_size(), 2);
    EXPECT_TRUE(dense_enabled(*holder->writer, 0));
    EXPECT_FALSE(dense_enabled(*holder->writer, 1));
    EXPECT_EQ(holder->writer->_footer.columns(0).encoding(), BIT_SHUFFLE);
    EXPECT_EQ(holder->writer->_footer.columns(1).encoding(), BIT_SHUFFLE);
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapSequenceMapping) {
    test::set_config(config::enable_experimental_dense_nullmap, true);
    auto schema = create_schema(UNIQUE_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->_seq_col_idx_to_value_cols_idx[1] = {2};
    auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
    ASSERT_TRUE(holder->writer->init({1, 2}, false).ok());
    ASSERT_EQ(holder->writer->_footer.columns_size(), 2);
    EXPECT_FALSE(dense_enabled(*holder->writer, 0));
    EXPECT_TRUE(dense_enabled(*holder->writer, 1));
    EXPECT_EQ(holder->writer->_footer.columns(0).encoding(), BIT_SHUFFLE);
    EXPECT_EQ(holder->writer->_footer.columns(1).encoding(), BIT_SHUFFLE);
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseDictionaryPruning) {
    test::set_config(config::enable_low_cardinality_optimize, true);
    // Two 2042-byte words exactly fill both dictionaries: V2 has a 4-byte
    // trailer and two 4-byte offsets; V3 an 8-byte trailer and two 2-byte lengths.
    const std::string low(2042, 'a');
    const std::string high(2042, 'z');
    struct Case {
        int row;
        const char* word;
        bool at_limit = false;
    };
    for (auto format : {TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                        TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3}) {
        auto schema = create_schema(DUP_KEYS, false);
        schema->append_column(create_child(3, FieldType::OLAP_FIELD_TYPE_VARCHAR, 2048));
        schema->set_storage_format(format);
        schema->set_storage_page_size(4096);
        schema->set_storage_dict_page_size(4096);
        for (bool dense : {false, true}) {
            test::set_config(config::enable_experimental_dense_nullmap, dense);
            // The NULL slot shares a code with a real empty string, even if that
            // string first appears on a later page. Only the latter matches NOT IN.
            // Also keep a match after the skipped code when there is no real ''.
            // At the limit, probe 'm' inside the zone map. A late real '' or a
            // third word must still trigger plain fallback, unlike a NULL slot.
            for (auto [row, word, at_limit] : {Case {-1, ""},
                                               {0, ""},
                                               {2048, ""},
                                               {2047, "z"},
                                               {-1, "", true},
                                               {1600, "", true},
                                               {1600, "m", true}}) {
                SCOPED_TRACE(fmt::format("format={} dense={} row={} word={} limit={}", int(format),
                                         dense, row, word, at_limit));
                MutableBlock input(schema->create_storage_block());
                for (int i = 0; i < 2049; ++i) {
                    for (int cid = 0; cid < 3; ++cid) {
                        input.get_column_by_position(cid)->insert_data(
                                reinterpret_cast<const char*>(&i), sizeof(i));
                    }
                    auto& str = input.get_column_by_position(3);
                    if (i == row) {
                        const StringRef value(word);
                        str->insert_data(value.data, value.size);
                    } else if (i % 3 == 1) {
                        str->insert_default();
                    } else if (at_limit) {
                        const auto& value = i % 3 == 0 ? low : high;
                        str->insert_data(value.data(), value.size());
                    } else {
                        str->insert_data(i % 3 == 0 ? "a" : "b", 1);
                    }
                }
                auto block = input.to_block();
                WrittenSegment written;
                auto name = UniqueId::gen_uid().to_string();
                ASSERT_NO_FATAL_FAILURE(write_whole_block(schema, block, false, name, &written));
                UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
                std::shared_ptr<Segment> segment;
                ASSERT_TRUE(Segment::open(io::global_local_filesystem(),
                                          fmt::format("{}/{}.dat", kSegmentDir, name), kTabletId, 0,
                                          ids.next_id(), schema, io::FileReaderOptions {}, &segment)
                                    .ok());
                std::vector<ColumnMetaPB> metas;
                ASSERT_TRUE(segment->traverse_column_meta_pbs(
                                           [&](const ColumnMetaPB& meta) { metas.push_back(meta); })
                                    .ok());
                ASSERT_EQ(metas.size(), schema->num_columns());
                ASSERT_EQ(metas.back().encoding(), dense ? ADAPTIVE_DENSE_NULLS : DICT_ENCODING);
                OlapReaderStatistics stats;
                StorageReadOptions opts(stats);
                opts.io_ctx.reader_type = ReaderType::READER_QUERY;
                if (at_limit) {
                    opts.column_predicates = {create_comparison_predicate<PredicateType::EQ>(
                            3, "3", std::make_shared<DataTypeString>(),
                            Field::create_field<TYPE_STRING>("m"), false)};
                } else {
                    auto set = build_set<TYPE_STRING>();
                    for (const auto& value : {StringRef("a", 1), StringRef("b", 1)}) {
                        set->insert(&value);
                    }
                    opts.column_predicates = {create_in_list_predicate<PredicateType::NOT_IN_LIST>(
                            3, "3", std::make_shared<DataTypeString>(), set, false)};
                }
                auto predicates = AndBlockColumnPredicate::create_shared();
                predicates->add_column_predicate(
                        SingleColumnBlockPredicate::create_unique(opts.column_predicates.front()));
                opts.col_id_to_predicates.emplace(3, std::move(predicates));
                auto read_schema = std::make_shared<ReadSchema>(schema->columns());
                std::unique_ptr<RowwiseIterator> iterator;
                ASSERT_TRUE(segment->new_iterator(read_schema, opts, &iterator).ok());
                std::vector<int> matches;
                while (true) {
                    auto batch = schema->create_storage_block();
                    auto st = iterator->next_batch(&batch);
                    if (st.is<ErrorCode::END_OF_FILE>()) {
                        break;
                    }
                    ASSERT_TRUE(st.ok()) << st;
                    for (size_t i = 0; i < batch.rows(); ++i) {
                        matches.push_back(
                                static_cast<int>(batch.get_by_position(0).column->get_int(i)));
                    }
                }
                // Predicate iterator initialization probes the last page and caches its encoding.
                std::shared_ptr<ColumnReader> reader;
                ASSERT_TRUE(segment->get_column_reader_for_pruning(schema->column(3), opts, &reader)
                                    .ok());
                using Encoding = ColumnReader::DictEncodingType;
                EXPECT_EQ(reader->get_dict_encoding_type(),
                          at_limit && row != -1 ? Encoding::PARTIAL_DICT_ENCODING
                                                : Encoding::ALL_DICT_ENCODING);
                EXPECT_EQ(stats.segment_dict_filtered, row == -1 ? 1 : 0);
                const bool matched = row != -1 && (!at_limit || word[0] == 'm');
                EXPECT_EQ(matches, matched ? std::vector<int> {row} : std::vector<int>());
            }
        }
    }
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapOptIn) {
    const auto& field = config::Register::_s_field_map->at("enable_experimental_dense_nullmap");
    EXPECT_STREQ("false", field.defval);
    EXPECT_TRUE(field.valmutable);
    for (bool mow : {false, true}) {
        for (auto format : {TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                            TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3}) {
            // In MOW the first value is a cluster key and the sequence column changes
            // position in the vertical key group. In DUP the same value is eligible.
            auto schema = create_schema(mow ? UNIQUE_KEYS : DUP_KEYS, mow, true, mow, !mow);
            schema->set_storage_format(format);
            // Compare the two legacy files byte for byte, without outer LZ4F frame variation.
            schema->_compression_type = NO_COMPRESSION;
            schema->mutable_column(2).set_is_bf_column(true);
            auto big = create_child(8, FieldType::OLAP_FIELD_TYPE_BIGINT, 8);
            schema->append_column(big);
            auto block = create_block(schema, mow);
            auto extra = block.get_by_position(schema->num_columns() - 1).column->assert_mutable();
            for (size_t row = 0; row < kNumRows; ++row) {
                if (row % 2 == 0) {
                    extra->insert_default();
                } else {
                    const int64_t v = static_cast<int64_t>(row) * 1000000000;
                    extra->insert_data(reinterpret_cast<const char*>(&v), sizeof(v));
                }
            }
            block.replace_by_position(schema->num_columns() - 1, std::move(extra));
            for (bool grouped : {false, true}) {
                std::array<WrittenSegment, 3> segments;
                std::array<std::string, 3> names;
                for (size_t i = 0; i < segments.size(); ++i) {
                    test::set_config(config::enable_experimental_dense_nullmap, i == 1);
                    names[i] = UniqueId::gen_uid().to_string();
                    if (grouped) {
                        ASSERT_NO_FATAL_FAILURE(write_by_column_groups(schema, block, mow, names[i],
                                                                       7, &segments[i]));
                    } else {
                        ASSERT_NO_FATAL_FAILURE(
                                write_whole_block(schema, block, mow, names[i], &segments[i]));
                    }
                }
                EXPECT_EQ(segments[0].bytes, segments[2].bytes);
                // The switch is back off: reopen all three files, including the opt-in segment.
                ASSERT_FALSE(config::enable_experimental_dense_nullmap);
                for (size_t i = 0; i < segments.size(); ++i) {
                    WrittenSegment reopened;
                    std::vector<ColumnMetaPB> metas;
                    ASSERT_NO_FATAL_FAILURE(
                            read_back(fmt::format("{}/{}.dat", kSegmentDir, names[i]), schema, mow,
                                      &reopened, &metas));
                    EXPECT_EQ(reopened.rows, block.dump_data(0, block.rows()));
                    EXPECT_EQ(reopened.primary_key_entries, segments[0].primary_key_entries);
                    ASSERT_EQ(reopened.short_key_entries.size(), kNumRows / kRowsPerShortKey);
                    EXPECT_EQ(reopened.short_key_entries, segments[0].short_key_entries);
                    ASSERT_EQ(metas.size(), schema->num_columns());
                    const bool v2 = format == TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2;
                    const EncodingTypePB base_int_enc = v2 ? BIT_SHUFFLE : PLAIN_ENCODING;
                    io::FileReaderSPtr file;
                    ASSERT_TRUE(io::global_local_filesystem()
                                        ->open_file(fmt::format("{}/{}.dat", kSegmentDir, names[i]),
                                                    &file)
                                        .ok());
                    // Check the compatibility marker and the actual page layout independently.
                    auto check_leaf = [&](const ColumnMetaPB& leaf, EncodingTypePB encoding,
                                          bool eligible) {
                        const bool dense = eligible && i == 1;
                        ASSERT_EQ(leaf.encoding(), dense ? ADAPTIVE_DENSE_NULLS : encoding);
                        ASSERT_EQ(leaf.has_value_encoding(), dense);
                        if (dense) {
                            EXPECT_EQ(leaf.value_encoding(), encoding);
                        }
                        std::shared_ptr<ColumnReader> reader;
                        ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), leaf,
                                                         leaf.num_rows(), file, &reader)
                                            .ok());
                        OlapReaderStatistics stats;
                        ColumnIteratorOptions opts;
                        opts.file_reader = file.get();
                        opts.stats = &stats;
                        opts.type = DATA_PAGE;
                        OrdinalPageIndexIterator it;
                        ASSERT_TRUE(reader->seek_at_or_before(0, &it, opts).ok());
                        PageHandle handle;
                        Slice body;
                        PageFooterPB footer;
                        ASSERT_TRUE(
                                reader->read_page(opts, it.page(), &handle, &body, &footer, nullptr)
                                        .ok());
                        EXPECT_EQ(footer.data_page_footer().is_dense_null(), dense);
                    };
                    for (const auto& meta : metas) {
                        const auto uid = meta.unique_id();
                        SCOPED_TRACE(uid);
                        if (uid >= 4 && uid < 8) {
                            // ARRAY<INT>, MAP<INT, INT>, STRUCT<CHAR, INT>, ARRAY<CHAR>
                            const int fields = (uid == 5 || uid == 6) ? 2 : 1;
                            ASSERT_GE(meta.children_columns_size(), fields);
                            for (int c = 0; c < fields; ++c) {
                                bool is_char = (uid == 6 || uid == 7) && c == 0;
                                check_leaf(meta.children_columns(c),
                                           is_char ? DICT_ENCODING : base_int_enc, !is_char);
                            }
                            continue;
                        }
                        check_leaf(meta, base_int_enc, uid == 2 || uid == 8 || (uid == 1 && !mow));
                        if (uid == 8 || uid == 2) {
                            EXPECT_EQ(meta.raw_data_bytes(), kNumRows * 4);
                        }
                    }
                }
            }
        }
    }
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapOptInExcludesOtherValues) {
    test::set_config(config::enable_experimental_dense_nullmap, true);
    auto schema = create_schema(DUP_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->mutable_column(0).set_is_nullable(true);  // key: excluded
    schema->mutable_column(1)._visible = false;       // hidden: excluded
    schema->mutable_column(2).set_is_nullable(false); // non-nullable: excluded
    // Eligible scalar value columns of diverse types and value encodings:
    schema->append_column(create_child(3, FieldType::OLAP_FIELD_TYPE_SMALLINT, 2));
    schema->append_column(create_child(4, FieldType::OLAP_FIELD_TYPE_BOOL, 1));
    schema->append_column(create_child(5, FieldType::OLAP_FIELD_TYPE_VARCHAR, 32));
    // Object / aggregate types: excluded.
    schema->append_column(create_child(6, FieldType::OLAP_FIELD_TYPE_BITMAP, 16));
    schema->append_column(create_child(7, FieldType::OLAP_FIELD_TYPE_HLL, 16));
    schema->append_column(create_child(8, FieldType::OLAP_FIELD_TYPE_QUANTILE_STATE, 16));
    schema->append_column(create_child(9, FieldType::OLAP_FIELD_TYPE_CHAR, 4));
    auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
    ASSERT_TRUE(holder->writer->init({0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, true).ok());
    ASSERT_EQ(holder->writer->_footer.columns_size(), 10);
    EXPECT_EQ(holder->writer->_footer.columns(0).encoding(), BIT_SHUFFLE);
    EXPECT_EQ(holder->writer->_footer.columns(1).encoding(), BIT_SHUFFLE);
    EXPECT_EQ(holder->writer->_footer.columns(2).encoding(), BIT_SHUFFLE);
    EXPECT_EQ(holder->writer->_footer.columns(3).encoding(), BIT_SHUFFLE);
    EXPECT_EQ(holder->writer->_footer.columns(4).encoding(), RLE);
    EXPECT_EQ(holder->writer->_footer.columns(5).encoding(), DICT_ENCODING);
    EXPECT_EQ(holder->writer->_footer.columns(6).encoding(), PLAIN_ENCODING);
    EXPECT_EQ(holder->writer->_footer.columns(7).encoding(), PLAIN_ENCODING);
    EXPECT_EQ(holder->writer->_footer.columns(8).encoding(), PLAIN_ENCODING);
    EXPECT_EQ(holder->writer->_footer.columns(9).encoding(), DICT_ENCODING);
    for (size_t pos = 0; pos < 10; ++pos) {
        EXPECT_EQ(dense_enabled(*holder->writer, pos), pos >= 3 && pos <= 5) << pos;
    }
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapConfigSnapshotConsistentAcrossGroups) {
    test::expect_config_change(config::enable_experimental_dense_nullmap);
    auto schema = create_schema(DUP_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);

    // Snapshot taken at writer construction must hold across vertical column groups even if the
    // live BE config flips between init() calls.
    ASSERT_TRUE(config::set_config("enable_experimental_dense_nullmap", "true").ok());
    auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
    ASSERT_TRUE(config::set_config("enable_experimental_dense_nullmap", "false").ok());
    ASSERT_TRUE(holder->writer->init({0, 1}, true).ok());
    EXPECT_FALSE(dense_enabled(*holder->writer, 0));
    EXPECT_TRUE(dense_enabled(*holder->writer, 1));
    holder->writer->clear();
    ASSERT_TRUE(holder->writer->init({2}, false).ok());
    ASSERT_EQ(holder->writer->_footer.columns_size(), 3);
    EXPECT_EQ(holder->writer->_footer.columns(0).encoding(), BIT_SHUFFLE);
    EXPECT_TRUE(dense_enabled(*holder->writer, 0));

    // Concurrent config::set_config updates must not race with writer construction and every
    // segment writer must give all its eligible columns a consistent write policy.
    std::atomic<bool> stop {false};
    std::thread toggler([&] {
        bool v = false;
        while (!stop.load(std::memory_order_relaxed)) {
            v = !v;
            auto st = config::set_config("enable_experimental_dense_nullmap", v ? "true" : "false");
            EXPECT_TRUE(st.ok()) << st;
        }
    });
    Defer join_toggler([&] {
        stop.store(true, std::memory_order_relaxed);
        if (toggler.joinable()) {
            toggler.join();
        }
    });
    for (int iter = 0; iter < 64; ++iter) {
        auto w = make_writer(schema, false, UniqueId::gen_uid().to_string());
        ASSERT_TRUE(w->writer->init({0, 1}, true).ok());
        const bool first_group = dense_enabled(*w->writer, 1);
        w->writer->clear();
        ASSERT_TRUE(w->writer->init({2}, false).ok());
        ASSERT_EQ(w->writer->_footer.columns_size(), 3);
        EXPECT_EQ(first_group, dense_enabled(*w->writer, 0));
    }
}

DORIS_TEST_CONFIG(VerticalSegmentWriterWritePathsTest, DenseNullMapDictFinalAdmission) {
    config::enable_experimental_dense_nullmap = true;
    config::storage_flood_stage_usage_percent = 90;
    config::storage_flood_stage_left_capacity_bytes = 1LL << 30;
}

TEST_F(VerticalSegmentWriterWritePathsTest, DenseNullMapDictFinalAdmission) {
    // A nullable VARCHAR column with 8,000 unique 4-byte strings produces ~32 KiB of raw string
    // bytes + ~32 KiB of V1 dictionary offsets (~64 KiB dictionary page) alongside a small codeword
    // data page. Final disk admission seals the data page first, yet must still count the full
    // pending dictionary page (including offsets) on both admission paths.
    constexpr size_t kUniqueStrings = 8000;
    constexpr size_t kRows = kUniqueStrings + 2000;
    auto col_data = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    auto& strings = assert_cast<ColumnString&>(col_data->get_nested_column());
    auto& nulls = col_data->get_null_map_data();
    nulls.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
        if (i < kUniqueStrings) {
            char buf[4];
            buf[0] = static_cast<char>('a' + (i % 26));
            buf[1] = static_cast<char>('a' + ((i / 26) % 26));
            buf[2] = static_cast<char>('a' + ((i / (26 * 26)) % 26));
            buf[3] = static_cast<char>('0' + ((i / (26 * 26 * 26)) % 10));
            strings.insert_data(buf, sizeof(buf));
            nulls.push_back(0);
        } else {
            strings.insert_default();
            nulls.push_back(1);
        }
    }

    auto schema = create_schema(DUP_KEYS, false);
    schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
    schema->set_storage_page_size(65536);
    schema->_compression_type = NO_COMPRESSION;
    schema->append_column(create_child(3, FieldType::OLAP_FIELD_TYPE_VARCHAR, 64));

    StorageEngine engine({});
    DataDir dir(engine, kSegmentDir);
    for (bool grouped : {false, true}) {
        // First measure actual bytes written with generous headroom to verify estimate >= actual.
        size_t actual_written = 0;
        {
            auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
            auto& segment = *holder->writer;
            segment._data_dir = &dir;
            ASSERT_TRUE(segment.init({3}, false).ok());
            auto& column = static_cast<ScalarColumnWriter&>(*segment._column_writers.front());
            ASSERT_NE(column._dense_nulls, nullptr);
            ASSERT_EQ(column.get_column_meta()->encoding(), DICT_ENCODING);
            ASSERT_TRUE(column.append(*col_data, 0, kRows).ok());
            ASSERT_TRUE(column.seal_dense_pages().ok());
            const auto est_after_seal = column.estimate_buffer_size();
            EXPECT_GT(est_after_seal, 64 * 1024);

            dir.set_capacity_for_test(20ULL << 30, (1ULL << 30) + est_after_seal + 4096);
            if (grouped) {
                ASSERT_TRUE(segment._finalize_columns_data().ok());
            } else {
                ASSERT_TRUE(segment._check_column_writer_disk_capacity(0).ok());
                ASSERT_TRUE(segment._finalize_column_writer_and_update_meta(0).ok());
            }
            actual_written = holder->file_writer->bytes_appended();
            EXPECT_GT(actual_written, 64 * 1024);
            EXPECT_GE(est_after_seal, actual_written);
            ASSERT_TRUE(holder->file_writer->close().ok());
        }

        // With 48 KiB headroom (above the codeword page AND above raw _arena string bytes, but
        // below the full ~64 KiB+ dictionary page with offsets), both admission paths must reject
        // before writing any bytes.
        {
            auto holder = make_writer(schema, false, UniqueId::gen_uid().to_string());
            auto& segment = *holder->writer;
            segment._data_dir = &dir;
            ASSERT_TRUE(segment.init({3}, false).ok());
            auto& column = *segment._column_writers.front();
            ASSERT_TRUE(column.append(*col_data, 0, kRows).ok());
            dir.set_capacity_for_test(20ULL << 30, (1ULL << 30) + 48 * 1024);
            auto st = grouped ? segment._finalize_columns_data()
                              : segment._check_column_writer_disk_capacity(0);
            EXPECT_TRUE(st.is<ErrorCode::DISK_REACH_CAPACITY_LIMIT>()) << st;
            EXPECT_EQ(holder->file_writer->bytes_appended(), 0);
            ASSERT_TRUE(holder->file_writer->close().ok());
        }
    }
}

} // namespace doris::segment_v2
