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

#include "storage/index/inverted/clucene/inverted_index_writer.h"

#include <CLucene.h>
#include <CLucene/config/repl_wchar.h>
#include <CLucene/index/IndexReader.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "core/value/timestamp_ns_value.h"
#include "io/fs/local_file_system.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "runtime/runtime_state.h"
#include "storage/index/clucene_terms.h"
#include "storage/index/index_compound_reader.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_fs_directory.h"
#include "storage/index/inverted/analysis/analyzer/analyzer.h"
#include "storage/index/inverted/analysis/analyzer/custom_analyzer.h"
#include "storage/index/inverted/clucene/clucene_index_reader.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/index/inverted/snii/query/bm25_scorer.h"
#include "storage/index/inverted/snii/snii_index_writer.h"
#include "storage/index/inverted/snii/snii_query_oracle.h"
#include "storage/index/inverted/snii/stats/snii_stats_provider.h"
#include "storage/segment/array_index_input_helper.h"
#include "storage/segment/column_writer.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/types.h"
#include "testutil/test_config.h"
#include "testutil/tmp_file_dirs_util.h"
#include "util/defer_op.h"
#include "util/faststring.h"
#include "util/json/path_in_data.h"
#include "util/slice.h"
#include "util/uid_util.h"

using namespace lucene::index;
using doris::segment_v2::IndexFileWriter;

namespace doris::segment_v2 {

// Define InvertedIndexDirectoryMap
using InvertedIndexDirectoryMap =
        std::map<std::pair<int64_t, std::string>, std::shared_ptr<lucene::store::Directory>>;

class GappedTokenStream final : public lucene::analysis::TokenStream {
public:
    lucene::analysis::Token* next(lucene::analysis::Token* token) override {
        if (_emitted) {
            return nullptr;
        }
        _emitted = true;
        token->clear();
        token->setTextNoCopy(_term.data(), static_cast<int32_t>(_term.size()));
        token->setPositionIncrement(2);
        return token;
    }

    void close() override {}
    void reset() override { _emitted = false; }

private:
    std::string _term = "gapped";
    bool _emitted = false;
};

class GappedTokenAnalyzer final : public lucene::analysis::Analyzer {
public:
    bool isSDocOpt() override { return true; }

    lucene::analysis::TokenStream* tokenStream(const TCHAR*, lucene::util::Reader*) override {
        return new GappedTokenStream();
    }

    lucene::analysis::TokenStream* reusableTokenStream(const TCHAR*,
                                                       lucene::util::Reader*) override {
        _reusable = std::make_unique<GappedTokenStream>();
        return _reusable.get();
    }

    lucene::analysis::TokenStream* tokenStream(const TCHAR*,
                                               const inverted_index::ReaderPtr&) override {
        return new GappedTokenStream();
    }

    lucene::analysis::TokenStream* reusableTokenStream(const TCHAR*,
                                                       const inverted_index::ReaderPtr&) override {
        _reusable = std::make_unique<GappedTokenStream>();
        return _reusable.get();
    }

private:
    std::unique_ptr<GappedTokenStream> _reusable;
};

class ImmediateFailureAnalyzer final : public lucene::analysis::Analyzer {
public:
    bool isSDocOpt() override { return true; }

    lucene::analysis::TokenStream* tokenStream(const TCHAR*, lucene::util::Reader*) override {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "forced analyzer construction failure");
    }

    lucene::analysis::TokenStream* reusableTokenStream(const TCHAR*,
                                                       lucene::util::Reader*) override {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "forced analyzer construction failure");
    }

    lucene::analysis::TokenStream* tokenStream(const TCHAR*,
                                               const inverted_index::ReaderPtr&) override {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "forced analyzer construction failure");
    }

    lucene::analysis::TokenStream* reusableTokenStream(const TCHAR*,
                                                       const inverted_index::ReaderPtr&) override {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "forced analyzer construction failure");
    }
};

class InvertedIndexWriterTest : public testing::Test {
    // Puts back the TmpFileDirs that SetUp replaces; first member, so destroyed last.
    test::ScopedTmpFileDirs _tmp_file_dirs_scope;

    using ExpectedDocMap = std::map<std::string, std::vector<int>>;

public:
    const std::string kTestDir = "./ut_dir/inverted_index_writer_test";

    void check_terms_stats(std::string index_prefix, ExpectedDocMap* expected,
                           std::vector<int> expected_null_bitmap = {},
                           InvertedIndexStorageFormatPB format = InvertedIndexStorageFormatPB::V1,
                           const TabletIndex* index_meta = nullptr) {
        std::string file_str;
        if (format == InvertedIndexStorageFormatPB::V1) {
            file_str = InvertedIndexDescriptor::get_index_file_path_v1(index_prefix,
                                                                       index_meta->index_id(), "");
        } else if (format == InvertedIndexStorageFormatPB::V2) {
            file_str = InvertedIndexDescriptor::get_index_file_path_v2(index_prefix);
        }
        std::unique_ptr<IndexFileReader> reader = std::make_unique<IndexFileReader>(
                io::global_local_filesystem(), index_prefix, format);
        auto st = reader->init();
        EXPECT_EQ(st, Status::OK());
        auto result = reader->open(index_meta);
        EXPECT_TRUE(result.has_value()) << "Failed to open compound reader" << result.error();
        auto compound_reader = std::move(result.value());
        try {
            CLuceneError err;
            CL_NS(store)::IndexInput* index_input = nullptr;
            auto ok = DorisFSDirectory::FSIndexInput::open(
                    io::global_local_filesystem(), file_str.c_str(), index_input, err, 4096);
            if (!ok) {
                throw err;
            }

            std::shared_ptr<roaring::Roaring> null_bitmap = std::make_shared<roaring::Roaring>();
            const char* null_bitmap_file_name =
                    InvertedIndexDescriptor::get_temporary_null_bitmap_file_name();
            if (compound_reader->fileExists(null_bitmap_file_name)) {
                std::unique_ptr<lucene::store::IndexInput> null_bitmap_in;
                assert(compound_reader->openInput(null_bitmap_file_name, null_bitmap_in, err,
                                                  4096));
                size_t null_bitmap_size = null_bitmap_in->length();
                doris::faststring buf;
                buf.resize(null_bitmap_size);
                null_bitmap_in->readBytes(reinterpret_cast<uint8_t*>(buf.data()), null_bitmap_size);
                *null_bitmap = roaring::Roaring::read(reinterpret_cast<char*>(buf.data()), false);
                EXPECT_TRUE(expected_null_bitmap.size() == null_bitmap->cardinality());
                for (int i : expected_null_bitmap) {
                    EXPECT_TRUE(null_bitmap->contains(i));
                }
            }
            index_input->close();
            _CLLDELETE(index_input);
        } catch (const CLuceneError& e) {
            EXPECT_TRUE(false) << "CLuceneError: " << e.what();
        }

        std::cout << "Term statistics for " << file_str << std::endl;
        std::cout << "==================================" << std::endl;
        lucene::store::Directory* dir = compound_reader.get();

        lucene::index::IndexReader* r = lucene::index::IndexReader::open(dir);

        printf("Max Docs: %d\n", r->maxDoc());
        printf("Num Docs: %d\n", r->numDocs());

        TermEnum* te = r->terms();
        int32_t nterms;
        for (nterms = 0; te->next(); nterms++) {
            /* empty */
            std::string token =
                    lucene_wcstoutf8string(te->term(false)->text(), te->term(false)->textLength());

            printf("Term: %s ", token.c_str());
            if (expected) {
                auto it = expected->find(token);
                if (it != expected->end()) {
                    TermDocs* td = r->termDocs(te->term(false));
                    std::vector<int> actual_docs;
                    while (td->next()) {
                        actual_docs.push_back(td->doc());
                    }
                    td->close();
                    _CLLDELETE(td);
                    EXPECT_EQ(actual_docs, it->second) << "Term: " << token;
                }
            }
            printf("Freq: %d\n", te->docFreq());
        }
        printf("Term count: %d\n\n", nterms);

        te->close();
        _CLLDELETE(te);
        r->close();
        _CLLDELETE(r);
    }

    template <PrimitiveType primitive_type, typename StorageType>
    Field create_bkd_query_field(StorageType value) {
        if constexpr (primitive_type == TYPE_TIMESTAMP_NS) {
            return Field::create_field<primitive_type>(TimeStampNsValue(value));
        } else {
            return Field::create_field<primitive_type>(value);
        }
    }

    template <PrimitiveType primitive_type, typename StorageType>
    void check_bkd_index(std::string index_prefix, const TabletIndex* index_meta,
                         const std::string& column_name, const std::vector<StorageType>& values,
                         const std::vector<int>& doc_ids, StorageType range_value) {
        OlapReaderStatistics stats;
        RuntimeState runtime_state;
        TQueryOptions query_options;
        query_options.enable_inverted_index_searcher_cache = false;
        runtime_state.set_query_options(query_options);
        // Create a BkdIndexReader to verify the index
        auto reader = std::make_shared<IndexFileReader>(io::global_local_filesystem(), index_prefix,
                                                        InvertedIndexStorageFormatPB::V2);
        auto st = reader->init();
        EXPECT_EQ(st, Status::OK());
        auto result = reader->open(index_meta);
        EXPECT_TRUE(result.has_value()) << "Failed to open compound reader" << result.error();

        auto bkd_reader = doris::segment_v2::BkdIndexReader::create_shared(index_meta, reader);
        EXPECT_NE(bkd_reader, nullptr);

        // Test EQUAL query for each value
        for (size_t i = 0; i < values.size(); i++) {
            std::shared_ptr<roaring::Roaring> bitmap = std::make_shared<roaring::Roaring>();
            auto context = std::make_shared<segment_v2::IndexQueryContext>();
            context->stats = &stats;
            context->runtime_state = &runtime_state;

            Field qp = create_bkd_query_field<primitive_type>(values[i]);
            auto status = bkd_reader->query(context, column_name, qp,
                                            doris::segment_v2::InvertedIndexQueryType::EQUAL_QUERY,
                                            bitmap);
            EXPECT_TRUE(status.ok()) << status;

            // Verify the result contains the expected document ID
            EXPECT_TRUE(bitmap->contains(doc_ids[i]))
                    << "Value " << values[i] << " should match document " << doc_ids[i];

            // For duplicate values, verify all matching documents are found
            for (size_t j = 0; j < values.size(); j++) {
                if (values[j] == values[i]) {
                    EXPECT_TRUE(bitmap->contains(doc_ids[j]))
                            << "Value " << values[i] << " should match document " << doc_ids[j];
                }
            }
        }

        // Test range queries
        // Test LESS_THAN query
        std::shared_ptr<roaring::Roaring> less_than_bitmap = std::make_shared<roaring::Roaring>();
        auto context = std::make_shared<segment_v2::IndexQueryContext>();
        context->stats = &stats;
        context->runtime_state = &runtime_state;

        Field test_qp = create_bkd_query_field<primitive_type>(range_value);
        auto status = bkd_reader->query(context, column_name, test_qp,
                                        doris::segment_v2::InvertedIndexQueryType::LESS_THAN_QUERY,
                                        less_than_bitmap);
        EXPECT_TRUE(status.ok()) << status;

        // Verify documents with values less than test_value are in the result
        for (size_t i = 0; i < values.size(); i++) {
            if (values[i] < range_value) {
                EXPECT_TRUE(less_than_bitmap->contains(doc_ids[i]))
                        << "Value " << values[i] << " should be less than " << range_value;
            } else {
                EXPECT_FALSE(less_than_bitmap->contains(doc_ids[i]))
                        << "Value " << values[i] << " should not be less than " << range_value;
            }
        }

        // Test GREATER_THAN query
        std::shared_ptr<roaring::Roaring> greater_than_bitmap =
                std::make_shared<roaring::Roaring>();
        status = bkd_reader->query(context, column_name, test_qp,
                                   doris::segment_v2::InvertedIndexQueryType::GREATER_THAN_QUERY,
                                   greater_than_bitmap);
        EXPECT_TRUE(status.ok()) << status;

        // Verify documents with values greater than test_value are in the result
        for (size_t i = 0; i < values.size(); i++) {
            if (values[i] > range_value) {
                EXPECT_TRUE(greater_than_bitmap->contains(doc_ids[i]))
                        << "Value " << values[i] << " should be greater than " << range_value;
            } else {
                EXPECT_FALSE(greater_than_bitmap->contains(doc_ids[i]))
                        << "Value " << values[i] << " should not be greater than " << range_value;
            }
        }
    }

    void check_bkd_null_bitmap(const std::string& index_prefix, const TabletIndex* index_meta,
                               const std::vector<int>& null_doc_ids) {
        OlapReaderStatistics stats;
        RuntimeState runtime_state;
        auto reader = std::make_shared<IndexFileReader>(io::global_local_filesystem(), index_prefix,
                                                        InvertedIndexStorageFormatPB::V2);
        ASSERT_TRUE(reader->init().ok());
        auto bkd_reader = BkdIndexReader::create_shared(index_meta, reader);
        ASSERT_NE(bkd_reader, nullptr);

        auto context = std::make_shared<IndexQueryContext>();
        context->stats = &stats;
        context->runtime_state = &runtime_state;
        InvertedIndexQueryCacheHandle cache_handle;
        ASSERT_TRUE(bkd_reader->read_null_bitmap(context, &cache_handle).ok());

        const auto null_bitmap = cache_handle.get_bitmap();
        ASSERT_NE(null_bitmap, nullptr);
        EXPECT_EQ(null_bitmap->cardinality(), null_doc_ids.size());
        for (const auto doc_id : null_doc_ids) {
            EXPECT_TRUE(null_bitmap->contains(doc_id))
                    << "Document " << doc_id << " should be NULL";
        }
    }

    void SetUp() override {
        auto st = io::global_local_filesystem()->delete_directory(kTestDir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(kTestDir);
        ASSERT_TRUE(st.ok()) << st;
        std::vector<StorePath> paths;
        paths.emplace_back(kTestDir, 1024);
        auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
        st = tmp_file_dirs->init();
        if (!st.ok()) {
            std::cout << "init tmp file dirs error:" << st.to_string() << std::endl;
            return;
        }
        _tmp_file_dirs_scope.install(std::move(tmp_file_dirs));

        // use memory limit
        int64_t inverted_index_cache_limit = 1024 * 1024 * 1024;
        _inverted_index_searcher_cache = std::unique_ptr<segment_v2::InvertedIndexSearcherCache>(
                InvertedIndexSearcherCache::create_global_instance(inverted_index_cache_limit, 1));
        _inverted_index_query_cache = std::unique_ptr<segment_v2::InvertedIndexQueryCache>(
                InvertedIndexQueryCache::create_global_cache(inverted_index_cache_limit, 1));

        auto* exec_env = ExecEnv::GetInstance();
        exec_env->set_inverted_index_searcher_cache(_inverted_index_searcher_cache.get());
        exec_env->set_inverted_index_query_cache(_inverted_index_query_cache.get());
    }

    void TearDown() override {
        // Later tests can look up both caches through ExecEnv. Restore the
        // previous pointers before this fixture frees the installed caches.
        auto* exec_env = ExecEnv::GetInstance();
        exec_env->set_inverted_index_query_cache(_previous_query_cache);
        exec_env->set_inverted_index_searcher_cache(_previous_searcher_cache);
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
    }

    TabletSchemaSPtr create_schema(KeysType keys_type = DUP_KEYS) {
        TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(keys_type);
        tablet_schema_pb.set_num_short_key_columns(1);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(4);

        tablet_schema->init_from_pb(tablet_schema_pb);

        // Add key column (INT)
        TabletColumn column_1;
        column_1.set_name("c1");
        column_1.set_type(FieldType::OLAP_FIELD_TYPE_INT);
        column_1.set_length(4);
        column_1.set_index_length(4);
        column_1.set_is_key(true);
        column_1.set_is_nullable(true);
        tablet_schema->append_column(column_1);

        // Add value column (VARCHAR)
        TabletColumn column_2;
        column_2.set_name("c2");
        column_2.set_type(FieldType::OLAP_FIELD_TYPE_VARCHAR);
        column_2.set_length(65535);
        column_2.set_is_key(false);
        column_2.set_is_nullable(false);
        tablet_schema->append_column(column_2);

        return tablet_schema;
    }

    std::string local_segment_path(std::string base, std::string_view rowset_id, int64_t seg_id) {
        return fmt::format("{}/{}_{}.dat", base, rowset_id, seg_id);
    }

    template <typename FeedValues>
    void write_snii_keyword_index(
            const TabletColumn& column, std::string_view rowset_id, uint32_t ignore_above,
            FeedValues&& feed_values, std::unique_ptr<IndexFileReader>* file_reader,
            std::unique_ptr<snii::reader::LogicalIndexReader>* logical_reader) {
        TabletIndexPB index_pb;
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.set_index_id(1);
        index_pb.set_index_name("idx_keyword");
        index_pb.add_col_unique_id(column.unique_id());
        index_pb.mutable_properties()->insert({"parser", "none"});
        index_pb.mutable_properties()->insert({"ignore_above", std::to_string(ignore_above)});
        TabletIndex index_meta;
        index_meta.init_from_pb(index_pb);

        const std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
                local_segment_path(kTestDir, rowset_id, 0))};
        const std::string index_path =
                InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);
        io::FileWriterPtr compound_file;
        io::FileWriterOptions opts;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_file(index_path, &compound_file, &opts).ok());
        IndexFileWriter index_file_writer(fs, index_path_prefix, std::string(rowset_id), 0,
                                          InvertedIndexStorageFormatPB::SNII,
                                          std::move(compound_file));

        std::unique_ptr<IndexColumnWriter> writer;
        ASSERT_TRUE(
                IndexColumnWriter::create(&column, &writer, &index_file_writer, &index_meta).ok());
        feed_values(writer.get());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(index_file_writer.begin_close().ok());
        ASSERT_TRUE(index_file_writer.finish_close().ok());

        *file_reader = std::make_unique<IndexFileReader>(fs, index_path_prefix,
                                                         InvertedIndexStorageFormatPB::SNII);
        ASSERT_TRUE((*file_reader)->init().ok());
        auto logical_result = (*file_reader)->open_snii_index(&index_meta);
        ASSERT_TRUE(logical_result.has_value()) << logical_result.error();
        *logical_reader = std::move(logical_result.value());
    }

    // A CLucene keyword index on `column` that ignores values longer than `ignore_above`, in
    // the V2 file format, holding what `write` writes through the index file writer.
    template <typename Write>
    void write_clucene_keyword_index(const TabletColumn& column, std::string_view rowset_id,
                                     uint32_t ignore_above, Write&& write, TabletIndex* index_meta,
                                     std::string* index_path_prefix) {
        TabletIndexPB index_pb;
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.set_index_id(1);
        index_pb.set_index_name("idx_keyword");
        index_pb.add_col_unique_id(column.unique_id());
        index_pb.mutable_properties()->insert({"ignore_above", std::to_string(ignore_above)});
        index_meta->init_from_pb(index_pb);

        *index_path_prefix = InvertedIndexDescriptor::get_index_file_path_prefix(
                local_segment_path(kTestDir, rowset_id, 0));
        const std::string index_path =
                InvertedIndexDescriptor::get_index_file_path_v2(*index_path_prefix);
        io::FileWriterPtr compound_file;
        io::FileWriterOptions opts;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_file(index_path, &compound_file, &opts).ok());
        IndexFileWriter index_file_writer(fs, *index_path_prefix, std::string(rowset_id), 0,
                                          InvertedIndexStorageFormatPB::V2,
                                          std::move(compound_file));
        write(&index_file_writer);
        ASSERT_TRUE(index_file_writer.begin_close().ok());
        ASSERT_TRUE(index_file_writer.finish_close().ok());
    }

    // Writes `batches` of `rows`, each a (row_pos, num_rows) pair, through a column writer of
    // `column` that builds the index `index_meta`, as a segment writer does.
    void write_through_column_writer(const TabletColumn& column, ColumnMetaPB meta,
                                     std::string_view rowset_id, const IColumn& rows,
                                     const std::vector<std::pair<size_t, size_t>>& batches,
                                     IndexFileWriter* index_file_writer,
                                     const TabletIndex* index_meta) {
        io::FileWriterPtr data_file;
        ASSERT_TRUE(io::global_local_filesystem()
                            ->create_file(local_segment_path(kTestDir, rowset_id, 0), &data_file)
                            .ok());
        ColumnWriterOptions opts;
        opts.meta = &meta;
        opts.need_inverted_index = true;
        opts.inverted_indexes = {index_meta};
        opts.index_file_writer = index_file_writer;
        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(ColumnWriter::create(opts, &column, data_file.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        for (const auto& [row_pos, num_rows] : batches) {
            const Status st = writer->append(rows, row_pos, num_rows);
            ASSERT_TRUE(st.ok()) << st;
        }
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_inverted_index().ok());
        ASSERT_TRUE(data_file->close().ok());
    }

    static ColumnMetaPB char_column_meta(int32_t column_id, int32_t length) {
        ColumnMetaPB meta;
        meta.set_column_id(column_id);
        meta.set_unique_id(column_id);
        meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_CHAR));
        meta.set_length(length);
        meta.set_encoding(DICT_ENCODING);
        meta.set_compression(segment_v2::CompressionTypePB::LZ4F);
        meta.set_is_nullable(true);
        return meta;
    }

    // An ARRAY<Nullable(STRING)> column holding `rows`, std::nullopt for a NULL item.
    static MutableColumnPtr string_array_column(
            const std::vector<std::vector<std::optional<std::string>>>& rows) {
        DataTypePtr array_type =
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>()));
        MutableColumnPtr column = array_type->create_column();
        for (const auto& row : rows) {
            Array array;
            for (const auto& item : row) {
                array.push_back(item ? Field::create_field<TYPE_STRING>(*item) : Field());
            }
            column->insert(Field::create_field<TYPE_ARRAY>(array));
        }
        return column;
    }

    // An ARRAY<VARCHAR> column whose items may be NULL.
    static TabletColumn string_array_tablet_column() {
        TabletColumn array_column;
        array_column.set_name("arr_str");
        array_column.set_unique_id(1);
        array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
        array_column.set_is_nullable(false);
        TabletColumn item_column;
        item_column.set_name("item");
        item_column.set_type(FieldType::OLAP_FIELD_TYPE_VARCHAR);
        item_column.set_length(10);
        item_column.set_is_nullable(true);
        array_column.add_sub_column(item_column);
        return array_column;
    }

    // Check if .nrm file exists in the inverted index
    // Norms files store normalization factors for scoring, typically created when field is tokenized
    bool check_norms_file_exists(const std::string& index_prefix, const TabletIndex* index_meta) {
        try {
            std::unique_ptr<IndexFileReader> reader = std::make_unique<IndexFileReader>(
                    io::global_local_filesystem(), index_prefix, InvertedIndexStorageFormatPB::V2);
            auto st = reader->init();
            EXPECT_TRUE(st.ok());
            auto result = reader->open(index_meta);
            EXPECT_TRUE(result.has_value());
            auto compound_reader = std::move(result.value());

            CLuceneError err;
            CL_NS(store)::IndexInput* index_input = nullptr;
            std::string file_str = InvertedIndexDescriptor::get_index_file_path_v2(index_prefix);
            auto ok = DorisFSDirectory::FSIndexInput::open(
                    io::global_local_filesystem(), file_str.c_str(), index_input, err, 4096);
            EXPECT_TRUE(ok);

            // Try to open the index reader to list all files
            lucene::store::Directory* dir = compound_reader.get();
            lucene::index::IndexReader* r = lucene::index::IndexReader::open(dir);

            // Get the list of files in the directory
            std::vector<std::string> files;
            dir->list(&files);
            bool norms_found = false;

            for (const auto& file_name : files) {
                // .nrm files are the norms data files in Lucene
                // They have pattern: _N.nrm where N is a number (field number)
                if (file_name.find(".nrm") != std::string::npos) {
                    norms_found = true;
                }
            }

            r->close();
            _CLLDELETE(r);
            index_input->close();
            _CLLDELETE(index_input);

            return norms_found;
        } catch (const CLuceneError& e) {
            std::cout << "Error checking norms file: " << e.what() << std::endl;
            return false;
        } catch (const std::exception& e) {
            std::cout << "Exception checking norms file: " << e.what() << std::endl;
            return false;
        }
    }

    // Helper method to create an inverted index with tokenization enabled
    void create_tokenized_index(
            std::string_view rowset_id, int seg_id, bool enable_analyzer,
            const std::string& index_suffix = "",
            const std::map<std::string, std::string>& extra_properties = {},
            InvertedIndexStorageFormatPB format = InvertedIndexStorageFormatPB::V2) {
        auto tablet_schema = create_schema();

        // Create index meta with tokenization setting
        auto index_meta_pb = std::make_unique<TabletIndexPB>();
        index_meta_pb->set_index_type(IndexType::INVERTED);
        index_meta_pb->set_index_id(1);
        index_meta_pb->set_index_name("test");
        index_meta_pb->clear_col_unique_id();
        index_meta_pb->add_col_unique_id(1); // c2 column id

        // Add parser type property to control tokenization
        // should_analyzer returns true if:
        // 1. analyzer or normalizer property is not empty, OR
        // 2. parser type is not UNKNOWN and not NONE
        auto* properties = index_meta_pb->mutable_properties();
        if (enable_analyzer) {
            // Enable tokenization by setting parser to standard
            // This will make should_analyzer() return true
            (*properties)["parser"] = "standard";
        }
        for (const auto& [key, value] : extra_properties) {
            (*properties)[key] = value;
        }

        TabletIndex idx_meta;
        idx_meta.init_from_pb(*index_meta_pb.get());
        if (!index_suffix.empty()) {
            idx_meta.set_escaped_escaped_index_suffix_path(index_suffix);
        }

        std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
                local_segment_path(kTestDir, rowset_id, seg_id))};
        std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

        io::FileWriterPtr file_writer;
        io::FileWriterOptions opts;
        auto fs = io::global_local_filesystem();
        Status sts = fs->create_file(index_path, &file_writer, &opts);
        ASSERT_TRUE(sts.ok()) << sts;
        auto index_file_writer =
                std::make_unique<IndexFileWriter>(fs, index_path_prefix, std::string {rowset_id},
                                                  seg_id, format, std::move(file_writer));

        // Get field for column c2
        const TabletColumn& column = tablet_schema->column(1); // c2 is the second column
        ASSERT_NE(&column, nullptr);
        const TabletColumn* field = &(column);
        ASSERT_NE(field, nullptr);

        // Create column writer
        std::unique_ptr<IndexColumnWriter> column_writer;
        auto status = IndexColumnWriter::create(field, &column_writer, index_file_writer.get(),
                                                &idx_meta);
        EXPECT_TRUE(status.ok()) << status;

        // Add some string values
        std::vector<Slice> values = {Slice("hello world"), Slice("testing value"),
                                     Slice("sample data")};

        status = column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                           values.size());
        EXPECT_TRUE(status.ok()) << status;

        // Finish and close
        status = column_writer->finish();
        EXPECT_TRUE(status.ok()) << status;

        status = index_file_writer->begin_close();
        EXPECT_TRUE(status.ok()) << status;
        status = index_file_writer->finish_close();
        EXPECT_TRUE(status.ok()) << status;
    }

    void test_string_write(std::string_view rowset_id, int seg_id) {
        auto tablet_schema = create_schema();

        // Create index meta
        auto index_meta_pb = std::make_unique<TabletIndexPB>();
        index_meta_pb->set_index_type(IndexType::INVERTED);
        index_meta_pb->set_index_id(1);
        index_meta_pb->set_index_name("test");
        index_meta_pb->clear_col_unique_id();
        index_meta_pb->add_col_unique_id(1); // c2 column id

        TabletIndex idx_meta;
        idx_meta.init_from_pb(*index_meta_pb.get());

        std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
                local_segment_path(kTestDir, rowset_id, seg_id))};
        std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

        io::FileWriterPtr file_writer;
        io::FileWriterOptions opts;
        auto fs = io::global_local_filesystem();
        Status sts = fs->create_file(index_path, &file_writer, &opts);
        ASSERT_TRUE(sts.ok()) << sts;
        auto index_file_writer = std::make_unique<IndexFileWriter>(
                fs, index_path_prefix, std::string {rowset_id}, seg_id,
                InvertedIndexStorageFormatPB::V2, std::move(file_writer));

        // Get field for column c2
        const TabletColumn& column = tablet_schema->column(1); // c2 is the second column
        ASSERT_NE(&column, nullptr);
        const TabletColumn* field = &(column);
        ASSERT_NE(field, nullptr);

        // Create column writer
        std::unique_ptr<IndexColumnWriter> column_writer;
        auto status = IndexColumnWriter::create(field, &column_writer, index_file_writer.get(),
                                                &idx_meta);
        EXPECT_TRUE(status.ok()) << status;

        // Add string values
        std::vector<Slice> values = {Slice("apple"), Slice("banana"), Slice("cherry"),
                                     Slice("apple"), // Duplicate to test frequency
                                     Slice("date")};

        status = column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                           values.size());
        EXPECT_TRUE(status.ok()) << status;

        // Finish and close
        status = column_writer->finish();
        EXPECT_TRUE(status.ok()) << status;

        status = index_file_writer->begin_close();
        EXPECT_TRUE(status.ok()) << status;
        status = index_file_writer->finish_close();
        EXPECT_TRUE(status.ok()) << status;

        // Verify the terms stats
        ExpectedDocMap expected {
                {"apple", {0, 3}}, {"banana", {1}}, {"cherry", {2}}, {"date", {4}}};

        check_terms_stats(index_path_prefix, &expected, {}, InvertedIndexStorageFormatPB::V2,
                          &idx_meta);
    }

    void test_nulls_write(std::string_view rowset_id, int seg_id) {
        auto tablet_schema = create_schema();

        // Create index meta
        auto index_meta_pb = std::make_unique<TabletIndexPB>();
        index_meta_pb->set_index_type(IndexType::INVERTED);
        index_meta_pb->set_index_id(1);
        index_meta_pb->set_index_name("test");
        index_meta_pb->clear_col_unique_id();
        index_meta_pb->add_col_unique_id(1); // c2 column id

        TabletIndex idx_meta;
        idx_meta.init_from_pb(*index_meta_pb.get());

        std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
                local_segment_path(kTestDir, rowset_id, seg_id))};
        std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

        io::FileWriterPtr file_writer;
        io::FileWriterOptions opts;
        auto fs = io::global_local_filesystem();
        Status sts = fs->create_file(index_path, &file_writer, &opts);
        ASSERT_TRUE(sts.ok()) << sts;
        auto index_file_writer = std::make_unique<IndexFileWriter>(
                fs, index_path_prefix, std::string {rowset_id}, seg_id,
                InvertedIndexStorageFormatPB::V2, std::move(file_writer));

        // Get field for column c2
        const TabletColumn& column = tablet_schema->column(1); // c2 is the second column
        ASSERT_NE(&column, nullptr);
        const TabletColumn* field = &(column);
        ASSERT_NE(field, nullptr);

        // Create column writer
        std::unique_ptr<IndexColumnWriter> column_writer;
        auto status = IndexColumnWriter::create(field, &column_writer, index_file_writer.get(),
                                                &idx_meta);
        EXPECT_TRUE(status.ok()) << status;

        // Add null values
        status = column_writer->add_nulls(3);
        EXPECT_TRUE(status.ok()) << status;

        // Add some regular values
        std::vector<Slice> values = {Slice("apple"), Slice("banana")};

        status = column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                           values.size());
        EXPECT_TRUE(status.ok()) << status;

        // Add more nulls
        status = column_writer->add_nulls(2);
        EXPECT_TRUE(status.ok()) << status;

        // Finish and close
        status = column_writer->finish();
        EXPECT_TRUE(status.ok()) << status;

        status = index_file_writer->begin_close();
        EXPECT_TRUE(status.ok()) << status;
        status = index_file_writer->finish_close();
        EXPECT_TRUE(status.ok()) << status;

        // Verify the terms stats
        ExpectedDocMap expected {{"apple", {3}}, {"banana", {4}}};

        // Null values should be at positions 0, 1, 2, 5, 6
        std::vector<int> expected_nulls = {0, 1, 2, 5, 6};

        check_terms_stats(index_path_prefix, &expected, expected_nulls,
                          InvertedIndexStorageFormatPB::V2, &idx_meta);
    }

    void test_numeric_write(std::string_view rowset_id, int seg_id) {
        auto tablet_schema = create_schema();

        // Create index meta
        auto index_meta_pb = std::make_unique<TabletIndexPB>();
        index_meta_pb->set_index_type(IndexType::INVERTED);
        index_meta_pb->set_index_id(1);
        index_meta_pb->set_index_name("test");
        index_meta_pb->clear_col_unique_id();
        index_meta_pb->add_col_unique_id(0); // c1 column id

        // Set index properties for BKD index
        auto* properties = index_meta_pb->mutable_properties();
        (*properties)["type"] = "bkd";

        TabletIndex idx_meta;
        idx_meta.init_from_pb(*index_meta_pb.get());

        std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
                local_segment_path(kTestDir, rowset_id, seg_id))};
        std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

        io::FileWriterPtr file_writer;
        io::FileWriterOptions opts;
        auto fs = io::global_local_filesystem();
        Status sts = fs->create_file(index_path, &file_writer, &opts);
        ASSERT_TRUE(sts.ok()) << sts;
        auto index_file_writer = std::make_unique<IndexFileWriter>(
                fs, index_path_prefix, std::string {rowset_id}, seg_id,
                InvertedIndexStorageFormatPB::V2, std::move(file_writer));

        // Get field for column c1
        const TabletColumn& column = tablet_schema->column(0);
        ASSERT_NE(&column, nullptr);
        const TabletColumn* field = &(column);
        ASSERT_NE(field, nullptr);

        // Create column writer
        std::unique_ptr<IndexColumnWriter> column_writer;
        auto status = IndexColumnWriter::create(field, &column_writer, index_file_writer.get(),
                                                &idx_meta);
        EXPECT_TRUE(status.ok()) << status;

        // Add integer values
        std::vector<int32_t> values = {42, 100, 42, 200, 300};

        status = column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                           values.size());
        EXPECT_TRUE(status.ok()) << status;

        // Finish and close
        status = column_writer->finish();
        EXPECT_TRUE(status.ok()) << status;

        status = index_file_writer->begin_close();
        EXPECT_TRUE(status.ok()) << status;
        status = index_file_writer->finish_close();
        EXPECT_TRUE(status.ok()) << status;

        // For BKD index, we need to verify using BkdIndexReader instead of check_terms_stats
        // Create a vector of document IDs corresponding to the values
        std::vector<int> doc_ids = {0, 1, 2, 3, 4};

        // Verify the BKD index using the appropriate method
        check_bkd_index<TYPE_INT>(index_path_prefix, &idx_meta, "c1", values, doc_ids, 200);
    }

    void test_unicode_string_write(std::string_view rowset_id, int seg_id,
                                   bool enable_correct_term_write) {
        auto tablet_schema = create_schema();

        // Create index meta
        auto index_meta_pb = std::make_unique<TabletIndexPB>();
        index_meta_pb->set_index_type(IndexType::INVERTED);
        index_meta_pb->set_index_id(1);
        index_meta_pb->set_index_name("test");
        index_meta_pb->clear_col_unique_id();
        index_meta_pb->add_col_unique_id(1); // c2 column id

        TabletIndex idx_meta;
        idx_meta.init_from_pb(*index_meta_pb.get());

        std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
                local_segment_path(kTestDir, rowset_id, seg_id))};
        std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

        io::FileWriterPtr file_writer;
        io::FileWriterOptions opts;
        auto fs = io::global_local_filesystem();
        Status sts = fs->create_file(index_path, &file_writer, &opts);
        ASSERT_TRUE(sts.ok()) << sts;
        auto index_file_writer = std::make_unique<IndexFileWriter>(
                fs, index_path_prefix, std::string {rowset_id}, seg_id,
                InvertedIndexStorageFormatPB::V2, std::move(file_writer));

        // Get field for column c2
        const TabletColumn& column = tablet_schema->column(1); // c2 is the second column
        ASSERT_NE(&column, nullptr);
        const TabletColumn* field = &(column);
        ASSERT_NE(field, nullptr);

        // Save original config value
        bool original_config_value = config::enable_inverted_index_correct_term_write;

        // Set the config value for this test
        test::set_config(config::enable_inverted_index_correct_term_write,
                         enable_correct_term_write);

        // Create column writer
        std::unique_ptr<IndexColumnWriter> column_writer;
        auto status = IndexColumnWriter::create(field, &column_writer, index_file_writer.get(),
                                                &idx_meta);
        EXPECT_TRUE(status.ok()) << status;

        // Add string values with Unicode characters above 0xFFFF
        // U+10000 (U+10000) LINEAR B SYLLABLE B008 A
        // U+1F600 (😀) GRINNING FACE
        // U+1F914 (🤔) THINKING FACE
        std::vector<Slice> values = {
                Slice("regular"),
                Slice("unicode_𐀀"),   // Contains U+10000
                Slice("emoji_😀"),    // Contains U+1F600
                Slice("thinking_🤔"), // Contains U+1F914
                Slice("regular")      // Duplicate to test frequency
        };

        status = column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                           values.size());
        EXPECT_TRUE(status.ok()) << status;

        // Finish and close
        status = column_writer->finish();
        EXPECT_TRUE(status.ok()) << status;

        status = index_file_writer->begin_close();
        EXPECT_TRUE(status.ok()) << status;
        status = index_file_writer->finish_close();
        EXPECT_TRUE(status.ok()) << status;

        // Restore original config value
        test::set_config(config::enable_inverted_index_correct_term_write, original_config_value);

        // Verify the terms stats
        ExpectedDocMap expected {
                {"regular", {0, 4}}, {"unicode_𐀀", {1}}, {"emoji_😀", {2}}, {"thinking_🤔", {3}}};

        check_terms_stats(index_path_prefix, &expected, {}, InvertedIndexStorageFormatPB::V2,
                          &idx_meta);

        // Now query the index to verify the results
        OlapReaderStatistics stats;
        RuntimeState runtime_state;
        TQueryOptions query_options;
        query_options.enable_inverted_index_searcher_cache = false;
        runtime_state.set_query_options(query_options);

        // Create a reader to verify the index
        auto reader = std::make_shared<IndexFileReader>(
                io::global_local_filesystem(), index_path_prefix, InvertedIndexStorageFormatPB::V2);
        status = reader->init();
        EXPECT_EQ(status, Status::OK());
        auto result = reader->open(&idx_meta);
        EXPECT_TRUE(result.has_value()) << "Failed to open compound reader" << result.error();

        // Create an inverted index reader
        auto inverted_reader = StringTypeInvertedIndexReader::create_shared(&idx_meta, reader);
        EXPECT_NE(inverted_reader, nullptr);

        // Create IO context for query
        io::IOContext io_ctx;
        std::string field_name = std::to_string(field->unique_id());

        // Test querying for each value
        for (size_t i = 0; i < values.size(); i++) {
            std::shared_ptr<roaring::Roaring> bitmap = std::make_shared<roaring::Roaring>();
            StringRef str_ref(values[i].data, values[i].size);
            auto context = std::make_shared<segment_v2::IndexQueryContext>();
            context->io_ctx = &io_ctx;
            context->stats = &stats;
            context->runtime_state = &runtime_state;

            Field qp = Field::create_field<TYPE_VARCHAR>(std::string(str_ref.data, str_ref.size));
            auto query_status = inverted_reader->query(context, field_name, qp,
                                                       InvertedIndexQueryType::EQUAL_QUERY, bitmap);
            EXPECT_TRUE(query_status.ok()) << query_status;
            // For regular strings, both should work the same
            if (i == 0 || i == 4) {
                EXPECT_TRUE(bitmap->contains(0)) << "Value 'regular' should match document 0";
                EXPECT_TRUE(bitmap->contains(4)) << "Value 'regular' should match document 4";
            }
            // For Unicode strings, the behavior might differ based on enable_correct_term_write
            else {
                // Check if the document is found
                if (enable_correct_term_write) {
                    EXPECT_TRUE(bitmap->contains(i))
                            << "Value '" << values[i].to_string() << "' should match document " << i
                            << " with enable_correct_term_write=" << enable_correct_term_write;
                } else {
                    EXPECT_FALSE(bitmap->contains(i))
                            << "Value '" << values[i].to_string() << "' should not match document "
                            << i << " with enable_correct_term_write=" << enable_correct_term_write;
                }
            }
        }
    }

private:
    std::string _current_dir;
    std::string _absolute_dir;
    InvertedIndexSearcherCache* const _previous_searcher_cache =
            ExecEnv::GetInstance()->get_inverted_index_searcher_cache();
    InvertedIndexQueryCache* const _previous_query_cache =
            ExecEnv::GetInstance()->get_inverted_index_query_cache();
    std::unique_ptr<InvertedIndexSearcherCache> _inverted_index_searcher_cache;
    std::unique_ptr<InvertedIndexQueryCache> _inverted_index_query_cache;
};

// Test case for writing string values
TEST_F(InvertedIndexWriterTest, StringWrite) {
    test_string_write("test_rowset_1", 0);
}

// Test case for nulls writing
TEST_F(InvertedIndexWriterTest, NullsWrite) {
    test_nulls_write("test_rowset_2", 0);
}

// Test case for numeric values
TEST_F(InvertedIndexWriterTest, NumericWrite) {
    test_numeric_write("test_rowset_3", 0);
}

TEST_F(InvertedIndexWriterTest, TimeStampNsWriteReadFilter) {
    TabletColumn field;
    field.set_name("dt");
    field.set_unique_id(0);
    field.set_type(FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS);
    field.set_is_nullable(true);

    TabletIndexPB index_meta_pb;
    index_meta_pb.set_index_type(IndexType::INVERTED);
    index_meta_pb.set_index_id(1);
    index_meta_pb.set_index_name("test_timestamp_ns");
    index_meta_pb.add_col_unique_id(0);
    TabletIndex index_meta;
    index_meta.init_from_pb(index_meta_pb);

    const std::string rowset_id = "test_timestamp_ns";
    const std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, rowset_id, 0))};
    const std::string index_path =
            InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(io::global_local_filesystem()->create_file(index_path, &file_writer).ok());
    auto index_file_writer = std::make_unique<IndexFileWriter>(
            io::global_local_filesystem(), index_path_prefix, rowset_id, 0,
            InvertedIndexStorageFormatPB::V2, std::move(file_writer));

    std::unique_ptr<IndexColumnWriter> column_writer;
    ASSERT_TRUE(
            IndexColumnWriter::create(&field, &column_writer, index_file_writer.get(), &index_meta)
                    .ok());
    const std::vector<int64_t> values = {std::numeric_limits<int64_t>::min(), -1, 0, 1,
                                         std::numeric_limits<int64_t>::max()};
    ASSERT_TRUE(column_writer->add_nulls(2).ok());
    ASSERT_TRUE(column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data()), 2).ok());
    ASSERT_TRUE(column_writer->add_nulls(1).ok());
    ASSERT_TRUE(
            column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data() + 2), 3).ok());
    ASSERT_TRUE(column_writer->add_nulls(2).ok());
    ASSERT_TRUE(column_writer->finish().ok());
    ASSERT_TRUE(index_file_writer->begin_close().ok());
    ASSERT_TRUE(index_file_writer->finish_close().ok());

    const std::vector<int> doc_ids = {2, 3, 5, 6, 7};
    const std::vector<int> null_doc_ids = {0, 1, 4, 8, 9};
    check_bkd_index<TYPE_TIMESTAMP_NS>(index_path_prefix, &index_meta, "dt", values, doc_ids,
                                       int64_t {0});
    check_bkd_null_bitmap(index_path_prefix, &index_meta, null_doc_ids);
}

// Test case for Unicode string values with enable_correct_term_write=true
TEST_F(InvertedIndexWriterTest, UnicodeStringWriteEnabled) {
    test_unicode_string_write("test_rowset_4", 0, true);
}

// Test case for Unicode string values with enable_correct_term_write=false
TEST_F(InvertedIndexWriterTest, UnicodeStringWriteDisabled) {
    test_unicode_string_write("test_rowset_5", 0, false);
}

// Test case to compare the difference between enabled and disabled correct term write
TEST_F(InvertedIndexWriterTest, CompareUnicodeStringWriteResults) {
    // First write with enabled correct term write
    auto tablet_schema = create_schema();

    // Create index meta
    auto index_meta_pb = std::make_unique<TabletIndexPB>();
    index_meta_pb->set_index_type(IndexType::INVERTED);
    index_meta_pb->set_index_id(1);
    index_meta_pb->set_index_name("test");
    index_meta_pb->clear_col_unique_id();
    index_meta_pb->add_col_unique_id(1); // c2 column id

    TabletIndex idx_meta;
    idx_meta.init_from_pb(*index_meta_pb.get());

    // Create two indexes with different settings
    std::string index_path_prefix_enabled {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, "test_rowset_compare", 1))};
    std::string index_path_enabled =
            InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix_enabled);

    std::string index_path_prefix_disabled {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, "test_rowset_compare", 2))};
    std::string index_path_disabled =
            InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix_disabled);

    // Create file writers
    io::FileWriterPtr file_writer_enabled, file_writer_disabled;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    Status sts = fs->create_file(index_path_enabled, &file_writer_enabled, &opts);
    ASSERT_TRUE(sts.ok()) << sts;
    sts = fs->create_file(index_path_disabled, &file_writer_disabled, &opts);
    ASSERT_TRUE(sts.ok()) << sts;

    auto index_file_writer_enabled = std::make_unique<IndexFileWriter>(
            fs, index_path_prefix_enabled, "test_rowset_compare", 1,
            InvertedIndexStorageFormatPB::V2, std::move(file_writer_enabled));

    auto index_file_writer_disabled = std::make_unique<IndexFileWriter>(
            fs, index_path_prefix_disabled, "test_rowset_compare", 2,
            InvertedIndexStorageFormatPB::V2, std::move(file_writer_disabled));

    // Get field for column c2
    const TabletColumn& column = tablet_schema->column(1); // c2 is the second column
    ASSERT_NE(&column, nullptr);
    const TabletColumn* field = &(column);
    ASSERT_NE(field, nullptr);

    // Save original config value
    bool original_config_value = config::enable_inverted_index_correct_term_write;

    // Create column writers with different settings
    std::unique_ptr<IndexColumnWriter> column_writer_enabled, column_writer_disabled;

    // Set config to enabled for first writer
    test::set_config(config::enable_inverted_index_correct_term_write, true);
    auto status = IndexColumnWriter::create(field, &column_writer_enabled,
                                            index_file_writer_enabled.get(), &idx_meta);
    EXPECT_TRUE(status.ok()) << status;

    // Set config to disabled for second writer
    test::set_config(config::enable_inverted_index_correct_term_write, false);
    status = IndexColumnWriter::create(field, &column_writer_disabled,
                                       index_file_writer_disabled.get(), &idx_meta);
    EXPECT_TRUE(status.ok()) << status;

    // Add string values with Unicode characters above 0xFFFF
    // U+10000 (U+10000) LINEAR B SYLLABLE B008 A
    // U+1F600 (😀) GRINNING FACE
    // U+1F914 (🤔) THINKING FACE
    std::vector<Slice> values = {
            Slice("unicode_𐀀"),   // Contains U+10000
            Slice("emoji_😀"),    // Contains U+1F600
            Slice("thinking_🤔"), // Contains U+1F914
    };

    // Add values to both writers
    status = column_writer_enabled->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                               values.size());
    EXPECT_TRUE(status.ok()) << status;

    status = column_writer_disabled->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                                values.size());
    EXPECT_TRUE(status.ok()) << status;

    // Finish and close both writers
    status = column_writer_enabled->finish();
    EXPECT_TRUE(status.ok()) << status;
    status = index_file_writer_enabled->begin_close();
    EXPECT_TRUE(status.ok()) << status;
    status = index_file_writer_enabled->finish_close();
    EXPECT_TRUE(status.ok()) << status;

    status = column_writer_disabled->finish();
    EXPECT_TRUE(status.ok()) << status;
    status = index_file_writer_disabled->begin_close();
    EXPECT_TRUE(status.ok()) << status;
    status = index_file_writer_disabled->finish_close();
    EXPECT_TRUE(status.ok()) << status;

    // Restore original config value
    test::set_config(config::enable_inverted_index_correct_term_write, original_config_value);

    // Now query both indexes and compare results
    OlapReaderStatistics stats;
    RuntimeState runtime_state;
    TQueryOptions query_options;
    query_options.enable_inverted_index_searcher_cache = false;
    runtime_state.set_query_options(query_options);
    io::IOContext io_ctx;

    // Create readers for both indexes
    auto reader_enabled = std::make_shared<IndexFileReader>(io::global_local_filesystem(),
                                                            index_path_prefix_enabled,
                                                            InvertedIndexStorageFormatPB::V2);
    status = reader_enabled->init();
    EXPECT_EQ(status, Status::OK());
    auto result_enabled = reader_enabled->open(&idx_meta);
    EXPECT_TRUE(result_enabled.has_value())
            << "Failed to open compound reader" << result_enabled.error();

    auto reader_disabled = std::make_shared<IndexFileReader>(io::global_local_filesystem(),
                                                             index_path_prefix_disabled,
                                                             InvertedIndexStorageFormatPB::V2);
    status = reader_disabled->init();
    EXPECT_EQ(status, Status::OK());
    auto result_disabled = reader_disabled->open(&idx_meta);
    EXPECT_TRUE(result_disabled.has_value())
            << "Failed to open compound reader" << result_disabled.error();

    // Create inverted index readers
    auto inverted_reader_enabled =
            StringTypeInvertedIndexReader::create_shared(&idx_meta, reader_enabled);
    EXPECT_NE(inverted_reader_enabled, nullptr);

    auto inverted_reader_disabled =
            StringTypeInvertedIndexReader::create_shared(&idx_meta, reader_disabled);
    EXPECT_NE(inverted_reader_disabled, nullptr);
    std::string field_name = std::to_string(field->unique_id());

    // Test querying for each value and compare results
    for (size_t i = 0; i < values.size(); i++) {
        std::shared_ptr<roaring::Roaring> bitmap_enabled = std::make_shared<roaring::Roaring>();
        std::shared_ptr<roaring::Roaring> bitmap_disabled = std::make_shared<roaring::Roaring>();

        auto context = std::make_shared<segment_v2::IndexQueryContext>();
        context->io_ctx = &io_ctx;
        context->stats = &stats;
        context->runtime_state = &runtime_state;

        StringRef str_ref(values[i].data, values[i].size);
        Field qp = Field::create_field<TYPE_VARCHAR>(std::string(str_ref.data, str_ref.size));
        auto query_status_enabled = inverted_reader_enabled->query(
                context, field_name, qp, InvertedIndexQueryType::EQUAL_QUERY, bitmap_enabled);

        auto query_status_disabled = inverted_reader_disabled->query(
                context, field_name, qp, InvertedIndexQueryType::EQUAL_QUERY, bitmap_disabled);

        EXPECT_TRUE(query_status_enabled.ok()) << query_status_enabled;
        EXPECT_TRUE(query_status_disabled.ok()) << query_status_disabled;

        // Check if both queries found the document
        EXPECT_TRUE(bitmap_enabled->contains(i))
                << "Value '" << values[i].to_string() << "' should match document " << i
                << " with enable_correct_term_write=true";

        EXPECT_FALSE(bitmap_disabled->contains(i))
                << "Value '" << values[i].to_string() << "' should match document " << i
                << " with enable_correct_term_write=false";

        // Print the cardinality of both bitmaps to see if there's any difference
        std::cout << "Value: " << values[i].to_string()
                  << ", enabled cardinality: " << bitmap_enabled->cardinality()
                  << ", disabled cardinality: " << bitmap_disabled->cardinality() << std::endl;
    }
}

// Test case for error handling in inverted index file writer
TEST_F(InvertedIndexWriterTest, ErrorHandlingInFileWriter) {
    auto tablet_schema = create_schema();

    // Create index meta
    auto index_meta_pb = std::make_unique<TabletIndexPB>();
    index_meta_pb->set_index_type(IndexType::INVERTED);
    index_meta_pb->set_index_id(1);
    index_meta_pb->set_index_name("test");
    index_meta_pb->clear_col_unique_id();
    index_meta_pb->add_col_unique_id(1); // c2 column id

    TabletIndex idx_meta;
    idx_meta.init_from_pb(*index_meta_pb.get());

    std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, "test_error_handling", 0))};
    std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

    io::FileWriterPtr file_writer;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    Status sts = fs->create_file(index_path, &file_writer, &opts);
    ASSERT_TRUE(sts.ok()) << sts;

    // Create index file writer with error conditions
    auto index_file_writer = std::make_unique<IndexFileWriter>(
            fs, index_path_prefix, "test_error_handling", 0, InvertedIndexStorageFormatPB::V2,
            std::move(file_writer));

    // Get field for column c2
    const TabletColumn& column = tablet_schema->column(1); // c2 is the second column
    ASSERT_NE(&column, nullptr);
    const TabletColumn* field = &(column);
    ASSERT_NE(field, nullptr);

    // Create column writer
    std::unique_ptr<IndexColumnWriter> column_writer;
    auto status =
            IndexColumnWriter::create(field, &column_writer, index_file_writer.get(), &idx_meta);
    EXPECT_TRUE(status.ok()) << status;

    // Test with empty values array to trigger certain error paths
    std::vector<Slice> empty_values;
    status = column_writer->add_values(reinterpret_cast<const uint8_t*>(empty_values.data()), 0);
    EXPECT_TRUE(status.ok()) << status;

    // Test with very large strings that might trigger ignore_above behavior
    std::vector<Slice> large_values;
    std::string large_string(100000, 'a'); // Very large string
    large_values.push_back(Slice(large_string));
    status = column_writer->add_values(reinterpret_cast<const uint8_t*>(large_values.data()),
                                       large_values.size());
    EXPECT_TRUE(status.ok()) << status;

    // Finish and write
    status = column_writer->finish();
    EXPECT_TRUE(status.ok()) << status;

    status = index_file_writer->begin_close();
    EXPECT_TRUE(status.ok()) << status;
    status = index_file_writer->finish_close();
    EXPECT_TRUE(status.ok()) << status;
}

TEST_F(InvertedIndexWriterTest, AnalyzerExceptionReturnsStatus) {
    auto tablet_schema = create_schema();

    TabletIndexPB index_pb;
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.set_index_id(1);
    index_pb.set_index_name("test_analyzer_failure");
    index_pb.add_col_unique_id(1);
    TabletIndex index_meta;
    index_meta.init_from_pb(index_pb);

    const std::string rowset_id = "test_analyzer_failure";
    const std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, rowset_id, 0))};
    const std::string index_path =
            InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);
    io::FileWriterPtr file_writer;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->create_file(index_path, &file_writer, &opts).ok());
    IndexFileWriter index_file_writer(fs, index_path_prefix, rowset_id, 0,
                                      InvertedIndexStorageFormatPB::V2, std::move(file_writer));

    const TabletColumn& column = tablet_schema->column(1);
    InvertedIndexColumnWriter<FieldType::OLAP_FIELD_TYPE_VARCHAR> writer(
            column.name(), &index_file_writer, &index_meta);
    ASSERT_TRUE(writer.init().ok());
    writer.set_analysis_for_test(std::make_shared<lucene::util::SStringReader<char>>(),
                                 std::make_shared<ImmediateFailureAnalyzer>());

    const Slice value("value");
    Status status;
    EXPECT_NO_THROW(status = writer.add_values(reinterpret_cast<const uint8_t*>(&value), 1));
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_ANALYZER_ERROR) << status;
}

TEST_F(InvertedIndexWriterTest, ArrayAnalyzerExceptionReturnsStatus) {
    auto tablet_schema = create_schema();

    TabletIndexPB index_pb;
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.set_index_id(1);
    index_pb.set_index_name("test_array_analyzer_failure");
    index_pb.add_col_unique_id(1);
    TabletIndex index_meta;
    index_meta.init_from_pb(index_pb);

    const std::string rowset_id = "test_array_analyzer_failure";
    const std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, rowset_id, 0))};
    const std::string index_path =
            InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);
    io::FileWriterPtr file_writer;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->create_file(index_path, &file_writer, &opts).ok());
    IndexFileWriter index_file_writer(fs, index_path_prefix, rowset_id, 0,
                                      InvertedIndexStorageFormatPB::V2, std::move(file_writer));

    const TabletColumn& column = tablet_schema->column(1);
    InvertedIndexColumnWriter<FieldType::OLAP_FIELD_TYPE_VARCHAR> writer(
            column.name(), &index_file_writer, &index_meta);
    ASSERT_TRUE(writer.init().ok());
    writer.set_analysis_for_test(std::make_shared<lucene::util::SStringReader<char>>(),
                                 std::make_shared<ImmediateFailureAnalyzer>());

    const Slice value("value");
    const uint64_t offsets[] = {0, 1};
    Status status;
    EXPECT_NO_THROW(status = writer.add_array_values(sizeof(Slice),
                                                     reinterpret_cast<const uint8_t*>(&value),
                                                     nullptr, offsets, 1));
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_ANALYZER_ERROR) << status;
}

// Test case for array values with mixed null and non-null elements
TEST_F(InvertedIndexWriterTest, ArrayValuesWithNulls) {
    TabletColumn array_column;
    array_column.set_name("arr1");
    array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    array_column.set_length(0);
    array_column.set_index_length(0);
    array_column.set_is_nullable(false);

    TabletColumn child_column;
    child_column.set_name("arr_sub_string");
    child_column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    child_column.set_length(INT_MAX);
    array_column.add_sub_column(child_column);

    // Create index meta for array
    auto index_meta_pb = std::make_unique<TabletIndexPB>();
    index_meta_pb->set_index_type(IndexType::INVERTED);
    index_meta_pb->set_index_id(1);
    index_meta_pb->set_index_name("test");
    index_meta_pb->clear_col_unique_id();
    index_meta_pb->add_col_unique_id(0); // array column id

    TabletIndex idx_meta;
    idx_meta.init_from_pb(*index_meta_pb.get());

    std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, "test_array_nulls", 0))};
    std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

    io::FileWriterPtr file_writer;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    Status sts = fs->create_file(index_path, &file_writer, &opts);
    ASSERT_TRUE(sts.ok()) << sts;

    auto index_file_writer = std::make_unique<IndexFileWriter>(
            fs, index_path_prefix, "test_array_nulls", 0, InvertedIndexStorageFormatPB::V2,
            std::move(file_writer));

    // Get field for array column
    const TabletColumn* field = &(array_column);
    ASSERT_NE(field, nullptr);

    // Create column writer
    std::unique_ptr<IndexColumnWriter> column_writer;
    auto status =
            IndexColumnWriter::create(field, &column_writer, index_file_writer.get(), &idx_meta);
    EXPECT_TRUE(status.ok()) << status;

    // Construct arrays with mixed null and non-null elements (reference inverted_index_array_test.cpp)
    // Array 1: ["apple", null, "cherry"]
    // Array 2: ["banana"]
    // Array 3: [null, "date"]
    Array a1, a2, a3;
    a1.push_back(Field::create_field<TYPE_STRING>("apple"));
    a1.push_back(Field()); // null element
    a1.push_back(Field::create_field<TYPE_STRING>("cherry"));

    a2.push_back(Field::create_field<TYPE_STRING>("banana"));

    a3.push_back(Field()); // null element
    a3.push_back(Field::create_field<TYPE_STRING>("date"));

    // Construct array type: DataTypeArray(DataTypeNullable(DataTypeString))
    DataTypePtr inner_string_type =
            std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>());
    DataTypePtr array_type = std::make_shared<DataTypeArray>(inner_string_type);
    MutableColumnPtr col = array_type->create_column();
    col->insert(Field::create_field<TYPE_ARRAY>(a1));
    col->insert(Field::create_field<TYPE_ARRAY>(a2));
    col->insert(Field::create_field<TYPE_ARRAY>(a3));
    ColumnPtr column_array = std::move(col);
    ColumnWithTypeAndName type_and_name(column_array, array_type, "arr1");

    // Put the array column into the Block
    Block block;
    block.insert(type_and_name);

    status = feed_array_rows(*column_writer, child_column.type(), *block.get_by_position(0).column,
                             block.rows());
    EXPECT_TRUE(status.ok()) << status;

    // Finish and write
    status = column_writer->finish();
    EXPECT_TRUE(status.ok()) << status;

    status = index_file_writer->begin_close();
    EXPECT_TRUE(status.ok()) << status;
    status = index_file_writer->finish_close();
    EXPECT_TRUE(status.ok()) << status;
}

// Test case for numeric array values with error conditions
TEST_F(InvertedIndexWriterTest, NumericArrayWithErrorConditions) {
    TabletColumn array_column;
    array_column.set_name("arr_num");
    array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    array_column.set_length(0);
    array_column.set_index_length(0);
    array_column.set_is_nullable(false);

    TabletColumn child_column;
    child_column.set_name("arr_sub_int");
    child_column.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    child_column.set_length(4);
    array_column.add_sub_column(child_column);

    // Create index meta for numeric BKD
    auto index_meta_pb = std::make_unique<TabletIndexPB>();
    index_meta_pb->set_index_type(IndexType::INVERTED);
    index_meta_pb->set_index_id(1);
    index_meta_pb->set_index_name("test");
    index_meta_pb->clear_col_unique_id();
    index_meta_pb->add_col_unique_id(0); // array column id

    // Set index properties for BKD index
    auto* properties = index_meta_pb->mutable_properties();
    (*properties)["type"] = "bkd";

    TabletIndex idx_meta;
    idx_meta.init_from_pb(*index_meta_pb.get());

    std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, "test_numeric_array_error", 0))};
    std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

    io::FileWriterPtr file_writer;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    Status sts = fs->create_file(index_path, &file_writer, &opts);
    ASSERT_TRUE(sts.ok()) << sts;

    auto index_file_writer = std::make_unique<IndexFileWriter>(
            fs, index_path_prefix, "test_numeric_array_error", 0, InvertedIndexStorageFormatPB::V2,
            std::move(file_writer));

    // Get field for array column
    const TabletColumn* field = &(array_column);
    ASSERT_NE(field, nullptr);

    // Create column writer
    std::unique_ptr<IndexColumnWriter> column_writer;
    auto status =
            IndexColumnWriter::create(field, &column_writer, index_file_writer.get(), &idx_meta);
    EXPECT_TRUE(status.ok()) << status;

    // Construct numeric arrays (reference inverted_index_array_test.cpp)
    // Array 1: [42, 100]
    // Array 2: [200, 300, 400]
    DataTypePtr inner_int_type = std::make_shared<DataTypeInt32>();
    DataTypePtr array_type = std::make_shared<DataTypeArray>(inner_int_type);
    MutableColumnPtr col = array_type->create_column();

    // Array 1: [42, 100]
    {
        Array arr;
        arr.push_back(Field::create_field<TYPE_INT>(42));
        arr.push_back(Field::create_field<TYPE_INT>(100));
        col->insert(Field::create_field<TYPE_ARRAY>(arr));
    }

    // Array 2: [200, 300, 400]
    {
        Array arr;
        arr.push_back(Field::create_field<TYPE_INT>(200));
        arr.push_back(Field::create_field<TYPE_INT>(300));
        arr.push_back(Field::create_field<TYPE_INT>(400));
        col->insert(Field::create_field<TYPE_ARRAY>(arr));
    }

    ColumnPtr column_array = std::move(col);
    ColumnWithTypeAndName type_and_name(column_array, array_type, "arr_num");

    // Put the array column into the Block
    Block block;
    block.insert(type_and_name);

    status = feed_array_rows(*column_writer, child_column.type(), *block.get_by_position(0).column,
                             block.rows());
    EXPECT_TRUE(status.ok()) << status;

    // A zero-row batch returns before reading its items or offsets.
    status = column_writer->add_array_values(sizeof(int32_t), nullptr, nullptr, nullptr, 0);
    EXPECT_TRUE(status.ok()) << status;

    // Finish and write
    status = column_writer->finish();
    EXPECT_TRUE(status.ok()) << status;

    status = index_file_writer->begin_close();
    EXPECT_TRUE(status.ok()) << status;
    status = index_file_writer->finish_close();
    EXPECT_TRUE(status.ok()) << status;
}

// The array conversion boundary reads the block's whole item column and the
// index of the batch's first element; the elements before it belong to earlier
// batches.
TEST_F(InvertedIndexWriterTest, NumericArrayBatchStartsAtFirstItem) {
    TabletColumn array_column;
    array_column.set_name("arr_num");
    array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    array_column.set_is_nullable(false);
    TabletColumn child_column;
    child_column.set_name("arr_sub_int");
    child_column.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    child_column.set_length(4);
    array_column.add_sub_column(child_column);

    auto index_meta_pb = std::make_unique<TabletIndexPB>();
    index_meta_pb->set_index_type(IndexType::INVERTED);
    index_meta_pb->set_index_id(1);
    index_meta_pb->set_index_name("test");
    index_meta_pb->clear_col_unique_id();
    index_meta_pb->add_col_unique_id(0);
    (*index_meta_pb->mutable_properties())["type"] = "bkd";
    TabletIndex idx_meta;
    idx_meta.init_from_pb(*index_meta_pb.get());

    std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, "test_numeric_array_first_item", 0))};
    std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);
    io::FileWriterPtr file_writer;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->create_file(index_path, &file_writer, &opts).ok());
    auto index_file_writer = std::make_unique<IndexFileWriter>(
            fs, index_path_prefix, "test_numeric_array_first_item", 0,
            InvertedIndexStorageFormatPB::V2, std::move(file_writer));
    std::unique_ptr<IndexColumnWriter> column_writer;
    ASSERT_TRUE(IndexColumnWriter::create(&array_column, &column_writer, index_file_writer.get(),
                                          &idx_meta)
                        .ok());

    // Rows 0 and 1 belong to an earlier batch; the batch is rows [2, 4).
    DataTypePtr array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    MutableColumnPtr col = array_type->create_column();
    for (const auto& row : std::vector<std::vector<int32_t>> {{1, 2}, {3}, {10, 20}, {30}}) {
        Array arr;
        for (int32_t value : row) {
            arr.push_back(Field::create_field<TYPE_INT>(value));
        }
        col->insert(Field::create_field<TYPE_ARRAY>(arr));
    }
    const auto& col_array = assert_cast<const ColumnArray&>(*col);
    auto offsets = ColumnOffset64::create();
    rebase_offsets(col_array.get_offsets(), 2, 2, 0, offsets.get());
    StorageBuffers buffer;
    auto status = feed_array_index(column_writer.get(), child_column.type(), col_array.get_data(),
                                   col_array.get_offsets()[1], *offsets, nullptr, buffer);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_TRUE(column_writer->finish().ok());
    ASSERT_TRUE(index_file_writer->begin_close().ok());
    ASSERT_TRUE(index_file_writer->finish_close().ok());

    check_bkd_index<TYPE_INT>(index_path_prefix, &idx_meta, "arr_num",
                              std::vector<int32_t> {10, 20, 30}, {0, 0, 1}, 25);
}

// A batch's items start at first_item, and their NULL flags are read from there too.
TEST_F(InvertedIndexWriterTest, StringArrayBatchStartsAtFirstItem) {
    // Rows 0 and 1 belong to an earlier batch; the batch is rows [2, 4).
    const auto column = string_array_column({{"x", "y"}, {"z"}, {"a", std::nullopt, "b"}, {"c"}});
    const auto& col_array = assert_cast<const ColumnArray&>(*column);
    auto offsets = ColumnOffset64::create();
    rebase_offsets(col_array.get_offsets(), 2, 2, 0, offsets.get());

    const TabletColumn tablet_column = string_array_tablet_column();
    TabletIndex index_meta;
    std::string index_path_prefix;
    write_clucene_keyword_index(
            tablet_column, "clucene_string_array_first_item", 256,
            [&](IndexFileWriter* index_file_writer) {
                std::unique_ptr<IndexColumnWriter> writer;
                ASSERT_TRUE(IndexColumnWriter::create(&tablet_column, &writer, index_file_writer,
                                                      &index_meta)
                                    .ok());
                StorageBuffers buffer;
                ASSERT_TRUE(feed_array_index(writer.get(), FieldType::OLAP_FIELD_TYPE_VARCHAR,
                                             col_array.get_data(), col_array.get_offsets()[1],
                                             *offsets, nullptr, buffer)
                                    .ok());
                ASSERT_TRUE(writer->finish().ok());
            },
            &index_meta, &index_path_prefix);

    using Terms = std::vector<std::pair<std::string, std::vector<int>>>;
    EXPECT_EQ(clucene_terms(index_path_prefix, InvertedIndexStorageFormatPB::V2, &index_meta),
              (Terms {{"a", {0}}, {"b", {0}}, {"c", {1}}}));
}

TEST_F(InvertedIndexWriterTest, SniiStringArrayBatchStartsAtFirstItem) {
    // Rows 0 and 1 belong to an earlier batch; the batch is rows [2, 4).
    const auto column = string_array_column({{"x", "y"}, {"z"}, {"a", std::nullopt, "b"}, {"c"}});
    const auto& col_array = assert_cast<const ColumnArray&>(*column);
    auto offsets = ColumnOffset64::create();
    rebase_offsets(col_array.get_offsets(), 2, 2, 0, offsets.get());

    std::unique_ptr<IndexFileReader> file_reader;
    std::unique_ptr<snii::reader::LogicalIndexReader> logical;
    write_snii_keyword_index(
            string_array_tablet_column(), "snii_string_array_first_item", 32,
            [&](IndexColumnWriter* writer) {
                StorageBuffers buffer;
                ASSERT_TRUE(feed_array_index(writer, FieldType::OLAP_FIELD_TYPE_VARCHAR,
                                             col_array.get_data(), col_array.get_offsets()[1],
                                             *offsets, nullptr, buffer)
                                    .ok());
            },
            &file_reader, &logical);

    std::vector<uint32_t> docids;
    ASSERT_TRUE(snii::query::term_query(*logical, "a", &docids).ok());
    EXPECT_EQ(docids, (std::vector<uint32_t> {0}));
    ASSERT_TRUE(snii::query::term_query(*logical, "b", &docids).ok());
    EXPECT_EQ(docids, (std::vector<uint32_t> {0}));
    ASSERT_TRUE(snii::query::term_query(*logical, "c", &docids).ok());
    EXPECT_EQ(docids, (std::vector<uint32_t> {1}));
    ASSERT_TRUE(snii::query::term_query(*logical, "x", &docids).ok());
    EXPECT_TRUE(docids.empty());
}

// Test case for copy file error handling
TEST_F(InvertedIndexWriterTest, CopyFileErrorHandling) {
    auto tablet_schema = create_schema();

    // Create index meta
    auto index_meta_pb = std::make_unique<TabletIndexPB>();
    index_meta_pb->set_index_type(IndexType::INVERTED);
    index_meta_pb->set_index_id(1);
    index_meta_pb->set_index_name("test");
    index_meta_pb->clear_col_unique_id();
    index_meta_pb->add_col_unique_id(1); // c2 column id

    TabletIndex idx_meta;
    idx_meta.init_from_pb(*index_meta_pb.get());

    std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, "test_copy_error", 0))};
    std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

    io::FileWriterPtr file_writer;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    Status sts = fs->create_file(index_path, &file_writer, &opts);
    ASSERT_TRUE(sts.ok()) << sts;

    auto index_file_writer = std::make_unique<IndexFileWriter>(
            fs, index_path_prefix, "test_copy_error", 0, InvertedIndexStorageFormatPB::V2,
            std::move(file_writer));

    // Get field for column c2
    const TabletColumn& column = tablet_schema->column(1); // c2 is the second column
    ASSERT_NE(&column, nullptr);
    const TabletColumn* field = &(column);
    ASSERT_NE(field, nullptr);

    // Create column writer
    std::unique_ptr<IndexColumnWriter> column_writer;
    auto status =
            IndexColumnWriter::create(field, &column_writer, index_file_writer.get(), &idx_meta);
    EXPECT_TRUE(status.ok()) << status;

    // Add some values to create index files
    std::vector<Slice> values = {Slice("test1"), Slice("test2"), Slice("test3")};
    status = column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                       values.size());
    EXPECT_TRUE(status.ok()) << status;

    // Finish and write
    status = column_writer->finish();
    EXPECT_TRUE(status.ok()) << status;

    status = index_file_writer->begin_close();
    EXPECT_TRUE(status.ok()) << status;
    status = index_file_writer->finish_close();
    EXPECT_TRUE(status.ok()) << status;
}

// Test case for BKD writer error conditions
TEST_F(InvertedIndexWriterTest, BKDWriterErrorConditions) {
    auto tablet_schema = create_schema();

    // Create index meta for BKD
    auto index_meta_pb = std::make_unique<TabletIndexPB>();
    index_meta_pb->set_index_type(IndexType::INVERTED);
    index_meta_pb->set_index_id(1);
    index_meta_pb->set_index_name("test");
    index_meta_pb->clear_col_unique_id();
    index_meta_pb->add_col_unique_id(0); // c1 column id

    // Set index properties for BKD index
    auto* properties = index_meta_pb->mutable_properties();
    (*properties)["type"] = "bkd";

    TabletIndex idx_meta;
    idx_meta.init_from_pb(*index_meta_pb.get());

    std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, "test_bkd_error", 0))};
    std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

    io::FileWriterPtr file_writer;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    Status sts = fs->create_file(index_path, &file_writer, &opts);
    ASSERT_TRUE(sts.ok()) << sts;

    auto index_file_writer = std::make_unique<IndexFileWriter>(
            fs, index_path_prefix, "test_bkd_error", 0, InvertedIndexStorageFormatPB::V2,
            std::move(file_writer));

    // Get field for column c1
    const TabletColumn& column = tablet_schema->column(0);
    ASSERT_NE(&column, nullptr);
    const TabletColumn* field = &(column);
    ASSERT_NE(field, nullptr);

    // Create column writer
    std::unique_ptr<IndexColumnWriter> column_writer;
    auto status =
            IndexColumnWriter::create(field, &column_writer, index_file_writer.get(), &idx_meta);
    EXPECT_TRUE(status.ok()) << status;

    // Add some numeric values with edge cases
    std::vector<int32_t> values = {std::numeric_limits<int32_t>::min(), 0,
                                   std::numeric_limits<int32_t>::max()};

    status = column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                       values.size());
    EXPECT_TRUE(status.ok()) << status;

    // Add some nulls to test null handling in BKD
    status = column_writer->add_nulls(5);
    EXPECT_TRUE(status.ok()) << status;

    // Finish and write
    status = column_writer->finish();
    EXPECT_TRUE(status.ok()) << status;

    status = index_file_writer->begin_close();
    EXPECT_TRUE(status.ok()) << status;
    status = index_file_writer->finish_close();
    EXPECT_TRUE(status.ok()) << status;
}

// Test case for file creation and output error handling
TEST_F(InvertedIndexWriterTest, FileCreationAndOutputErrorHandling) {
    auto tablet_schema = create_schema();

    // Create index meta
    auto index_meta_pb = std::make_unique<TabletIndexPB>();
    index_meta_pb->set_index_type(IndexType::INVERTED);
    index_meta_pb->set_index_id(1);
    index_meta_pb->set_index_name("test");
    index_meta_pb->clear_col_unique_id();
    index_meta_pb->add_col_unique_id(1); // c2 column id

    TabletIndex idx_meta;
    idx_meta.init_from_pb(*index_meta_pb.get());

    std::string index_path_prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            local_segment_path(kTestDir, "test_file_error", 0))};
    std::string index_path = InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix);

    io::FileWriterPtr file_writer;
    io::FileWriterOptions opts;
    auto fs = io::global_local_filesystem();
    Status sts = fs->create_file(index_path, &file_writer, &opts);
    ASSERT_TRUE(sts.ok()) << sts;

    auto index_file_writer = std::make_unique<IndexFileWriter>(
            fs, index_path_prefix, "test_file_error", 0, InvertedIndexStorageFormatPB::V2,
            std::move(file_writer));

    // Get field for column c2
    const TabletColumn& column = tablet_schema->column(1); // c2 is the second column
    ASSERT_NE(&column, nullptr);
    const TabletColumn* field = &(column);
    ASSERT_NE(field, nullptr);

    // Create column writer
    std::unique_ptr<IndexColumnWriter> column_writer;
    auto status =
            IndexColumnWriter::create(field, &column_writer, index_file_writer.get(), &idx_meta);
    EXPECT_TRUE(status.ok()) << status;

    // Add some values to ensure files are created
    std::vector<Slice> values = {Slice("test1"), Slice("test2")};
    status = column_writer->add_values(reinterpret_cast<const uint8_t*>(values.data()),
                                       values.size());
    EXPECT_TRUE(status.ok()) << status;

    // Force close on error to test error handling paths
    column_writer->close_on_error();

    // Try to finish after close_on_error (should handle gracefully)
    status = column_writer->finish();
    // The finish might succeed or fail depending on implementation,
    // but it should not crash
}

TEST_F(InvertedIndexWriterTest, SniiCharKeywordUsesLogicalValue) {
    TabletColumn column;
    column.set_name("c_char");
    column.set_unique_id(1);
    column.set_type(FieldType::OLAP_FIELD_TYPE_CHAR);
    column.set_length(10);
    column.set_is_nullable(false);

    std::string padded_value = "abc";
    padded_value.resize(column.length(), '\0');
    std::unique_ptr<IndexFileReader> file_reader;
    std::unique_ptr<snii::reader::LogicalIndexReader> logical;
    write_snii_keyword_index(
            column, "snii_char_keyword_logical_value", 3,
            [&](IndexColumnWriter* writer) {
                const Slice value(padded_value);
                ASSERT_TRUE(writer->add_values(reinterpret_cast<const uint8_t*>(&value), 1).ok());
            },
            &file_reader, &logical);

    std::vector<uint32_t> docids;
    ASSERT_TRUE(snii::query::term_query(*logical, "abc", &docids).ok());
    EXPECT_EQ(docids, (std::vector<uint32_t> {0}));
    ASSERT_TRUE(snii::query::term_query(*logical, padded_value, &docids).ok());
    EXPECT_TRUE(docids.empty());
}

TEST_F(InvertedIndexWriterTest, SniiArrayCharKeywordUsesLogicalValue) {
    TabletColumn array_column;
    array_column.set_name("c_array_char");
    array_column.set_unique_id(1);
    array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    array_column.set_is_nullable(false);
    TabletColumn item_column;
    item_column.set_name("item");
    item_column.set_type(FieldType::OLAP_FIELD_TYPE_CHAR);
    item_column.set_length(10);
    item_column.set_is_nullable(false);
    array_column.add_sub_column(item_column);

    std::vector<std::string> padded_values {"abc", "xyz"};
    std::vector<Slice> values;
    values.reserve(padded_values.size());
    for (auto& value : padded_values) {
        value.resize(item_column.length(), '\0');
        values.emplace_back(value);
    }
    const std::vector<uint64_t> offsets {0, values.size()};
    std::unique_ptr<IndexFileReader> file_reader;
    std::unique_ptr<snii::reader::LogicalIndexReader> logical;
    write_snii_keyword_index(
            array_column, "snii_array_char_keyword_logical_value", 3,
            [&](IndexColumnWriter* writer) {
                ASSERT_TRUE(
                        writer->add_array_values(field_type_size(item_column.type()),
                                                 reinterpret_cast<const uint8_t*>(values.data()),
                                                 nullptr, offsets.data(), 1)
                                .ok());
            },
            &file_reader, &logical);

    std::vector<uint32_t> docids;
    ASSERT_TRUE(snii::query::term_query(*logical, "abc", &docids).ok());
    EXPECT_EQ(docids, (std::vector<uint32_t> {0}));
    ASSERT_TRUE(snii::query::term_query(*logical, "xyz", &docids).ok());
    EXPECT_EQ(docids, (std::vector<uint32_t> {0}));
}

TEST_F(InvertedIndexWriterTest, SniiVarcharKeywordPreservesNulBytes) {
    TabletColumn column;
    column.set_name("c_varchar");
    column.set_unique_id(1);
    column.set_type(FieldType::OLAP_FIELD_TYPE_VARCHAR);
    column.set_length(32);
    column.set_is_nullable(false);

    const std::string value_with_nul("abc\0tail", 8);
    std::unique_ptr<IndexFileReader> file_reader;
    std::unique_ptr<snii::reader::LogicalIndexReader> logical;
    write_snii_keyword_index(
            column, "snii_varchar_keyword_preserves_nul", 32,
            [&](IndexColumnWriter* writer) {
                const Slice value(value_with_nul);
                ASSERT_TRUE(writer->add_values(reinterpret_cast<const uint8_t*>(&value), 1).ok());
            },
            &file_reader, &logical);

    std::vector<uint32_t> docids;
    ASSERT_TRUE(snii::query::term_query(*logical, value_with_nul, &docids).ok());
    EXPECT_EQ(docids, (std::vector<uint32_t> {0}));
    ASSERT_TRUE(snii::query::term_query(*logical, "abc", &docids).ok());
    EXPECT_TRUE(docids.empty());
}

// A column writer pads CHAR to its length before the index sees it, so a CHAR(4) value is
// held to ignore_above as 4 bytes, whatever its own length; its term reads back up to its
// first '\0'. The value under a NULL is longer than the CHAR, as load lets it be, and is not
// read.
TEST_F(InvertedIndexWriterTest, ColumnWriterIndexesCharPaddedToItsLength) {
    TabletColumn column;
    column.set_name("c_char");
    column.set_unique_id(1);
    column.set_type(FieldType::OLAP_FIELD_TYPE_CHAR);
    column.set_length(4);
    column.set_is_nullable(true);
    auto values = ColumnString::create();
    for (const std::string value : {"ab", "longer than four", "cd", "efgh"}) {
        values->insert_data(value.data(), value.size());
    }
    auto null_map = ColumnUInt8::create();
    for (const uint8_t is_null : {0, 1, 0, 0}) {
        null_map->insert_value(is_null);
    }
    const auto rows = ColumnNullable::create(std::move(values), std::move(null_map));

    using Terms = std::vector<std::pair<std::string, std::vector<int>>>;
    auto terms = [&](uint32_t ignore_above) {
        const std::string rowset_id = fmt::format("clucene_char_padded_{}", ignore_above);
        TabletIndex index_meta;
        std::string index_path_prefix;
        write_clucene_keyword_index(
                column, rowset_id, ignore_above,
                [&](IndexFileWriter* index_file_writer) {
                    write_through_column_writer(column, char_column_meta(0, 4), rowset_id, *rows,
                                                {{0, 1}, {1, 2}, {3, 1}}, index_file_writer,
                                                &index_meta);
                },
                &index_meta, &index_path_prefix);
        return clucene_terms(index_path_prefix, InvertedIndexStorageFormatPB::V2, &index_meta);
    };
    EXPECT_EQ(terms(4), (Terms {{"ab", {0}}, {"cd", {2}}, {"efgh", {3}}}));
    EXPECT_EQ(terms(3), Terms {});
}

// The items of an ARRAY<CHAR> are padded once for the item writer and the index, from the
// batch's first item on.
TEST_F(InvertedIndexWriterTest, ArrayColumnWriterIndexesCharItemsPaddedToTheirLength) {
    TabletColumn column;
    column.set_name("c_array_char");
    column.set_unique_id(1);
    column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    column.set_is_nullable(false);
    TabletColumn item_column;
    item_column.set_name("item");
    item_column.set_type(FieldType::OLAP_FIELD_TYPE_CHAR);
    item_column.set_length(4);
    item_column.set_is_nullable(true);
    column.add_sub_column(item_column);
    ColumnMetaPB meta;
    meta.set_column_id(0);
    meta.set_unique_id(1);
    meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_ARRAY));
    meta.set_length(0);
    meta.set_encoding(DEFAULT_ENCODING);
    meta.set_compression(segment_v2::CompressionTypePB::LZ4F);
    meta.set_is_nullable(false);
    *meta.add_children_columns() = char_column_meta(1, 4);
    const auto rows = string_array_column({{"x"}, {"ab", std::nullopt}, {"abcd"}});

    using Terms = std::vector<std::pair<std::string, std::vector<int>>>;
    auto terms = [&](uint32_t ignore_above) {
        const std::string rowset_id = fmt::format("clucene_array_char_padded_{}", ignore_above);
        TabletIndex index_meta;
        std::string index_path_prefix;
        write_clucene_keyword_index(
                column, rowset_id, ignore_above,
                [&](IndexFileWriter* index_file_writer) {
                    write_through_column_writer(column, meta, rowset_id, *rows, {{0, 1}, {1, 2}},
                                                index_file_writer, &index_meta);
                },
                &index_meta, &index_path_prefix);
        return clucene_terms(index_path_prefix, InvertedIndexStorageFormatPB::V2, &index_meta);
    };
    EXPECT_EQ(terms(4), (Terms {{"ab", {1}}, {"abcd", {2}}, {"x", {0}}}));
    EXPECT_EQ(terms(3), Terms {});
}

// CLucene rejects a term with a NUL byte followed by more bytes and cuts one at a trailing NUL,
// so a keyword index leaves out every value with a NUL byte, as it does one over ignore_above:
// the row gets no term and stays out of the null bitmap, and the rows around it are indexed.
// Before, the first such value failed the whole write.
TEST_F(InvertedIndexWriterTest, CluceneKeywordLeavesOutValuesWithNulBytes) {
    TabletColumn column;
    column.set_name("c_varchar");
    column.set_unique_id(1);
    column.set_type(FieldType::OLAP_FIELD_TYPE_VARCHAR);
    column.set_length(32);
    column.set_is_nullable(true);

    const std::vector<std::string> values {
            "ok",
            std::string("a\0b", 3),
            std::string("\0lead", 5),
            std::string("trail\0", 6),
            std::string("\0", 1),
            "ok",
            "",
    };
    TabletIndex index_meta;
    std::string index_path_prefix;
    write_clucene_keyword_index(
            column, "clucene_keyword_nul_bytes", 256,
            [&](IndexFileWriter* index_file_writer) {
                std::unique_ptr<IndexColumnWriter> writer;
                ASSERT_TRUE(
                        IndexColumnWriter::create(&column, &writer, index_file_writer, &index_meta)
                                .ok());
                std::vector<Slice> slices(values.begin(), values.end());
                const Status st = writer->add_values(
                        reinterpret_cast<const uint8_t*>(slices.data()), slices.size());
                ASSERT_TRUE(st.ok()) << st;
                ASSERT_TRUE(writer->add_nulls(1).ok());
                ASSERT_TRUE(writer->finish().ok());
            },
            &index_meta, &index_path_prefix);

    using Terms = std::vector<std::pair<std::string, std::vector<int>>>;
    EXPECT_EQ(clucene_terms(index_path_prefix, InvertedIndexStorageFormatPB::V2, &index_meta),
              (Terms {{"", {6}}, {"ok", {0, 5}}}));

    auto file_reader = std::make_shared<IndexFileReader>(
            io::global_local_filesystem(), index_path_prefix, InvertedIndexStorageFormatPB::V2);
    ASSERT_TRUE(file_reader->init().ok());
    auto reader = StringTypeInvertedIndexReader::create_shared(&index_meta, file_reader);
    OlapReaderStatistics stats;
    RuntimeState runtime_state;
    TQueryOptions query_options;
    query_options.enable_inverted_index_searcher_cache = false;
    query_options.enable_inverted_index_query_cache = false;
    runtime_state.set_query_options(query_options);
    io::IOContext io_ctx;
    auto context = std::make_shared<IndexQueryContext>();
    context->io_ctx = &io_ctx;
    context->stats = &stats;
    context->runtime_state = &runtime_state;

    // Only the NULL row is in the null bitmap.
    InvertedIndexQueryCacheHandle null_bitmap_handle;
    ASSERT_TRUE(reader->read_null_bitmap(context, &null_bitmap_handle).ok());
    ASSERT_NE(null_bitmap_handle.get_bitmap(), nullptr);
    EXPECT_EQ(*null_bitmap_handle.get_bitmap(), roaring::Roaring({7}));

    const std::string field_name = std::to_string(column.unique_id());
    auto bitmap = std::make_shared<roaring::Roaring>();
    Status st = reader->query(context, field_name, Field::create_field<TYPE_VARCHAR>("ok"),
                              InvertedIndexQueryType::EQUAL_QUERY, bitmap);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(*bitmap, roaring::Roaring({0, 5}));
    // A value with a NUL byte is never in the index, so the rows answer it.
    for (const auto& value : {values[1], values[3], values[4]}) {
        bitmap = std::make_shared<roaring::Roaring>();
        st = reader->query(context, field_name, Field::create_field<TYPE_VARCHAR>(value),
                           InvertedIndexQueryType::EQUAL_QUERY, bitmap);
        EXPECT_TRUE(st.is<ErrorCode::INVERTED_INDEX_EVALUATE_SKIPPED>()) << st;
    }
}

// A CHAR value reaches the index padded with NULs to its length and reads back cut at its first
// NUL, so it is indexed as that prefix instead of failing the write.
TEST_F(InvertedIndexWriterTest, CluceneCharKeywordIndexesValueUpToFirstNul) {
    TabletColumn column;
    column.set_name("c_char");
    column.set_unique_id(1);
    column.set_type(FieldType::OLAP_FIELD_TYPE_CHAR);
    column.set_length(6);
    column.set_is_nullable(true);
    auto values = ColumnString::create();
    for (const auto& value : {std::string("ab"), std::string("a\0b", 3), std::string("abcdef"),
                              std::string("ab\0", 3)}) {
        values->insert_data(value.data(), value.size());
    }
    auto null_map = ColumnUInt8::create(4, 0);
    const auto rows = ColumnNullable::create(std::move(values), std::move(null_map));

    TabletIndex index_meta;
    std::string index_path_prefix;
    write_clucene_keyword_index(
            column, "clucene_char_keyword_nul_bytes", 256,
            [&](IndexFileWriter* index_file_writer) {
                write_through_column_writer(column, char_column_meta(0, 6),
                                            "clucene_char_keyword_nul_bytes", *rows, {{0, 4}},
                                            index_file_writer, &index_meta);
            },
            &index_meta, &index_path_prefix);
    // 'a\0b' reads back as 'a', and 'ab\0' as 'ab'.
    using Terms = std::vector<std::pair<std::string, std::vector<int>>>;
    EXPECT_EQ(clucene_terms(index_path_prefix, InvertedIndexStorageFormatPB::V2, &index_meta),
              (Terms {{"a", {1}}, {"ab", {0, 3}}, {"abcdef", {2}}}));
}

// An array item with a NUL byte is left out of its row's terms; the other items stay.
TEST_F(InvertedIndexWriterTest, CluceneKeywordArrayLeavesOutItemsWithNulBytes) {
    const auto column = string_array_column(
            {{"x", std::string("a\0b", 3)}, {std::string("\0", 1)}, {"y", std::nullopt}});
    const auto& col_array = assert_cast<const ColumnArray&>(*column);
    auto offsets = ColumnOffset64::create();
    rebase_offsets(col_array.get_offsets(), 0, 3, 0, offsets.get());

    const TabletColumn tablet_column = string_array_tablet_column();
    TabletIndex index_meta;
    std::string index_path_prefix;
    write_clucene_keyword_index(
            tablet_column, "clucene_string_array_nul_bytes", 256,
            [&](IndexFileWriter* index_file_writer) {
                std::unique_ptr<IndexColumnWriter> writer;
                ASSERT_TRUE(IndexColumnWriter::create(&tablet_column, &writer, index_file_writer,
                                                      &index_meta)
                                    .ok());
                StorageBuffers buffer;
                const Status st =
                        feed_array_index(writer.get(), FieldType::OLAP_FIELD_TYPE_VARCHAR,
                                         col_array.get_data(), 0, *offsets, nullptr, buffer);
                ASSERT_TRUE(st.ok()) << st;
                ASSERT_TRUE(writer->finish().ok());
            },
            &index_meta, &index_path_prefix);

    using Terms = std::vector<std::pair<std::string, std::vector<int>>>;
    EXPECT_EQ(clucene_terms(index_path_prefix, InvertedIndexStorageFormatPB::V2, &index_meta),
              (Terms {{"x", {0}}, {"y", {2}}}));
}

// Test case to verify .nrm file creation behavior with different tokenization settings
// This test verifies the change in inverted_index_writer.cpp lines 165-171
// where .nrm file is only created when field requires tokenization (_should_analyzer == true)
TEST_F(InvertedIndexWriterTest, NormsFileCreationWithTokenization) {
    // Test case 1: Create index with tokenization enabled (parser = "standard")
    // This should make _should_analyzer = true, and setOmitNorms(false) will be called
    // which should create .nrm file
    create_tokenized_index("test_with_analyzer", 0, true);

    auto tablet_schema = create_schema();
    auto index_meta_pb = std::make_unique<TabletIndexPB>();
    index_meta_pb->set_index_type(IndexType::INVERTED);
    index_meta_pb->set_index_id(1);
    index_meta_pb->set_index_name("test");
    index_meta_pb->clear_col_unique_id();
    index_meta_pb->add_col_unique_id(1); // c2 column id

    // Match the parser setting from create_tokenized_index(true)
    auto* properties = index_meta_pb->mutable_properties();
    (*properties)["parser"] = "standard";

    TabletIndex idx_meta_with_analyzer;
    idx_meta_with_analyzer.init_from_pb(*index_meta_pb.get());

    std::string index_path_prefix_with_analyzer {
            InvertedIndexDescriptor::get_index_file_path_prefix(
                    local_segment_path(kTestDir, "test_with_analyzer", 0))};

    // Check if .nrm file exists for tokenized index
    bool norms_exists_tokenized =
            check_norms_file_exists(index_path_prefix_with_analyzer, &idx_meta_with_analyzer);
    // When _should_analyzer == true, setOmitNorms(false) is called, so .nrm should be created
    EXPECT_TRUE(norms_exists_tokenized)
            << "Expected .nrm file to exist when tokenization is enabled (parser=standard) "
            << "because setOmitNorms(false) should be called";

    // Test case 2: Create index with tokenization disabled (parser = "none")
    // This should make _should_analyzer = false, and setOmitNorms(false) will NOT be called
    // which means .nrm file should NOT be created (or setOmitNorms defaults to true)
    create_tokenized_index("test_without_analyzer", 1, false);

    auto index_meta_pb2 = std::make_unique<TabletIndexPB>();
    index_meta_pb2->set_index_type(IndexType::INVERTED);
    index_meta_pb2->set_index_id(1);
    index_meta_pb2->set_index_name("test");
    index_meta_pb2->clear_col_unique_id();
    index_meta_pb2->add_col_unique_id(1); // c2 column id

    TabletIndex idx_meta_without_analyzer;
    idx_meta_without_analyzer.init_from_pb(*index_meta_pb2.get());

    std::string index_path_prefix_without_analyzer {
            InvertedIndexDescriptor::get_index_file_path_prefix(
                    local_segment_path(kTestDir, "test_without_analyzer", 1))};

    // Check if .nrm file exists for untokenized index
    bool norms_exists_untokenized =
            check_norms_file_exists(index_path_prefix_without_analyzer, &idx_meta_without_analyzer);
    // When _should_analyzer == false, setOmitNorms(false) is NOT called
    // This validates the fix: .nrm file should not be created for untokenized fields
    EXPECT_FALSE(norms_exists_untokenized)
            << "Expected .nrm file to NOT exist when tokenization is disabled (parser=none) "
            << "because setOmitNorms(false) is not called. This validates the fix in "
            << "inverted_index_writer.cpp where .nrm file creation depends on _should_analyzer.";
}

// The skip setting supplies the default for variant paths, including field_pattern indexes and
// extracted subcolumns. An explicit "norms" property overrides that default for each index.
TEST_F(InvertedIndexWriterTest, NormsFollowIndexNormsProperty) {
    auto make_index_meta = [](const std::string& index_suffix,
                              const std::map<std::string, std::string>& extra_properties) {
        TabletIndexPB index_meta_pb;
        index_meta_pb.set_index_type(IndexType::INVERTED);
        index_meta_pb.set_index_id(1);
        index_meta_pb.set_index_name("test");
        index_meta_pb.add_col_unique_id(1); // c2 column id
        (*index_meta_pb.mutable_properties())["parser"] = "standard";
        for (const auto& [key, value] : extra_properties) {
            (*index_meta_pb.mutable_properties())[key] = value;
        }
        TabletIndex index_meta;
        index_meta.init_from_pb(index_meta_pb);
        if (!index_suffix.empty()) {
            index_meta.set_escaped_escaped_index_suffix_path(index_suffix);
        }
        return index_meta;
    };
    auto path_prefix = [this](const std::string& rowset_id, int seg_id) {
        return std::string {InvertedIndexDescriptor::get_index_file_path_prefix(
                local_segment_path(kTestDir, rowset_id, seg_id))};
    };

    // an analyzed index writes norms wherever it sits, and only "norms" = "false" drops them
    test::set_config(config::inverted_index_skip_norms_for_variant, false);

    create_tokenized_index("plain_column_default", 0, true, "");
    TabletIndex plain_default = make_index_meta("", {});
    EXPECT_TRUE(check_norms_file_exists(path_prefix("plain_column_default", 0), &plain_default))
            << "an analyzed index must write .nrm by default";

    create_tokenized_index("plain_column_norms_off", 1, true, "", {{"norms", "false"}});
    TabletIndex plain_norms_off = make_index_meta("", {{"norms", "false"}});
    EXPECT_FALSE(
            check_norms_file_exists(path_prefix("plain_column_norms_off", 1), &plain_norms_off))
            << "norms = false must drop .nrm for an ordinary column index";

    create_tokenized_index("variant_subcolumn_default", 2, true, "v.s_host");
    TabletIndex subcolumn_default = make_index_meta("v.s_host", {});
    EXPECT_TRUE(check_norms_file_exists(path_prefix("variant_subcolumn_default", 2),
                                        &subcolumn_default))
            << "a variant subcolumn index must write .nrm by default too";

    create_tokenized_index("variant_subcolumn_norms_off", 3, true, "v.s_host",
                           {{"norms", "false"}});
    TabletIndex subcolumn_norms_off = make_index_meta("v.s_host", {{"norms", "false"}});
    EXPECT_FALSE(check_norms_file_exists(path_prefix("variant_subcolumn_norms_off", 3),
                                         &subcolumn_norms_off))
            << "norms = false must drop .nrm for a variant subcolumn index";

    create_tokenized_index("field_pattern_default", 4, true, "", {{"field_pattern", "s_*"}});
    TabletIndex field_pattern_default = make_index_meta("", {{"field_pattern", "s_*"}});
    EXPECT_TRUE(check_norms_file_exists(path_prefix("field_pattern_default", 4),
                                        &field_pattern_default))
            << "a field_pattern index must write .nrm by default too";

    // The config supplies the default for variant paths; an explicit property takes precedence.
    test::set_config(config::inverted_index_skip_norms_for_variant, true);

    create_tokenized_index("variant_subcolumn_skipped", 5, true, "v.s_host");
    TabletIndex subcolumn_skipped = make_index_meta("v.s_host", {});
    EXPECT_FALSE(check_norms_file_exists(path_prefix("variant_subcolumn_skipped", 5),
                                         &subcolumn_skipped))
            << "the config must drop .nrm for a variant subcolumn index";

    create_tokenized_index("variant_subcolumn_norms_on", 6, true, "v.s_host", {{"norms", "true"}});
    TabletIndex subcolumn_norms_on = make_index_meta("v.s_host", {{"norms", "true"}});
    EXPECT_TRUE(check_norms_file_exists(path_prefix("variant_subcolumn_norms_on", 6),
                                        &subcolumn_norms_on))
            << "norms = true must win over the config on a variant subcolumn index";

    create_tokenized_index("field_pattern_skipped", 7, true, "", {{"field_pattern", "s_*"}});
    TabletIndex field_pattern_skipped = make_index_meta("", {{"field_pattern", "s_*"}});
    EXPECT_FALSE(check_norms_file_exists(path_prefix("field_pattern_skipped", 7),
                                         &field_pattern_skipped))
            << "the config must drop .nrm for a field_pattern index";

    create_tokenized_index("plain_column_not_skipped", 8, true, "");
    TabletIndex plain_not_skipped = make_index_meta("", {});
    EXPECT_TRUE(
            check_norms_file_exists(path_prefix("plain_column_not_skipped", 8), &plain_not_skipped))
            << "the config must leave an ordinary column index alone";

    create_tokenized_index("field_pattern_norms_on", 9, true, "",
                           {{"field_pattern", "s_*"}, {"norms", "true"}});
    TabletIndex field_pattern_norms_on =
            make_index_meta("", {{"field_pattern", "s_*"}, {"norms", "true"}});
    EXPECT_TRUE(check_norms_file_exists(path_prefix("field_pattern_norms_on", 9),
                                        &field_pattern_norms_on));

    create_tokenized_index("variant_subcolumn_norms_off_config", 10, true, "v.s_host",
                           {{"norms", "false"}});
    EXPECT_FALSE(check_norms_file_exists(path_prefix("variant_subcolumn_norms_off_config", 10),
                                         &subcolumn_norms_off));
}

namespace {

// FieldInfos::OMIT_NORMS in the .fnm field bits, and FlagBits::SPARSE_NORMS in its flags.
constexpr uint8_t kOmitNormsBit = 0x10;
constexpr uint32_t kSparseNormsFlag = 1U << 1;
constexpr uint32_t kNormsLayoutRows = 3000;

// What a reader takes from one written index, for comparing the dense and sparse norms layouts.
struct NormsLayoutView {
    std::vector<std::string> files;
    int64_t norms_bytes = 0;
    bool has_norms = false;
    std::optional<uint64_t> token_count;
    // read through norms(field, bytes) before anything is cached, then through norms(field)
    std::vector<uint8_t> copied_norms;
    std::vector<uint8_t> cached_norms;
    // .frq, .prx, .tis and .tii, by file name
    std::map<std::string, std::string> postings_files;
    uint8_t fnm_bits = 0;
    uint32_t fnm_flags = 0;

    bool has_file_ending(std::string_view extension) const {
        return std::any_of(files.begin(), files.end(),
                           [&](const std::string& file) { return file.ends_with(extension); });
    }
};

TabletIndex make_norms_index_meta(const std::string& index_suffix) {
    TabletIndexPB index_meta_pb;
    index_meta_pb.set_index_type(IndexType::INVERTED);
    index_meta_pb.set_index_id(1);
    index_meta_pb.set_index_name("test");
    index_meta_pb.add_col_unique_id(1); // c2 column id
    (*index_meta_pb.mutable_properties())["parser"] = "standard";
    // positions make the writer compute the block-max data from the norms
    (*index_meta_pb.mutable_properties())["support_phrase"] = "true";
    TabletIndex index_meta;
    index_meta.init_from_pb(index_meta_pb);
    if (!index_suffix.empty()) {
        index_meta.set_escaped_escaped_index_suffix_path(index_suffix);
    }
    return index_meta;
}

// Rows 0, 7, 14, ... are NULL. Rows 11, 22, ... that are not NULL hold "", which an analyzed index
// adds as a document without the field. Every other row holds "common" and up to 39 more words, so
// the norms include lengths above 23, which the norm byte rounds, and the postings of "common" span
// many skip blocks.
std::string norms_layout_value(uint32_t row) {
    static const std::vector<std::string> words = {"alpha", "beta", "gamma", "delta"};
    std::string value;
    if (row % 11 != 0) {
        value = "common";
        for (uint32_t i = 0; i < row % 40; ++i) {
            value += " " + words[(row + i) % words.size()];
        }
    }
    return value;
}

using NormsRows = std::vector<std::optional<std::string>>;

NormsRows mixed_norms_rows() {
    NormsRows rows(kNormsLayoutRows);
    for (uint32_t row = 0; row < kNormsLayoutRows; ++row) {
        if (row % 7 != 0) {
            rows[row] = norms_layout_value(row);
        }
    }
    return rows;
}

void write_norms_layout_index(InvertedIndexWriterTest* fixture, const std::string& rowset_id,
                              const std::string& index_suffix, InvertedIndexStorageFormatPB format,
                              const NormsRows& rows = mixed_norms_rows()) {
    auto tablet_schema = fixture->create_schema();
    TabletIndex index_meta = make_norms_index_meta(index_suffix);
    const std::string prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            fixture->local_segment_path(fixture->kTestDir, rowset_id, 0))};
    auto fs = io::global_local_filesystem();
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(
            fs->create_file(InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer)
                    .ok());
    auto index_file_writer = std::make_unique<IndexFileWriter>(fs, prefix, rowset_id, 0, format,
                                                               std::move(file_writer));
    std::unique_ptr<IndexColumnWriter> column_writer;
    auto status = IndexColumnWriter::create(&tablet_schema->column(1), &column_writer,
                                            index_file_writer.get(), &index_meta);
    ASSERT_TRUE(status.ok()) << status;
    for (const auto& value : rows) {
        if (!value.has_value()) {
            status = column_writer->add_nulls(1);
        } else {
            Slice slice(*value);
            status = column_writer->add_values(reinterpret_cast<const uint8_t*>(&slice), 1);
        }
        ASSERT_TRUE(status.ok()) << status;
    }
    status = column_writer->finish();
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_TRUE(index_file_writer->begin_close().ok());
    ASSERT_TRUE(index_file_writer->finish_close().ok());
}

std::string read_whole_file(lucene::store::Directory* dir, const std::string& file) {
    std::unique_ptr<lucene::store::IndexInput> input(dir->openInput(file.c_str()));
    std::string bytes(input->length(), '\0');
    input->readBytes(reinterpret_cast<uint8_t*>(bytes.data()), static_cast<int32_t>(bytes.size()));
    input->close();
    return bytes;
}

// The field bits and flags of the single field in a .fnm file: field count, field name, field
// bits, index version, flags.
void read_fnm(lucene::store::Directory* dir, const std::string& file, NormsLayoutView* view) {
    std::unique_ptr<lucene::store::IndexInput> input(dir->openInput(file.c_str()));
    ASSERT_EQ(input->readVInt(), 1);
    TCHAR* name = input->readString();
    _CLDELETE_CARRAY(name);
    view->fnm_bits = input->readByte();
    ASSERT_EQ(input->readVInt(), static_cast<int32_t>(IndexVersion::kV4));
    view->fnm_flags = static_cast<uint32_t>(input->readVInt());
    input->close();
}

void read_norms_through_reader(lucene::store::Directory* dir, NormsLayoutView* view) {
    lucene::index::IndexReader* reader = lucene::index::IndexReader::open(dir);
    Defer close_reader {[&]() {
        reader->close();
        _CLLDELETE(reader);
    }};
    lucene::index::TermEnum* terms = reader->terms();
    ASSERT_TRUE(terms->next());
    const std::wstring field = terms->term(false)->field();
    terms->close();
    _CLLDELETE(terms);

    view->has_norms = reader->hasNorms(field.c_str());
    if (!view->has_norms) {
        return;
    }
    view->token_count = reader->sumTotalTermFreq(field.c_str());
    view->copied_norms.assign(reader->maxDoc(), 0);
    reader->norms(field.c_str(), view->copied_norms.data());
    const uint8_t* cached = reader->norms(field.c_str());
    ASSERT_NE(cached, nullptr);
    view->cached_norms.assign(cached, cached + reader->maxDoc());
}

void read_norms_layout_index(InvertedIndexWriterTest* fixture, const std::string& rowset_id,
                             const std::string& index_suffix, NormsLayoutView* view) {
    IndexFileReader file_reader(
            io::global_local_filesystem(),
            std::string {InvertedIndexDescriptor::get_index_file_path_prefix(
                    fixture->local_segment_path(fixture->kTestDir, rowset_id, 0))},
            InvertedIndexStorageFormatPB::V3);
    ASSERT_TRUE(file_reader.init().ok());
    TabletIndex index_meta = make_norms_index_meta(index_suffix);
    auto compound_reader = file_reader.open(&index_meta);
    ASSERT_TRUE(compound_reader.has_value());
    lucene::store::Directory* dir = compound_reader.value().get();
    dir->list(&view->files);
    for (const auto& file : view->files) {
        if (file.ends_with(".frq") || file.ends_with(".prx") || file.ends_with(".tis") ||
            file.ends_with(".tii")) {
            view->postings_files[file] = read_whole_file(dir, file);
        } else if (file.ends_with(".fnm")) {
            ASSERT_NO_FATAL_FAILURE(read_fnm(dir, file, view));
        } else if (file.ends_with(".nrm") || file.ends_with(".nrs")) {
            const int64_t length = dir->fileLength(file.c_str());
            ASSERT_GT(length, 0) << file;
            view->norms_bytes += length;
        }
    }
    ASSERT_NO_FATAL_FAILURE(read_norms_through_reader(dir, view));
}

// The files of each layout, and the .fnm field bits and flags.
void expect_norms_files(const NormsLayoutView& dense, const NormsLayoutView& sparse) {
    EXPECT_TRUE(dense.has_file_ending(".nrm"));
    EXPECT_FALSE(dense.has_file_ending(".nrs"));
    EXPECT_TRUE(sparse.has_file_ending(".nrs"));
    EXPECT_FALSE(sparse.has_file_ending(".nrm"));
    // A reader without sparse norms support derives omitNorms from this bit alone, so it sees no
    // norms instead of reading .nrs as dense norms.
    EXPECT_EQ(dense.fnm_bits & kOmitNormsBit, 0);
    EXPECT_NE(sparse.fnm_bits & kOmitNormsBit, 0);
    EXPECT_EQ(dense.fnm_flags & kSparseNormsFlag, 0U);
    EXPECT_NE(sparse.fnm_flags & kSparseNormsFlag, 0U);
}

// What scoring reads: whether there are norms, the token count and every norm byte.
void expect_same_norms(const NormsLayoutView& dense, const NormsLayoutView& sparse) {
    EXPECT_TRUE(dense.has_norms);
    EXPECT_TRUE(sparse.has_norms);
    ASSERT_TRUE(dense.token_count.has_value());
    EXPECT_GT(*dense.token_count, 0U);
    EXPECT_EQ(dense.token_count, sparse.token_count);
    ASSERT_EQ(dense.copied_norms.size(), kNormsLayoutRows);
    EXPECT_EQ(dense.copied_norms, dense.cached_norms);
    EXPECT_EQ(dense.copied_norms, sparse.copied_norms);
    EXPECT_EQ(dense.cached_norms, sparse.cached_norms);
}

// The postings files carry the block-max data that the writer computes from the norms.
void expect_same_postings(const NormsLayoutView& dense, const NormsLayoutView& sparse) {
    EXPECT_FALSE(dense.postings_files.empty());
    EXPECT_EQ(dense.postings_files, sparse.postings_files);
}

// Write the same rows to two V3 indexes and compare both reader APIs.
void write_and_compare_norms(InvertedIndexWriterTest* fixture, const NormsRows& rows,
                             NormsLayoutView* dense, NormsLayoutView* sparse) {
    const auto dense_rowset = UniqueId::gen_uid().to_string();
    const auto sparse_rowset = UniqueId::gen_uid().to_string();
    test::set_config(config::inverted_index_sparse_norms_for_variant, false);
    ASSERT_NO_FATAL_FAILURE(write_norms_layout_index(fixture, dense_rowset, "v.s_host",
                                                     InvertedIndexStorageFormatPB::V3, rows));
    test::set_config(config::inverted_index_sparse_norms_for_variant, true);
    ASSERT_NO_FATAL_FAILURE(write_norms_layout_index(fixture, sparse_rowset, "v.s_host",
                                                     InvertedIndexStorageFormatPB::V3, rows));
    ASSERT_NO_FATAL_FAILURE(read_norms_layout_index(fixture, dense_rowset, "v.s_host", dense));
    ASSERT_NO_FATAL_FAILURE(read_norms_layout_index(fixture, sparse_rowset, "v.s_host", sparse));
    expect_norms_files(*dense, *sparse);
    ASSERT_NO_FATAL_FAILURE(expect_same_norms(*dense, *sparse));
}

void check_sparse_norms_layout(InvertedIndexWriterTest* fixture, int32_t max_buffered_docs) {
    test::set_config(config::inverted_index_max_buffered_docs, max_buffered_docs);
    NormsLayoutView dense;
    NormsLayoutView sparse;
    ASSERT_NO_FATAL_FAILURE(write_and_compare_norms(fixture, mixed_norms_rows(), &dense, &sparse));
    // equal norms must not be equal by being all defaults: the lengths 1 to 40 encode apart
    EXPECT_GT(std::set<uint8_t>(dense.copied_norms.begin(), dense.copied_norms.end()).size(), 20U);
    expect_same_postings(dense, sparse);
}

} // namespace

TEST_F(InvertedIndexWriterTest, DelayedArrayFieldsUseWriterNormsSnapshot) {
    test::set_config(config::inverted_index_skip_norms_for_variant, false);
    test::set_config(config::inverted_index_sparse_norms_for_variant, false);

    auto column = string_array_tablet_column();
    column.set_unique_id(-1);
    column.set_parent_unique_id(1);
    column.set_name("v.s_host");
    column.set_path_info(PathInData(column.name()));
    auto index = make_norms_index_meta(column.suffix_path());

    auto write_array = [&](NormsLayoutView* view) {
        const auto rowset = UniqueId::gen_uid().to_string();
        const std::string prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
                local_segment_path(kTestDir, rowset, 0))};
        auto fs = io::global_local_filesystem();
        io::FileWriterPtr file;
        ASSERT_TRUE(fs->create_file(InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file)
                            .ok());
        IndexFileWriter file_writer(fs, prefix, rowset, 0, InvertedIndexStorageFormatPB::V3,
                                    std::move(file));
        std::unique_ptr<IndexColumnWriter> writer;
        ASSERT_TRUE(IndexColumnWriter::create(&column, &writer, &file_writer, &index).ok());

        // ARRAY creates its fields on the first add. Only the second writer starts with sparse on.
        test::set_config(config::inverted_index_sparse_norms_for_variant, true);
        const Slice values[] = {Slice("red fox"), Slice("jumps"), Slice("blue moon")};
        const uint64_t offsets[] = {0, 2, 2, 3};
        ASSERT_TRUE(writer->add_array_values(sizeof(Slice),
                                             reinterpret_cast<const uint8_t*>(values), nullptr,
                                             offsets, 3)
                            .ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(file_writer.begin_close().ok());
        ASSERT_TRUE(file_writer.finish_close().ok());

        ASSERT_NO_FATAL_FAILURE(read_norms_layout_index(this, rowset, column.suffix_path(), view));
        EXPECT_TRUE(view->has_norms);
        EXPECT_EQ(view->token_count, 5U);
        // Two array items contribute three tokens, the empty array gets the default norm.
        EXPECT_EQ(view->copied_norms, (std::vector<uint8_t> {3, 1, 2}));
        EXPECT_EQ(view->cached_norms, view->copied_norms);
    };
    NormsLayoutView dense;
    NormsLayoutView sparse;
    ASSERT_NO_FATAL_FAILURE(write_array(&dense));
    ASSERT_NO_FATAL_FAILURE(write_array(&sparse));
    expect_norms_files(dense, sparse);
}

// A variant path index under storage format V3 keeps its norms in the sparse .nrs file while
// inverted_index_sparse_norms_for_variant is on. A reader must decode the same norm bytes and the
// same token count as from dense .nrm norms, and the postings files must be byte for byte the
// same, so scores cannot change.
TEST_F(InvertedIndexWriterTest, SparseNormsDecodeToDenseNorms) {
    // one CLucene segment
    ASSERT_NO_FATAL_FAILURE(check_sparse_norms_layout(this, -1));
    // three: 1000 buffered documents flush the norms buffers twice before the writer closes
    ASSERT_NO_FATAL_FAILURE(check_sparse_norms_layout(this, 1000));
}

TEST_F(InvertedIndexWriterTest, SparseNormsReduceSizeForRareVariantPath) {
    test::set_config(config::inverted_index_skip_norms_for_variant, false);
    test::set_config(config::inverted_index_max_buffered_docs, 1000);
    // One row in 100 has two tokens. Missing rows get the default norm of one.
    constexpr uint32_t stride = 100;
    NormsRows rows(kNormsLayoutRows);
    std::vector<uint8_t> expected(kNormsLayoutRows, 1);
    for (uint32_t row = 0; row < kNormsLayoutRows; row += stride) {
        rows[row] = "red fox";
        expected[row] = 2;
    }

    NormsLayoutView dense;
    NormsLayoutView sparse;
    ASSERT_NO_FATAL_FAILURE(write_and_compare_norms(this, rows, &dense, &sparse));
    EXPECT_EQ(dense.token_count, 2U * (kNormsLayoutRows / stride));
    EXPECT_EQ(dense.copied_norms, expected);

    ASSERT_GT(dense.norms_bytes, 0);
    ASSERT_GT(sparse.norms_bytes, 0);
    RecordProperty("dense_norms_bytes", std::to_string(dense.norms_bytes));
    RecordProperty("sparse_norms_bytes", std::to_string(sparse.norms_bytes));
    // At 1% occupancy, half the dense size leaves ample room for bitmaps and segment headers.
    EXPECT_LT(sparse.norms_bytes, dense.norms_bytes / 2);
}

// Explicit norms override the skip default. With both switches on, only an opted-in
// VARIANT path writes norms, and they must still be sparse and readable.
TEST_F(InvertedIndexWriterTest, SparseNormsRespectExplicitNorms) {
    test::set_config(config::inverted_index_skip_norms_for_variant, true);
    test::set_config(config::inverted_index_sparse_norms_for_variant, true);

    auto check_path = [&](const std::string& rowset,
                          const std::map<std::string, std::string>& properties, bool expect_norms) {
        SCOPED_TRACE(rowset);
        ASSERT_NO_FATAL_FAILURE(create_tokenized_index(rowset, 0, true, "v.s_host", properties,
                                                       InvertedIndexStorageFormatPB::V3));
        NormsLayoutView view;
        ASSERT_NO_FATAL_FAILURE(read_norms_layout_index(this, rowset, "v.s_host", &view));
        EXPECT_FALSE(view.has_file_ending(".nrm"));
        EXPECT_EQ(view.has_file_ending(".nrs"), expect_norms);
        EXPECT_EQ(view.has_norms, expect_norms);
        if (expect_norms) {
            // create_tokenized_index writes three two-token documents.
            EXPECT_EQ(view.cached_norms, std::vector<uint8_t>(3, 2));
            EXPECT_EQ(view.copied_norms, view.cached_norms);
        }
    };
    ASSERT_NO_FATAL_FAILURE(check_path("sparse_norms_on", {{"norms", "true"}}, true));
    ASSERT_NO_FATAL_FAILURE(check_path("sparse_norms_off", {{"norms", "false"}}, false));
    ASSERT_NO_FATAL_FAILURE(check_path("sparse_norms_default", {}, false));
}

// The config leaves an ordinary column index and a V2 variant path index dense: only a V3 field
// persists the flags that mark sparse norms.
TEST_F(InvertedIndexWriterTest, SparseNormsOnlyForV3VariantPaths) {
    test::set_config(config::inverted_index_sparse_norms_for_variant, true);

    ASSERT_NO_FATAL_FAILURE(write_norms_layout_index(this, "sparse_norms_plain", "",
                                                     InvertedIndexStorageFormatPB::V3));
    NormsLayoutView plain_column;
    ASSERT_NO_FATAL_FAILURE(read_norms_layout_index(this, "sparse_norms_plain", "", &plain_column));
    EXPECT_TRUE(plain_column.has_file_ending(".nrm"));
    EXPECT_FALSE(plain_column.has_file_ending(".nrs"));
    EXPECT_EQ(plain_column.fnm_flags & kSparseNormsFlag, 0U);

    ASSERT_NO_FATAL_FAILURE(write_norms_layout_index(this, "sparse_norms_v2", "v.s_host",
                                                     InvertedIndexStorageFormatPB::V2));
    IndexFileReader v2_reader(io::global_local_filesystem(),
                              std::string {InvertedIndexDescriptor::get_index_file_path_prefix(
                                      local_segment_path(kTestDir, "sparse_norms_v2", 0))},
                              InvertedIndexStorageFormatPB::V2);
    ASSERT_TRUE(v2_reader.init().ok());
    TabletIndex v2_index_meta = make_norms_index_meta("v.s_host");
    auto v2_dir = v2_reader.open(&v2_index_meta);
    ASSERT_TRUE(v2_dir.has_value());
    NormsLayoutView v2_variant_path;
    v2_dir.value()->list(&v2_variant_path.files);
    EXPECT_TRUE(v2_variant_path.has_file_ending(".nrm"));
    EXPECT_FALSE(v2_variant_path.has_file_ending(".nrs"));
}

} // namespace doris::segment_v2
