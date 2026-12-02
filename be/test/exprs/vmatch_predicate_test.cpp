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

#include "exprs/vmatch_predicate.h"

#include <gtest/gtest.h>

#include <array>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/cast_set.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/primitive_type.h"
#include "core/field.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "io/fs/local_file_system.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_query_context.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/clucene/clucene_index_reader.h"
#include "storage/index/inverted/common/inverted_index_cache.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/index/inverted/snii/snii_index_reader.h"
#include "storage/olap_common.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/tablet/tablet_schema.h"
#include "util/slice.h"

namespace doris {
namespace {

TExprNode make_match_node(const std::string& analyzer_name, const std::string& parser_type) {
    TMatchPredicate match_predicate;
    match_predicate.__set_analyzer_name(analyzer_name);
    match_predicate.__set_parser_type(parser_type);
    match_predicate.__set_parser_mode("");

    TExprNode node;
    node.__set_node_type(TExprNodeType::MATCH_PRED);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_num_children(2);
    node.__set_match_predicate(match_predicate);
    return node;
}

TEST(VMatchPredicateTest, ExplicitNoneKeepsSelectionKeyWithoutAnalyzer) {
    auto predicate = VMatchPredicate::create_shared(make_match_node("none", "english"));
    const auto* analyzer_ctx = predicate->query_analyzer_ctx();

    EXPECT_EQ(predicate->get_analyzer_key(), "none");
    EXPECT_FALSE(analyzer_ctx->requires_analysis());
    EXPECT_EQ(analyzer_ctx->analyzer, nullptr);
    EXPECT_EQ(analyzer_ctx->analyzer_provider, nullptr);
}

TEST(VMatchPredicateTest, ResolvesBuiltinAndFallbackExecutionModes) {
    struct TestCase {
        std::string analyzer_name;
        std::string parser_type;
        std::string expected_key;
        InvertedIndexParserType expected_parser;
        bool requires_analysis;
    };
    const std::array test_cases {
            TestCase {"english", "chinese", "english", InvertedIndexParserType::PARSER_ENGLISH,
                      true},
            TestCase {"", "standard", "", InvertedIndexParserType::PARSER_STANDARD, true},
            TestCase {"", "unknown", "", InvertedIndexParserType::PARSER_UNKNOWN, true},
            TestCase {"", "", "", InvertedIndexParserType::PARSER_UNKNOWN, true},
    };

    for (const auto& test_case : test_cases) {
        auto predicate = VMatchPredicate::create_shared(
                make_match_node(test_case.analyzer_name, test_case.parser_type));
        const auto* analyzer_ctx = predicate->query_analyzer_ctx();

        EXPECT_EQ(predicate->get_analyzer_key(), test_case.expected_key);
        EXPECT_TRUE(analyzer_ctx->analyzer_name.empty());
        EXPECT_EQ(analyzer_ctx->parser_type, test_case.expected_parser);
        EXPECT_EQ(analyzer_ctx->requires_analysis(), test_case.requires_analysis);
        EXPECT_EQ(analyzer_ctx->analyzer != nullptr, test_case.requires_analysis);
        EXPECT_EQ(analyzer_ctx->analyzer_provider != nullptr, test_case.requires_analysis);
    }
}

// One ARRAY<STRING> row per entry; nullopt is a NULL element.
using ArrayRow = std::vector<std::optional<std::string>>;

// Runs one MATCH call over an ARRAY<STRING> column that has an english phrase index in the given
// storage format: by rows as the segment iterator and the scanner run it, and on the index.
class ArrayPhraseIndexParityTest : public testing::Test {
protected:
    static constexpr const char* kTestDir = "./ut_dir/vmatch_predicate_array_phrase_test";
    static constexpr int64_t kIndexId = 7130101;

    void SetUp() override {
        auto* env = ExecEnv::GetInstance();
        _previous_query_cache = env->get_inverted_index_query_cache();
        _previous_searcher_cache = env->get_inverted_index_searcher_cache();
        _query_cache.reset(segment_v2::InvertedIndexQueryCache::create_global_cache(1024 * 1024));
        _searcher_cache.reset(
                segment_v2::InvertedIndexSearcherCache::create_global_instance(1024 * 1024, 1));
        env->set_inverted_index_query_cache(_query_cache.get());
        env->set_inverted_index_searcher_cache(_searcher_cache.get());

        TQueryOptions options;
        options.__set_enable_match_without_inverted_index(true);
        options.__set_enable_inverted_index_query_cache(false);
        options.__set_enable_inverted_index_searcher_cache(false);
        _runtime_state.set_query_options(options);

        TabletIndexPB index_pb;
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.set_index_id(kIndexId);
        index_pb.set_index_name("array_phrase_index");
        index_pb.add_col_unique_id(0);
        (*index_pb.mutable_properties())["parser"] = "english";
        (*index_pb.mutable_properties())["support_phrase"] = "true";
        _index_meta.init_from_pb(index_pb);

        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(kTestDir).ok());
    }

    void TearDown() override {
        auto* env = ExecEnv::GetInstance();
        env->set_inverted_index_query_cache(_previous_query_cache);
        env->set_inverted_index_searcher_cache(_previous_searcher_cache);
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }

    void write_index(InvertedIndexStorageFormatPB format, const std::string& prefix) {
        TabletColumn column;
        column.set_unique_id(0);
        column.set_name("arr");
        column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
        column.set_is_nullable(true);
        TabletColumn element;
        element.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
        element.set_is_nullable(true);
        column.add_sub_column(element);

        std::vector<Slice> elements;
        std::vector<uint8_t> element_nulls;
        std::vector<uint64_t> offsets {0};
        for (const auto& row : _rows) {
            for (const auto& value : row) {
                elements.emplace_back(value.has_value() ? Slice(*value) : Slice());
                element_nulls.push_back(value.has_value() ? 0 : 1);
            }
            offsets.push_back(elements.size());
        }
        const std::vector<uint8_t> row_nulls(_rows.size(), 0);

        auto fs = io::global_local_filesystem();
        io::FileWriterPtr file_writer;
        ASSERT_TRUE(
                fs->create_file(segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(prefix),
                                &file_writer)
                        .ok());
        segment_v2::IndexFileWriter index_file_writer(fs, prefix, "array_phrase_rowset", 0, format,
                                                      std::move(file_writer));
        std::unique_ptr<segment_v2::IndexColumnWriter> writer;
        ASSERT_TRUE(segment_v2::IndexColumnWriter::create(&column, &writer, &index_file_writer,
                                                          &_index_meta)
                            .ok());
        ASSERT_TRUE(writer->add_array_values(sizeof(Slice),
                                             reinterpret_cast<const uint8_t*>(elements.data()),
                                             element_nulls.data(), offsets.data(), _rows.size())
                            .ok());
        ASSERT_TRUE(writer->add_array_nulls(row_nulls.data(), _rows.size()).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(index_file_writer.begin_close().ok());
        ASSERT_TRUE(index_file_writer.finish_close().ok());
    }

    ColumnPtr make_array_column() const {
        auto strings = ColumnString::create();
        auto element_nulls = ColumnUInt8::create();
        auto offsets = ColumnArray::ColumnOffsets::create();
        for (const auto& row : _rows) {
            for (const auto& value : row) {
                const std::string data = value.value_or("");
                strings->insert_data(data.data(), data.size());
                element_nulls->get_data().push_back(value.has_value() ? 0 : 1);
            }
            offsets->get_data().push_back(strings->size());
        }
        return ColumnArray::create(
                ColumnNullable::create(std::move(strings), std::move(element_nulls)),
                std::move(offsets));
    }

    struct Answers {
        std::vector<bool> by_rows_in_segment;
        std::vector<bool> by_rows_in_scanner;
        std::vector<bool> on_index;
    };

    std::unique_ptr<segment_v2::IndexIterator> open_index(InvertedIndexStorageFormatPB format,
                                                          const std::string& prefix) {
        auto file_reader = std::make_shared<segment_v2::IndexFileReader>(
                io::global_local_filesystem(), prefix, format);
        EXPECT_TRUE(file_reader->init().ok());
        std::shared_ptr<segment_v2::IndexReader> reader;
        if (format == InvertedIndexStorageFormatPB::SNII) {
            reader = segment_v2::SniiIndexReader::create_shared(
                    &_index_meta, file_reader, segment_v2::InvertedIndexReaderType::FULLTEXT,
                    _rows.size(), /*column_is_array=*/true);
        } else {
            reader = segment_v2::FullTextIndexReader::create_shared(
                    &_index_meta, file_reader, _rows.size(), /*column_is_array=*/true);
        }
        std::unique_ptr<segment_v2::IndexIterator> iterator;
        EXPECT_TRUE(reader->new_iterator(&iterator).ok());
        auto query_context = std::make_shared<segment_v2::IndexQueryContext>();
        query_context->runtime_state = &_runtime_state;
        query_context->stats = &_stats;
        query_context->io_ctx = &_io_context;
        iterator->set_context(query_context);
        return iterator;
    }

    static VExprSPtr make_match_predicate(const std::string& function_name,
                                          const std::string& query, const DataTypePtr& array_type) {
        const DataTypePtr string_type = std::make_shared<DataTypeString>();
        TExprNode node = make_match_node("", "english");
        TFunctionName name;
        name.__set_function_name(function_name);
        TFunction function;
        function.__set_name(name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_arg_types({array_type->to_thrift(), string_type->to_thrift()});
        function.__set_ret_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
        function.__set_has_var_args(false);
        node.__set_fn(function);
        node.__set_is_nullable(false);
        auto predicate = VMatchPredicate::create_shared(node);
        predicate->add_child(VSlotRef::create_shared(0, 0, 0, array_type, "arr"));
        predicate->add_child(
                VLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(query)));
        return predicate;
    }

    // Returns the answer of every row by row evaluation and on the index.
    Answers run_match(InvertedIndexStorageFormatPB format, const std::string& function_name,
                      const std::string& query) {
        const std::string prefix = std::string(kTestDir) + "/" +
                                   InvertedIndexStorageFormatPB_Name(format) + "_" + function_name;
        write_index(format, prefix);
        std::vector<std::unique_ptr<segment_v2::IndexIterator>> iterators;
        iterators.push_back(open_index(format, prefix));

        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(format);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);
        auto segment = std::make_shared<segment_v2::Segment>(0, RowsetId(), tablet_schema,
                                                             InvertedIndexFileInfo());
        const DataTypePtr array_type =
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>()));
        std::vector<IndexFieldNameAndTypePair> storage_types {{"0", array_type}};
        std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> index_status;
        segment_v2::ColumnIteratorOptions column_options;
        auto index_context = std::make_shared<IndexExecContext>(
                iterators, storage_types, index_status, nullptr, segment.get(), column_options,
                std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {}));

        // SegmentIterator gives its contexts the index and the segment's format.
        auto predicate = make_match_predicate(function_name, query, array_type);
        VExprContext context(predicate);
        context.set_index_context(index_context);
        context.set_inverted_index_storage_format(format);
        EXPECT_TRUE(context.prepare(&_runtime_state, RowDescriptor {}).ok());
        EXPECT_TRUE(context.open(&_runtime_state).ok());
        // The scanner gives its conjuncts and projections only the tablet's format.
        VExprContextSPtr scanner_context;
        EXPECT_TRUE(context.clone(&_runtime_state, scanner_context).ok());
        scanner_context->set_inverted_index_storage_format(format);

        Block block;
        block.insert({make_array_column(), array_type, "arr"});
        Answers answers;
        ColumnPtr row_result;
        const auto row_status = context.execute(&block, row_result);
        EXPECT_TRUE(row_status.ok()) << row_status;
        ColumnPtr scanner_result;
        const auto scanner_status = scanner_context->execute(&block, scanner_result);
        EXPECT_TRUE(scanner_status.ok()) << scanner_status;
        const auto index_eval_status =
                context.evaluate_inverted_index(cast_set<uint32_t>(_rows.size()));
        EXPECT_TRUE(index_eval_status.ok()) << index_eval_status;
        const auto* index_result = index_context->get_index_result_for_expr(predicate.get());
        EXPECT_NE(index_result, nullptr);
        if (!row_status.ok() || !scanner_status.ok() || index_result == nullptr) {
            return answers;
        }
        for (size_t row = 0; row < _rows.size(); ++row) {
            answers.by_rows_in_segment.push_back(row_result->get_bool(row));
            answers.by_rows_in_scanner.push_back(scanner_result->get_bool(row));
            answers.on_index.push_back(index_result->get_data_bitmap()->contains(row));
        }
        return answers;
    }

    void check_parity(InvertedIndexStorageFormatPB format, const std::vector<bool>& expected) {
        for (const auto& [function_name, query] :
             std::vector<std::pair<std::string, std::string>> {{"match_phrase", "hello world"},
                                                               {"match_phrase_prefix", "hello wor"},
                                                               {"match_phrase_edge", "llo wor"}}) {
            SCOPED_TRACE(InvertedIndexStorageFormatPB_Name(format) + " " + function_name + " '" +
                         query + "'");
            const auto answers = run_match(format, function_name, query);
            EXPECT_EQ(answers.on_index, expected);
            EXPECT_EQ(answers.by_rows_in_segment, answers.on_index);
            EXPECT_EQ(answers.by_rows_in_scanner, answers.on_index);
        }
    }

    const std::vector<ArrayRow> _rows {
            {"hello", "world"},              // the phrase spans two elements
            {"hello world"},                 // the phrase is inside one element
            {"say hello", "world peace"},    // the phrase spans two elements
            {"hello", "", "world"},          // an empty element sits between
            {"hello", std::nullopt, "world"} // a NULL element sits between
    };
    TabletIndex _index_meta;
    RuntimeState _runtime_state;
    OlapReaderStatistics _stats;
    io::IOContext _io_context;
    std::unique_ptr<segment_v2::InvertedIndexQueryCache> _query_cache;
    std::unique_ptr<segment_v2::InvertedIndexSearcherCache> _searcher_cache;
    segment_v2::InvertedIndexQueryCache* _previous_query_cache = nullptr;
    segment_v2::InvertedIndexSearcherCache* _previous_searcher_cache = nullptr;
};

// SNII leaves an empty position between array elements, so a phrase never spans two of them.
TEST_F(ArrayPhraseIndexParityTest, SniiRowsKeepTheElementGapOfTheIndex) {
    check_parity(InvertedIndexStorageFormatPB::SNII, {false, true, false, false, false});
}

// CLucene leaves no gap, so a phrase spans elements, and empty or NULL ones between them.
TEST_F(ArrayPhraseIndexParityTest, CluceneRowsLetPhrasesSpanElements) {
    check_parity(InvertedIndexStorageFormatPB::V2, {true, true, true, true, true});
}

} // namespace
} // namespace doris
