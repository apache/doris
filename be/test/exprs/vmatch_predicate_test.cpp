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
#include <future>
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
#include "runtime/memory/cache_manager.h"
#include "runtime/runtime_state.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_query_context.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/analysis/analyzer/analyzer.h"
#include "storage/index/inverted/common/inverted_index_cache.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/index/inverted/reader/predicate_collector.h"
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

TEST(VMatchPredicateTest, QueryOverrideKeepsIndexAnalysisAndReaderIdentity) {
    using segment_v2::inverted_index::InvertedIndexAnalyzer;
    auto node = make_match_node("standard", "standard");
    node.match_predicate.__set_parser_lowercase(false);
    node.match_predicate.__set_char_filter_map({{"char_filter_type", "char_replace"},
                                                {"char_filter_pattern", "X"},
                                                {"char_filter_replacement", " "}});
    auto original = VMatchPredicate::create_shared(node);
    TSearchAnalyzer query;
    query.__set_name("standard");
    node.match_predicate.__set_search_analyzer(query);
    auto overridden = VMatchPredicate::create_shared(node);
    EXPECT_EQ(original->get_analyzer_key(), overridden->get_analyzer_key());
    EXPECT_NE(original->get_digest(42), overridden->get_digest(42));
    const auto* ctx = overridden->query_analyzer_ctx();
    const std::string value = "RedXBlue";
    auto written = InvertedIndexAnalyzer::get_analyse_result(value, *ctx->get_analyzer());
    ASSERT_EQ(2, written.size());
    EXPECT_EQ("Red", written[0].get_single_term());
    EXPECT_EQ("Blue", written[1].get_single_term());
    auto scored = scoring_collection_detail::analyze_plain_query(value, *ctx);
    ASSERT_TRUE(scored.has_value());
    ASSERT_EQ(1, scored->size());
    EXPECT_EQ("redxblue", scored->front().get_single_term());
    EXPECT_TRUE(
            InvertedIndexAnalyzer::get_analyse_result("!!!", *ctx->get_query_analyzer()).empty());

    // Concurrent predicates for the same field must not change the index's filter or each other.
    auto analyze = [&value](const InvertedIndexAnalyzerCtx* analyzer) {
        return InvertedIndexAnalyzer::get_analyse_result(value, *analyzer->get_query_analyzer());
    };
    auto first = std::async(std::launch::async, analyze, original->query_analyzer_ctx());
    auto second = std::async(std::launch::async, analyze, ctx);
    EXPECT_EQ(2, first.get().size());
    auto result = second.get();
    ASSERT_EQ(1, result.size());
    EXPECT_EQ("redxblue", result[0].get_single_term());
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

using ArrayRow = std::vector<std::optional<std::string>>;

class ArrayPhraseSniiParityTest : public testing::Test {
protected:
    static constexpr const char* kTestDir = "./ut_dir/vmatch_predicate_array_phrase_test";
    static constexpr int64_t kIndexId = 7130101;

    void SetUp() override {
        auto* env = ExecEnv::GetInstance();
        _previous_cache_manager = env->get_cache_manager();
        _cache_manager.reset(CacheManager::create_global_instance());
        env->set_cache_manager(_cache_manager.get());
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
        _query_cache.reset();
        _searcher_cache.reset();
        env->set_cache_manager(_previous_cache_manager);
        _cache_manager.reset();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }

    Status write_snii_index(const std::string& prefix) {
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
        RETURN_IF_ERROR(fs->create_file(
                segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer));
        segment_v2::IndexFileWriter index_file_writer(fs, prefix, "array_phrase_rowset", 0,
                                                      InvertedIndexStorageFormatPB::SNII,
                                                      std::move(file_writer));
        std::unique_ptr<segment_v2::IndexColumnWriter> writer;
        RETURN_IF_ERROR(segment_v2::IndexColumnWriter::create(&column, &writer, &index_file_writer,
                                                              &_index_meta));
        RETURN_IF_ERROR(writer->add_array_values(
                sizeof(Slice), reinterpret_cast<const uint8_t*>(elements.data()),
                element_nulls.data(), offsets.data(), _rows.size()));
        RETURN_IF_ERROR(writer->add_array_nulls(row_nulls.data(), _rows.size()));
        RETURN_IF_ERROR(writer->finish());
        RETURN_IF_ERROR(index_file_writer.begin_close());
        return index_file_writer.finish_close();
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

    Status open_snii_index(const std::string& prefix,
                           std::unique_ptr<segment_v2::IndexIterator>* iterator) {
        auto file_reader = std::make_shared<segment_v2::IndexFileReader>(
                io::global_local_filesystem(), prefix, InvertedIndexStorageFormatPB::SNII);
        RETURN_IF_ERROR(file_reader->init());
        auto reader = segment_v2::SniiIndexReader::create_shared(
                &_index_meta, file_reader, segment_v2::InvertedIndexReaderType::FULLTEXT,
                _rows.size(), /*column_is_array=*/true);
        RETURN_IF_ERROR(reader->new_iterator(iterator));
        auto query_context = std::make_shared<segment_v2::IndexQueryContext>();
        query_context->runtime_state = &_runtime_state;
        query_context->stats = &_stats;
        query_context->io_ctx = &_io_context;
        (*iterator)->set_context(query_context);
        return Status::OK();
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

    const std::vector<ArrayRow> _rows {
            {"hello", "world"},        {"hello world"},
            {"hello", "", "world"},    {"hello", std::nullopt, "world"},
            {"prefix", "hello world"},
    };

    TabletIndex _index_meta;
    RuntimeState _runtime_state;
    OlapReaderStatistics _stats;
    io::IOContext _io_context;
    CacheManager* _previous_cache_manager = nullptr;
    std::unique_ptr<CacheManager> _cache_manager;
    segment_v2::InvertedIndexQueryCache* _previous_query_cache = nullptr;
    segment_v2::InvertedIndexSearcherCache* _previous_searcher_cache = nullptr;
    std::unique_ptr<segment_v2::InvertedIndexQueryCache> _query_cache;
    std::unique_ptr<segment_v2::InvertedIndexSearcherCache> _searcher_cache;
};

TEST_F(ArrayPhraseSniiParityTest, SniiIndexAndRowFallbackAgreeOnElementBoundaries) {
    const DataTypePtr array_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>()));
    const std::vector<bool> expected {false, true, false, false, true};

    for (const auto& [function_name, query] :
         std::vector<std::pair<std::string, std::string>> {{"match_phrase", "hello world"},
                                                           {"match_phrase_prefix", "hello wor"},
                                                           {"match_phrase_edge", "llo wor"}}) {
        SCOPED_TRACE(function_name + " '" + query + "'");
        const std::string prefix = std::string(kTestDir) + "/snii_" + function_name;
        const Status write_status = write_snii_index(prefix);
        ASSERT_TRUE(write_status.ok()) << write_status;
        std::unique_ptr<segment_v2::IndexIterator> iterator;
        const Status open_status = open_snii_index(prefix, &iterator);
        ASSERT_TRUE(open_status.ok()) << open_status;
        std::vector<std::unique_ptr<segment_v2::IndexIterator>> iterators;
        iterators.push_back(std::move(iterator));

        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::SNII);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);
        auto segment = std::make_shared<segment_v2::Segment>(0, RowsetId(), tablet_schema,
                                                             InvertedIndexFileInfo());
        std::vector<IndexFieldNameAndTypePair> storage_types {{"0", array_type}};
        std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> index_status;
        segment_v2::ColumnIteratorOptions column_options;
        auto index_context = std::make_shared<IndexExecContext>(
                iterators, storage_types, index_status, nullptr, segment.get(), column_options,
                std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {}));

        auto predicate = make_match_predicate(function_name, query, array_type);
        VExprContext index_expr_ctx(predicate);
        index_expr_ctx.set_index_context(index_context);
        ASSERT_TRUE(index_expr_ctx.prepare(&_runtime_state, RowDescriptor {}).ok());
        ASSERT_TRUE(index_expr_ctx.open(&_runtime_state).ok());
        ASSERT_TRUE(index_expr_ctx.evaluate_inverted_index(cast_set<uint32_t>(_rows.size())).ok());
        const auto* index_result = index_context->get_index_result_for_expr(predicate.get());
        ASSERT_NE(index_result, nullptr);

        // Row fallback without any segment or storage-format context matches element-isolated
        // phrase semantics directly.
        auto row_predicate = make_match_predicate(function_name, query, array_type);
        VExprContext row_expr_ctx(row_predicate);
        ASSERT_TRUE(row_expr_ctx.prepare(&_runtime_state, RowDescriptor {}).ok());
        ASSERT_TRUE(row_expr_ctx.open(&_runtime_state).ok());
        Block block;
        block.insert({make_array_column(), array_type, "arr"});
        ColumnPtr row_result;
        ASSERT_TRUE(row_expr_ctx.execute(&block, row_result).ok());

        std::vector<bool> on_index;
        std::vector<bool> by_rows;
        for (size_t row = 0; row < _rows.size(); ++row) {
            on_index.push_back(index_result->get_data_bitmap()->contains(row));
            by_rows.push_back(row_result->get_bool(row));
        }
        EXPECT_EQ(on_index, expected);
        EXPECT_EQ(by_rows, on_index);
    }
}

} // namespace
} // namespace doris
