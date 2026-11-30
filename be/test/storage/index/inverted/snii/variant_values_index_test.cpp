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

#include <gtest/gtest.h>

#include <algorithm>
#include <map>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/column/column_nullable.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/value/variant/variant_leaf_visitor.h"
#include "exec/common/variant_util.h"
#include "exprs/function/match.h"
#include "exprs/function/parse/variant_string_parse.h"
#include "io/io_common.h"
#include "runtime/runtime_state.h"
#include "storage/compaction/full_compaction.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_iterator.h"
#include "storage/index/index_query_context.h"
#include "storage/index/inverted/analysis/analyzer/analyzer.h"
#include "storage/index/inverted/analysis/text_analyzer.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/index/inverted/snii/snii_index_reader.h"
#include "storage/index/inverted/snii/snii_query_oracle.h"
#include "storage/segment/column_reader.h"
#include "testutil/index_storage_test_util.h"
#include "util/defer_op.h"

namespace doris::segment_v2 {
namespace {

TEST(VariantValuesIndexTest, ScopeIsExactAndCaseInsensitive) {
    for (const auto& [scope, expected] : {std::pair {"values", true},
                                          {"VALUES", true},
                                          {" values ", false},
                                          {"paths", false},
                                          {"", false}}) {
        TabletIndexPB pb;
        pb.set_index_type(IndexType::INVERTED);
        (*pb.mutable_properties())["variant_index_scope"] = scope;
        TabletIndex index;
        index.init_from_pb(pb);
        EXPECT_EQ(index.is_variant_values_index(), expected) << scope;
        pb.set_index_type(IndexType::NGRAM_BF);
        index.init_from_pb(pb);
        EXPECT_FALSE(index.is_variant_values_index());
    }
}

TEST(VariantValuesIndexTest, SelectsV2OnAnIndependentWriteSchema) {
    TabletSchemaPB pb;
    pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::SNII);
    for (int32_t uid : {7, 8}) {
        auto* column = pb.add_column();
        column->set_name(uid == 7 ? "indexed" : "unindexed");
        column->set_unique_id(uid);
        column->set_type("VARIANT");
    }
    auto* values_index = pb.add_index();
    values_index->set_index_id(70);
    values_index->set_index_type(IndexType::INVERTED);
    values_index->add_col_unique_id(7);
    (*values_index->mutable_properties())["variant_index_scope"] = "values";

    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(pb, false, true);
    const auto write_schema = variant_util::schema_for_values_index_write(tablet_schema);
    EXPECT_NE(tablet_schema, write_schema);
    EXPECT_FALSE(tablet_schema->column(0).variant_is_v2());
    EXPECT_TRUE(write_schema->column(0).variant_is_v2());
    EXPECT_FALSE(write_schema->column(1).variant_is_v2());
    EXPECT_FALSE(write_schema->variant_escape_dots_in_keys());
    EXPECT_EQ(write_schema->to_key(), tablet_schema->to_key());
    EXPECT_EQ(variant_util::schema_for_values_index_write(write_schema), write_schema);

    pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);
    auto old_format = std::make_shared<TabletSchema>();
    old_format->init_from_pb(pb, false, true);
    EXPECT_EQ(variant_util::schema_for_values_index_write(old_format), old_format);
}

ColumnVariantV2::MutablePtr encode_documents(const std::vector<std::string>& docs) {
    JsonStringToVariantEncoder encoder;
    for (const auto& json : docs) {
        encoder.add_json({json.data(), json.size()});
    }
    auto column = ColumnVariantV2::create();
    column->insert_encoded_batch(encoder.finish_batch());
    return column;
}

Status execute_scalar_match(const FunctionMatchBase& function, const ColumnPtr& values,
                            std::string_view query, const inverted_index::TextAnalyzerPtr& analyzer,
                            Block* block) {
    TQueryOptions options;
    options.__set_enable_match_without_inverted_index(true);
    RuntimeState state(options, TQueryGlobals {});
    auto context = FunctionContext::create_context(&state, {}, {});
    auto analyzer_ctx = std::make_shared<InvertedIndexAnalyzerCtx>();
    analyzer_ctx->parser_type = InvertedIndexParserType::PARSER_ENGLISH;
    analyzer_ctx->analyzer = analyzer;
    context->set_function_state(FunctionContext::FunctionStateScope::FRAGMENT_LOCAL, analyzer_ctx);
    auto text = ColumnString::create();
    text->insert_data(query.data(), query.size());
    block->insert({values, std::make_shared<DataTypeVariantV2>(), "v"});
    block->insert({std::move(text), std::make_shared<DataTypeString>(), "query"});
    auto result_type = std::make_shared<DataTypeUInt8>();
    block->insert({result_type->create_column(), result_type, "result"});
    return function.execute(context.get(), *block, {0, 1}, 2, values->size());
}

TEST(VariantValuesIndexTest, ScalarMatchAcrossManyLeavesAndRows) {
    std::string wide = "[";
    for (size_t i = 0; i < 8192; ++i) {
        wide += R"("shared",)";
    }
    wide += R"("needle"])";
    const ColumnPtr values = encode_documents(
            {wide, R"(["shared","shared"])", R"(["needle"])", R"(["needle","shared"])", "[]"});
    InvertedIndexAnalyzerConfig config;
    config.parser_type = InvertedIndexParserType::PARSER_ENGLISH;
    auto analyzer = inverted_index::InvertedIndexAnalyzer::create_analyzer(&config);

    Block any;
    const auto any_status =
            execute_scalar_match(FunctionMatchAny {}, values, "shared needle", analyzer, &any);
    ASSERT_TRUE(any_status.ok()) << any_status;
    const auto& any_hits =
            assert_cast<const ColumnUInt8&>(*any.get_by_position(2).column).get_data();
    EXPECT_EQ((std::vector<uint8_t> {any_hits.begin(), any_hits.end()}),
              (std::vector<uint8_t> {1, 1, 1, 1, 0}));

    Block all;
    const auto all_status = execute_scalar_match(FunctionMatchAll {}, values,
                                                 "shared shared needle", analyzer, &all);
    ASSERT_TRUE(all_status.ok()) << all_status;
    const auto& all_hits =
            assert_cast<const ColumnUInt8&>(*all.get_by_position(2).column).get_data();
    EXPECT_EQ((std::vector<uint8_t> {all_hits.begin(), all_hits.end()}),
              (std::vector<uint8_t> {1, 0, 0, 1, 0}));
}

// Emits "hit" for each value. The third value analyzed (the query, then the first leaf, then the
// second leaf) throws.
class FailingLeafTokenStream final : public inverted_index::TextTokenizer {
public:
    explicit FailingLeafTokenStream(size_t* analyzed_values) : _analyzed_values(analyzed_values) {}

    void reset(std::string_view /*text*/) override {
        _fail = ++*_analyzed_values == 3;
        _emitted = false;
    }

    bool next_batch(inverted_index::TokenBatch& batch) override {
        batch.clear();
        if (_fail) {
            throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR, "test leaf failure");
        }
        if (_emitted) {
            return false;
        }
        _emitted = true;
        batch.push("hit", 1);
        return true;
    }

    size_t reserved_bytes() const override { return 0; }

private:
    size_t* const _analyzed_values;
    bool _fail = false;
    bool _emitted = false;
};

class FailingLeafAnalyzer final : public inverted_index::TextAnalyzer {
public:
    std::unique_ptr<inverted_index::TextTokenStream> create_stream() const override {
        return std::make_unique<FailingLeafTokenStream>(&_analyzed_values);
    }

private:
    mutable size_t _analyzed_values = 0;
};

TEST(VariantValuesIndexTest, ScalarMatchReportsAnalyzerFailureAfterHit) {
    const ColumnPtr values = encode_documents({R"(["hit","broken"])"});
    FunctionMatchAny any;
    FunctionMatchAll all;
    for (const FunctionMatchBase* function : {static_cast<const FunctionMatchBase*>(&any),
                                              static_cast<const FunctionMatchBase*>(&all)}) {
        Block block;
        auto analyzer = std::make_shared<FailingLeafAnalyzer>();
        const auto status = execute_scalar_match(*function, values, "hit", analyzer, &block);
        EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_ANALYZER_ERROR>()) << status;
        EXPECT_NE(status.to_string().find("analyzing 'broken' failed"), std::string::npos);
    }
}

class VariantValuesSegmentTest : public index_storage_test::IndexStorageTestFixture {
protected:
    void check_layout(bool doc, int buckets, int limit, int64_t id);
    void check_match(const ColumnPtr& values, const TabletIndex* meta,
                     const std::shared_ptr<IndexFileReader>& file);
};

class VariantValuesSegmentTestWithFormat
        : public VariantValuesSegmentTest,
          public testing::WithParamInterface<std::tuple<InvertedIndexStorageFormatPB, bool>> {};

// Exercise both an empty legacy index file and one containing an unrelated text index.
// NOLINTNEXTLINE(readability-function-size,readability-function-cognitive-complexity): keep persisted segment and index assertions before and after compaction together.
TEST_P(VariantValuesSegmentTestWithFormat, ValuesIndexExistsOnlyInSniiSegments) {
    using namespace index_storage_test;
    const auto [format, sibling] = GetParam();
    IndexTabletOptions options;
    options.use_variant_v2 = true;
    options.tablet_id = 120300 + 2 * format + sibling;
    options.index_storage_format = format;
    options.variant_columns = {VariantColumnSpec {}};
    options.inverted_indexes = {IndexSpec::column_index(
            72, "values", 2, {{"variant_index_scope", "values"}, {"parser", "english"}})};
    if (sibling) {
        options.text_columns = {TextColumnSpec {.unique_id = 3}};
        options.inverted_indexes.push_back(IndexSpec::column_index(73, "text", 3));
    }
    ASSERT_TRUE(create_tablet(options).ok());
    IndexRowsetSpec spec;
    spec.batches = {IndexBatch::single_variant_column(
            encode_documents({R"({"a":"hello"})", R"({"b":"world"})", "{}"}))};
    if (sibling) {
        spec.batches.front().text_values_by_column = {{"one", "two", "three"}};
    }
    auto rowset = write_rowset(spec);
    ASSERT_TRUE(rowset.has_value()) << rowset.error();
    IndexReadOptions read_options;
    read_options.collect_variant_values = true;
    auto rows = read_rowsets({*rowset}, read_options);
    ASSERT_TRUE(rows.has_value()) << rows.error();
    EXPECT_EQ(rows->variant_values_by_uid.at(2),
              (std::vector<std::optional<std::string>> {R"({"a":"hello"})", R"({"b":"world"})",
                                                        "{}"}));
    ASSERT_EQ((*rowset)->num_segments(), 1);
    auto path = (*rowset)->segment_path(0);
    ASSERT_TRUE(path.has_value()) << path.error();
    const auto fs = (*rowset)->rowset_meta()->fs();
    auto file = std::make_shared<IndexFileReader>(
            fs, std::string(InvertedIndexDescriptor::get_index_file_path_prefix(*path)), format,
            (*rowset)->rowset_meta()->inverted_index_file_info(0));
    const Status init_status = file->init();
    const auto* meta = (*rowset)->tablet_schema()->inverted_indexs(2).front();
    ColumnReader reader;
    reader._meta_type = reader._type = FieldType::OLAP_FIELD_TYPE_VARIANT;
    reader._num_rows = 3;
    std::unique_ptr<IndexIterator> iterator;
    const auto status = reader.new_index_iterator(file, meta, &iterator);
    ASSERT_TRUE(status.ok()) << status;
    if (format == InvertedIndexStorageFormatPB::SNII) {
        ASSERT_TRUE(init_status.ok()) << init_status;
        EXPECT_NE(iterator, nullptr);
        auto index = file->open_snii_index(meta);
        ASSERT_TRUE(index.has_value()) << index.error();
        std::vector<uint32_t> docids;
        ASSERT_TRUE(snii::query::term_query(**index, "hello", &docids).ok());
        EXPECT_EQ(docids, (std::vector<uint32_t> {0}));
    } else {
        EXPECT_EQ(iterator, nullptr);
        if (sibling) {
            ASSERT_TRUE(init_status.ok()) << init_status;
            bool exists = true;
            ASSERT_TRUE(file->index_file_exist(meta, &exists).ok());
            EXPECT_FALSE(exists);
            ASSERT_TRUE(file->index_file_exist(
                                    (*rowset)->tablet_schema()->inverted_indexs(3).front(), &exists)
                                .ok());
            EXPECT_TRUE(exists);
        } else {
            EXPECT_TRUE(init_status.is<ErrorCode::INVERTED_INDEX_BYPASS>()) << init_status;
            int64_t size = -1;
            ASSERT_TRUE(fs->file_size(file->get_index_file_path(meta), &size).ok());
            EXPECT_EQ(size, 0);
        }
    }
    spec.version = 1;
    for (auto& key : spec.batches.front().keys) {
        key += 3;
    }
    auto next = write_rowset(spec);
    ASSERT_TRUE(next.has_value()) << next.error();
    const bool old_vertical_variant = config::enable_vertical_compact_variant_subcolumns;
    config::enable_vertical_compact_variant_subcolumns = true;
    DEFER({ config::enable_vertical_compact_variant_subcolumns = old_vertical_variant; });
    FullCompaction compaction(*storage_engine(), tablet());
    compaction._input_rowsets = {*rowset, *next};
    ASSERT_TRUE(compaction.CompactionMixin::execute_compact().ok());
    if (format != InvertedIndexStorageFormatPB::SNII) {
        EXPECT_NE(compaction._cur_tablet_schema->try_path_set_info(2), nullptr);
    }
    auto compacted = reload_rowset(compaction._output_rowset);
    ASSERT_TRUE(compacted.has_value()) << compacted.error();
    auto merged = read_rowsets({*compacted}, read_options);
    ASSERT_TRUE(merged.has_value()) << merged.error();
    auto expected = rows->variant_values_by_uid.at(2);
    expected.insert(expected.end(), rows->variant_values_by_uid.at(2).begin(),
                    rows->variant_values_by_uid.at(2).end());
    EXPECT_EQ(merged->variant_values_by_uid.at(2), expected);
    auto probe = probe_rowset(*compacted);
    ASSERT_TRUE(probe.has_value()) << probe.error();
    EXPECT_TRUE(probe->index_files.all_expected_files_exist());
}

INSTANTIATE_TEST_SUITE_P(StorageFormats, VariantValuesSegmentTestWithFormat,
                         testing::Combine(testing::Values(InvertedIndexStorageFormatPB::V2,
                                                          InvertedIndexStorageFormatPB::V3,
                                                          InvertedIndexStorageFormatPB::SNII),
                                          testing::Bool()));

// One table specifies final visible leaf text; the fixture also crosses the 4096-row write batch.
// NOLINTNEXTLINE(readability-function-size,readability-function-cognitive-complexity): keep the input/expected table and actual segment readback together.
void VariantValuesSegmentTest::check_layout(bool doc, int buckets, int limit, int64_t id) {
    using namespace index_storage_test;
    SCOPED_TRACE(testing::Message()
                 << "doc=" << doc << " buckets=" << buckets << " limit=" << limit);
    VariantColumnSpec variant;
    variant.nullable = true;
    variant.enable_doc_mode = doc;
    variant.max_subcolumns_count = limit;
    variant.sparse_hash_shard_count = buckets;
    variant.doc_hash_shard_count = buckets;
    VariantPathSpec typed;
    typed.path = "n";
    typed.type = FieldType::OLAP_FIELD_TYPE_INT;
    variant.predefined_paths = {typed};
    IndexTabletOptions options;
    options.use_variant_v2 = true;
    options.tablet_id = 120200 + id;
    options.variant_columns = {variant};
    options.index_storage_format = InvertedIndexStorageFormatPB::SNII;
    options.inverted_indexes = {IndexSpec::column_index(72, "values", 2,
                                                        {{"variant_index_scope", "values"},
                                                         {"parser", "english"},
                                                         {"support_phrase", "false"}})};
    ASSERT_TRUE(create_tablet(options).ok());
    const std::vector<std::pair<std::string, std::vector<std::string>>> cases = {
            {R"({"a":"hidden","a.b":"visible","n":1})", {"visible", "1"}},
            {R"({"a":"kept","array":[1,"hello","hello",{"z":"world"}]})",
             {"kept", "1", "hello", "hello", "world"}},
            {R"({"n":2,"float":42.0,"zero":-0.0})", {"2", "42", "0"}},
            {"{}", {}},
            {"[]", {}},
            {"null", {}},
            {R"("root scalar")", {"root scalar"}},
            {R"({"empty":[],"obj":{"key":"deep"},"flag":true})", {"deep", "true"}},
            // Whole-root DOC assembly retains this input string; ORDINARY applies the typed INT path.
            {R"({"n":"0042","flag":false})", {doc ? "0042" : "42", "false"}},
            // The shared path promotes 42 to DECIMAL16; its indexed text must remain 42.
            {R"({"wide":42})", {"42"}},
            {R"({"wide":18446744073709551615})", {"18446744073709551615"}}};
    std::vector<std::string> docs;
    for (size_t row = 0; row < 4101; ++row) {
        docs.push_back(cases[row % cases.size()].first);
    }
    auto nulls = ColumnUInt8::create();
    nulls->insert_many_defaults(docs.size());
    nulls->get_data()[5] = nulls->get_data()[4096] = 1;
    IndexRowsetSpec spec;
    spec.version = 0;
    spec.max_rows_per_segment = 8192;
    spec.batches.push_back(IndexBatch::single_variant_column(
            ColumnNullable::create(encode_documents(docs), nulls->get_ptr())));
    auto rowset = write_rowset(spec);
    ASSERT_TRUE(rowset.has_value()) << rowset.error();
    IndexReadOptions read_options;
    read_options.collect_variant_values = true;
    auto assembled = read_rowsets({*rowset}, read_options);
    ASSERT_TRUE(assembled.has_value()) << assembled.error();
    const auto& persisted = assembled->variant_values_by_uid.at(2);
    ASSERT_EQ(persisted.size(), docs.size());
    for (size_t row = 0; row < docs.size(); ++row) {
        EXPECT_EQ(persisted[row].has_value(), nulls->get_data()[row] == 0);
        docs[row] = persisted[row].value_or("{}");
    }
    auto read_values = encode_documents(docs);
    const auto view = read_values->read_view();
    std::map<std::string, std::vector<uint32_t>> expected_postings;
    for (size_t row = 0; row < docs.size(); ++row) {
        if (nulls->get_data()[row]) {
            continue;
        }
        auto expected = cases[row % cases.size()].second;
        std::vector<std::string> actual;
        ASSERT_TRUE(for_each_variant_leaf_text(view.value_at(row), [&](std::string_view text) {
                        actual.emplace_back(text);
                        return Status::OK();
                    }).ok());
        std::ranges::sort(actual);
        std::ranges::sort(expected);
        EXPECT_EQ(actual, expected) << "row=" << row;
        std::set<std::string> terms;
        for (const auto& text : expected) {
            std::istringstream input(text);
            for (std::string term; input >> term;) {
                terms.insert(term);
            }
        }
        for (const auto& term : terms) {
            expected_postings[term].push_back(row);
        }
    }
    ASSERT_EQ((*rowset)->num_segments(), 1);
    auto path = (*rowset)->segment_path(0);
    ASSERT_TRUE(path.has_value());
    auto file = std::make_shared<IndexFileReader>(
            (*rowset)->rowset_meta()->fs(),
            std::string(InvertedIndexDescriptor::get_index_file_path_prefix(*path)),
            InvertedIndexStorageFormatPB::SNII,
            (*rowset)->rowset_meta()->inverted_index_file_info(0));
    ASSERT_TRUE(file->init().ok());
    const auto* meta = (*rowset)->tablet_schema()->inverted_indexs(2).front();
    auto index = file->open_snii_index(meta);
    ASSERT_TRUE(index.has_value()) << index.error();
    EXPECT_EQ((*index)->stats().doc_count, docs.size());
    EXPECT_EQ((*index)->stats().null_count, 2);
    EXPECT_EQ((*index)->stats().indexed_doc_count, docs.size() - 2);
    expected_postings["hidden"] = {};
    expected_postings["key"] = {};
    for (const auto& [term, expected] : expected_postings) {
        std::vector<uint32_t> actual;
        ASSERT_TRUE(snii::query::term_query(**index, term, &actual).ok());
        EXPECT_EQ(actual, expected) << term;
    }
    check_match(ColumnNullable::create(std::move(read_values), nulls->get_ptr()), meta, file);
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): compare real SNII ANY/ALL with the residual expression on the same assembled rows.
void VariantValuesSegmentTest::check_match(const ColumnPtr& values, const TabletIndex* meta,
                                           const std::shared_ptr<IndexFileReader>& file) {
    TQueryOptions options;
    options.__set_enable_match_without_inverted_index(true);
    options.__set_enable_inverted_index_query_cache(false);
    options.__set_enable_inverted_index_searcher_cache(false);
    RuntimeState state(options, TQueryGlobals {});
    auto context = FunctionContext::create_context(&state, {}, {});
    auto analyzer = std::make_shared<InvertedIndexAnalyzerCtx>();
    analyzer->parser_type = InvertedIndexParserType::PARSER_ENGLISH;
    InvertedIndexAnalyzerConfig config;
    config.parser_type = analyzer->parser_type;
    analyzer->analyzer = inverted_index::InvertedIndexAnalyzer::create_analyzer(&config);
    context->set_function_state(FunctionContext::FunctionStateScope::FRAGMENT_LOCAL, analyzer);
    auto reader = SniiIndexReader::create_shared(meta, file, InvertedIndexReaderType::FULLTEXT,
                                                 values->size(), false);
    OlapReaderStatistics stats;
    io::IOContext io_context;
    auto query_context = std::make_shared<IndexQueryContext>();
    query_context->stats = &stats;
    query_context->io_ctx = &io_context;
    query_context->runtime_state = &state;
    FunctionMatchAny any;
    FunctionMatchAll all;
    for (const FunctionMatchBase* function :
         {static_cast<FunctionMatchBase*>(&any), static_cast<FunctionMatchBase*>(&all)}) {
        for (const std::string query : {"hello world", "42", "true false", "hidden"}) {
            auto text = ColumnString::create();
            text->insert_data(query.data(), query.size());
            Block block;
            block.insert({values, make_nullable(std::make_shared<DataTypeVariantV2>()), "v"});
            block.insert({std::move(text), std::make_shared<DataTypeString>(), "query"});
            auto result_type = make_nullable(std::make_shared<DataTypeUInt8>());
            block.insert({result_type->create_column(), result_type, "result"});
            ASSERT_TRUE(function->execute(context.get(), block, {0, 1}, 2, values->size()).ok());
            const auto& result =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            const auto& data =
                    assert_cast<const ColumnUInt8&>(result.get_nested_column()).get_data();
            std::vector<uint32_t> scanned;
            for (size_t row = 0; row < data.size(); ++row) {
                if (!result.is_null_at(row) && data[row]) {
                    scanned.push_back(row);
                }
            }
            std::shared_ptr<roaring::Roaring> bitmap;
            InvertedIndexQueryCacheHandle null_bitmap;
            ASSERT_TRUE(reader->query_with_null_bitmap(query_context, "v",
                                                       Field::create_field<TYPE_STRING>(query),
                                                       function->get_query_type_from_fn_name(),
                                                       bitmap, &null_bitmap, analyzer.get())
                                .ok());
            ASSERT_NE(bitmap, nullptr);
            EXPECT_EQ(std::vector<uint32_t>(bitmap->begin(), bitmap->end()), scanned) << query;
            ASSERT_NE(null_bitmap.get_bitmap(), nullptr);
            EXPECT_TRUE(null_bitmap.get_bitmap()->contains(5));
            EXPECT_TRUE(null_bitmap.get_bitmap()->contains(4096));
        }
    }
    // A segment can lack this logical index even though its SNII container is present.
    TabletIndexPB pb;
    meta->to_schema_pb(&pb);
    pb.set_index_id(73);
    TabletIndex missing;
    missing.init_from_pb(pb);
    auto missing_reader = SniiIndexReader::create_shared(
            &missing, file, InvertedIndexReaderType::FULLTEXT, values->size(), false);
    std::shared_ptr<roaring::Roaring> bitmap;
    InvertedIndexQueryCacheHandle null_bitmap;
    EXPECT_TRUE(
            missing_reader
                    ->query_with_null_bitmap(query_context, "v",
                                             Field::create_field<TYPE_STRING>(std::string("hello")),
                                             InvertedIndexQueryType::MATCH_ANY_QUERY, bitmap,
                                             &null_bitmap, analyzer.get())
                    .is<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>());
}

TEST_F(VariantValuesSegmentTest, FinalValuesAndResidualMatchAcrossLayouts) {
    int64_t id = 0;
    for (bool doc : {false, true}) {
        for (int buckets : {1, 3}) {
            for (int limit : {1, 8}) {
                check_layout(doc, buckets, limit, id++);
            }
        }
    }
}
} // namespace
} // namespace doris::segment_v2
