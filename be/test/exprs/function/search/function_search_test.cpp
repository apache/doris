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

#include "exprs/function/search/function_search.h"

#include <CLucene.h>
// CLucene internal headers use pre-C++11 virtual declarations.
#ifdef __clang__
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wshadow-field"
#pragma clang diagnostic ignored "-Woverloaded-virtual"
#pragma clang diagnostic ignored "-Winconsistent-missing-override"
#pragma clang diagnostic ignored "-Wreorder-ctor"
#pragma clang diagnostic ignored "-Wshorten-64-to-32"
#elif defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Woverloaded-virtual"
#endif
#include <CLucene/index/_MultiSegmentReader.h>
#ifdef __clang__
#pragma clang diagnostic pop
#elif defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
#include <gen_cpp/Exprs_types.h>
#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <future>
#include <initializer_list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <roaring/roaring.hh>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/primitive_type.h"
#include "exprs/function/search/function_search_leaf.h"
#include "exprs/function/search/search_lowering.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_state.h"
#include "storage/index/index_compound_reader.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_iterator.h"
#include "storage/index/inverted/analysis/analyzer/analyzer.h"
#include "storage/index/inverted/analysis/analyzer/custom_analyzer.h"
#include "storage/index/inverted/analysis/inverted_index_parser.h"
#include "storage/index/inverted/clucene/clucene_index_reader.h"
#include "storage/index/inverted/clucene/lucene_analyzer_bridge.h"
#include "storage/index/inverted/clucene/spi/clucene_index_source.h"
#include "storage/index/inverted/inverted_index_iterator.h"
#include "storage/index/inverted/query/engine/bit_set_query/bit_set_query.h"
#include "storage/index/inverted/query/engine/boolean_query/operator_boolean_query.h"
#include "storage/index/inverted/query/engine/collect/doc_set_collector.h"
#include "storage/index/inverted/query/engine/collect/top_k_collector.h"
#include "storage/index/inverted/query/engine/expand_query/expand_query.h"
#include "storage/index/inverted/query/engine/phrase_query/multi_phrase_query.h"
#include "storage/index/inverted/query/engine/phrase_query/multi_phrase_weight.h"
#include "storage/index/inverted/query/engine/phrase_query/phrase_query.h"
#include "storage/index/inverted/query/engine/phrase_query/phrase_set.h"
#include "storage/index/inverted/query/logical/match_lowering.h"
#include "storage/index/inverted/query/spi/fake_index_source.h"
#include "storage/index/inverted/query_info_test_util.h"
#include "storage/index/inverted/reader/collection_statistics.h"
#include "storage/index/inverted/snii/snii_index_reader.h"
#include "storage/segment/variant/nested_group_provider.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/thrift_util.h"

namespace doris {

namespace {

// The query type and terms a leaf carries, as the SNII executors once planned them; the fake
// reader records them for the assertions.
struct NativeQuery {
    segment_v2::InvertedIndexQueryType query_type =
            segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY;
    segment_v2::test_support::TestQueryInfo query_info;
};

Status plan_native_query(index_query::logical::Node&& leaf, NativeQuery* out) {
    namespace logical = index_query::logical;
    std::vector<segment_v2::TermInfo>& term_infos = out->query_info.term_infos;
    out->query_type = logical::leaf_query_type(leaf);
    if (auto* term = std::get_if<logical::Term>(&leaf.value)) {
        term_infos.emplace_back(std::move(term->term));
    } else if (auto* set = std::get_if<logical::TermSet>(&leaf.value)) {
        for (auto& value : set->terms) {
            term_infos.emplace_back(std::move(value));
        }
    } else if (auto* phrase = std::get_if<logical::Phrase>(&leaf.value)) {
        term_infos = std::move(phrase->slots);
        out->query_info.slop = phrase->slop;
        out->query_info.ordered = phrase->ordered;
    } else if (auto* expand = std::get_if<logical::Expand>(&leaf.value)) {
        term_infos.emplace_back(std::move(expand->pattern));
    } else {
        return Status::InternalError("leaf kind {} has no native query", leaf.value.index());
    }
    return Status::OK();
}

} // namespace

class FunctionSearchTest : public testing::Test {
public:
    void SetUp() override { function_search = std::make_shared<FunctionSearch>(); }

protected:
    std::shared_ptr<FunctionSearch> function_search;
};

class DummyIndexIterator : public segment_v2::IndexIterator {
public:
    segment_v2::IndexReaderPtr get_reader(
            segment_v2::IndexReaderType /*reader_type*/) const override {
        return nullptr;
    }

    Status read_from_index(const segment_v2::IndexParam& /*param*/) override {
        return Status::OK();
    }

    Status read_null_bitmap(segment_v2::InvertedIndexQueryCacheHandle* /*cache_handle*/) override {
        return Status::OK();
    }

    Result<bool> has_null() override { return false; }
};

class RecordingIndexIterator : public segment_v2::IndexIterator {
public:
    segment_v2::IndexReaderPtr get_reader(
            segment_v2::IndexReaderType /*reader_type*/) const override {
        return nullptr;
    }

    Status read_from_index(const segment_v2::IndexParam& param) override {
        auto* i_param_ptr = std::get_if<segment_v2::InvertedIndexParam*>(&param);
        if (i_param_ptr == nullptr || *i_param_ptr == nullptr) {
            return Status::InvalidArgument("missing inverted index param");
        }
        auto* i_param = *i_param_ptr;
        last_column_name = i_param->column_name;
        last_column_storage_type = i_param->column_type == nullptr
                                           ? FieldType::OLAP_FIELD_TYPE_UNKNOWN
                                           : i_param->column_type->get_storage_field_type();
        last_query_type = i_param->query_type;
        last_query_value_type = i_param->query_value.get_type();
        if (i_param->query_value.get_type() == TYPE_BOOLEAN) {
            last_bool_value = i_param->query_value.get<TYPE_BOOLEAN>();
        }
        if (i_param->query_value.get_type() == TYPE_INT) {
            last_int_value = i_param->query_value.get<TYPE_INT>();
        }
        last_skip_try = i_param->skip_try;
        if (i_param->roaring != nullptr) {
            i_param->roaring->add(3);
        }
        return Status::OK();
    }

    Status read_null_bitmap(segment_v2::InvertedIndexQueryCacheHandle* /*cache_handle*/) override {
        return Status::OK();
    }

    Result<bool> has_null() override { return false; }

    std::string last_column_name;
    FieldType last_column_storage_type = FieldType::OLAP_FIELD_TYPE_UNKNOWN;
    segment_v2::InvertedIndexQueryType last_query_type =
            segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY;
    PrimitiveType last_query_value_type = PrimitiveType::TYPE_NULL;
    bool last_bool_value = false;
    Int32 last_int_value = 0;
    bool last_skip_try = false;
};

class RecordingDirectInvertedIndexIterator final : public segment_v2::InvertedIndexIterator {
public:
    Status read_from_index(const segment_v2::IndexParam& param) override {
        ++read_calls;
        auto* inverted_param = std::get_if<segment_v2::InvertedIndexParam*>(&param);
        DORIS_CHECK(inverted_param != nullptr);
        DORIS_CHECK(*inverted_param != nullptr);
        DORIS_CHECK((*inverted_param)->roaring != nullptr);
        if (cached_result) {
            (*inverted_param)->roaring = cached_result;
        } else {
            (*inverted_param)->roaring->add(3);
        }
        return Status::OK();
    }

    Status read_null_bitmap(segment_v2::InvertedIndexQueryCacheHandle* cache_handle) override {
        if (cached_result) {
            return InvertedIndexIterator::read_null_bitmap(cache_handle);
        }
        return Status::OK();
    }

    Result<bool> has_null() override {
        return cached_result ? InvertedIndexIterator::has_null() : Result<bool>(false);
    }

    int read_calls = 0;
    std::shared_ptr<roaring::Roaring> cached_result;
};

class DummyInvertedIndexReader final : public segment_v2::InvertedIndexReader {
public:
    explicit DummyInvertedIndexReader(const TabletIndex* index_meta)
            : segment_v2::InvertedIndexReader(index_meta, nullptr) {}

    DummyInvertedIndexReader(const TabletIndex* index_meta,
                             std::shared_ptr<segment_v2::IndexFileReader> index_file_reader,
                             segment_v2::InvertedIndexReaderType reader_type)
            : segment_v2::InvertedIndexReader(index_meta, std::move(index_file_reader)),
              _reader_type(reader_type) {}

    Status new_iterator(std::unique_ptr<segment_v2::IndexIterator>* /*iterator*/) override {
        return Status::OK();
    }

    Status open_source(const segment_v2::IndexQueryContextPtr& /*context*/,
                       const std::wstring& /*field*/,
                       std::unique_ptr<segment_v2::OpenedIndex>* opened,
                       index_query::IndexSourcePtr* source) override {
        ++open_source_calls;
        opened->reset();
        *source = fake_source;
        return Status::OK();
    }

    // The postings the engine reads through this reader's source.
    std::shared_ptr<index_query::testing::FakeIndexSource> fake_source =
            std::make_shared<index_query::testing::FakeIndexSource>();
    int open_source_calls = 0;

    Status query(const segment_v2::IndexQueryContextPtr& /*context*/,
                 const std::string& /*column_name*/, const Field& /*query_value*/,
                 segment_v2::InvertedIndexQueryType /*query_type*/,
                 std::shared_ptr<roaring::Roaring>& /*bit_map*/,
                 const InvertedIndexAnalyzerCtx* /*analyzer_ctx*/ = nullptr) override {
        return Status::OK();
    }

    Status try_query(const segment_v2::IndexQueryContextPtr& /*context*/,
                     const std::string& /*column_name*/, const Field& /*query_value*/,
                     segment_v2::InvertedIndexQueryType /*query_type*/,
                     size_t* /*count*/) override {
        return Status::OK();
    }

    segment_v2::InvertedIndexReaderType type() override { return _reader_type; }
    bool is_gram_family() const override { return gram_family; }

    bool gram_family = false;

private:
    segment_v2::InvertedIndexReaderType _reader_type = segment_v2::InvertedIndexReaderType::BKD;
};

// A bound SNII reader whose query throws, standing in for anything inside the search that
// raises instead of returning a Status.
class ThrowingSniiInvertedIndexReader final : public segment_v2::InvertedIndexReader {
public:
    ThrowingSniiInvertedIndexReader(const TabletIndex* index_meta,
                                    std::shared_ptr<segment_v2::IndexFileReader> index_file_reader)
            : segment_v2::InvertedIndexReader(index_meta, std::move(index_file_reader)) {}

    Status new_iterator(std::unique_ptr<segment_v2::IndexIterator>* /*iterator*/) override {
        return Status::OK();
    }

    Status query(const segment_v2::IndexQueryContextPtr& /*context*/,
                 const std::string& /*column_name*/, const Field& /*query_value*/,
                 segment_v2::InvertedIndexQueryType /*query_type*/,
                 std::shared_ptr<roaring::Roaring>& /*bit_map*/,
                 const InvertedIndexAnalyzerCtx* /*analyzer_ctx*/ = nullptr) override {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "token stream failed on first use");
    }

    // SEARCH reads the index through its source, so the failure is raised there as well.
    Status open_source(const segment_v2::IndexQueryContextPtr& /*context*/,
                       const std::wstring& /*field*/,
                       std::unique_ptr<segment_v2::OpenedIndex>* /*opened*/,
                       index_query::IndexSourcePtr* /*source*/) override {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "token stream failed on first use");
    }

    Status try_query(const segment_v2::IndexQueryContextPtr& /*context*/,
                     const std::string& /*column_name*/, const Field& /*query_value*/,
                     segment_v2::InvertedIndexQueryType /*query_type*/,
                     size_t* /*count*/) override {
        return Status::OK();
    }

    segment_v2::InvertedIndexReaderType type() override {
        return segment_v2::InvertedIndexReaderType::FULLTEXT;
    }
};

class RejectingCluceneIndexFileReader final : public segment_v2::IndexFileReader {
public:
    explicit RejectingCluceneIndexFileReader(
            InvertedIndexStorageFormatPB storage_format = InvertedIndexStorageFormatPB::SNII,
            const std::string& index_path = "/tmp/search_snii_native_idx")
            : segment_v2::IndexFileReader(nullptr, index_path, storage_format) {}

    Status init(int32_t /*read_buffer_size*/, const io::IOContext* /*io_ctx*/) override {
        ++init_calls;
        return Status::OK();
    }

    Result<std::unique_ptr<segment_v2::DorisCompoundReader, segment_v2::DirectoryDeleter>> open(
            const TabletIndex* /*index_meta*/, const io::IOContext* /*io_ctx*/) const override {
        ++open_calls;
        return ResultError(Status::InternalError("unexpected CLucene open for SNII search"));
    }

    int init_calls = 0;
    mutable int open_calls = 0;
};

class RecordingNativeInvertedIndexReader final : public segment_v2::InvertedIndexReader {
public:
    RecordingNativeInvertedIndexReader(
            const TabletIndex* index_meta,
            const std::shared_ptr<segment_v2::IndexFileReader>& index_file_reader,
            segment_v2::InvertedIndexReaderType reader_type =
                    segment_v2::InvertedIndexReaderType::FULLTEXT)
            : segment_v2::InvertedIndexReader(index_meta, index_file_reader),
              _reader_type(reader_type),
              _null_cache(1024 * 1024, 1),
              _null_cache_key {"/tmp/search_snii_native_null", "",
                               segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY,
                               std::to_string(index_meta->index_id())} {
        set_has_null(false);
    }

    Status new_iterator(std::unique_ptr<segment_v2::IndexIterator>* /*iterator*/) override {
        return Status::OK();
    }

    Status open_source(const segment_v2::IndexQueryContextPtr& /*context*/,
                       const std::wstring& /*field*/,
                       std::unique_ptr<segment_v2::OpenedIndex>* opened,
                       index_query::IndexSourcePtr* source) override {
        ++open_source_calls;
        opened->reset();
        *source = fake_source;
        return Status::OK();
    }

    // The postings the engine reads through this reader's source.
    std::shared_ptr<index_query::testing::FakeIndexSource> fake_source =
            std::make_shared<index_query::testing::FakeIndexSource>();
    int open_source_calls = 0;

    // The raw entry analyzes the value itself; SEARCH no longer uses it.
    Status query(const segment_v2::IndexQueryContextPtr& context, const std::string& column_name,
                 const Field& query_value, segment_v2::InvertedIndexQueryType query_type,
                 std::shared_ptr<roaring::Roaring>& bit_map,
                 const InvertedIndexAnalyzerCtx* analyzer_ctx = nullptr) override {
        ++raw_query_calls;
        last_column_name = column_name;
        last_query_type = query_type;
        last_query_value_type = query_value.get_type();
        last_analyzer_ctx = analyzer_ctx;
        if (last_query_value_type == TYPE_STRING) {
            last_query_value = query_value.get<TYPE_STRING>();
        }
        return answer(context, bit_map);
    }

    // Results and scores are keyed by the terms joined with spaces (alternatives of one slot
    // with '|'), so a test states what the reader would answer for a given term list. The
    // query recorded is the one an SNII reader plans for the leaf.
    Status query_leaf(const segment_v2::IndexQueryContextPtr& context,
                      const std::string& column_name, const index_query::logical::Node& leaf,
                      std::shared_ptr<roaring::Roaring>& bit_map,
                      segment_v2::InvertedIndexQueryCacheHandle* /*null_bitmap_cache_handle*/ =
                              nullptr) override {
        NativeQuery native;
        RETURN_IF_ERROR(plan_native_query(index_query::logical::Node(leaf), &native));
        const segment_v2::InvertedIndexQueryType query_type = native.query_type;
        const segment_v2::test_support::TestQueryInfo& query_info = native.query_info;
        ++query_calls;
        last_column_name = column_name;
        last_query_type = query_type;
        last_query_info = query_info;
        last_query_scored = context != nullptr && context->collection_similarity != nullptr;
        last_query_value_type = TYPE_STRING;
        last_query_value.clear();
        for (const auto& term_info : query_info.term_infos) {
            if (!last_query_value.empty()) {
                last_query_value += ' ';
            }
            if (term_info.is_single_term()) {
                last_query_value += term_info.get_single_term();
                continue;
            }
            const auto& alternatives = term_info.get_multi_terms();
            for (size_t i = 0; i < alternatives.size(); ++i) {
                last_query_value += (i == 0 ? "" : "|") + alternatives[i];
            }
        }
        calls.emplace_back(query_type, last_query_value);
        call_candidates.push_back(context != nullptr && context->candidate_rows != nullptr
                                          ? std::optional(*context->candidate_rows)
                                          : std::nullopt);
        RETURN_IF_ERROR(answer(context, bit_map));
        // Like SniiIndexReader, a phrase of several terms keeps only the candidate rows.
        if (context != nullptr && context->candidate_rows != nullptr &&
            query_type == segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY &&
            query_info.term_infos.size() > 1) {
            *bit_map &= *context->candidate_rows;
            context->candidate_rows_consumed = true;
        }
        return Status::OK();
    }

    Status answer(const segment_v2::IndexQueryContextPtr& context,
                  std::shared_ptr<roaring::Roaring>& bit_map) {
        bit_map = std::make_shared<roaring::Roaring>();
        auto result_it = query_results.find(last_query_value);
        if (result_it != query_results.end()) {
            *bit_map = result_it->second;
        }
        // SniiIndexReader publishes its per-document BM25 values through the collection
        // similarity carried by the query context (score_plain_term_candidates /
        // score_phrase_matches), never through a return value. Reproducing that handshake here
        // is what lets the SEARCH scoring path be exercised without a physical SNII segment.
        auto scores_it = query_scores.find(last_query_value);
        if (scores_it != query_scores.end() && context != nullptr &&
            context->collection_similarity != nullptr) {
            observed_similarity = context->collection_similarity.get();
            for (const auto& [doc, score] : scores_it->second) {
                context->collection_similarity->collect(doc, score);
            }
        }
        return Status::OK();
    }

    Status try_query(const segment_v2::IndexQueryContextPtr& /*context*/,
                     const std::string& /*column_name*/, const Field& /*query_value*/,
                     segment_v2::InvertedIndexQueryType /*query_type*/,
                     size_t* /*count*/) override {
        return Status::OK();
    }

    Status read_null_bitmap(const segment_v2::IndexQueryContextPtr& /*context*/,
                            segment_v2::InvertedIndexQueryCacheHandle* cache_handle) override {
        ++null_bitmap_calls;
        _null_cache.insert(_null_cache_key, std::make_shared<roaring::Roaring>(_null_bitmap),
                           cache_handle);
        return Status::OK();
    }

    segment_v2::InvertedIndexReaderType type() override { return _reader_type; }

    void set_query_result(const std::string& pattern, roaring::Roaring result) {
        query_results[pattern] = std::move(result);
    }

    void set_query_scores(const std::string& pattern,
                          std::vector<std::pair<uint32_t, float>> scores) {
        query_scores[pattern] = std::move(scores);
    }

    void set_null_bitmap(roaring::Roaring null_bitmap) {
        _null_bitmap = std::move(null_bitmap);
        set_has_null(!_null_bitmap.isEmpty());
    }

    int query_calls = 0;
    int raw_query_calls = 0;
    int null_bitmap_calls = 0;
    std::string last_column_name;
    std::string last_query_value;
    segment_v2::test_support::TestQueryInfo last_query_info;
    PrimitiveType last_query_value_type = PrimitiveType::TYPE_NULL;
    segment_v2::InvertedIndexQueryType last_query_type =
            segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY;
    const InvertedIndexAnalyzerCtx* last_analyzer_ctx = nullptr;
    // Every analyzed query in call order: its type and its terms as the result tables key them.
    std::vector<std::pair<segment_v2::InvertedIndexQueryType, std::string>> calls;
    // The candidate rows each of those queries was handed, if any.
    std::vector<std::optional<roaring::Roaring>> call_candidates;
    std::unordered_map<std::string, roaring::Roaring> query_results;
    std::unordered_map<std::string, std::vector<std::pair<uint32_t, float>>> query_scores;
    // Identity of the similarity the reader was handed, so a test can prove the query's own
    // collection similarity is not the one the reader writes into.
    const CollectionSimilarity* observed_similarity = nullptr;
    // Whether the last analyzed query was asked to score, that is handed a similarity.
    bool last_query_scored = false;

private:
    segment_v2::InvertedIndexReaderType _reader_type;
    roaring::Roaring _null_bitmap;
    segment_v2::InvertedIndexQueryCache _null_cache;
    segment_v2::InvertedIndexQueryCache::CacheKey _null_cache_key;
};

class ScopedInvertedIndexQueryCache final {
public:
    ScopedInvertedIndexQueryCache()
            : _previous(ExecEnv::GetInstance()->get_inverted_index_query_cache()),
              _cache(segment_v2::InvertedIndexQueryCache::create_global_cache(1024 * 1024, 1)) {
        ExecEnv::GetInstance()->set_inverted_index_query_cache(_cache.get());
    }

    ~ScopedInvertedIndexQueryCache() {
        ExecEnv::GetInstance()->set_inverted_index_query_cache(_previous);
    }

    segment_v2::InvertedIndexQueryCache* get() const { return _cache.get(); }

private:
    segment_v2::InvertedIndexQueryCache* _previous;
    std::unique_ptr<segment_v2::InvertedIndexQueryCache> _cache;
};

static roaring::Roaring make_bitmap(std::initializer_list<uint32_t> docs) {
    roaring::Roaring bitmap;
    for (uint32_t doc : docs) {
        bitmap.add(doc);
    }
    return bitmap;
}

static void expect_bitmap_eq(const roaring::Roaring& actual,
                             std::initializer_list<uint32_t> expected_docs) {
    auto expected = make_bitmap(expected_docs);
    EXPECT_EQ(expected.cardinality(), actual.cardinality());
    EXPECT_TRUE(actual == expected);
}

static roaring::Roaring collect_docs(
        const segment_v2::inverted_index::query_v2::ScorerPtr& scorer) {
    roaring::Roaring docs;
    for (uint32_t doc = scorer->doc(); doc != segment_v2::inverted_index::query_v2::TERMINATED;
         doc = scorer->advance()) {
        docs.add(doc);
    }
    return docs;
}

static TSearchClause make_leaf_clause(const std::string& clause_type, const std::string& value) {
    TSearchClause clause;
    clause.clause_type = clause_type;
    clause.field_name = "body";
    clause.value = value;
    clause.__isset.field_name = true;
    clause.__isset.value = true;
    return clause;
}

static Status insert_search_dsl_cache(
        segment_v2::InvertedIndexQueryCache* cache,
        const std::shared_ptr<segment_v2::IndexFileReader>& index_file_reader,
        const TSearchParam& search_param, roaring::Roaring bitmap,
        const std::string& cache_namespace = "__search_dsl_2vl__") {
    std::string signature = FunctionSearch::dsl_cache_signature(search_param, nullptr);
    if (signature.empty()) {
        return Status::InternalError("the search param cannot be serialized");
    }
    segment_v2::InvertedIndexQueryCache::CacheKey key {
            index_file_reader->get_index_path_prefix(), cache_namespace,
            segment_v2::InvertedIndexQueryType::SEARCH_DSL_QUERY, std::move(signature)};
    segment_v2::InvertedIndexQueryCacheHandle handle;
    cache->insert(key, std::make_shared<roaring::Roaring>(std::move(bitmap)), &handle);
    return Status::OK();
}

static TabletIndex make_test_inverted_index(
        int64_t index_id, const std::map<std::string, std::string>& properties = {}) {
    TabletIndex index_meta;
    TabletIndexPB pb;
    pb.set_index_type(IndexType::INVERTED);
    pb.set_index_id(index_id);
    pb.set_index_name("test_index_" + std::to_string(index_id));
    pb.add_col_unique_id(1);
    for (const auto& [key, value] : properties) {
        (*pb.mutable_properties())[key] = value;
    }
    index_meta.init_from_pb(pb);
    return index_meta;
}

static Status resolve_non_variant_binding_with_mismatched_analyzer(const DataTypePtr& column_type) {
    std::map<std::string, std::string> index_properties;
    index_properties[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_STANDARD;
    auto index_meta = make_test_inverted_index(13, index_properties);
    auto reader = std::make_shared<DummyInvertedIndexReader>(
            &index_meta, nullptr, segment_v2::InvertedIndexReaderType::FULLTEXT);

    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace("content", IndexFieldNameAndTypePair {"content", column_type});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["content"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "content";
    field_binding.index_properties[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_ENGLISH;
    field_binding.__isset.index_properties = true;

    auto context = std::make_shared<IndexQueryContext>();
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    return resolver.resolve("content", InvertedIndexQueryType::MATCH_ANY_QUERY, &binding);
}

// A gram index only accelerates LIKE / REGEXP. SEARCH cuts its value with the current analyzer
// and cannot fall back to rows, so a gram index would answer it from a dictionary cut by another
// scheme whenever a segment solved its own density -- the normal case for a sparse index -- and
// silently miss rows. Binding refuses such a reader for every clause type.
TEST_F(FunctionSearchTest, TestFieldReaderResolverRejectsGramIndex) {
    const std::map<std::string, std::string> index_properties {
            {INVERTED_INDEX_ANALYZER_NAME_KEY, "gram_sparse_analyzer"}};
    auto index_meta = make_test_inverted_index(14, index_properties);
    auto reader = std::make_shared<DummyInvertedIndexReader>(
            &index_meta, nullptr, segment_v2::InvertedIndexReaderType::FULLTEXT);
    reader->gram_family = true;
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "content", IndexFieldNameAndTypePair {"content", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["content"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "content";
    field_binding.index_properties = index_properties;
    field_binding.__isset.index_properties = true;

    for (auto query_type :
         {InvertedIndexQueryType::MATCH_ANY_QUERY, InvertedIndexQueryType::EQUAL_QUERY,
          InvertedIndexQueryType::WILDCARD_QUERY}) {
        SCOPED_TRACE(segment_v2::query_type_to_string(query_type));
        auto context = std::make_shared<IndexQueryContext>();
        FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
        FieldReaderBinding binding;
        const auto status = resolver.resolve("content", query_type, &binding);
        ASSERT_FALSE(status.ok());
        EXPECT_EQ(ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, status.code()) << status;
        EXPECT_NE(status.to_string().find("gram index"), std::string::npos) << status;
    }
}

TEST_F(FunctionSearchTest, TestGetName) {
    EXPECT_EQ("search", function_search->get_name());
}

TEST_F(FunctionSearchTest, TestBuildSearchParam) {
    // Create test search param
    TSearchParam searchParam;
    searchParam.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "title";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    // Test successful creation
    EXPECT_EQ("title:hello", searchParam.original_dsl);
    EXPECT_EQ("TERM", searchParam.root.clause_type);
    EXPECT_EQ("title", searchParam.root.field_name);
    EXPECT_EQ("hello", searchParam.root.value);
    EXPECT_EQ(1, searchParam.field_bindings.size());
    EXPECT_EQ("title", searchParam.field_bindings[0].field_name);
    EXPECT_EQ(0, searchParam.field_bindings[0].slot_index);
}

TEST_F(FunctionSearchTest, TestComplexSearchParam) {
    // Create complex search param with AND clause
    TSearchParam searchParam;
    searchParam.original_dsl = "title:hello AND content:world";

    // Create child clauses
    TSearchClause titleClause;
    titleClause.clause_type = "TERM";
    titleClause.field_name = "title";
    titleClause.value = "hello";

    TSearchClause contentClause;
    contentClause.clause_type = "TERM";
    contentClause.field_name = "content";
    contentClause.value = "world";

    // Create root AND clause
    TSearchClause rootClause;
    rootClause.clause_type = "AND";
    rootClause.children = {titleClause, contentClause};
    searchParam.root = rootClause;

    // Create field bindings
    TSearchFieldBinding titleBinding;
    titleBinding.field_name = "title";
    titleBinding.slot_index = 0;

    TSearchFieldBinding contentBinding;
    contentBinding.field_name = "content";
    contentBinding.slot_index = 1;

    searchParam.field_bindings = {titleBinding, contentBinding};

    // Verify structure
    EXPECT_EQ("title:hello AND content:world", searchParam.original_dsl);
    EXPECT_EQ("AND", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ("TERM", searchParam.root.children[0].clause_type);
    EXPECT_EQ("title", searchParam.root.children[0].field_name);
    EXPECT_EQ("hello", searchParam.root.children[0].value);
    EXPECT_EQ("TERM", searchParam.root.children[1].clause_type);
    EXPECT_EQ("content", searchParam.root.children[1].field_name);
    EXPECT_EQ("world", searchParam.root.children[1].value);
    EXPECT_EQ(2, searchParam.field_bindings.size());
}

TEST_F(FunctionSearchTest, TestExecuteImpl) {
    // Test that execute_impl always returns RuntimeError
    FunctionContext function_context;
    Block block;
    ColumnNumbers arguments;
    uint32_t result = 0;
    size_t input_rows_count = 0;

    auto status = function_search->execute_impl(&function_context, block, arguments, result,
                                                input_rows_count);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.code() == ErrorCode::RUNTIME_ERROR);
    EXPECT_TRUE(status.to_string().find("only inverted index queries are supported") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestBasicProperties) {
    // Test basic function properties
    EXPECT_EQ("search", function_search->get_name());
    EXPECT_TRUE(function_search->is_variadic());
    EXPECT_EQ(0, function_search->get_number_of_arguments());
    EXPECT_FALSE(function_search->use_default_implementation_for_nulls());
    EXPECT_FALSE(function_search->is_use_default_implementation_for_constants());
    EXPECT_FALSE(function_search->use_default_implementation_for_constants());
    EXPECT_TRUE(function_search->can_push_down_to_index());

    // Test return type
    DataTypes empty_args;
    auto return_type = function_search->get_return_type_impl(empty_args);
    EXPECT_NE(nullptr, return_type);
    // Should return UInt8 type for boolean results
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexBasic) {
    // Test basic evaluate_inverted_index method (legacy version)
    ColumnsWithTypeAndName arguments;
    std::vector<IndexFieldNameAndTypePair> data_type_with_names;
    std::vector<IndexIterator*> iterators;
    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index(
            arguments, data_type_with_names, iterators, num_rows, nullptr, bitmap_result);
    EXPECT_TRUE(status.ok()); // Should return OK for legacy method
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamEmptyInputs) {
    TSearchParam param;
    param.original_dsl = "title:hello";
    param.root = make_leaf_clause("TERM", "hello");
    param.root.field_name = "title";
    InvertedIndexResultBitmap result;
    auto status =
            function_search->evaluate_inverted_index_with_search_param(param, {}, {}, 100, result);
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND, status.code());
}

TEST_F(FunctionSearchTest, TestEmptySearchParam) {
    // Test completely empty search param
    TSearchParam empty_param;
    // empty_param.original_dsl is not set
    // empty_param.root is not set

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            empty_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
}

TEST_F(FunctionSearchTest, TestNullIterators) {
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Add null iterator - this should cause an error
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when iterator is null

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find("iterator not found for field 'title'") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestMismatchedFieldNames) {
    // Test query referencing fields not available in iterators
    TSearchParam search_param;
    search_param.original_dsl = "nonexistent_field:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "nonexistent_field";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Add different field
    data_types["existing_field"] = {"existing_field", nullptr};
    iterators["existing_field"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find(
                        "field 'nonexistent_field' not found in inverted index metadata") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestZeroRowsScenario) {
    // Test with zero rows but empty iterators/data_types (realistic scenario)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    rootClause.field_name = "v.missing";
    rootClause.value = "hello";
    search_param.root = rootClause;
    TSearchFieldBinding binding;
    binding.field_name = rootClause.field_name;
    binding.__set_is_variant_subcolumn(true);
    search_param.field_bindings = {binding};

    // Empty data types and iterators - this is a realistic zero-data scenario
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    uint32_t num_rows = 0; // Zero rows
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(bitmap_result.get_data_bitmap()->isEmpty());
    EXPECT_TRUE(bitmap_result.get_null_bitmap()->isEmpty());
}

TEST_F(FunctionSearchTest, TestVeryLargeRowCount) {
    // Test with very large row count but empty iterators/data_types (realistic scenario)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    rootClause.field_name = "v.missing";
    rootClause.value = "hello";
    search_param.root = rootClause;
    TSearchFieldBinding binding;
    binding.field_name = rootClause.field_name;
    binding.__set_is_variant_subcolumn(true);
    search_param.field_bindings = {binding};

    // Empty data types and iterators - this tests the large row count parameter handling
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    uint32_t num_rows = UINT32_MAX; // Very large row count
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(bitmap_result.get_data_bitmap()->isEmpty());
    EXPECT_TRUE(bitmap_result.get_null_bitmap()->isEmpty());
}

// Tests for FieldReaderResolver::resolve function coverage (lines 74+)
TEST_F(FunctionSearchTest, TestFieldReaderResolverWithNonInvertedIndexIterator) {
    // Exercise the branch where the iterator exists but is not an InvertedIndexIterator
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    data_types["title"] = {"title", nullptr};
    DummyIndexIterator dummy_iterator;
    iterators["title"] = &dummy_iterator;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_NE(status.to_string().find("iterator for field 'title' is not InvertedIndexIterator"),
              std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithValidIterator) {
    // Test the path where we have a valid iterator but no real InvertedIndexIterator
    // This will test the early return in build_query_recursive when resolver.resolve fails
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Add valid data but no real iterator
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithEmptyFieldName) {
    // Test the path where field_name is empty
    TSearchParam search_param;
    search_param.original_dsl = ":hello"; // Empty field name

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = ""; // Empty field name
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find("field '' not found in inverted index metadata") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithSpecialCharacters) {
    // Test with special characters in field names
    TSearchParam search_param;
    search_param.original_dsl = "field-with-dashes:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "field-with-dashes";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Field name doesn't match
    data_types["different_field"] = {"different_field", nullptr};
    iterators["different_field"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find(
                        "field 'field-with-dashes' not found in inverted index metadata") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithUnicodeFieldName) {
    // Test with Unicode field names
    TSearchParam search_param;
    search_param.original_dsl = "字段名:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "字段名";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Field name doesn't match
    data_types["english_field"] = {"english_field", nullptr};
    iterators["english_field"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    const std::string expected_error =
            "field '" + rootClause.field_name + "' not found in inverted index metadata";
    EXPECT_TRUE(status.to_string().find(expected_error) != std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithVeryLongFieldName) {
    // Test with very long field names
    std::string very_long_field_name = "field_" + std::string(1000, 'a');

    TSearchParam search_param;
    search_param.original_dsl = very_long_field_name + ":hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = very_long_field_name;
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Field name doesn't match
    data_types["short_field"] = {"short_field", nullptr};
    iterators["short_field"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find("field '" + very_long_field_name +
                                        "' not found in inverted index metadata") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithDifferentQueryTypes) {
    // Test with different query types to ensure the binding_key generation is covered
    std::vector<std::string> query_types = {"TERM",  "PHRASE", "WILDCARD", "REGEXP",
                                            "RANGE", "LIST",   "ANY",      "ALL"};

    for (const auto& query_type_str : query_types) {
        TSearchParam search_param;
        search_param.original_dsl = "title:" + query_type_str + "(hello)";

        TSearchClause rootClause;
        rootClause.clause_type = query_type_str;
        rootClause.field_name = "title";
        rootClause.value = "hello";
        rootClause.__isset.field_name = true;
        rootClause.__isset.value = true;
        search_param.root = rootClause;

        std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
        std::unordered_map<std::string, IndexIterator*> iterators;

        data_types["title"] = {"title", nullptr};
        iterators["title"] = nullptr;

        uint32_t num_rows = 100;
        InvertedIndexResultBitmap bitmap_result;

        auto status = function_search->evaluate_inverted_index_with_search_param(
                search_param, data_types, iterators, num_rows, bitmap_result);
        EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

        EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    }
}

// Tests for FunctionSearch::evaluate_inverted_index_with_search_param function coverage (lines 201+)
TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamEmptyQuery) {
    // Test the path where root_query is nullptr (lines 201-204)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Add valid data but no real iterator - this will cause build_query_recursive to fail
    // and return nullptr for root_query
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamNullBitmapHandling) {
    // Test the null bitmap handling logic (lines 206-220)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamExecutionContext) {
    // Test the QueryExecutionContext creation (lines 222-226)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamWeightAndScorer) {
    // Test the weight and scorer creation logic (lines 228-240)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamDocumentIteration) {
    // Test the document iteration logic (lines 242-248)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamResultMasking) {
    // Test the result masking logic (lines 250-255)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamComplexQuery) {
    // Test with complex query structure to ensure all paths are covered
    TSearchParam search_param;
    search_param.original_dsl = "title:hello AND content:world";

    TSearchClause titleClause;
    titleClause.clause_type = "TERM";
    titleClause.field_name = "title";
    titleClause.value = "hello";
    titleClause.__isset.field_name = true;
    titleClause.__isset.value = true;

    TSearchClause contentClause;
    contentClause.clause_type = "TERM";
    contentClause.field_name = "content";
    contentClause.value = "world";
    contentClause.__isset.field_name = true;
    contentClause.__isset.value = true;

    TSearchClause rootClause;
    rootClause.clause_type = "AND";
    rootClause.children = {titleClause, contentClause};
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause all child queries to fail, resulting in an empty root_query
    // which will return Status::OK() at line 201-204
    data_types["title"] = {"title", nullptr};
    data_types["content"] = {"content", nullptr};
    iterators["title"] = nullptr;
    iterators["content"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_TRUE(status.ok()); // Should return OK because root_query will be nullptr (empty query)

    // The function should return OK with an empty result when all child queries fail
    // This tests the path where build_query_recursive returns empty query for AND clause
}

TEST_F(FunctionSearchTest, TestOrCrossFieldMatchesMatchAnyRows) {
    auto data_bitmap = std::make_shared<roaring::Roaring>();
    data_bitmap->add(1);
    data_bitmap->add(3);
    auto search_null_bitmap = std::make_shared<roaring::Roaring>();
    search_null_bitmap->add(2);

    InvertedIndexResultBitmap search_bitmap(data_bitmap, search_null_bitmap);
    search_bitmap.mask_out_null();

    auto result_bitmap = search_bitmap.get_data_bitmap();
    ASSERT_NE(nullptr, result_bitmap);
    EXPECT_EQ(2u, result_bitmap->cardinality());

    roaring::Roaring match_any_rows;
    match_any_rows.add(1);
    match_any_rows.add(3);

    roaring::Roaring expected_diff = match_any_rows;
    expected_diff -= *result_bitmap;
    EXPECT_TRUE(expected_diff.isEmpty());

    roaring::Roaring result_diff = *result_bitmap;
    result_diff -= match_any_rows;
    EXPECT_TRUE(result_diff.isEmpty());
}

TEST_F(FunctionSearchTest, TestOrWithNotSameFieldMatchesMatchAllRows) {
    auto data_bitmap = std::make_shared<roaring::Roaring>();
    data_bitmap->add(1);
    data_bitmap->add(2);
    data_bitmap->add(3);
    auto search_null_bitmap = std::make_shared<roaring::Roaring>();
    search_null_bitmap->add(3);

    InvertedIndexResultBitmap search_bitmap(data_bitmap, search_null_bitmap);
    search_bitmap.mask_out_null();

    auto result_bitmap = search_bitmap.get_data_bitmap();
    ASSERT_NE(nullptr, result_bitmap);
    EXPECT_EQ(2u, result_bitmap->cardinality());

    roaring::Roaring match_all_rows;
    match_all_rows.add(1);
    match_all_rows.add(2);

    roaring::Roaring expected_diff = match_all_rows;
    expected_diff -= *result_bitmap;
    EXPECT_TRUE(expected_diff.isEmpty());

    roaring::Roaring result_diff = *result_bitmap;
    result_diff -= match_all_rows;
    EXPECT_TRUE(result_diff.isEmpty());
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryPhrase) {
    TSearchClause clause;
    clause.clause_type = "PHRASE";
    clause.field_name = "content";
    clause.value = "hello world";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace("content", IndexFieldNameAndTypePair {"content", nullptr});

    std::unordered_map<std::string, IndexIterator*> iterators;
    RecordingIndexIterator physical_iterator;
    iterators["content"] = &physical_iterator;
    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "content";
    binding.stored_field_name = "content";
    binding.stored_field_wstr = L"content";
    binding.index_properties["parser"] = "unicode";
    binding.query_type = InvertedIndexQueryType::MATCH_PHRASE_QUERY;
    binding.index_source = std::make_shared<index_query::testing::FakeIndexSource>();
    binding.leaf_compiler = std::make_shared<LazyLeafCompiler>(
            L"content",
            resolver.binding_key_for("content", InvertedIndexQueryType::MATCH_PHRASE_QUERY),
            binding.index_source);

    std::string key =
            resolver.binding_key_for("content", InvertedIndexQueryType::MATCH_PHRASE_QUERY);
    binding.binding_key = key;
    resolver._cache[key] = binding;

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_query_recursive(clause, context, resolver, &out,
                                                       &out_binding_key, "OR", 0);
    EXPECT_TRUE(st.ok());

    auto phrase_query = std::dynamic_pointer_cast<inverted_index::query_v2::PhraseQuery>(out);
    EXPECT_NE(phrase_query, nullptr);
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryPhraseUsesPlainTerms) {
    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_policy_mgr = exec_env->index_policy_mgr();
    IndexPolicyMgr scoped_policy_mgr;
    exec_env->_index_policy_mgr = &scoped_policy_mgr;
    DEFER(exec_env->_index_policy_mgr = previous_policy_mgr);

    auto* policy_mgr = exec_env->index_policy_mgr();
    ASSERT_NE(policy_mgr, nullptr);

    TIndexPolicy tokenizer;
    tokenizer.id = 910020;
    tokenizer.name = "function_search_cg_tokenizer";
    tokenizer.type = TIndexPolicyType::TOKENIZER;
    tokenizer.properties["type"] = "char_group";
    tokenizer.properties["tokenize_on_chars"] = "[whitespace]";

    TIndexPolicy analyzer;
    analyzer.id = 910022;
    analyzer.name = "function_search_cg_analyzer";
    analyzer.type = TIndexPolicyType::ANALYZER;
    analyzer.properties["tokenizer"] = tokenizer.name;
    analyzer.properties["token_filter"] = "lowercase";
    policy_mgr->apply_policy_changes({tokenizer, analyzer}, {});

    TSearchClause clause;
    clause.clause_type = "PHRASE";
    clause.field_name = "content";
    clause.value = "man of the year";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace("content", IndexFieldNameAndTypePair {"content", nullptr});
    std::unordered_map<std::string, IndexIterator*> iterators;
    RecordingIndexIterator physical_iterator;
    iterators["content"] = &physical_iterator;
    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "content";
    binding.stored_field_name = "content";
    binding.stored_field_wstr = L"content";
    binding.index_properties["analyzer"] = analyzer.name;
    binding.query_type = InvertedIndexQueryType::MATCH_PHRASE_QUERY;
    binding.index_source = std::make_shared<index_query::testing::FakeIndexSource>();
    binding.leaf_compiler = std::make_shared<LazyLeafCompiler>(
            L"content",
            resolver.binding_key_for("content", InvertedIndexQueryType::MATCH_PHRASE_QUERY),
            binding.index_source);
    binding.binding_key =
            resolver.binding_key_for("content", InvertedIndexQueryType::MATCH_PHRASE_QUERY);
    resolver._cache[binding.binding_key] = binding;

    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    ASSERT_TRUE(function_search
                        ->build_query_recursive(clause, context, resolver, &query, &binding_key,
                                                "OR", 0)
                        .ok());

    auto phrase = std::dynamic_pointer_cast<inverted_index::query_v2::PhraseQuery>(query);
    ASSERT_NE(phrase, nullptr);
    ASSERT_EQ(phrase->_term_infos.size(), 4);
    EXPECT_EQ(phrase->_term_infos[0].get_single_term(), "man");
    EXPECT_EQ(phrase->_term_infos[1].get_single_term(), "of");
    EXPECT_EQ(phrase->_term_infos[2].get_single_term(), "the");
    EXPECT_EQ(phrase->_term_infos[3].get_single_term(), "year");
    policy_mgr->apply_policy_changes({}, {tokenizer.id, analyzer.id});
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryVariantMissingFieldDoesNotMatch) {
    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "var.items.missing";
    clause.value = "value";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    std::unordered_map<std::string, IndexIterator*> iterators;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.missing";
    field_binding.is_variant_subcolumn = true;
    field_binding.__isset.is_variant_subcolumn = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    bool mapper_called = false;
    resolver.set_leaf_query_mapper([&](const std::string& logical_field,
                                       inverted_index::query_v2::QueryPtr* query) -> Status {
        mapper_called = true;
        EXPECT_EQ("var.items.missing", logical_field);
        EXPECT_NE(nullptr, query);
        EXPECT_NE(nullptr, *query);
        return Status::OK();
    });

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_query_recursive(clause, context, resolver, &out,
                                                       &out_binding_key, "OR", 0, 5);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(out, nullptr);
    EXPECT_TRUE(mapper_called);
    EXPECT_TRUE(out_binding_key.empty());

    auto weight = out->weight(false);
    ASSERT_NE(weight, nullptr);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    exec_ctx.segment_num_rows = 5;
    auto scorer = weight->scorer(exec_ctx);
    ASSERT_NE(scorer, nullptr);
    EXPECT_EQ(inverted_index::query_v2::TERMINATED, scorer->doc());
    EXPECT_FALSE(scorer->has_null_bitmap());
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverVariantSubcolumnWithMissingIterator) {
    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "var.items.level",
            IndexFieldNameAndTypePair {"1.var.items.level", std::make_shared<DataTypeInt32>()});
    std::unordered_map<std::string, IndexIterator*> iterators;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.level";
    field_binding.is_variant_subcolumn = true;
    field_binding.__isset.is_variant_subcolumn = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status =
            resolver.resolve("var.items.level", InvertedIndexQueryType::EQUAL_QUERY, &binding);

    EXPECT_EQ(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND, status.code());
    EXPECT_FALSE(binding.is_bound());
    EXPECT_TRUE(resolver.binding_cache().empty());
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverVariantSubcolumnWithReaderSelectionError) {
    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "var.items.level",
            IndexFieldNameAndTypePair {"1.var.items.level", std::make_shared<DataTypeInt32>()});

    segment_v2::InvertedIndexIterator iterator;
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.level"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.level";
    field_binding.is_variant_subcolumn = true;
    field_binding.__isset.is_variant_subcolumn = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status =
            resolver.resolve("var.items.level", InvertedIndexQueryType::EQUAL_QUERY, &binding);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_NO_TERMS, status.code());
}

TEST_F(FunctionSearchTest,
       TestFieldReaderResolverVariantAnalyzerUpgradeWithMissingIndexFileReader) {
    auto context = std::make_shared<IndexQueryContext>();

    std::map<std::string, std::string> properties;
    properties[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_STANDARD;
    auto index_meta = make_test_inverted_index(11, properties);
    auto reader = std::make_shared<DummyInvertedIndexReader>(
            &index_meta, nullptr, segment_v2::InvertedIndexReaderType::FULLTEXT);

    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "var.items.msg",
            IndexFieldNameAndTypePair {"1.var.items.msg", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.msg"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.msg";
    field_binding.is_variant_subcolumn = true;
    field_binding.index_properties = properties;
    field_binding.__isset.is_variant_subcolumn = true;
    field_binding.__isset.index_properties = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status = resolver.resolve("var.items.msg", InvertedIndexQueryType::EQUAL_QUERY, &binding);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND, status.code());
}

TEST_F(FunctionSearchTest,
       TestFieldReaderResolverNonVariantStringBindingRejectsMismatchedAnalyzer) {
    auto status = resolve_non_variant_binding_with_mismatched_analyzer(
            std::make_shared<DataTypeString>());

    ASSERT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_BYPASS, status.code());
}

TEST_F(FunctionSearchTest,
       TestFieldReaderResolverNonVariantArrayStringBindingRejectsMismatchedAnalyzer) {
    auto column_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>()));
    auto status = resolve_non_variant_binding_with_mismatched_analyzer(column_type);

    ASSERT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_BYPASS, status.code());
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverExactIgnoresAnalyzedBindingHint) {
    std::map<std::string, std::string> analyzed_properties;
    analyzed_properties[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_STANDARD;
    auto analyzed_index = make_test_inverted_index(13, analyzed_properties);
    auto keyword_index = make_test_inverted_index(14);
    auto index_file_reader = std::make_shared<segment_v2::IndexFileReader>(
            nullptr, "/tmp/search_exact_multi_index", InvertedIndexStorageFormatPB::SNII);
    auto analyzed_reader = std::make_shared<DummyInvertedIndexReader>(
            &analyzed_index, index_file_reader, segment_v2::InvertedIndexReaderType::FULLTEXT);
    auto keyword_reader = std::make_shared<DummyInvertedIndexReader>(
            &keyword_index, index_file_reader, segment_v2::InvertedIndexReaderType::STRING_TYPE);

    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, analyzed_reader);
    iterator.add_reader(segment_v2::InvertedIndexReaderType::STRING_TYPE, keyword_reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "content", IndexFieldNameAndTypePair {"content", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["content"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "content";
    field_binding.index_properties = analyzed_properties;
    field_binding.__isset.index_properties = true;

    auto context = std::make_shared<IndexQueryContext>();
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status = resolver.resolve("content", InvertedIndexQueryType::EQUAL_QUERY, &binding);

    ASSERT_TRUE(status.ok()) << status;
    ASSERT_NE(binding.inverted_reader, nullptr);
    EXPECT_EQ(binding.inverted_reader->get_index_id(), 14);
    EXPECT_EQ(binding.query_type, InvertedIndexQueryType::EQUAL_QUERY);
    EXPECT_TRUE(binding.index_properties.empty());
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverVariantBkdDirectReader) {
    auto context = std::make_shared<IndexQueryContext>();

    auto index_meta = make_test_inverted_index(12);
    auto index_file_reader = std::make_shared<segment_v2::IndexFileReader>(
            nullptr, "/tmp/variant_direct_idx", InvertedIndexStorageFormatPB::V2);
    auto reader = std::make_shared<DummyInvertedIndexReader>(
            &index_meta, index_file_reader, segment_v2::InvertedIndexReaderType::BKD);

    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::BKD, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "var.items.level",
            IndexFieldNameAndTypePair {"1.var.items.level", std::make_shared<DataTypeInt32>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.level"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.level";
    field_binding.is_variant_subcolumn = true;
    field_binding.__isset.is_variant_subcolumn = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status =
            resolver.resolve("var.items.level", InvertedIndexQueryType::EQUAL_QUERY, &binding);

    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_NE(nullptr, dynamic_cast<ScalarLeafCompiler*>(binding.leaf_compiler.get()));
    EXPECT_EQ(reader, binding.inverted_reader);
    EXPECT_EQ("var.items.level", binding.logical_field_name);
    EXPECT_EQ("1.var.items.level", binding.stored_field_name);
    EXPECT_EQ(InvertedIndexQueryType::EQUAL_QUERY, binding.query_type);

    const auto& cache = resolver.binding_cache();
    ASSERT_EQ(1u, cache.size());
    EXPECT_NE(nullptr,
              dynamic_cast<ScalarLeafCompiler*>(cache.begin()->second.leaf_compiler.get()));
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverBindsSniiWithoutOpeningClucene) {
    auto context = std::make_shared<IndexQueryContext>();
    auto index_meta = make_test_inverted_index(
            14, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader = std::make_shared<DummyInvertedIndexReader>(
            &index_meta, index_file_reader, segment_v2::InvertedIndexReaderType::FULLTEXT);

    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status = resolver.resolve("body", InvertedIndexQueryType::MATCH_ANY_QUERY, &binding);

    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(0, index_file_reader->init_calls);
    EXPECT_EQ(0, index_file_reader->open_calls);
    EXPECT_EQ(reader, binding.inverted_reader);
    EXPECT_NE(nullptr, binding.index_source);
    EXPECT_EQ(1, reader->open_source_calls);
    EXPECT_NE(nullptr, dynamic_cast<LazyLeafCompiler*>(binding.leaf_compiler.get()));
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryExecutesSelectedSniiWildcardReader) {
    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_policy_mgr = exec_env->index_policy_mgr();
    IndexPolicyMgr scoped_policy_mgr;
    exec_env->_index_policy_mgr = &scoped_policy_mgr;
    DEFER(exec_env->_index_policy_mgr = previous_policy_mgr);

    // The selected index's analyzer lowercases, so the pattern is lowercased as well.
    TIndexPolicy analyzer;
    analyzer.id = 910050;
    analyzer.name = "function_search_wildcard_analyzer";
    analyzer.type = TIndexPolicyType::ANALYZER;
    analyzer.properties["tokenizer"] = "standard";
    analyzer.properties["token_filter"] = "lowercase";
    scoped_policy_mgr.apply_policy_changes({analyzer}, {});

    auto context = std::make_shared<IndexQueryContext>();
    std::map<std::string, std::string> decoy_properties {
            {INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH},
            {INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE}};
    std::map<std::string, std::string> selected_properties {
            {INVERTED_INDEX_ANALYZER_NAME_KEY, analyzer.name}};
    auto decoy_meta = make_test_inverted_index(15, decoy_properties);
    auto selected_meta = make_test_inverted_index(16, selected_properties);
    auto decoy_file_reader = std::make_shared<RejectingCluceneIndexFileReader>(
            InvertedIndexStorageFormatPB::SNII, "/tmp/search_snii_decoy_idx");
    auto selected_file_reader = std::make_shared<RejectingCluceneIndexFileReader>(
            InvertedIndexStorageFormatPB::SNII, "/tmp/search_snii_selected_idx");
    auto decoy_reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&decoy_meta, decoy_file_reader);
    auto selected_reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &selected_meta, selected_file_reader);
    selected_reader->fake_source->add("alpha", {0, 2});
    selected_reader->fake_source->add("gamma", {1});
    decoy_reader->fake_source->add("alpha", {1});
    decoy_reader->set_null_bitmap(make_bitmap({3}));
    selected_reader->set_null_bitmap(make_bitmap({3}));

    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, decoy_reader);
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, selected_reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"stored_body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = selected_properties;
    field_binding.__isset.index_properties = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    auto clause = make_leaf_clause("WILDCARD", "*LPHA");
    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(clause, context, resolver, &query,
                                                         &binding_key, "OR", 0, 4);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, query);
    EXPECT_EQ(0, decoy_reader->query_calls);
    EXPECT_EQ(0, selected_reader->query_calls);
    EXPECT_EQ(0, selected_reader->raw_query_calls);
    EXPECT_EQ(0, decoy_file_reader->open_calls);
    EXPECT_EQ(0, selected_file_reader->open_calls);
    EXPECT_EQ(0, decoy_reader->open_source_calls);
    EXPECT_EQ(1, selected_reader->open_source_calls);
    const auto& bindings = resolver.binding_cache();
    ASSERT_EQ(1U, bindings.size());
    EXPECT_EQ(InvertedIndexQueryType::MATCH_ANY_QUERY, bindings.begin()->second.query_type);

    auto weight = query->weight(true);
    ASSERT_NE(nullptr, weight);
    SearchNullBitmapResolver nulls;
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, &nulls),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    EXPECT_EQ(0U, scorer->doc());
    EXPECT_FLOAT_EQ(1.0F, scorer->score());
    expect_bitmap_eq(collect_docs(scorer), {0, 2});
    // The pattern was lowercased by the selected analyzer and enumerated on the selected
    // index only; a leading wildcard has no prefix to enumerate from.
    EXPECT_EQ(std::vector<std::string> {""}, selected_reader->fake_source->expanded);
    EXPECT_TRUE(decoy_reader->fake_source->expanded.empty());
    // The NULL rows are the column's, so either index answers them, once.
    EXPECT_EQ(1, decoy_reader->null_bitmap_calls + selected_reader->null_bitmap_calls);
    EXPECT_FALSE(scorer->has_null_bitmap());
    EXPECT_EQ(nullptr, scorer->get_null_bitmap());

    scoped_policy_mgr.apply_policy_changes({}, {analyzer.id});
}

TEST_F(FunctionSearchTest, TestSniiWildcardUsesDocumentBooleanAndFieldExists) {
    auto context = std::make_shared<IndexQueryContext>();
    std::map<std::string, std::string> properties {
            {INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}};
    auto index_meta = make_test_inverted_index(17, properties);
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("alpha", {0});
    reader->fake_source->add("beta", {1});
    reader->set_null_bitmap(make_bitmap({3}));

    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = properties;
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    TSearchClause or_clause;
    or_clause.clause_type = "OR";
    or_clause.children = {make_leaf_clause("WILDCARD", "*lpha"),
                          make_leaf_clause("WILDCARD", "beta*")};
    or_clause.__isset.children = true;

    TSearchClause not_clause;
    not_clause.clause_type = "NOT";
    not_clause.children = {make_leaf_clause("WILDCARD", "*lpha")};
    not_clause.__isset.children = true;
    auto exists_clause = make_leaf_clause("WILDCARD", "*");

    SearchNullBitmapResolver nulls;
    auto verify_result = [&](const TSearchClause& root,
                             std::initializer_list<uint32_t> expected_docs) {
        inverted_index::query_v2::QueryPtr query;
        std::string binding_key;
        auto status = function_search->build_query_recursive(root, context, resolver, &query,
                                                             &binding_key, "OR", 0, 4);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_NE(nullptr, query);
        auto weight = query->weight(false);
        ASSERT_NE(nullptr, weight);
        auto scorer = weight->scorer(
                build_variant_search_query_execution_context(4, resolver, &nulls), binding_key);
        ASSERT_NE(nullptr, scorer);
        expect_bitmap_eq(collect_docs(scorer), expected_docs);
        EXPECT_FALSE(scorer->has_null_bitmap());
    };

    verify_result(or_clause, {0, 1});
    verify_result(not_clause, {1, 2, 3});
    verify_result(exists_clause, {0, 1, 2});
    EXPECT_EQ(0, reader->query_calls);
}

// A TERM clause on an analyzed SNII field reaches the reader as the analyzed terms of a
// MATCH_ANY_QUERY, so it is scored the way the CLucene path scores its TermQuery. The raw
// entry, which would analyze the value again, is never used.
TEST_F(FunctionSearchTest, TestSniiNativeTermOnAnalyzedFieldIsAMatchAnyQuery) {
    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    auto index_meta = make_test_inverted_index(
            18, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("alpha", {0, 2});
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    auto clause = make_leaf_clause("TERM", "Alpha");
    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(clause, context, resolver, &query,
                                                         &binding_key, "OR", 0, 4);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, query);
    EXPECT_EQ(0, reader->query_calls);
    EXPECT_EQ(0, reader->raw_query_calls);
    EXPECT_EQ((std::vector<std::vector<std::string>> {{"alpha"}}), reader->fake_source->prepared)
            << "analyzed once, with the index's lowercase";
    EXPECT_EQ(0, index_file_reader->open_calls);

    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    SearchNullBitmapResolver nulls;
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, &nulls),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {0, 2});
}

// On an untokenized SNII field the value is one dictionary term and stays an EQUAL_QUERY.
TEST_F(FunctionSearchTest, TestSniiNativeTermOnKeywordFieldIsAnEqualQuery) {
    auto context = std::make_shared<IndexQueryContext>();
    auto index_meta = make_test_inverted_index(46);
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("Alpha Beta", {1});
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::STRING_TYPE, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status =
            function_search->build_query_recursive(make_leaf_clause("TERM", "Alpha Beta"), context,
                                                   resolver, &query, &binding_key, "OR", 0, 4);

    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(0, reader->query_calls);
    EXPECT_EQ((std::vector<std::vector<std::string>> {{"Alpha Beta"}}),
              reader->fake_source->prepared);
    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    SearchNullBitmapResolver nulls;
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, &nulls),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {1});
}

// The terms a native reader receives come from the analyzer of the index the field was bound
// to, here a custom analyzer that splits on whitespace and lowercases; the reader itself is
// never asked to analyze.
TEST_F(FunctionSearchTest, TestSniiNativeReceivesTermsFromTheSelectedAnalyzer) {
    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_policy_mgr = exec_env->index_policy_mgr();
    IndexPolicyMgr scoped_policy_mgr;
    exec_env->_index_policy_mgr = &scoped_policy_mgr;
    DEFER(exec_env->_index_policy_mgr = previous_policy_mgr);

    TIndexPolicy tokenizer;
    tokenizer.id = 910030;
    tokenizer.name = "function_search_context_tokenizer";
    tokenizer.type = TIndexPolicyType::TOKENIZER;
    tokenizer.properties["type"] = "char_group";
    tokenizer.properties["tokenize_on_chars"] = "[whitespace]";

    TIndexPolicy analyzer;
    analyzer.id = 910032;
    analyzer.name = "function_search_context_analyzer";
    analyzer.type = TIndexPolicyType::ANALYZER;
    analyzer.properties["tokenizer"] = tokenizer.name;
    analyzer.properties["token_filter"] = "lowercase";
    scoped_policy_mgr.apply_policy_changes({tokenizer, analyzer}, {});

    auto context = std::make_shared<IndexQueryContext>();
    std::map<std::string, std::string> properties {
            {INVERTED_INDEX_ANALYZER_NAME_KEY, analyzer.name},
            {INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE}};
    auto index_meta = make_test_inverted_index(45, properties);
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("running", {1});
    reader->fake_source->add("quickly", {1, 2});
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = properties;
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(
            make_leaf_clause("MATCH", "Running QUICKLY"), context, resolver, &query, &binding_key,
            "OR", 0, 3);

    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(0, reader->query_calls);
    EXPECT_EQ(0, reader->raw_query_calls);
    EXPECT_EQ((std::vector<std::vector<std::string>> {{"running", "quickly"}}),
              reader->fake_source->prepared);
    const auto& bindings = resolver.binding_cache();
    ASSERT_EQ(1U, bindings.size());
    ASSERT_NE(nullptr, bindings.begin()->second.analyzer_context);
    EXPECT_EQ(analyzer.name, bindings.begin()->second.analyzer_context->analyzer_name);
    scoped_policy_mgr.apply_policy_changes({}, {tokenizer.id, analyzer.id});
}

// default_operator "and" maps a multi-token TERM clause onto MATCH_ALL_QUERY instead of the
// default EQUAL_QUERY (which is an OR of terms) -- SNII has no boolean query tree to build, so
// this is expressed entirely as which query type gets forwarded to the reader.
TEST_F(FunctionSearchTest, TestSniiNativeTermDefaultOperatorAndMapsToMatchAllQuery) {
    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    auto index_meta = make_test_inverted_index(
            21, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("alpha", {0, 1});
    reader->fake_source->add("beta", {1, 2});
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    auto clause = make_leaf_clause("TERM", "alpha beta");
    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(clause, context, resolver, &query,
                                                         &binding_key, "and", 0, 4);

    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(0, reader->query_calls);
    EXPECT_EQ((std::vector<std::vector<std::string>> {{"alpha", "beta"}}),
              reader->fake_source->prepared);

    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    SearchNullBitmapResolver nulls;
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, &nulls),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {1});
}

// A single-token TERM value has nothing for minimum_should_match to select "at least N of"
// among -- there is only one term. Lowering drops the threshold for one token, so the
// reader sees a plain one-term MATCH_ANY_QUERY.
TEST_F(FunctionSearchTest, TestSniiNativeTermSingleTokenAllowsMinimumShouldMatch) {
    auto context = std::make_shared<IndexQueryContext>();
    auto index_meta = make_test_inverted_index(
            24, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("alpha", {0, 2});
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    auto clause = make_leaf_clause("TERM", "alpha");
    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(clause, context, resolver, &query,
                                                         &binding_key, "OR", 1, 4);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, query);
    EXPECT_EQ(0, reader->query_calls);
    EXPECT_EQ((std::vector<std::vector<std::string>> {{"alpha"}}), reader->fake_source->prepared);

    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    SearchNullBitmapResolver nulls;
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, &nulls),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {0, 2});
}

// A value that analyzes to no terms produces an empty result in both formats.
// SEARCH must handle it before the reader rejects the empty term list.
TEST_F(FunctionSearchTest, TestSniiNativeTermZeroTokenMinimumShouldMatchReturnsEmptyBitmap) {
    auto context = std::make_shared<IndexQueryContext>();
    auto index_meta = make_test_inverted_index(
            25, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    auto clause = make_leaf_clause("TERM", "");
    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(clause, context, resolver, &query,
                                                         &binding_key, "OR", 1, 4);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, query);
    EXPECT_EQ(0, reader->query_calls);

    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    SearchNullBitmapResolver nulls;
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, &nulls),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {});
}

// On a keyword field (no parser property), a PREFIX is the literal stem without the DSL's '*'.
TEST_F(FunctionSearchTest, TestSniiNativeKeywordPrefixIsALiteralStem) {
    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    auto index_meta = make_test_inverted_index(23);
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("alpha", {0, 2});
    reader->fake_source->add("beta", {1});
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    auto clause = make_leaf_clause("PREFIX", "al*");
    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(clause, context, resolver, &query,
                                                         &binding_key, "OR", 0, 4);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, query);
    EXPECT_EQ(0, reader->query_calls);
    EXPECT_EQ(0, index_file_reader->open_calls);

    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    SearchNullBitmapResolver nulls;
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, &nulls),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {0, 2});
    EXPECT_EQ(std::vector<std::string> {"al"}, reader->fake_source->expanded);
}

// An error a lazy leaf throws while the result is listed comes back as the evaluation's status.
TEST_F(FunctionSearchTest, AnErrorThrownWhileListingIsReturned) {
    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    auto index_meta = make_test_inverted_index(23);
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("alpha", {0, 2});
    reader->fake_source->expand_status =
            Status::Error<ErrorCode::INVERTED_INDEX_BYPASS>("the expansion reaches internal terms");
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    TSearchParam search_param;
    search_param.original_dsl = "body:al*";
    search_param.root = make_leaf_clause("PREFIX", "al*");
    search_param.field_bindings = {field_binding};

    InvertedIndexResultBitmap bitmap_result;
    Status status;
    EXPECT_NO_THROW(status = function_search->evaluate_inverted_index_with_search_param(
                            search_param, data_type_with_names, iterators, 4, bitmap_result,
                            /*enable_cache=*/false, nullptr, {}, context));
    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_BYPASS>()) << status;
    EXPECT_EQ(std::vector<std::string> {"al"}, reader->fake_source->expanded);
}

TEST_F(FunctionSearchTest, TestSniiNativeRegexpMatchesWholeTerms) {
    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    auto index_meta = make_test_inverted_index(23);
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("alpha", {0});
    reader->fake_source->add("alphabet", {1});
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    auto clause = make_leaf_clause("REGEXP", "alpha");
    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(clause, context, resolver, &query,
                                                         &binding_key, "OR", 0, 4);

    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(0, reader->query_calls);
    // SEARCH's REGEXP matches whole terms, so "alphabet" stays out.
    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    SearchNullBitmapResolver nulls;
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, &nulls),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {0});
}

TEST_F(FunctionSearchTest, TestSniiNativeCustomKeywordPrefixStripsTheDslSuffix) {
    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_policy_mgr = exec_env->index_policy_mgr();
    IndexPolicyMgr scoped_policy_mgr;
    exec_env->_index_policy_mgr = &scoped_policy_mgr;
    DEFER(exec_env->_index_policy_mgr = previous_policy_mgr);

    TIndexPolicy tokenizer;
    tokenizer.id = 910030;
    tokenizer.name = "function_search_keyword_tokenizer";
    tokenizer.type = TIndexPolicyType::TOKENIZER;
    tokenizer.properties["type"] = "keyword";

    TIndexPolicy analyzer;
    analyzer.id = 910031;
    analyzer.name = "function_search_keyword_analyzer";
    analyzer.type = TIndexPolicyType::ANALYZER;
    analyzer.properties["tokenizer"] = tokenizer.name;
    scoped_policy_mgr.apply_policy_changes({tokenizer, analyzer}, {});

    std::map<std::string, std::string> properties {
            {INVERTED_INDEX_ANALYZER_NAME_KEY, analyzer.name}};
    ASSERT_TRUE(inverted_index::InvertedIndexAnalyzer::should_analyzer(properties));
    auto raw_terms = inverted_index::InvertedIndexAnalyzer::get_analyse_result("fail*", properties);
    ASSERT_EQ(1, raw_terms.size());
    EXPECT_EQ("fail*", raw_terms[0].get_single_term());

    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    auto index_meta = make_test_inverted_index(24, properties);
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->fake_source->add("failed", {0, 2});
    reader->fake_source->add("pass", {1});
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = properties;
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    auto clause = make_leaf_clause("PREFIX", "fail*");
    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(clause, context, resolver, &query,
                                                         &binding_key, "OR", 0, 4);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, query);
    EXPECT_EQ(0, reader->query_calls);

    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    SearchNullBitmapResolver nulls;
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, &nulls),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {0, 2});
    EXPECT_EQ(std::vector<std::string> {"fail"}, reader->fake_source->expanded);

    scoped_policy_mgr.apply_policy_changes({}, {tokenizer.id, analyzer.id});
}

// Runs one pattern clause against a fake SNII reader bound to "body" with `properties`.
static void search_snii_pattern(const std::map<std::string, std::string>& properties,
                                const std::shared_ptr<IndexQueryContext>& context,
                                const std::string& clause_type, const std::string& value,
                                const std::shared_ptr<RecordingNativeInvertedIndexReader>& reader) {
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = properties;
    field_binding.__isset.index_properties = true;
    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});

    const size_t expansions = reader->fake_source->expanded.size();
    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status =
            FunctionSearch().build_query_recursive(make_leaf_clause(clause_type, value), context,
                                                   resolver, &query, &binding_key, "OR", 0, 4);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(0, reader->query_calls) << value;
    // The scorer enumerates the stem on the source; the reader itself is never asked.
    auto weight = query->weight(true);
    ASSERT_NE(nullptr, weight);
    auto scorer = weight->scorer(build_variant_search_query_execution_context(4, resolver, nullptr),
                                 binding_key);
    ASSERT_NE(nullptr, scorer);
    ASSERT_EQ(expansions + 1, reader->fake_source->expanded.size()) << value;
}

// Runs one PREFIX clause against a fake SNII reader bound to "body" with `properties`.
static void search_snii_prefix(const std::map<std::string, std::string>& properties,
                               const std::shared_ptr<IndexQueryContext>& context,
                               const std::string& value,
                               const std::shared_ptr<RecordingNativeInvertedIndexReader>& reader) {
    search_snii_pattern(properties, context, "PREFIX", value, reader);
}

// SEARCH PREFIX follows Elasticsearch's query_string: the stem is normalized, not analyzed, and
// every term that starts with it matches with a constant score.
TEST_F(FunctionSearchTest, TestSniiNativePrefixIsAnUnscoredPrefixOfTheNormalizedStem) {
    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    context->collection_similarity = std::make_shared<CollectionSimilarity>();
    const std::map<std::string, std::string> properties {
            {INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD},
            {INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE},
            {INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY, INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES}};
    auto index_meta = make_test_inverted_index(25, properties);
    auto reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &index_meta, std::make_shared<RejectingCluceneIndexFileReader>());

    // The analyzer would split "Foo-Ba" into two terms and drop the stopword "the".
    for (const auto& [value, stem] : std::vector<std::pair<std::string, std::string>> {
                 {"Foo-Ba*", "foo-ba"}, {"The*", "the"}}) {
        search_snii_prefix(properties, context, value, reader);
        EXPECT_EQ(stem, reader->fake_source->expanded.back()) << value;
    }
}

// A custom analyzer normalizes a prefix with its char filters and the token filters that work
// per character; its tokenizer and filters such as word_delimiter do not apply.
TEST_F(FunctionSearchTest, TestSniiNativePrefixNormalizesWithTheAnalyzersPerCharacterFilters) {
    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_policy_mgr = exec_env->index_policy_mgr();
    IndexPolicyMgr scoped_policy_mgr;
    exec_env->_index_policy_mgr = &scoped_policy_mgr;
    DEFER(exec_env->_index_policy_mgr = previous_policy_mgr);

    TIndexPolicy analyzer;
    analyzer.id = 910040;
    analyzer.name = "function_search_folding_analyzer";
    analyzer.type = TIndexPolicyType::ANALYZER;
    analyzer.properties["tokenizer"] = "standard";
    analyzer.properties["token_filter"] = "word_delimiter, asciifolding, lowercase";
    scoped_policy_mgr.apply_policy_changes({analyzer}, {});

    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    const std::map<std::string, std::string> properties {
            {INVERTED_INDEX_ANALYZER_NAME_KEY, analyzer.name}};
    auto index_meta = make_test_inverted_index(26, properties);
    auto reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &index_meta, std::make_shared<RejectingCluceneIndexFileReader>());
    search_snii_prefix(properties, context, "Café-Au*", reader);
    EXPECT_EQ("cafe-au", reader->fake_source->expanded.back());

    scoped_policy_mgr.apply_policy_changes({}, {analyzer.id});
}

// On CLucene too a stopword stays a prefix, since a prefix is normalized and never analyzed.
TEST_F(FunctionSearchTest, TestBuildLeafQueryClucenePrefixOfAStopwordStaysAPrefix) {
    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace("body", IndexFieldNameAndTypePair {"body", nullptr});
    std::unordered_map<std::string, IndexIterator*> iterators;
    RecordingIndexIterator physical_iterator;
    iterators["body"] = &physical_iterator;
    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "body";
    binding.stored_field_name = "body";
    binding.stored_field_wstr = L"body";
    binding.index_properties = {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD},
                                {INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE}};
    binding.query_type = InvertedIndexQueryType::MATCH_ANY_QUERY;
    binding.binding_key = resolver.binding_key_for("body", InvertedIndexQueryType::MATCH_ANY_QUERY);
    binding.index_source = std::make_shared<index_query::testing::FakeIndexSource>();
    binding.leaf_compiler =
            std::make_shared<LazyLeafCompiler>(L"body", binding.binding_key, binding.index_source);
    resolver._cache[binding.binding_key] = binding;

    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    ASSERT_TRUE(function_search
                        ->build_query_recursive(make_leaf_clause("PREFIX", "The*"), context,
                                                resolver, &query, &binding_key, "OR", 0)
                        .ok());
    auto expand = std::dynamic_pointer_cast<inverted_index::query_v2::ExpandQuery>(query);
    ASSERT_NE(expand, nullptr);
    EXPECT_EQ(index_query::TermPatternKind::kPrefix, expand->_kind);
    EXPECT_EQ("the", expand->_pattern);
}

// Shared wiring for the SNII native SEARCH scoring tests: one fake SNII reader bound to field
// "body" behind a standard analyzer, plus the resolver build_query_recursive needs. The resolver keeps
// references to the maps, so they must be owned by something that outlives it.
class SniiScoringFixture {
public:
    SniiScoringFixture(int64_t index_id, uint32_t rows) : num_rows(rows) {
        // support_phrase is what makes is_need_similarity_score accept a MATCH query type, which
        // is the production gate the leaf builder consults before wiring up a score sink.
        _properties = {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD},
                       {INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                        INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES}};
        _index_meta = make_test_inverted_index(index_id, _properties);
        _index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
        reader = std::make_shared<RecordingNativeInvertedIndexReader>(&_index_meta,
                                                                      _index_file_reader);
        context = std::make_shared<IndexQueryContext>();
        context->stats = &_stats;
        context->collection_similarity = std::make_shared<CollectionSimilarity>();
        _iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);
        _data_type_with_names.emplace(
                "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
        _iterators["body"] = &_iterator;

        TSearchFieldBinding field_binding;
        field_binding.field_name = "body";
        field_binding.index_properties = _properties;
        field_binding.__isset.index_properties = true;
        resolver = std::make_unique<FieldReaderResolver>(
                _data_type_with_names, _iterators, context,
                std::vector<TSearchFieldBinding> {field_binding});
    }

    SniiScoringFixture(const SniiScoringFixture&) = delete;
    SniiScoringFixture& operator=(const SniiScoringFixture&) = delete;

    inverted_index::query_v2::QueryExecutionContext exec_context() const {
        return build_variant_search_query_execution_context(num_rows, *resolver, nullptr);
    }

    uint32_t num_rows;
    std::shared_ptr<RecordingNativeInvertedIndexReader> reader;
    std::shared_ptr<IndexQueryContext> context;
    std::unique_ptr<FieldReaderResolver> resolver;

private:
    OlapReaderStatistics _stats;
    std::map<std::string, std::string> _properties;
    TabletIndex _index_meta;
    std::shared_ptr<RejectingCluceneIndexFileReader> _index_file_reader;
    segment_v2::InvertedIndexIterator _iterator;
    std::unordered_map<std::string, IndexFieldNameAndTypePair> _data_type_with_names;
    std::unordered_map<std::string, IndexIterator*> _iterators;
};

// Reads back what a CollectionSimilarity actually holds for the given documents, so a test can
// assert on the score values themselves rather than only on which rows survived.
// Fixed statistics for the scored SNII leaves: one idf and one average length.
class FixedSearchStatistics final : public CollectionStatistics {
public:
    float get_or_calculate_idf(const std::wstring& /*field*/,
                               const std::wstring& /*term*/) override {
        return 1.5F;
    }

    float get_or_calculate_avg_dl(const std::wstring& /*field*/) override { return 4.0F; }
};

static std::map<uint32_t, float> read_collected_scores(const CollectionSimilarity& similarity,
                                                       const roaring::Roaring& docs) {
    roaring::Roaring row_bitmap = docs;
    IColumn::MutablePtr score_column;
    auto row_ids = std::make_unique<std::vector<uint64_t>>();
    similarity.get_bm25_scores(&row_bitmap, score_column, row_ids);
    const auto& nullable = assert_cast<const ColumnNullable&>(*score_column);
    const auto& values = assert_cast<const ColumnFloat32&>(nullable.get_nested_column()).get_data();
    std::map<uint32_t, float> collected;
    for (size_t i = 0; i < row_ids->size(); ++i) {
        collected[static_cast<uint32_t>((*row_ids)[i])] = values[i];
    }
    return collected;
}

// A scored SNII leaf compiles lazily and ranks by the engine's BM25 over the source: with one
// norm everywhere, the documents holding the term most often come first, whichever collector
// variant runs.
TEST_F(FunctionSearchTest, TestSniiScoredLeafRanksByTheEngineBm25) {
    // enable_inverted_index_wand_query defaults to true and function_search passes it straight
    // through, so the wand variant is the one that actually ships; the non-wand variant is what
    // an explicitly disabled session gets. Both must rank the same.
    for (bool use_wand : {false, true}) {
        SCOPED_TRACE(use_wand ? "use_wand=true" : "use_wand=false");
        SniiScoringFixture fixture(41, 5);
        fixture.context->collection_statistics = std::make_shared<FixedSearchStatistics>();
        using Posting = index_query::testing::FakeIndexSource::Posting;
        // Deliberately not monotonic in doc id: the two best documents are 1 and 3, which are not
        // the two a doc-id-ordered tie-break would pick.
        fixture.reader->fake_source->add(
                "alpha", std::vector<Posting> {{.doc = 0, .positions = {0}},
                                               {.doc = 1, .positions = {0, 1, 2, 3, 4, 5, 6, 7, 8}},
                                               {.doc = 2, .positions = {0, 1, 2}},
                                               {.doc = 3, .positions = {0, 1, 2, 3, 4, 5, 6}},
                                               {.doc = 4, .positions = {0, 1, 2, 3, 4}}});

        inverted_index::query_v2::QueryPtr query;
        std::string binding_key;
        auto status = function_search->build_query_recursive(
                make_leaf_clause("MATCH", "alpha"), fixture.context, *fixture.resolver, &query,
                &binding_key, "OR", 0, fixture.num_rows);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_NE(nullptr, query);
        EXPECT_EQ(0, fixture.reader->query_calls);

        auto weight = query->weight(true);
        ASSERT_NE(nullptr, weight);
        auto exec_ctx = fixture.exec_context();
        auto roaring = std::make_shared<roaring::Roaring>();
        inverted_index::query_v2::collect_multi_segment_top_k(
                weight, exec_ctx, binding_key, 2, roaring, fixture.context->collection_similarity,
                use_wand);

        expect_bitmap_eq(*roaring, {1, 3});
        auto collected = read_collected_scores(*fixture.context->collection_similarity, *roaring);
        ASSERT_EQ(2U, collected.size());
        EXPECT_GT(collected[1], collected[3]);
        EXPECT_GT(collected[3], 0.0F);
    }
}

// A leaf for which the reader publishes no per-document score must keep the constant that the
// CLucene path also gives its own constant-score leaves, so that routing scored clauses through a
// new scorer does not quietly re-rank the unscored ones. The fake reader is what withholds the
// scores here, so this pins the "nothing published -> BitSetQuery -> 1.0" behaviour; it does not
// pin which query types the production is_need_similarity_score gate rejects.
TEST_F(FunctionSearchTest, TestSniiNativeLeafWithoutPublishedScoresKeepsConstantScore) {
    SniiScoringFixture fixture(43, 4);
    fixture.reader->fake_source->add("alpha", {0, 2});

    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(make_leaf_clause("WILDCARD", "alpha*"),
                                                         fixture.context, *fixture.resolver, &query,
                                                         &binding_key, "OR", 0, fixture.num_rows);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, query);

    auto weight = query->weight(true);
    ASSERT_NE(nullptr, weight);
    auto exec_ctx = fixture.exec_context();
    auto scorer = weight->scorer(exec_ctx, binding_key);
    ASSERT_NE(nullptr, scorer);
    EXPECT_EQ(0U, scorer->doc());
    EXPECT_FLOAT_EQ(1.0F, scorer->score());
    expect_bitmap_eq(collect_docs(scorer), {0, 2});
}

// Records the term sets the SEARCH compile step hands to a field's compiler and answers each
// one-term set from a fixed table, without touching an index.
class RecordingTermSetCompiler final : public SearchLeafCompiler {
public:
    explicit RecordingTermSetCompiler(std::map<std::string, roaring::Roaring> rows)
            : _rows(std::move(rows)) {}

    Status compile(const index_query::logical::Node& leaf, const SearchLeafContext& /*ctx*/,
                   inverted_index::query_v2::QueryPtr* out) override {
        const auto* set = leaf.as<index_query::logical::TermSet>();
        if (set == nullptr) {
            return Status::InternalError("the recording compiler only takes term sets");
        }
        leaves.push_back(*set);
        roaring::Roaring rows;
        if (set->terms.size() == 1 && _rows.contains(set->terms.front())) {
            rows = _rows.at(set->terms.front());
        }
        *out = std::make_shared<inverted_index::query_v2::BitSetQuery>(std::move(rows));
        return Status::OK();
    }

    std::vector<index_query::logical::TermSet> leaves;

private:
    std::map<std::string, roaring::Roaring> _rows;
};

// A TERM value with a threshold is counted above the field's compiler: every term becomes its
// own leaf on that field, and the nested-document mapper sees the whole threshold as one leaf,
// so rows are counted before they are mapped.
TEST_F(FunctionSearchTest, TestTermThresholdIsCountedAboveTheFieldCompiler) {
    SniiScoringFixture fixture(45, 4);
    FieldReaderBinding binding;
    ASSERT_TRUE(fixture.resolver
                        ->resolve("body", index_query::logical::search_clause_query_type("TERM"),
                                  &binding)
                        .ok());
    auto compiler = std::make_shared<RecordingTermSetCompiler>(
            std::map<std::string, roaring::Roaring> {{"alpha", make_bitmap({0, 1, 2})},
                                                     {"beta", make_bitmap({1, 2})},
                                                     {"gamma", make_bitmap({2, 3})}});
    fixture.resolver->_cache.at(binding.binding_key).leaf_compiler = compiler;
    std::vector<std::string> mapped_fields;
    fixture.resolver->set_leaf_query_mapper(
            [&mapped_fields](const std::string& field,
                             inverted_index::query_v2::QueryPtr* /*query*/) {
                mapped_fields.push_back(field);
                return Status::OK();
            });

    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(
            make_leaf_clause("TERM", "alpha beta gamma"), fixture.context, *fixture.resolver,
            &query, &binding_key, "OR", 2, fixture.num_rows);

    ASSERT_TRUE(status.ok()) << status.to_string();
    const std::vector<std::string> terms = {"alpha", "beta", "gamma"};
    ASSERT_EQ(terms.size(), compiler->leaves.size());
    for (size_t i = 0; i < terms.size(); ++i) {
        EXPECT_EQ(std::vector<std::string> {terms[i]}, compiler->leaves[i].terms);
        EXPECT_FALSE(compiler->leaves[i].require_all);
        EXPECT_EQ(0U, compiler->leaves[i].min_should_match);
    }
    EXPECT_EQ(std::vector<std::string> {"body"}, mapped_fields);

    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    auto scorer = weight->scorer(fixture.exec_context(), binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {1, 2});
}

using AnalyzedCall = std::pair<InvertedIndexQueryType, std::string>;

static TSearchClause make_compound_clause(const std::string& clause_type,
                                          std::vector<TSearchClause> children) {
    TSearchClause clause;
    clause.clause_type = clause_type;
    clause.children = std::move(children);
    clause.__isset.children = true;
    return clause;
}

static TSearchClause with_occur(TSearchClause clause, TSearchOccur::type occur) {
    clause.occur = occur;
    clause.__isset.occur = true;
    return clause;
}

// A body field whose index reads one document at a time, over four rows: 0 "hr intern",
// 1 "intern hr", 2 "hr coordinator", 3 "payroll". Scored queries read fixed statistics.
class PhraseSetSearchFixture {
public:
    PhraseSetSearchFixture() {
        using Posting = index_query::testing::FakeIndexSource::Posting;
        context = std::make_shared<IndexQueryContext>();
        context->stats = &_stats;
        context->collection_similarity = std::make_shared<CollectionSimilarity>();
        context->collection_statistics = std::make_shared<FixedSearchStatistics>();
        _properties = {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD},
                       {INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                        INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES}};
        _index_meta = make_test_inverted_index(19, _properties);
        _index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
        _reader = std::make_shared<RecordingNativeInvertedIndexReader>(&_index_meta,
                                                                       _index_file_reader);
        auto& fake = *_reader->fake_source;
        fake.set_doc_count(4);
        fake.add("hr", std::vector<Posting> {{.doc = 0, .positions = {0}},
                                             {.doc = 1, .positions = {1}},
                                             {.doc = 2, .positions = {0}}});
        fake.add("intern",
                 std::vector<Posting> {{.doc = 0, .positions = {1}}, {.doc = 1, .positions = {0}}});
        fake.add("coordinator", std::vector<Posting> {{.doc = 2, .positions = {1}}});
        fake.add("payroll", std::vector<Posting> {{.doc = 3, .positions = {0}}});
        _iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, _reader);
        _data_type_with_names.emplace(
                "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
        _iterators["body"] = &_iterator;
        TSearchFieldBinding field_binding;
        field_binding.field_name = "body";
        field_binding.index_properties = _properties;
        field_binding.__isset.index_properties = true;
        resolver = std::make_unique<FieldReaderResolver>(
                _data_type_with_names, _iterators, context,
                std::vector<TSearchFieldBinding> {field_binding});
    }

    PhraseSetSearchFixture(const PhraseSetSearchFixture&) = delete;
    PhraseSetSearchFixture& operator=(const PhraseSetSearchFixture&) = delete;

    index_query::testing::FakeIndexSource& source() { return *_reader->fake_source; }

    // Builds `root` into `query` and collects its rows into `rows`.
    void build(FunctionSearch& search, const TSearchClause& root, bool scoring,
               inverted_index::query_v2::QueryPtr* query, roaring::Roaring* rows) {
        std::string binding_key;
        auto status = search.build_query_recursive(root, context, *resolver, query, &binding_key,
                                                   "OR", 0, 4, scoring);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_NE(nullptr, *query);
        auto weight = (*query)->weight(scoring);
        ASSERT_NE(nullptr, weight);
        auto scorer = weight->scorer(
                build_variant_search_query_execution_context(4, *resolver, &_nulls), binding_key);
        ASSERT_NE(nullptr, scorer);
        *rows = collect_docs(scorer);
    }

    std::shared_ptr<IndexQueryContext> context;
    std::unique_ptr<FieldReaderResolver> resolver;

private:
    OlapReaderStatistics _stats;
    std::map<std::string, std::string> _properties;
    TabletIndex _index_meta;
    std::shared_ptr<RejectingCluceneIndexFileReader> _index_file_reader;
    std::shared_ptr<RecordingNativeInvertedIndexReader> _reader;
    segment_v2::InvertedIndexIterator _iterator;
    std::unordered_map<std::string, IndexFieldNameAndTypePair> _data_type_with_names;
    std::unordered_map<std::string, IndexIterator*> _iterators;
    SearchNullBitmapResolver _nulls;
};

static TSearchClause phrase_set_phrase(const std::string& value) {
    return make_leaf_clause("PHRASE", value);
}

static TSearchClause phrase_set_boolean(const std::string& type,
                                        std::vector<TSearchClause> children) {
    return make_compound_clause(type, std::move(children));
}

// Unscored, phrases of one field under an OR that share a word run as one phrase set, beside
// the other clauses; phrases that share no word keep their own queries. The rows are the same.
TEST_F(FunctionSearchTest, TestOrOfPhrasesOfOneFieldRunsAsAPhraseSet) {
    using inverted_index::query_v2::OperatorBooleanQuery;
    using inverted_index::query_v2::PhraseQuery;
    using inverted_index::query_v2::PhraseSetQuery;
    PhraseSetSearchFixture fixture;
    inverted_index::query_v2::QueryPtr query;
    roaring::Roaring rows;

    fixture.build(*function_search,
                  phrase_set_boolean("OR", {phrase_set_phrase("hr intern"),
                                            phrase_set_phrase("hr coordinator")}),
                  /*scoring=*/false, &query, &rows);
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseSetQuery>(query));
    expect_bitmap_eq(rows, {0, 2});

    fixture.build(*function_search,
                  phrase_set_boolean("OR", {phrase_set_phrase("hr intern"),
                                            phrase_set_phrase("payroll coordinator")}),
                  /*scoring=*/false, &query, &rows);
    auto apart = std::dynamic_pointer_cast<OperatorBooleanQuery>(query);
    ASSERT_NE(nullptr, apart);
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseQuery>(apart->_sub_queries[0]));
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseQuery>(apart->_sub_queries[1]));
    expect_bitmap_eq(rows, {0});

    fixture.build(*function_search,
                  phrase_set_boolean("OR", {phrase_set_phrase("hr intern"),
                                            make_leaf_clause("TERM", "payroll"),
                                            phrase_set_phrase("hr coordinator")}),
                  /*scoring=*/false, &query, &rows);
    auto with_term = std::dynamic_pointer_cast<OperatorBooleanQuery>(query);
    ASSERT_NE(nullptr, with_term);
    ASSERT_EQ(2, with_term->_sub_queries.size());
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseSetQuery>(with_term->_sub_queries[0]));
    EXPECT_EQ(nullptr, std::dynamic_pointer_cast<PhraseSetQuery>(with_term->_sub_queries[1]));
    expect_bitmap_eq(rows, {0, 2, 3});
}

// Scored, or on a source that batches its reads, each phrase keeps its own query, with the same
// rows.
TEST_F(FunctionSearchTest, TestScoredOrBatchedPhrasesKeepTheirQueries) {
    using inverted_index::query_v2::OperatorBooleanQuery;
    using inverted_index::query_v2::PhraseQuery;
    using inverted_index::query_v2::PhraseSetQuery;
    PhraseSetSearchFixture fixture;
    const auto two_phrases = phrase_set_boolean(
            "OR", {phrase_set_phrase("hr intern"), phrase_set_phrase("hr coordinator")});
    inverted_index::query_v2::QueryPtr query;
    roaring::Roaring rows;

    fixture.build(*function_search, two_phrases, /*scoring=*/true, &query, &rows);
    EXPECT_EQ(nullptr, std::dynamic_pointer_cast<PhraseSetQuery>(query));
    expect_bitmap_eq(rows, {0, 2});

    fixture.source().batches = true;
    fixture.build(*function_search, two_phrases, /*scoring=*/false, &query, &rows);
    auto disjunction = std::dynamic_pointer_cast<OperatorBooleanQuery>(query);
    ASSERT_NE(nullptr, disjunction);
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseQuery>(disjunction->_sub_queries[0]));
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseQuery>(disjunction->_sub_queries[1]));
    expect_bitmap_eq(rows, {0, 2});
}

// An OCCUR of SHOULD phrases is the OR, unless two must match; beside a MUST clause, an unscored
// query drops them.
TEST_F(FunctionSearchTest, TestOccurOfShouldPhrasesRunsAsAPhraseSet) {
    using inverted_index::query_v2::PhraseSetQuery;
    PhraseSetSearchFixture fixture;
    const auto occur = [](std::optional<int32_t> minimum, bool must) {
        auto clause = make_compound_clause(
                "OCCUR_BOOLEAN",
                {with_occur(phrase_set_phrase("hr intern"), TSearchOccur::SHOULD),
                 with_occur(phrase_set_phrase("hr coordinator"), TSearchOccur::SHOULD)});
        if (must) {
            clause.children.push_back(
                    with_occur(make_leaf_clause("TERM", "intern"), TSearchOccur::MUST));
        }
        if (minimum.has_value()) {
            clause.minimum_should_match = *minimum;
            clause.__isset.minimum_should_match = true;
        }
        return clause;
    };
    inverted_index::query_v2::QueryPtr query;
    roaring::Roaring rows;

    fixture.build(*function_search, occur(std::nullopt, false), /*scoring=*/false, &query, &rows);
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseSetQuery>(query));
    expect_bitmap_eq(rows, {0, 2});
    fixture.build(*function_search, occur(1, false), /*scoring=*/false, &query, &rows);
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseSetQuery>(query));
    expect_bitmap_eq(rows, {0, 2});
    fixture.build(*function_search, occur(2, false), /*scoring=*/false, &query, &rows);
    EXPECT_EQ(nullptr, std::dynamic_pointer_cast<PhraseSetQuery>(query));
    expect_bitmap_eq(rows, {});
    fixture.build(*function_search, occur(std::nullopt, true), /*scoring=*/false, &query, &rows);
    EXPECT_EQ(nullptr, std::dynamic_pointer_cast<PhraseSetQuery>(query));
    expect_bitmap_eq(rows, {0, 1});
}

// Under an AND, the set stands for the OR of its phrases; an AND of phrases keeps them.
TEST_F(FunctionSearchTest, TestPhraseSetUnderAnAnd) {
    using inverted_index::query_v2::OperatorBooleanQuery;
    using inverted_index::query_v2::PhraseQuery;
    using inverted_index::query_v2::PhraseSetQuery;
    PhraseSetSearchFixture fixture;
    inverted_index::query_v2::QueryPtr query;
    roaring::Roaring rows;

    fixture.build(*function_search,
                  phrase_set_boolean(
                          "AND", {make_leaf_clause("TERM", "intern"),
                                  phrase_set_boolean("OR", {phrase_set_phrase("hr intern"),
                                                            phrase_set_phrase("hr coordinator")})}),
                  /*scoring=*/false, &query, &rows);
    auto narrowed = std::dynamic_pointer_cast<OperatorBooleanQuery>(query);
    ASSERT_NE(nullptr, narrowed);
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseSetQuery>(narrowed->_sub_queries[1]));
    expect_bitmap_eq(rows, {0});

    fixture.build(*function_search,
                  phrase_set_boolean(
                          "AND", {phrase_set_phrase("hr intern"), phrase_set_phrase("intern hr")}),
                  /*scoring=*/false, &query, &rows);
    auto conjunction = std::dynamic_pointer_cast<OperatorBooleanQuery>(query);
    ASSERT_NE(nullptr, conjunction);
    ASSERT_EQ(2, conjunction->_sub_queries.size());
    EXPECT_NE(nullptr, std::dynamic_pointer_cast<PhraseQuery>(conjunction->_sub_queries[0]));
    expect_bitmap_eq(rows, {});
}

// An unscored query never reads optional terms beside a required one: they cannot change which
// rows match.
TEST_F(FunctionSearchTest, TestSniiNativeUnscoredQuerySkipsOptionalTerms) {
    SniiScoringFixture fixture(60, 4);
    fixture.reader->fake_source->add("alpha", {1, 2});
    fixture.reader->fake_source->add("beta", {2, 3});
    fixture.reader->fake_source->add("gamma", {0, 2});
    fixture.reader->set_null_bitmap(make_bitmap({3}));

    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(
            make_compound_clause(
                    "OCCUR_BOOLEAN",
                    {with_occur(make_leaf_clause("TERM", "alpha"), TSearchOccur::MUST),
                     with_occur(make_leaf_clause("TERM", "beta"), TSearchOccur::SHOULD),
                     with_occur(make_leaf_clause("TERM", "gamma"), TSearchOccur::SHOULD)}),
            fixture.context, *fixture.resolver, &query, &binding_key, "OR", 0, fixture.num_rows,
            /*scoring=*/false);

    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ((std::vector<std::vector<std::string>> {{"alpha"}}),
              fixture.reader->fake_source->prepared);
    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    auto scorer = weight->scorer(fixture.exec_context(), binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {1, 2});
}

// A Boolean left with one clause keeps that clause's index. Here the field has a keyword and an
// analyzed index: EXACT reads the keyword one, and the optional terms, which bind the analyzed
// one, are dropped because the query is not scored.
TEST_F(FunctionSearchTest, TestCollapsedBooleanKeepsTheIndexOfItsClause) {
    const std::map<std::string, std::string> analyzed_properties {
            {INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}};
    auto analyzed_meta = make_test_inverted_index(64, analyzed_properties);
    auto keyword_meta = make_test_inverted_index(65);
    auto file_reader = std::make_shared<RejectingCluceneIndexFileReader>(
            InvertedIndexStorageFormatPB::SNII, "/tmp/search_dual_index_idx");
    auto analyzed = std::make_shared<RecordingNativeInvertedIndexReader>(
            &analyzed_meta, file_reader, segment_v2::InvertedIndexReaderType::FULLTEXT);
    auto keyword = std::make_shared<RecordingNativeInvertedIndexReader>(
            &keyword_meta, file_reader, segment_v2::InvertedIndexReaderType::STRING_TYPE);
    analyzed->fake_source->add("foo", {0});
    keyword->fake_source->add("Foo", {0});
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, analyzed);
    iterator.add_reader(segment_v2::InvertedIndexReaderType::STRING_TYPE, keyword);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    data_types.emplace("body",
                       IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators {{"body", &iterator}};
    TSearchFieldBinding binding;
    binding.field_name = "body";
    binding.index_properties = analyzed_properties;
    binding.__isset.index_properties = true;
    TSearchParam search_param;
    search_param.original_dsl = "body:EXACT(Foo) AND body:baz OR body:bar";
    search_param.root = make_compound_clause(
            "OCCUR_BOOLEAN", {with_occur(make_leaf_clause("EXACT", "Foo"), TSearchOccur::MUST),
                              with_occur(make_leaf_clause("TERM", "baz"), TSearchOccur::SHOULD),
                              with_occur(make_leaf_clause("TERM", "bar"), TSearchOccur::SHOULD)});
    search_param.field_bindings = {binding};

    InvertedIndexResultBitmap result;
    const auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, 2, result, /*enable_cache=*/false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    expect_bitmap_eq(*result.get_data_bitmap(), {0});
}

// A lucene-style Boolean follows Elasticsearch: a clause on a NULL field does not match, so NOT
// keeps the row and the SEARCH result has no NULL rows. Rows 0-3 have a title and a NULL content,
// row 4 has a content and a NULL title, and row 5 has neither.
TEST_F(FunctionSearchTest, TestOccurBooleanTreatsNullFieldsAsNotMatching) {
    const std::map<std::string, std::string> properties {
            {INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}};
    auto title_meta = make_test_inverted_index(62, properties);
    auto content_meta = make_test_inverted_index(63, properties);
    auto title = std::make_shared<RecordingNativeInvertedIndexReader>(
            &title_meta, std::make_shared<RejectingCluceneIndexFileReader>(
                                 InvertedIndexStorageFormatPB::SNII, "/tmp/search_title_idx"));
    auto content = std::make_shared<RecordingNativeInvertedIndexReader>(
            &content_meta, std::make_shared<RejectingCluceneIndexFileReader>(
                                   InvertedIndexStorageFormatPB::SNII, "/tmp/search_content_idx"));
    title->fake_source->add("philosophy", {0, 1, 2, 3});
    title->set_null_bitmap(make_bitmap({4, 5}));
    content->fake_source->add("news", {4});
    content->set_null_bitmap(make_bitmap({0, 1, 2, 3, 5}));
    segment_v2::InvertedIndexIterator title_iterator;
    title_iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, title);
    segment_v2::InvertedIndexIterator content_iterator;
    content_iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, content);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    TSearchParam search_param;
    for (const auto& [field, iterator] :
         {std::pair<std::string, IndexIterator*> {"title", &title_iterator},
          std::pair<std::string, IndexIterator*> {"content", &content_iterator}}) {
        data_types.emplace(field,
                           IndexFieldNameAndTypePair {field, std::make_shared<DataTypeString>()});
        iterators[field] = iterator;
        TSearchFieldBinding binding;
        binding.field_name = field;
        binding.index_properties = properties;
        binding.__isset.index_properties = true;
        search_param.field_bindings.push_back(binding);
    }
    const auto term = [](const std::string& field, const std::string& value,
                         TSearchOccur::type occur) {
        auto clause = make_leaf_clause("TERM", value);
        clause.field_name = field;
        return with_occur(clause, occur);
    };
    const auto evaluate = [&](const TSearchClause& root,
                              std::initializer_list<uint32_t> expected_docs) {
        search_param.root = root;
        InvertedIndexResultBitmap result;
        auto status = function_search->evaluate_inverted_index_with_search_param(
                search_param, data_types, iterators, 6, result);
        ASSERT_TRUE(status.ok()) << status.to_string();
        expect_bitmap_eq(*result.get_data_bitmap(), expected_docs);
        EXPECT_TRUE(result.get_null_bitmap() == nullptr || result.get_null_bitmap()->isEmpty());
    };

    // title:philosophy OR NOT (content:history AND NOT content:news)
    const auto content_subtree = make_compound_clause(
            "OCCUR_BOOLEAN", {term("content", "history", TSearchOccur::MUST),
                              term("content", "news", TSearchOccur::MUST_NOT)});
    evaluate(make_compound_clause("OCCUR_BOOLEAN",
                                  {term("title", "philosophy", TSearchOccur::SHOULD),
                                   with_occur(content_subtree, TSearchOccur::MUST_NOT)}),
             {0, 1, 2, 3});

    // NOT (title:philosophy OR content:news)
    TSearchClause match_all;
    match_all.clause_type = "MATCH_ALL_DOCS";
    const auto either = make_compound_clause("OCCUR_BOOLEAN",
                                             {term("title", "philosophy", TSearchOccur::SHOULD),
                                              term("content", "news", TSearchOccur::SHOULD)});
    evaluate(make_compound_clause("OCCUR_BOOLEAN", {with_occur(match_all, TSearchOccur::SHOULD),
                                                    with_occur(either, TSearchOccur::MUST_NOT)}),
             {5});
}

// A field compiler whose index the engine drives lazily keeps one leaf per term.
TEST_F(FunctionSearchTest, TestLazyFieldCompilerKeepsOneLeafPerTerm) {
    SniiScoringFixture fixture(56, 4);
    FieldReaderBinding binding;
    ASSERT_TRUE(fixture.resolver
                        ->resolve("body", index_query::logical::search_clause_query_type("TERM"),
                                  &binding)
                        .ok());
    auto compiler =
            std::make_shared<RecordingTermSetCompiler>(std::map<std::string, roaring::Roaring> {
                    {"alpha", make_bitmap({0, 1, 2})}, {"beta", make_bitmap({1, 2, 3})}});
    fixture.resolver->_cache.at(binding.binding_key).leaf_compiler = compiler;

    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(
            make_compound_clause(
                    "AND", {make_leaf_clause("TERM", "alpha"), make_leaf_clause("TERM", "beta")}),
            fixture.context, *fixture.resolver, &query, &binding_key, "OR", 0, fixture.num_rows);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(2U, compiler->leaves.size());
    EXPECT_EQ(std::vector<std::string> {"alpha"}, compiler->leaves[0].terms);
    EXPECT_EQ(std::vector<std::string> {"beta"}, compiler->leaves[1].terms);
    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    auto scorer = weight->scorer(fixture.exec_context(), binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {1, 2});
}

// An unscored compile hides the similarity from the SNII reader, so a tree whose scores are
// discarded, such as a nested search, does not have its leaves scored.
TEST_F(FunctionSearchTest, TestUnscoredCompileHidesTheSimilarityFromSniiLeaves) {
    SniiScoringFixture fixture(58, 4);
    fixture.reader->fake_source->add("alpha", {1, 2});

    inverted_index::query_v2::QueryPtr query;
    std::string binding_key;
    auto status = function_search->build_query_recursive(
            make_leaf_clause("TERM", "alpha"), fixture.context, *fixture.resolver, &query,
            &binding_key, "OR", 0, fixture.num_rows, /*scoring=*/false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(0, fixture.reader->query_calls);

    auto weight = query->weight(false);
    ASSERT_NE(nullptr, weight);
    auto scorer = weight->scorer(fixture.exec_context(), binding_key);
    ASSERT_NE(nullptr, scorer);
    expect_bitmap_eq(collect_docs(scorer), {1, 2});
}

// The DSL cache answers a SEARCH whose fields SNII serves, as it does for CLucene fields.
TEST_F(FunctionSearchTest, TestSearchDslCacheServesSniiNativeExecution) {
    ScopedInvertedIndexQueryCache cache_guard;
    auto index_meta = make_test_inverted_index(
            19, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file_reader);
    reader->set_query_result("*lpha", make_bitmap({0}));
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    TSearchParam search_param;
    search_param.original_dsl = "body:*lpha";
    search_param.root = make_leaf_clause("WILDCARD", "*lpha");
    search_param.field_bindings = {field_binding};
    ASSERT_TRUE(insert_search_dsl_cache(cache_guard.get(), index_file_reader, search_param,
                                        make_bitmap({3}))
                        .ok());

    InvertedIndexResultBitmap result;
    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_type_with_names, iterators, 4, result, true);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, result.get_data_bitmap());
    expect_bitmap_eq(*result.get_data_bitmap(), {3});
    EXPECT_EQ(0, reader->query_calls);
}

TEST_F(FunctionSearchTest, TestSearchDslCacheIsDisabledWhenScoring) {
    ScopedInvertedIndexQueryCache cache_guard;
    auto index_meta = make_test_inverted_index(
            20, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>(
            InvertedIndexStorageFormatPB::V2, "/tmp/search_scoring_v2_idx");
    // A CLucene reader, so the resolver opens the index the way MATCH does.
    auto reader = segment_v2::FullTextIndexReader::create_shared(&index_meta, index_file_reader);
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;
    TSearchFieldBinding field_binding;
    field_binding.field_name = "body";
    field_binding.index_properties = index_meta.properties();
    field_binding.__isset.index_properties = true;
    TSearchParam search_param;
    search_param.original_dsl = "body:alpha";
    search_param.root = make_leaf_clause("TERM", "alpha");
    search_param.field_bindings = {field_binding};
    ASSERT_TRUE(insert_search_dsl_cache(cache_guard.get(), index_file_reader, search_param,
                                        make_bitmap({3}))
                        .ok());

    auto scoring_context = std::make_shared<IndexQueryContext>();
    scoring_context->collection_similarity = std::make_shared<CollectionSimilarity>();
    OlapReaderStatistics stats;
    RuntimeState runtime_state;
    TQueryOptions query_options;
    query_options.enable_inverted_index_searcher_cache = false;
    runtime_state.set_query_options(query_options);
    scoring_context->runtime_state = &runtime_state;
    scoring_context->stats = &stats;
    InvertedIndexResultBitmap result;
    const TabletColumn* nested_column = nullptr;
    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_type_with_names, iterators, 4, result, true, nullptr, nested_column,
            scoring_context);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(1, index_file_reader->init_calls);
    EXPECT_EQ(1, index_file_reader->open_calls);
}

TEST_F(FunctionSearchTest, TestSearchDslCacheRemainsEnabledForUnreferencedSniiField) {
    ScopedInvertedIndexQueryCache cache_guard;
    auto text_index_meta = make_test_inverted_index(
            21, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    auto number_index_meta = make_test_inverted_index(22);
    auto text_file_reader = std::make_shared<RejectingCluceneIndexFileReader>(
            InvertedIndexStorageFormatPB::SNII, "/tmp/search_mixed_cache_idx");
    auto number_file_reader = std::make_shared<RejectingCluceneIndexFileReader>(
            InvertedIndexStorageFormatPB::V2, "/tmp/search_mixed_cache_idx");
    auto text_reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &text_index_meta, text_file_reader, InvertedIndexReaderType::FULLTEXT);
    auto number_reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &number_index_meta, number_file_reader, InvertedIndexReaderType::BKD);

    InvertedIndexIterator text_iterator;
    text_iterator.add_reader(InvertedIndexReaderType::FULLTEXT, text_reader);
    RecordingDirectInvertedIndexIterator number_iterator;
    number_iterator.add_reader(InvertedIndexReaderType::BKD, number_reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    data_type_with_names.emplace(
            "age", IndexFieldNameAndTypePair {"age", std::make_shared<DataTypeInt32>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &text_iterator;
    iterators["age"] = &number_iterator;

    TSearchClause age_clause = make_leaf_clause("TERM", "42");
    age_clause.field_name = "age";
    TSearchParam search_param;
    search_param.original_dsl = "age:42";
    search_param.root = age_clause;
    ASSERT_TRUE(insert_search_dsl_cache(cache_guard.get(), number_file_reader, search_param,
                                        make_bitmap({1}))
                        .ok());

    InvertedIndexResultBitmap result;
    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_type_with_names, iterators, 4, result, true);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, result.get_data_bitmap());
    expect_bitmap_eq(*result.get_data_bitmap(), {1});
    EXPECT_EQ(0, text_reader->query_calls);
    EXPECT_EQ(0, number_iterator.read_calls);
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryRejectsUnsupportedDirectClause) {
    TSearchClause clause;
    clause.clause_type = "PHRASE";
    clause.field_name = "var.items.active";
    clause.value = "true";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    auto bool_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeBool>()));
    data_type_with_names.emplace("var.items.active",
                                 IndexFieldNameAndTypePair {"1.var.items.active", bool_type});

    RecordingIndexIterator iterator;
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.active"] = &iterator;

    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "var.items.active";
    binding.stored_field_name = "1.var.items.active";
    binding.stored_field_wstr = L"1.var.items.active";
    binding.column_type = bool_type;
    binding.query_type = InvertedIndexQueryType::MATCH_PHRASE_QUERY;
    binding.state = SearchFieldBindingState::BOUND;
    binding.leaf_compiler =
            std::make_shared<ScalarLeafCompiler>(&iterator, bool_type, "1.var.items.active");
    TabletIndex index_meta;
    binding.inverted_reader = std::make_shared<DummyInvertedIndexReader>(&index_meta);

    std::string key = resolver.binding_key_for("1.var.items.active",
                                               InvertedIndexQueryType::MATCH_PHRASE_QUERY);
    binding.binding_key = key;
    resolver._cache[key] = binding;

    bool mapper_called = false;
    resolver.set_leaf_query_mapper([&](const std::string& logical_field,
                                       inverted_index::query_v2::QueryPtr* query) -> Status {
        mapper_called = true;
        EXPECT_EQ("var.items.active", logical_field);
        EXPECT_NE(nullptr, query);
        EXPECT_NE(nullptr, *query);
        return Status::OK();
    });

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_query_recursive(clause, context, resolver, &out,
                                                       &out_binding_key, "OR", 0, 4);
    EXPECT_FALSE(st.ok());
    EXPECT_FALSE(mapper_called);
    EXPECT_EQ(nullptr, out);
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryVariantBoolUsesDirectIndexReader) {
    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "var.items.active";
    clause.value = "true";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    auto bool_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeBool>()));
    data_type_with_names.emplace("var.items.active",
                                 IndexFieldNameAndTypePair {"1.var.items.active", bool_type});

    RecordingIndexIterator iterator;
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.active"] = &iterator;

    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "var.items.active";
    binding.stored_field_name = "1.var.items.active";
    binding.stored_field_wstr = L"1.var.items.active";
    binding.column_type = bool_type;
    binding.query_type = InvertedIndexQueryType::MATCH_ANY_QUERY;
    binding.state = SearchFieldBindingState::BOUND;
    binding.leaf_compiler =
            std::make_shared<ScalarLeafCompiler>(&iterator, bool_type, "1.var.items.active");
    TabletIndex index_meta;
    binding.inverted_reader = std::make_shared<DummyInvertedIndexReader>(&index_meta);

    std::string key =
            resolver.binding_key_for("1.var.items.active", InvertedIndexQueryType::MATCH_ANY_QUERY);
    binding.binding_key = key;
    resolver._cache[key] = binding;

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_query_recursive(clause, context, resolver, &out,
                                                       &out_binding_key, "OR", 0, 10);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(key, out_binding_key);
    EXPECT_EQ("1.var.items.active", iterator.last_column_name);
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_BOOL, iterator.last_column_storage_type);
    EXPECT_EQ(InvertedIndexQueryType::EQUAL_QUERY, iterator.last_query_type);
    EXPECT_EQ(TYPE_BOOLEAN, iterator.last_query_value_type);
    EXPECT_TRUE(iterator.last_bool_value);

    auto weight = out->weight(false);
    ASSERT_NE(weight, nullptr);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    exec_ctx.segment_num_rows = 10;
    auto scorer = weight->scorer(exec_ctx, out_binding_key);
    ASSERT_NE(scorer, nullptr);
    EXPECT_EQ(3u, scorer->doc());
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryVariantNestedIntUsesDirectIndexReader) {
    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "var.items.flags.level";
    clause.value = "3";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    auto int_type = std::make_shared<DataTypeArray>(make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>()))));
    data_type_with_names.emplace("var.items.flags.level",
                                 IndexFieldNameAndTypePair {"1.var.items.flags.level", int_type});

    RecordingIndexIterator iterator;
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.flags.level"] = &iterator;

    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "var.items.flags.level";
    binding.stored_field_name = "1.var.items.flags.level";
    binding.stored_field_wstr = L"1.var.items.flags.level";
    binding.column_type = int_type;
    binding.query_type = InvertedIndexQueryType::MATCH_ANY_QUERY;
    binding.state = SearchFieldBindingState::BOUND;
    binding.leaf_compiler =
            std::make_shared<ScalarLeafCompiler>(&iterator, int_type, "1.var.items.flags.level");
    TabletIndex index_meta;
    binding.inverted_reader = std::make_shared<DummyInvertedIndexReader>(&index_meta);

    std::string key = resolver.binding_key_for("1.var.items.flags.level",
                                               InvertedIndexQueryType::MATCH_ANY_QUERY);
    binding.binding_key = key;
    resolver._cache[key] = binding;

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_query_recursive(clause, context, resolver, &out,
                                                       &out_binding_key, "OR", 0, 10);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(key, out_binding_key);
    EXPECT_EQ("1.var.items.flags.level", iterator.last_column_name);
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_INT, iterator.last_column_storage_type);
    EXPECT_EQ(InvertedIndexQueryType::EQUAL_QUERY, iterator.last_query_type);
    EXPECT_EQ(TYPE_INT, iterator.last_query_value_type);
    EXPECT_EQ(3, iterator.last_int_value);
    // SEARCH has no row fallback, so the BKD skip-threshold bypass must be disabled.
    EXPECT_TRUE(iterator.last_skip_try);
}

TEST_F(FunctionSearchTest, TestMultiPhraseQueryCase) {
    using doris::segment_v2::test_support::TestQueryInfo;
    using doris::segment_v2::TermInfo;
    using doris::CollectionStatistics;
    using doris::CollectionStatisticsPtr;

    auto context = std::make_shared<IndexQueryContext>();
    context->collection_statistics = std::make_shared<CollectionStatistics>();
    context->collection_similarity = std::make_shared<CollectionSimilarity>();

    std::wstring field = doris::segment_v2::inverted_index::StringHelper::to_wstring("content");

    std::vector<TermInfo> term_infos;

    TermInfo t1;
    t1.term = std::vector<std::string> {"quick", "fast", "speedy"};
    t1.position = 0;
    term_infos.push_back(t1);

    TermInfo t2;
    t2.term = std::string("brown");
    t2.position = 1;
    term_infos.push_back(t2);

    auto query = std::make_shared<doris::segment_v2::inverted_index::query_v2::MultiPhraseQuery>(
            context, field, term_infos);
    ASSERT_NE(query, nullptr);

    auto weight = query->weight(false);
    ASSERT_NE(weight, nullptr);

    auto multi_phrase_weight = std::dynamic_pointer_cast<
            doris::segment_v2::inverted_index::query_v2::MultiPhraseWeight>(weight);
    ASSERT_NE(multi_phrase_weight, nullptr);
}

TEST_F(FunctionSearchTest, TestOccurBooleanSearchParam) {
    // Test creating OCCUR_BOOLEAN search param (Lucene mode)
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a AND field:b OR field:c";

    // Create child clauses with occur types
    TSearchClause mustClause1;
    mustClause1.clause_type = "TERM";
    mustClause1.field_name = "field";
    mustClause1.value = "a";
    mustClause1.__isset.field_name = true;
    mustClause1.__isset.value = true;
    mustClause1.occur = TSearchOccur::MUST;
    mustClause1.__isset.occur = true;

    TSearchClause mustClause2;
    mustClause2.clause_type = "TERM";
    mustClause2.field_name = "field";
    mustClause2.value = "b";
    mustClause2.__isset.field_name = true;
    mustClause2.__isset.value = true;
    mustClause2.occur = TSearchOccur::MUST;
    mustClause2.__isset.occur = true;

    // Create root OCCUR_BOOLEAN clause
    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustClause1, mustClause2};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 0;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ(TSearchOccur::MUST, searchParam.root.children[0].occur);
    EXPECT_EQ(TSearchOccur::MUST, searchParam.root.children[1].occur);
    EXPECT_EQ(0, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanWithMustNotClause) {
    // Test OCCUR_BOOLEAN with MUST_NOT (NOT operator in Lucene mode)
    TSearchParam searchParam;
    searchParam.original_dsl = "NOT field:a";

    TSearchClause mustNotClause;
    mustNotClause.clause_type = "TERM";
    mustNotClause.field_name = "field";
    mustNotClause.value = "a";
    mustNotClause.__isset.field_name = true;
    mustNotClause.__isset.value = true;
    mustNotClause.occur = TSearchOccur::MUST_NOT;
    mustNotClause.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustNotClause};
    rootClause.__isset.children = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(1, searchParam.root.children.size());
    EXPECT_EQ(TSearchOccur::MUST_NOT, searchParam.root.children[0].occur);
}

TEST_F(FunctionSearchTest, TestOccurBooleanWithShouldClauses) {
    // Test OCCUR_BOOLEAN with SHOULD clauses (OR in Lucene mode)
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a OR field:b";

    TSearchClause shouldClause1;
    shouldClause1.clause_type = "TERM";
    shouldClause1.field_name = "field";
    shouldClause1.value = "a";
    shouldClause1.__isset.field_name = true;
    shouldClause1.__isset.value = true;
    shouldClause1.occur = TSearchOccur::SHOULD;
    shouldClause1.__isset.occur = true;

    TSearchClause shouldClause2;
    shouldClause2.clause_type = "TERM";
    shouldClause2.field_name = "field";
    shouldClause2.value = "b";
    shouldClause2.__isset.field_name = true;
    shouldClause2.__isset.value = true;
    shouldClause2.occur = TSearchOccur::SHOULD;
    shouldClause2.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {shouldClause1, shouldClause2};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 1;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ(TSearchOccur::SHOULD, searchParam.root.children[0].occur);
    EXPECT_EQ(TSearchOccur::SHOULD, searchParam.root.children[1].occur);
    EXPECT_EQ(1, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanMixedOccurTypes) {
    // Test OCCUR_BOOLEAN with mixed MUST, SHOULD, MUST_NOT (complex Lucene query)
    // Example: +a +b c -d (a AND b, c is optional, NOT d)
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a AND field:b OR field:c NOT field:d";

    TSearchClause mustClause1;
    mustClause1.clause_type = "TERM";
    mustClause1.field_name = "field";
    mustClause1.value = "a";
    mustClause1.__isset.field_name = true;
    mustClause1.__isset.value = true;
    mustClause1.occur = TSearchOccur::MUST;
    mustClause1.__isset.occur = true;

    TSearchClause mustClause2;
    mustClause2.clause_type = "TERM";
    mustClause2.field_name = "field";
    mustClause2.value = "b";
    mustClause2.__isset.field_name = true;
    mustClause2.__isset.value = true;
    mustClause2.occur = TSearchOccur::MUST;
    mustClause2.__isset.occur = true;

    TSearchClause shouldClause;
    shouldClause.clause_type = "TERM";
    shouldClause.field_name = "field";
    shouldClause.value = "c";
    shouldClause.__isset.field_name = true;
    shouldClause.__isset.value = true;
    shouldClause.occur = TSearchOccur::SHOULD;
    shouldClause.__isset.occur = true;

    TSearchClause mustNotClause;
    mustNotClause.clause_type = "TERM";
    mustNotClause.field_name = "field";
    mustNotClause.value = "d";
    mustNotClause.__isset.field_name = true;
    mustNotClause.__isset.value = true;
    mustNotClause.occur = TSearchOccur::MUST_NOT;
    mustNotClause.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustClause1, mustClause2, shouldClause, mustNotClause};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 0;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(4, searchParam.root.children.size());
    EXPECT_EQ(TSearchOccur::MUST, searchParam.root.children[0].occur);
    EXPECT_EQ(TSearchOccur::MUST, searchParam.root.children[1].occur);
    EXPECT_EQ(TSearchOccur::SHOULD, searchParam.root.children[2].occur);
    EXPECT_EQ(TSearchOccur::MUST_NOT, searchParam.root.children[3].occur);
    EXPECT_EQ(0, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanMinimumShouldMatchZero) {
    // Test that SHOULD clauses are effectively ignored when minimum_should_match=0
    // and MUST clauses exist
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a AND field:b OR field:c";

    TSearchClause mustClause1;
    mustClause1.clause_type = "TERM";
    mustClause1.field_name = "field";
    mustClause1.value = "a";
    mustClause1.__isset.field_name = true;
    mustClause1.__isset.value = true;
    mustClause1.occur = TSearchOccur::MUST;
    mustClause1.__isset.occur = true;

    TSearchClause mustClause2;
    mustClause2.clause_type = "TERM";
    mustClause2.field_name = "field";
    mustClause2.value = "b";
    mustClause2.__isset.field_name = true;
    mustClause2.__isset.value = true;
    mustClause2.occur = TSearchOccur::MUST;
    mustClause2.__isset.occur = true;

    // Note: In Lucene mode with minimum_should_match=0 and MUST clauses,
    // SHOULD clauses are filtered out during FE parsing.
    // So only MUST clauses should be present.
    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustClause1, mustClause2};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 0;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ(0, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanMinimumShouldMatchOne) {
    // Test that at least one SHOULD clause must match when minimum_should_match=1
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a OR field:b OR field:c";

    TSearchClause shouldClause1;
    shouldClause1.clause_type = "TERM";
    shouldClause1.field_name = "field";
    shouldClause1.value = "a";
    shouldClause1.__isset.field_name = true;
    shouldClause1.__isset.value = true;
    shouldClause1.occur = TSearchOccur::SHOULD;
    shouldClause1.__isset.occur = true;

    TSearchClause shouldClause2;
    shouldClause2.clause_type = "TERM";
    shouldClause2.field_name = "field";
    shouldClause2.value = "b";
    shouldClause2.__isset.field_name = true;
    shouldClause2.__isset.value = true;
    shouldClause2.occur = TSearchOccur::SHOULD;
    shouldClause2.__isset.occur = true;

    TSearchClause shouldClause3;
    shouldClause3.clause_type = "TERM";
    shouldClause3.field_name = "field";
    shouldClause3.value = "c";
    shouldClause3.__isset.field_name = true;
    shouldClause3.__isset.value = true;
    shouldClause3.occur = TSearchOccur::SHOULD;
    shouldClause3.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {shouldClause1, shouldClause2, shouldClause3};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 1;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(3, searchParam.root.children.size());
    EXPECT_EQ(1, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanNestedQuery) {
    // Test nested OCCUR_BOOLEAN query
    TSearchParam searchParam;
    searchParam.original_dsl = "(field:a AND field:b) OR field:c";

    TSearchClause innerMust1;
    innerMust1.clause_type = "TERM";
    innerMust1.field_name = "field";
    innerMust1.value = "a";
    innerMust1.__isset.field_name = true;
    innerMust1.__isset.value = true;
    innerMust1.occur = TSearchOccur::MUST;
    innerMust1.__isset.occur = true;

    TSearchClause innerMust2;
    innerMust2.clause_type = "TERM";
    innerMust2.field_name = "field";
    innerMust2.value = "b";
    innerMust2.__isset.field_name = true;
    innerMust2.__isset.value = true;
    innerMust2.occur = TSearchOccur::MUST;
    innerMust2.__isset.occur = true;

    TSearchClause innerOccurBoolean;
    innerOccurBoolean.clause_type = "OCCUR_BOOLEAN";
    innerOccurBoolean.children = {innerMust1, innerMust2};
    innerOccurBoolean.__isset.children = true;
    innerOccurBoolean.occur = TSearchOccur::SHOULD;
    innerOccurBoolean.__isset.occur = true;

    TSearchClause shouldClause;
    shouldClause.clause_type = "TERM";
    shouldClause.field_name = "field";
    shouldClause.value = "c";
    shouldClause.__isset.field_name = true;
    shouldClause.__isset.value = true;
    shouldClause.occur = TSearchOccur::SHOULD;
    shouldClause.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {innerOccurBoolean, shouldClause};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 1;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.children[0].clause_type);
    EXPECT_EQ("TERM", searchParam.root.children[1].clause_type);
    EXPECT_EQ(1, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithOccurBoolean) {
    // Test evaluate_inverted_index_with_search_param with OCCUR_BOOLEAN
    TSearchParam search_param;
    search_param.original_dsl = "title:hello AND content:world";

    TSearchClause mustClause1;
    mustClause1.clause_type = "TERM";
    mustClause1.field_name = "title";
    mustClause1.value = "hello";
    mustClause1.__isset.field_name = true;
    mustClause1.__isset.value = true;
    mustClause1.occur = TSearchOccur::MUST;
    mustClause1.__isset.occur = true;

    TSearchClause mustClause2;
    mustClause2.clause_type = "TERM";
    mustClause2.field_name = "content";
    mustClause2.value = "world";
    mustClause2.__isset.field_name = true;
    mustClause2.__isset.value = true;
    mustClause2.occur = TSearchOccur::MUST;
    mustClause2.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustClause1, mustClause2};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 0;
    rootClause.__isset.minimum_should_match = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // No real iterators - will fail but tests the code path
    data_types["title"] = {"title", nullptr};
    data_types["content"] = {"content", nullptr};
    iterators["title"] = nullptr;
    iterators["content"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    // Will return OK because root_query is nullptr (all child queries fail)
    //    EXPECT_TRUE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>());
}

TEST_F(FunctionSearchTest, TestSearcherCacheHandlesLifetime) {
    // Verify FieldReaderResolver keeps _searcher_cache_handles alive
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    auto context = std::make_shared<IndexQueryContext>();

    FieldReaderResolver resolver(data_types, iterators, context);

    // The resolver should have an empty cache handles vector initially
    // (We can't directly access _searcher_cache_handles, but we can verify
    // that binding_cache is empty)
    EXPECT_TRUE(resolver.binding_cache().empty());
    EXPECT_TRUE(resolver.sources().empty());
}
// NESTED clause tests moved to function_search_nested_test.cpp

TEST_F(FunctionSearchTest, SearchConvertsExceptionInsideSearchToStatus) {
    // VSearchExpr enters this overload directly, outside IFunction::execute(), so an exception
    // raised anywhere inside the search has to come back as a Status. The bound SNII reader
    // throws from its query, standing in for an analyzer whose first token stream fails: every
    // tokenizer that loads lazily does so through a process-wide once-guard, so a real one cannot
    // be made to fail deterministically inside a shared test binary.
    std::map<std::string, std::string> index_properties {
            {INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}};
    auto index_meta = make_test_inverted_index(41, index_properties);
    auto index_file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader = std::make_shared<ThrowingSniiInvertedIndexReader>(&index_meta, index_file_reader);
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["body"] = &iterator;

    TSearchParam search_param;
    search_param.original_dsl = "body:hello";
    search_param.root = make_leaf_clause("TERM", "hello");
    TSearchFieldBinding binding;
    binding.field_name = "body";
    binding.slot_index = 0;
    binding.index_properties = index_properties;
    binding.__isset.index_properties = true;
    search_param.field_bindings = {binding};

    InvertedIndexResultBitmap result;
    Status status;
    ASSERT_NO_THROW(status = function_search->evaluate_inverted_index_with_search_param(
                            search_param, data_type_with_names, iterators, 10, result, false));
    EXPECT_FALSE(status.ok()) << status;
    EXPECT_NE(status.to_string().find("token stream failed on first use"), std::string::npos)
            << status;
}

// One fake SNII reader bound to field "body" with `properties`, wired the way SEARCH resolves it.
// The maps outlive every query built on them.
struct SniiBodyField {
    SniiBodyField(int64_t index_id, std::map<std::string, std::string> index_properties)
            : properties(std::move(index_properties)),
              index_meta(make_test_inverted_index(index_id, properties)),
              index_file_reader(std::make_shared<RejectingCluceneIndexFileReader>()),
              reader(std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta,
                                                                          index_file_reader)) {
        iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);
        data_type_with_names.emplace(
                "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
        iterators["body"] = &iterator;
        binding.field_name = "body";
        binding.index_properties = properties;
        binding.__isset.index_properties = true;
    }

    TSearchParam search_param(TSearchClause root, const std::string& dsl) const {
        TSearchParam param;
        param.original_dsl = dsl;
        param.root = std::move(root);
        param.field_bindings = {binding};
        return param;
    }

    std::map<std::string, std::string> properties;
    TabletIndex index_meta;
    std::shared_ptr<RejectingCluceneIndexFileReader> index_file_reader;
    std::shared_ptr<RecordingNativeInvertedIndexReader> reader;
    segment_v2::InvertedIndexIterator iterator;
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    std::unordered_map<std::string, IndexIterator*> iterators;
    TSearchFieldBinding binding;
};

// PREFIX, WILDCARD and REGEXP read at most inverted_index_max_expansions terms, so the DSL cache
// answers a query only from a result computed under the same limit.
TEST_F(FunctionSearchTest, TestSearchDslCacheKeysExpansionsByTheirLimit) {
    ScopedInvertedIndexQueryCache cache_guard;
    SniiBodyField body(27, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    body.reader->fake_source->add("foa", {0});
    body.reader->fake_source->add("fob", {1});
    const auto search_param = body.search_param(make_leaf_clause("PREFIX", "fo*"), "body:fo*");

    const auto search_with_limit = [&](int32_t max_expansions) {
        TQueryOptions query_options;
        query_options.inverted_index_max_expansions = max_expansions;
        RuntimeState runtime_state;
        runtime_state.set_query_options(query_options);
        OlapReaderStatistics stats;
        auto context = std::make_shared<IndexQueryContext>();
        context->runtime_state = &runtime_state;
        context->stats = &stats;
        InvertedIndexResultBitmap result;
        const auto status = function_search->evaluate_inverted_index_with_search_param(
                search_param, body.data_type_with_names, body.iterators, 4, result, true, nullptr,
                nullptr, context);
        EXPECT_TRUE(status.ok()) << status.to_string();
        return result.get_data_bitmap() != nullptr ? *result.get_data_bitmap() : roaring::Roaring();
    };
    expect_bitmap_eq(search_with_limit(1), {0});
    expect_bitmap_eq(search_with_limit(2), {0, 1});
    expect_bitmap_eq(search_with_limit(1), {0});
}

// A TopK SEARCH streams the terms of a scored OR on a source that does not batch its reads,
// instead of listing every matching row and score before it keeps the best ones.
TEST_F(FunctionSearchTest, TestSearchTopKStreamsAScoredDisjunction) {
    SniiBodyField body(28, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    auto& source = *body.reader->fake_source;
    source.batches = false;
    source.set_doc_count(4);
    source.add("foo", {0, 2});
    source.add("bar", {1, 2});
    const auto search_param = body.search_param(
            make_compound_clause(
                    "OR", {make_leaf_clause("TERM", "foo"), make_leaf_clause("TERM", "bar")}),
            "body:foo OR body:bar");

    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    context->collection_statistics = std::make_shared<FixedSearchStatistics>();
    context->collection_similarity = std::make_shared<CollectionSimilarity>();
    context->query_limit = 1;
    InvertedIndexResultBitmap result;
    const auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, body.data_type_with_names, body.iterators, 4, result, true, nullptr,
            nullptr, context);
    ASSERT_TRUE(status.ok()) << status.to_string();
    // Row 2 holds both terms and scores highest.
    ASSERT_NE(nullptr, result.get_data_bitmap());
    expect_bitmap_eq(*result.get_data_bitmap(), {2});
    EXPECT_EQ(source.live.peak, 2U);
}

// A prefix goes through the index's character filter before it is lowercased, as the indexed
// text does: with '-' replaced by 'x', "A-B*" finds the terms written from "a-b...".
TEST_F(FunctionSearchTest, TestSniiNativePrefixAppliesTheIndexCharacterFilter) {
    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    const std::map<std::string, std::string> properties {
            {INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD},
            {INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE},
            {INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, INVERTED_INDEX_CHAR_FILTER_CHAR_REPLACE},
            {INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "-"},
            {INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "x"}};
    auto index_meta = make_test_inverted_index(30, properties);
    auto reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &index_meta, std::make_shared<RejectingCluceneIndexFileReader>());
    search_snii_prefix(properties, context, "A-B*", reader);
    EXPECT_EQ("axb", reader->fake_source->expanded.back());
}

// A custom analyzer reads the text through the index's character filter as well, before its own
// per-character filters: with '-' replaced by 'x', "A-B*" finds the terms written from "a-b...".
TEST_F(FunctionSearchTest, TestSniiNativePrefixAppliesTheIndexCharacterFilterToACustomAnalyzer) {
    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_policy_mgr = exec_env->index_policy_mgr();
    IndexPolicyMgr scoped_policy_mgr;
    exec_env->_index_policy_mgr = &scoped_policy_mgr;
    DEFER(exec_env->_index_policy_mgr = previous_policy_mgr);

    TIndexPolicy analyzer;
    analyzer.id = 910060;
    analyzer.name = "function_search_lowercase_analyzer";
    analyzer.type = TIndexPolicyType::ANALYZER;
    analyzer.properties["tokenizer"] = "standard";
    analyzer.properties["token_filter"] = "lowercase";
    scoped_policy_mgr.apply_policy_changes({analyzer}, {});

    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    const std::map<std::string, std::string> properties {
            {INVERTED_INDEX_ANALYZER_NAME_KEY, analyzer.name},
            {INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, INVERTED_INDEX_CHAR_FILTER_CHAR_REPLACE},
            {INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "-"},
            {INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "x"}};
    auto index_meta = make_test_inverted_index(34, properties);
    auto reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &index_meta, std::make_shared<RejectingCluceneIndexFileReader>());
    search_snii_prefix(properties, context, "A-B*", reader);
    EXPECT_EQ("axb", reader->fake_source->expanded.back());

    scoped_policy_mgr.apply_policy_changes({}, {analyzer.id});
}

// A prefix is lowercased the way the parser lowercases the text it indexes: the ICU parser folds
// every letter and the standard parser only ASCII letters.
TEST_F(FunctionSearchTest, TestSniiNativePrefixLowercasesLikeTheParser) {
    // Unit tests run from the source root, as in the ICU tokenizer tests.
    test::set_config(config::inverted_index_dict_path, "./be/dict");
    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    // U+00C9 and its lowercase U+00E9.
    const std::string upper_e = "\xC3\x89";
    const std::string lower_e = "\xC3\xA9";
    for (const auto& [parser, stem] : std::vector<std::pair<std::string, std::string>> {
                 {INVERTED_INDEX_PARSER_ICU, lower_e + "clair"},
                 {INVERTED_INDEX_PARSER_STANDARD, upper_e + "clair"}}) {
        const std::map<std::string, std::string> properties {
                {INVERTED_INDEX_PARSER_KEY, parser},
                {INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE}};
        auto index_meta = make_test_inverted_index(31, properties);
        auto reader = std::make_shared<RecordingNativeInvertedIndexReader>(
                &index_meta, std::make_shared<RejectingCluceneIndexFileReader>());
        search_snii_prefix(properties, context, upper_e + "Clair*", reader);
        EXPECT_EQ(stem, reader->fake_source->expanded.back()) << parser;
    }
}

// A wildcard's '*' and '?' stay operators: the analyzer's normalizer reads only the literal text
// around them, so a character filter replacing '*' by 'x' still leaves "A*B" a pattern.
TEST_F(FunctionSearchTest, TestSniiNativeWildcardNormalizesOnlyItsLiterals) {
    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_policy_mgr = exec_env->index_policy_mgr();
    IndexPolicyMgr scoped_policy_mgr;
    exec_env->_index_policy_mgr = &scoped_policy_mgr;
    DEFER(exec_env->_index_policy_mgr = previous_policy_mgr);

    TIndexPolicy char_filter;
    char_filter.id = 910050;
    char_filter.name = "function_search_star_filter";
    char_filter.type = TIndexPolicyType::CHAR_FILTER;
    char_filter.properties["type"] = "char_replace";
    char_filter.properties["pattern"] = "*?";
    char_filter.properties["replacement"] = "x";
    TIndexPolicy analyzer;
    analyzer.id = 910051;
    analyzer.name = "function_search_star_analyzer";
    analyzer.type = TIndexPolicyType::ANALYZER;
    analyzer.properties["tokenizer"] = "standard";
    analyzer.properties["char_filter"] = char_filter.name;
    analyzer.properties["token_filter"] = "lowercase";
    scoped_policy_mgr.apply_policy_changes({char_filter, analyzer}, {});

    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    const std::map<std::string, std::string> properties {
            {INVERTED_INDEX_ANALYZER_NAME_KEY, analyzer.name}};
    auto index_meta = make_test_inverted_index(32, properties);
    auto reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &index_meta, std::make_shared<RejectingCluceneIndexFileReader>());
    reader->fake_source->add("acb", {0});
    search_snii_pattern(properties, context, "WILDCARD", "A*B", reader);
    EXPECT_EQ("a", reader->fake_source->expanded.back());
    search_snii_pattern(properties, context, "WILDCARD", "A?B", reader);
    EXPECT_EQ("a", reader->fake_source->expanded.back());

    scoped_policy_mgr.apply_policy_changes({}, {char_filter.id, analyzer.id});
}

TEST_F(FunctionSearchTest, DocumentBooleanContractPreservesScoringMatchSets) {
    auto index_meta = make_test_inverted_index(
            101, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE}});
    auto file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    std::vector<std::unique_ptr<InvertedIndexIterator>> owned_iterators;
    std::unordered_map<std::string, IndexFieldNameAndTypePair> types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    const std::vector<roaring::Roaring> hits = {make_bitmap({0, 1, 2}), make_bitmap({0, 3, 6}),
                                                make_bitmap({2, 7})};
    const std::vector<roaring::Roaring> nulls = {make_bitmap({6, 7, 8}), make_bitmap({2, 5, 8}),
                                                 make_bitmap({0, 5, 8})};
    for (size_t i = 0; i < hits.size(); ++i) {
        const std::string field(1, static_cast<char>('a' + i));
        auto reader =
                std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, file_reader);
        std::vector<uint32_t> hit_rows(hits[i].begin(), hits[i].end());
        reader->fake_source->add("hit", hit_rows);
        reader->set_null_bitmap(nulls[i]);
        auto iterator = std::make_unique<InvertedIndexIterator>();
        iterator->add_reader(InvertedIndexReaderType::FULLTEXT, reader);
        types.emplace(field, IndexFieldNameAndTypePair {field, std::make_shared<DataTypeString>()});
        iterators[field] = iterator.get();
        owned_iterators.emplace_back(std::move(iterator));
    }
    auto leaf = [](const std::string& field) {
        auto clause = make_leaf_clause("TERM", "hit");
        clause.field_name = field;
        return clause;
    };
    auto boolean = [](const std::string& op, const std::vector<TSearchClause>& children) {
        TSearchClause clause;
        clause.clause_type = op;
        clause.__set_children(children);
        return clause;
    };
    const auto a = leaf("a");
    const auto b = leaf("b");
    const auto c = leaf("c");
    const auto conjunction = boolean("AND", {a, b});
    const auto disjunction = boolean("OR", {a, b});
    auto must = a;
    must.__set_occur(TSearchOccur::MUST);
    auto not_b = b;
    not_b.__set_occur(TSearchOccur::MUST_NOT);
    auto not_c = c;
    not_c.__set_occur(TSearchOccur::MUST_NOT);
    const auto exclusions = boolean("OCCUR_BOOLEAN", {must, not_b, not_c});
    const std::vector<std::pair<TSearchClause, roaring::Roaring>> cases = {
            {a, make_bitmap({0, 1, 2})},
            {conjunction, make_bitmap({0})},
            {disjunction, make_bitmap({0, 1, 2, 3, 6})},
            {boolean("NOT", {conjunction}), make_bitmap({1, 2, 3, 4, 5, 6, 7, 8})},
            {boolean("NOT", {disjunction}), make_bitmap({4, 5, 7, 8})},
            {boolean("NOT", {a}), make_bitmap({3, 4, 5, 6, 7, 8})},
            {boolean("AND", {a, boolean("NOT", {b})}), make_bitmap({1, 2})},
            {exclusions, make_bitmap({1})},
            {boolean("NOT", {exclusions}), make_bitmap({0, 2, 3, 4, 5, 6, 7, 8})},
            {boolean("OR", {a, boolean("NOT", {a})}), make_bitmap({0, 1, 2, 3, 4, 5, 6, 7, 8})},
            {boolean("AND", {a, boolean("NOT", {a})}), make_bitmap({})},
            {boolean("NOT", {boolean("NOT", {a})}), make_bitmap({0, 1, 2})}};
    for (bool scoring : {false, true}) {
        for (const auto& [root, expected] : cases) {
            TSearchParam param;
            param.original_dsl = "document Boolean contract";
            param.root = root;
            auto context = std::make_shared<IndexQueryContext>();
            if (scoring) {
                context->collection_similarity = std::make_shared<CollectionSimilarity>();
                context->collection_statistics = std::make_shared<FixedSearchStatistics>();
            }
            InvertedIndexResultBitmap result;
            ASSERT_TRUE(function_search
                                ->evaluate_inverted_index_with_search_param(param, types, iterators,
                                                                            9, result, false,
                                                                            nullptr, {}, context)
                                .ok());
            ASSERT_NE(nullptr, result.get_data_bitmap());
            EXPECT_TRUE(*result.get_data_bitmap() == expected);
            ASSERT_NE(nullptr, result.get_null_bitmap());
            EXPECT_TRUE(result.get_null_bitmap()->isEmpty());
        }
    }
}

TEST_F(FunctionSearchTest, MissingFieldsStillEvaluateTheCompleteBooleanTree) {
    auto missing = make_leaf_clause("TERM", "hit");
    missing.field_name = "v.absent";
    TSearchFieldBinding binding;
    binding.field_name = missing.field_name;
    binding.__set_is_variant_subcolumn(true);
    // The production VSearchExpr collection boundary verifies storage absence
    // before omitting the field from the resolver's metadata map.
    TSearchClause negated;
    negated.clause_type = "NOT";
    negated.__set_children({missing});
    TSearchClause twice;
    twice.clause_type = "NOT";
    twice.__set_children({negated});
    auto exists = missing;
    exists.clause_type = "WILDCARD";
    exists.value = "*";
    auto not_exists = negated;
    not_exists.__set_children({exists});
    for (const auto& [root, expected] : std::vector<std::pair<TSearchClause, roaring::Roaring>> {
                 {missing, make_bitmap({})},
                 {negated, make_bitmap({0, 1, 2})},
                 {twice, make_bitmap({})},
                 {exists, make_bitmap({})},
                 {not_exists, make_bitmap({0, 1, 2})}}) {
        TSearchParam param;
        param.original_dsl = "missing field Boolean contract";
        param.root = root;
        param.field_bindings = {binding};
        for (bool scoring : {false, true}) {
            auto context = std::make_shared<IndexQueryContext>();
            if (scoring) {
                context->collection_similarity = std::make_shared<CollectionSimilarity>();
            }
            InvertedIndexResultBitmap result;
            auto status = function_search->evaluate_inverted_index_with_search_param(
                    param, {}, {}, 3, result, false, nullptr, {}, context);
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_TRUE(*result.get_data_bitmap() == expected);
            EXPECT_TRUE(result.get_null_bitmap()->isEmpty());
        }
    }
}

// A numeric existence clause uses the physical NULL bitmap, not a term lookup for "*".
// Supplying the backend clause directly keeps this test independent of FE parser changes.
TEST_F(FunctionSearchTest, NumericExistenceUsesBackendClausesIndependentlyOfFrontend) {
    auto index_meta = make_test_inverted_index(105);
    auto file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &index_meta, file_reader, InvertedIndexReaderType::BKD);
    reader->set_null_bitmap(make_bitmap({0, 3}));
    InvertedIndexIterator iterator;
    iterator.add_reader(InvertedIndexReaderType::BKD, reader);
    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> types {
            {"age", {"age", std::make_shared<DataTypeInt32>()}}};
    std::unordered_map<std::string, IndexIterator*> iterators {{"age", &iterator}};
    FieldReaderResolver resolver(types, iterators, context);
    auto exists = make_leaf_clause("WILDCARD", "*");
    exists.field_name = "age";
    TSearchClause not_exists;
    not_exists.clause_type = "NOT";
    not_exists.__set_children({exists});
    SearchNullBitmapResolver null_resolver;
    for (const bool scoring : {false, true}) {
        for (const auto& [clause, expected] :
             std::vector<std::pair<TSearchClause, roaring::Roaring>> {
                     {exists, make_bitmap({1, 2})}, {not_exists, make_bitmap({0, 3})}}) {
            inverted_index::query_v2::QueryPtr query;
            std::string binding_key;
            ASSERT_TRUE(function_search
                                ->build_query_recursive(clause, context, resolver, &query,
                                                        &binding_key, "or", -1, 4)
                                .ok());
            auto scorer = query->weight(scoring)->scorer(
                    build_variant_search_query_execution_context(4, resolver, &null_resolver),
                    binding_key);
            EXPECT_EQ(expected, collect_docs(scorer));
            EXPECT_FALSE(scorer->has_null_bitmap());
        }
    }
    EXPECT_EQ(0, reader->raw_query_calls);
}

TEST_F(FunctionSearchTest, DirectSearchOwnsTheReaderCachedMatchBitmap) {
    auto index_meta = make_test_inverted_index(104);
    auto file_reader = std::make_shared<RejectingCluceneIndexFileReader>();
    auto reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &index_meta, file_reader, InvertedIndexReaderType::BKD);
    reader->set_null_bitmap(make_bitmap({1}));
    RecordingDirectInvertedIndexIterator iterator;
    iterator.add_reader(InvertedIndexReaderType::BKD, reader);
    // Model the real BKD reader's cache alias, including a NULL payload hit.
    // The leaf must remove it from its own result without modifying the cache.
    iterator.cached_result = std::make_shared<roaring::Roaring>(make_bitmap({0, 1, 3}));
    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> types {
            {"age", {"age", std::make_shared<DataTypeInt32>()}}};
    std::unordered_map<std::string, IndexIterator*> iterators {{"age", &iterator}};
    FieldReaderResolver resolver(types, iterators, context);
    auto clause = make_leaf_clause("TERM", "42");
    clause.field_name = "age";
    for (int repetition = 0; repetition < 2; ++repetition) {
        inverted_index::query_v2::QueryPtr query;
        std::string binding_key;
        ASSERT_TRUE(function_search
                            ->build_query_recursive(clause, context, resolver, &query, &binding_key,
                                                    "OR", -1, 4)
                            .ok());
        auto scorer = query->weight(false)->scorer(
                build_variant_search_query_execution_context(4, resolver, nullptr), binding_key);
        expect_bitmap_eq(collect_docs(scorer), {0, 3});
        EXPECT_FALSE(scorer->has_null_bitmap());
        expect_bitmap_eq(*iterator.cached_result, {0, 1, 3});
    }
    EXPECT_EQ(2, iterator.read_calls);
}

TEST_F(FunctionSearchTest, SearchCacheVersionsAndOwnsTheCompleteMatchSet) {
    ScopedInvertedIndexQueryCache cache_guard;
    auto text_meta = make_test_inverted_index(
            102, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE}});
    auto number_meta = make_test_inverted_index(103);
    auto file_reader = std::make_shared<RejectingCluceneIndexFileReader>(
            InvertedIndexStorageFormatPB::V2, "/tmp/search_2vl_cache_idx");
    auto text_reader = std::make_shared<DummyInvertedIndexReader>(
            &text_meta, file_reader, InvertedIndexReaderType::STRING_TYPE);
    auto number_reader = std::make_shared<RecordingNativeInvertedIndexReader>(
            &number_meta, file_reader, InvertedIndexReaderType::BKD);
    InvertedIndexIterator text_iterator;
    text_iterator.add_reader(InvertedIndexReaderType::STRING_TYPE, text_reader);
    RecordingDirectInvertedIndexIterator number_iterator;
    number_iterator.add_reader(InvertedIndexReaderType::BKD, number_reader);
    std::unordered_map<std::string, IndexFieldNameAndTypePair> types {
            {"unused", {"unused", std::make_shared<DataTypeString>()}},
            {"age", {"age", std::make_shared<DataTypeInt32>()}}};
    std::unordered_map<std::string, IndexIterator*> iterators {{"unused", &text_iterator},
                                                               {"age", &number_iterator}};
    TSearchParam param;
    param.original_dsl = "age:42";
    param.root = make_leaf_clause("TERM", "42");
    param.root.field_name = "age";
    // Seed the old namespace with a deliberately wrong result. It cannot be
    // reused under the document Boolean contract, with or without its NULL key.
    ASSERT_TRUE(insert_search_dsl_cache(cache_guard.get(), file_reader, param, make_bitmap({1}),
                                        "__search_dsl__")
                        .ok());
    OlapReaderStatistics stats;
    auto context = std::make_shared<IndexQueryContext>();
    context->stats = &stats;
    InvertedIndexResultBitmap cold;
    ASSERT_TRUE(function_search
                        ->evaluate_inverted_index_with_search_param(
                                param, types, iterators, 4, cold, true, nullptr, {}, context)
                        .ok());
    expect_bitmap_eq(*cold.get_data_bitmap(), {3});
    EXPECT_TRUE(cold.get_null_bitmap()->isEmpty());
    EXPECT_EQ(1, number_iterator.read_calls);
    // Mutating the caller's bitmap must not alter the cached entry.
    *cold.get_data_bitmap() = roaring::Roaring();
    for (int i = 0; i < 2; ++i) {
        InvertedIndexResultBitmap warm;
        ASSERT_TRUE(function_search
                            ->evaluate_inverted_index_with_search_param(
                                    param, types, iterators, 4, warm, true, nullptr, {}, context)
                            .ok());
        expect_bitmap_eq(*warm.get_data_bitmap(), {3});
        EXPECT_TRUE(warm.get_null_bitmap()->isEmpty());
        *warm.get_data_bitmap() = roaring::Roaring();
    }
    EXPECT_EQ(1, number_iterator.read_calls);
    EXPECT_EQ(2, stats.inverted_index_query_cache_hit);
    EXPECT_EQ(1, stats.inverted_index_query_cache_miss);
}

// Keep the NULL-layout / score / collector matrix together against one physical
// reader so every execution path uses the same independently specified oracle.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(FunctionSearchTest, SearchExistsUsesLocalDocIdsForEachCluceneSubReader) {
    using namespace inverted_index::query_v2;
    const std::string path = "./ut_dir/search_exists_multi_segment";
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(path).ok());
    DEFER(EXPECT_TRUE(io::global_local_filesystem()->delete_directory(path).ok()));
    inverted_index::CustomAnalyzerConfig::Builder analyzer_builder;
    analyzer_builder.with_tokenizer_config("standard", {});
    auto analyzer = std::make_shared<inverted_index::LuceneAnalyzerBridge>(
            inverted_index::CustomAnalyzer::build_custom_analyzer(analyzer_builder.build()));
    auto* writer = _CLNEW lucene::index::IndexWriter(path.c_str(), analyzer.get(), true);
    writer->setMaxBufferedDocs(2);
    writer->setRAMBufferSizeMB(-1);
    writer->setMergeFactor(1000000000);
    writer->setUseCompoundFile(false);
    auto string_reader = std::make_shared<lucene::util::SStringReader<char>>();
    auto* document = _CLNEW lucene::document::Document();
    auto* field = _CLNEW lucene::document::Field(
            L"a", int32_t(lucene::document::Field::STORE_NO) |
                          int32_t(lucene::document::Field::INDEX_NONORMS) |
                          int32_t(lucene::document::Field::INDEX_TOKENIZED));
    document->add(*field);
    for (const std::string value : {"hit", "hit", "miss", "hit"}) {
        string_reader->init(value.data(), value.size(), false);
        field->setValue(analyzer->reusableTokenStream(field->name(), string_reader));
        writer->addDocument(document);
    }
    writer->close();
    _CLDELETE(writer);
    _CLDELETE(document);
    auto reader = std::shared_ptr<lucene::index::IndexReader>(
            lucene::index::IndexReader::open(path.c_str()), [](lucene::index::IndexReader* ptr) {
                ptr->close();
                _CLDELETE(ptr);
            });
    ASSERT_EQ(4, reader->maxDoc());
    const auto* multi_reader = dynamic_cast<lucene::index::MultiSegmentReader*>(reader.get());
    ASSERT_NE(nullptr, multi_reader);
    const auto* segments = multi_reader->getSubReaders();
    ASSERT_NE(nullptr, segments);
    ASSERT_GT(segments->length, 1);

    TabletIndex index_meta;
    TabletIndexPB index_pb;
    index_pb.set_index_id(910901);
    index_meta.init_from_pb(index_pb);
    auto index_file = std::make_shared<RejectingCluceneIndexFileReader>();
    auto physical_reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&index_meta, index_file);
    auto context = std::make_shared<IndexQueryContext>();
    context->collection_statistics = std::make_shared<CollectionStatistics>();
    context->collection_statistics->_total_num_docs = 4;
    context->collection_statistics->_total_num_tokens[L"a"] = 4;
    context->collection_statistics->_term_doc_freqs[L"a"][L"hit"] = 3;
    std::unordered_map<std::string, IndexFieldNameAndTypePair> types {
            {"a", {"a", std::make_shared<DataTypeString>()}}};
    InvertedIndexIterator iterator;
    iterator.add_reader(InvertedIndexReaderType::FULLTEXT, physical_reader);
    std::unordered_map<std::string, IndexIterator*> iterators {{"a", &iterator}};
    FieldReaderResolver resolver(types, iterators, context);
    for (const auto type :
         {InvertedIndexQueryType::MATCH_ANY_QUERY, InvertedIndexQueryType::WILDCARD_QUERY}) {
        FieldReaderBinding binding;
        binding.logical_field_name = "a";
        binding.stored_field_name = "a";
        binding.stored_field_wstr = L"a";
        binding.index_source = clucene_index_source(reader, L"a", nullptr);
        binding.leaf_compiler = std::make_shared<LazyLeafCompiler>(
                L"a", resolver.binding_key_for("a", type), binding.index_source);
        binding.inverted_reader = physical_reader;
        binding.binding_key = resolver.binding_key_for("a", type);
        resolver._cache[binding.binding_key] = binding;
        resolver._binding_sources[binding.binding_key] = binding.index_source;
    }
    auto exists = make_leaf_clause("WILDCARD", "*");
    exists.field_name = "a";
    auto term = make_leaf_clause("TERM", "hit");
    term.field_name = "a";
    auto boolean = [](const std::string& type, std::vector<TSearchClause> children) {
        TSearchClause clause;
        clause.clause_type = type;
        clause.__set_children(children);
        return clause;
    };
    SearchNullBitmapResolver null_resolver;
    for (const auto& nulls : {make_bitmap({}), make_bitmap({1, 2})}) {
        physical_reader->set_null_bitmap(nulls);
        roaring::Roaring expected_exists = make_bitmap({0, 1, 2, 3}) - nulls;
        roaring::Roaring expected_term = make_bitmap({0, 1, 3}) - nulls;
        for (const auto& [clause, expected] :
             std::vector<std::pair<TSearchClause, roaring::Roaring>> {
                     {exists, expected_exists},
                     {boolean("NOT", {exists}), nulls},
                     {boolean("AND", {exists, term}), expected_term},
                     {boolean("OR", {exists, term}), expected_exists}}) {
            for (bool scoring : {false, true}) {
                QueryPtr query;
                std::string binding_key;
                auto status = function_search->build_query_recursive(
                        clause, context, resolver, &query, &binding_key, "or", -1, 4);
                ASSERT_TRUE(status.ok()) << status;
                auto exec_ctx =
                        build_variant_search_query_execution_context(4, resolver, &null_resolver);
                auto weight = query->weight(scoring);
                auto actual = std::make_shared<roaring::Roaring>();
                auto similarity = std::make_shared<CollectionSimilarity>();
                collect_multi_segment_doc_set(weight, exec_ctx, binding_key, actual, similarity,
                                              scoring);
                EXPECT_TRUE(*actual == expected) << clause.clause_type;
                for (auto doc : *actual) {
                    EXPECT_LT(doc, 4);
                }
                if (scoring && clause.clause_type == "WILDCARD") {
                    const auto& scores = similarity->_bm25_scores;
                    EXPECT_EQ(expected.cardinality(), scores.size());
                    for (auto doc : expected) {
                        EXPECT_FLOAT_EQ(1.0F, scores.at(doc));
                    }
                }
                for (bool wand : {false, true}) {
                    actual = std::make_shared<roaring::Roaring>();
                    collect_multi_segment_top_k(weight, exec_ctx, binding_key, 20, actual, nullptr,
                                                wand);
                    EXPECT_TRUE(*actual == expected);
                }
            }
        }
    }

    // A nested leaf's element domain can be larger than the active parent domain.
    // Preserve all four child ordinals before the existing mapper runs.
    resolver.set_leaf_num_rows_resolver([](const std::string&, uint32_t* count) {
        *count = 4;
        return Status::OK();
    });
    physical_reader->set_null_bitmap(make_bitmap({}));
    resolver.set_leaf_query_mapper([&](const std::string&, QueryPtr* child) {
        QueryExecutionContext child_ctx;
        child_ctx.segment_num_rows = 2;
        auto sc = (*child)->weight(false)->scorer(child_ctx);
        auto parents = std::make_shared<roaring::Roaring>();
        for (auto doc = sc->doc(); doc != TERMINATED; doc = sc->advance()) {
            parents->add(doc / 2);
        }
        *child = std::make_shared<BitSetQuery>(parents);
        return Status::OK();
    });
    QueryPtr nested;
    std::string nested_key;
    ASSERT_TRUE(function_search
                        ->build_query_recursive(exists, context, resolver, &nested, &nested_key,
                                                "or", -1, 2)
                        .ok());
    QueryExecutionContext parent_ctx;
    parent_ctx.segment_num_rows = 2;
    auto sc = nested->weight(false)->scorer(parent_ctx);
    EXPECT_EQ(0, sc->doc());
    EXPECT_EQ(1, sc->advance());
    EXPECT_EQ(TERMINATED, sc->advance());
}

TEST_F(FunctionSearchTest, SearchTopKAboveCollectorCapacityPreservesAllMatches) {
    SniiScoringFixture fixture(910902, 30000);
    roaring::Roaring matches;
    matches.addRange(0, 15000);
    fixture.reader->fake_source->add("alpha",
                                     std::vector<uint32_t>(matches.begin(), matches.end()));
    fixture.context->collection_statistics = std::make_shared<FixedSearchStatistics>();
    fixture.context->query_limit = 20000;
    fixture.context->is_asc = false;
    InvertedIndexIterator iterator;
    iterator.add_reader(InvertedIndexReaderType::FULLTEXT, fixture.reader);
    std::unordered_map<std::string, IndexFieldNameAndTypePair> types {
            {"body", {"body", std::make_shared<DataTypeString>()}}};
    std::unordered_map<std::string, IndexIterator*> iterators {{"body", &iterator}};
    TSearchParam param;
    param.root = make_leaf_clause("MATCH", "alpha");
    InvertedIndexResultBitmap result;
    auto status = function_search->evaluate_inverted_index_with_search_param(
            param, types, iterators, fixture.num_rows, result, false, nullptr, {}, fixture.context);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_NE(nullptr, result.get_data_bitmap());
    EXPECT_TRUE(*result.get_data_bitmap() == matches);
    EXPECT_EQ(15000, fixture.context->collection_similarity->_bm25_scores.size());
}

// Holds the first leader of a shared SEARCH run before it computes, until the test releases it,
// and counts the evaluations that lead or join a run. Released from the start, it only counts.
class SearchFlightGate {
public:
    static void leader(void* opaque) noexcept {
        auto& gate = *static_cast<SearchFlightGate*>(opaque);
        std::unique_lock lock(gate._mutex);
        ++gate._leaders;
        gate._cv.notify_all();
        if (gate._leaders == 1) {
            gate._cv.wait(lock, [&] { return gate._released; });
        }
    }

    static void follower(void* opaque) noexcept {
        auto& gate = *static_cast<SearchFlightGate*>(opaque);
        std::lock_guard lock(gate._mutex);
        ++gate._followers;
        gate._cv.notify_all();
    }

    void install() {
        FunctionSearch::set_single_flight_observers_for_test(&leader, &follower, this);
    }

    bool wait_for(size_t leaders, size_t followers) {
        std::unique_lock lock(_mutex);
        return _cv.wait_for(lock, std::chrono::seconds(10),
                            [&] { return _leaders == leaders && _followers == followers; });
    }

    void release() {
        std::lock_guard lock(_mutex);
        _released = true;
        _cv.notify_all();
    }

    // Read only after every evaluation has returned.
    size_t leaders() const { return _leaders; }
    size_t followers() const { return _followers; }

private:
    std::mutex _mutex;
    std::condition_variable _cv;
    size_t _leaders = 0;
    size_t _followers = 0;
    bool _released = false;
};

// body:*lpha over one SNII segment whose index answers rows {0, 2}, evaluated the way each
// scanner of a split segment evaluates it. Only one evaluation computes at a time in these tests,
// since the recording reader is not thread-safe: a leader is held before it computes.
class SearchFlightTest : public FunctionSearchTest {
protected:
    void TearDown() override {
        FunctionSearch::set_single_flight_observers_for_test(nullptr, nullptr, nullptr);
        FunctionSearchTest::TearDown();
    }

    void SetUp() override {
        FunctionSearchTest::SetUp();
        _reader->fake_source->add("alpha", {0, 2});
        _reader->fake_source->add("beta", {1});
        _iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, _reader);
        _data_type_with_names.emplace(
                "body", IndexFieldNameAndTypePair {"body", std::make_shared<DataTypeString>()});
        _iterators["body"] = &_iterator;
        TSearchFieldBinding field_binding;
        field_binding.field_name = "body";
        field_binding.index_properties = _index_meta.properties();
        field_binding.__isset.index_properties = true;
        _search_param.original_dsl = "body:*lpha";
        _search_param.root = make_leaf_clause("WILDCARD", "*lpha");
        _search_param.field_bindings = {field_binding};
    }

    // A query whose scanners run the SEARCH.
    static std::unique_ptr<RuntimeState> make_query(int64_t id) {
        TUniqueId query_id;
        query_id.__set_hi(id);
        query_id.__set_lo(id);
        return std::make_unique<RuntimeState>(
                query_id, 0, TQueryOptions(), TQueryGlobals(), ExecEnv::GetInstance(),
                MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER,
                                                 "search_flight_test"));
    }

    // Runs the SEARCH, or `root` in its place, as one scanner of `query` does, with the result
    // cache off. `root_candidates` are the rows the scanner still holds, which SegmentIterator
    // hands a filtering SEARCH.
    Status run(const FunctionSearch& function, RuntimeState* query,
               InvertedIndexResultBitmap* result, bool scoring = false,
               std::optional<TSearchClause> root = std::nullopt,
               const roaring::Roaring* root_candidates = nullptr) {
        auto context = std::make_shared<IndexQueryContext>();
        context->runtime_state = query;
        context->search_root_candidates = root_candidates;
        if (scoring) {
            context->collection_statistics = std::make_shared<CollectionStatistics>();
            context->collection_similarity = std::make_shared<CollectionSimilarity>();
        }
        TSearchParam search_param = _search_param;
        if (root.has_value()) {
            search_param.original_dsl = "body:" + root->value;
            search_param.root = *root;
        }
        return function.evaluate_inverted_index_with_search_param(
                search_param, _data_type_with_names, _iterators, 4, *result,
                /*enable_cache=*/false, nullptr, {}, context);
    }

    TabletIndex _index_meta = make_test_inverted_index(
            32, {{INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}});
    std::shared_ptr<RejectingCluceneIndexFileReader> _index_file_reader =
            std::make_shared<RejectingCluceneIndexFileReader>(InvertedIndexStorageFormatPB::SNII,
                                                              "/tmp/search_flight_idx");
    std::shared_ptr<RecordingNativeInvertedIndexReader> _reader =
            std::make_shared<RecordingNativeInvertedIndexReader>(&_index_meta, _index_file_reader);
    segment_v2::InvertedIndexIterator _iterator;
    std::unordered_map<std::string, IndexFieldNameAndTypePair> _data_type_with_names;
    std::unordered_map<std::string, IndexIterator*> _iterators;
    TSearchParam _search_param;
};

// The scanners a segment is split into each evaluate the SEARCH over the whole segment at once.
// Those of one query share one run, and each takes its own copy of the rows.
TEST_F(SearchFlightTest, ScannersOfOneQueryShareOneRun) {
    auto query = make_query(1);
    SearchFlightGate gate;
    gate.install();
    InvertedIndexResultBitmap leader_result;
    InvertedIndexResultBitmap follower_result;
    Status leader_status;
    Status follower_status;
    std::thread leader([&] { leader_status = run(*function_search, query.get(), &leader_result); });
    EXPECT_TRUE(gate.wait_for(1, 0));
    std::thread follower(
            [&] { follower_status = run(*function_search, query.get(), &follower_result); });
    EXPECT_TRUE(gate.wait_for(1, 1));
    gate.release();
    leader.join();
    follower.join();

    ASSERT_TRUE(leader_status.ok()) << leader_status;
    ASSERT_TRUE(follower_status.ok()) << follower_status;
    expect_bitmap_eq(*leader_result.get_data_bitmap(), {0, 2});
    expect_bitmap_eq(*follower_result.get_data_bitmap(), {0, 2});
    EXPECT_EQ(1, _reader->open_source_calls);
    EXPECT_EQ(std::vector<std::string> {""}, _reader->fake_source->expanded);
    // SQL composition mutates the rows it is handed, so the follower's are its own.
    follower_result.get_data_bitmap()->add(3);
    expect_bitmap_eq(*leader_result.get_data_bitmap(), {0, 2});
}

// A different search over the same segment never joins the run in progress: it leads its own and
// completes while the first search is held before it computes.
TEST_F(SearchFlightTest, DifferentSearchesRunSeparately) {
    auto query = make_query(1);
    SearchFlightGate gate;
    gate.install();

    InvertedIndexResultBitmap first_result;
    Status first_status;
    std::thread first([&] { first_status = run(*function_search, query.get(), &first_result); });
    EXPECT_TRUE(gate.wait_for(1, 0));
    InvertedIndexResultBitmap second_result;
    auto second = std::async(std::launch::async, [&] {
        return run(*function_search, query.get(), &second_result, /*scoring=*/false,
                   make_leaf_clause("WILDCARD", "bet*"));
    });
    const bool second_done = second.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
    gate.release();
    first.join();
    const Status second_status = second.get();

    EXPECT_TRUE(second_done);
    ASSERT_TRUE(first_status.ok()) << first_status;
    ASSERT_TRUE(second_status.ok()) << second_status;
    expect_bitmap_eq(*first_result.get_data_bitmap(), {0, 2});
    expect_bitmap_eq(*second_result.get_data_bitmap(), {1});
    EXPECT_EQ(2U, gate.leaders());
    EXPECT_EQ(0U, gate.followers());
    EXPECT_EQ(2, _reader->open_source_calls);
}

// A leader that ends without rows, here on an error its expansion raises, publishes none; the
// follower then runs the SEARCH itself instead of waiting on rows that never come.
TEST_F(SearchFlightTest, AFollowerRunsItselfWhenTheLeaderFails) {
    _reader->fake_source->expand_status = Status::InternalError("the expansion failed");
    auto query = make_query(1);
    SearchFlightGate gate;
    gate.install();
    InvertedIndexResultBitmap leader_result;
    InvertedIndexResultBitmap follower_result;
    Status leader_status;
    Status follower_status;
    std::thread leader([&] { leader_status = run(*function_search, query.get(), &leader_result); });
    EXPECT_TRUE(gate.wait_for(1, 0));
    std::thread follower(
            [&] { follower_status = run(*function_search, query.get(), &follower_result); });
    EXPECT_TRUE(gate.wait_for(1, 1));
    gate.release();
    leader.join();
    follower.join();

    EXPECT_FALSE(leader_status.ok());
    EXPECT_FALSE(follower_status.ok());
    EXPECT_EQ((std::vector<std::string> {"", ""}), _reader->fake_source->expanded);
}

// A scoring run records the scores of its own scanner, so it runs alone.
TEST_F(SearchFlightTest, ScoringRunsRunAlone) {
    auto query = make_query(1);
    SearchFlightGate counter;
    counter.release();
    counter.install();

    InvertedIndexResultBitmap scored;
    auto status = run(*function_search, query.get(), &scored, /*scoring=*/true);
    ASSERT_TRUE(status.ok()) << status;
    expect_bitmap_eq(*scored.get_data_bitmap(), {0, 2});
    EXPECT_EQ(0U, counter.leaders());
    EXPECT_EQ(0U, counter.followers());
}

// A SEARCH that the scan hands candidate rows answers only within them, so it runs alone: each
// scanner of a split segment holds its own range. Shared, the scanner of rows {2, 3} would take
// the {0} its neighbour of rows {0, 1} found and lose row 2.
TEST_F(SearchFlightTest, SearchesWithinCandidateRowsRunAlone) {
    auto query = make_query(1);
    SearchFlightGate counter;
    counter.release();
    counter.install();
    roaring::Roaring first_rows;
    first_rows.addRange(0, 2);
    roaring::Roaring second_rows;
    second_rows.addRange(2, 4);

    InvertedIndexResultBitmap first;
    auto status = run(*function_search, query.get(), &first, /*scoring=*/false, std::nullopt,
                      &first_rows);
    ASSERT_TRUE(status.ok()) << status;
    InvertedIndexResultBitmap second;
    status = run(*function_search, query.get(), &second, /*scoring=*/false, std::nullopt,
                 &second_rows);
    ASSERT_TRUE(status.ok()) << status;
    expect_bitmap_eq(*first.get_data_bitmap() & first_rows, {0});
    expect_bitmap_eq(*second.get_data_bitmap() & second_rows, {2});
    EXPECT_EQ(0U, counter.leaders());
    EXPECT_EQ(0U, counter.followers());
}

} // namespace doris
