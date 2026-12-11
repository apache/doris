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

#include "storage/index/inverted/query/engine/boolean_query/occur_boolean_query.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <vector>

#include "storage/index/inverted/analysis/analyzer/custom_analyzer.h"
#include "storage/index/inverted/query/engine/all_query/all_query.h"
#include "storage/index/inverted/query/engine/bit_set_query/bit_set_query.h"
#include "storage/index/inverted/query/engine/boolean_query/boolean_query_builder.h"
#include "storage/index/inverted/query/engine/boolean_query/occur.h"
#include "storage/index/inverted/query/engine/boolean_query/occur_boolean_weight.h"
#include "storage/index/inverted/query/engine/empty_query.h"
#include "storage/index/inverted/query/engine/query.h"
#include "storage/index/inverted/query/engine/scorer.h"
#include "storage/index/inverted/query/engine/segment_postings.h"
#include "storage/index/inverted/query/engine/weight.h"
#include "storage/index/inverted/query/scoring/bm25_similarity.h"

namespace doris::segment_v2::inverted_index::query_v2 {
namespace {

class MockScorer : public Scorer {
public:
    MockScorer(std::vector<uint32_t> docs, float score_val = 1.0F)
            : _docs(std::move(docs)), _score_val(score_val) {
        if (_docs.empty()) {
            _current_doc = TERMINATED;
        } else {
            std::ranges::sort(_docs);
            _current_doc = _docs[0];
        }
    }

    uint32_t advance() override {
        if (_docs.empty() || _index >= _docs.size()) {
            _current_doc = TERMINATED;
            return TERMINATED;
        }
        ++_index;
        if (_index >= _docs.size()) {
            _current_doc = TERMINATED;
            return TERMINATED;
        }
        _current_doc = _docs[_index];
        return _current_doc;
    }

    uint32_t seek(uint32_t target) override {
        if (_docs.empty() || _index >= _docs.size()) {
            _current_doc = TERMINATED;
            return TERMINATED;
        }
        if (_current_doc >= target) {
            return _current_doc;
        }
        auto it = std::lower_bound(_docs.begin() + static_cast<ptrdiff_t>(_index), _docs.end(),
                                   target);
        if (it == _docs.end()) {
            _index = _docs.size();
            _current_doc = TERMINATED;
            return TERMINATED;
        }
        _index = static_cast<size_t>(it - _docs.begin());
        _current_doc = *it;
        return _current_doc;
    }

    uint32_t doc() const override { return _current_doc; }
    uint32_t size_hint() const override { return static_cast<uint32_t>(_docs.size()); }
    float score() override { return _score_val; }

private:
    std::vector<uint32_t> _docs;
    size_t _index = 0;
    uint32_t _current_doc = TERMINATED;
    float _score_val = 1.0F;
};

class MockWeight : public Weight {
public:
    explicit MockWeight(std::vector<uint32_t> docs, float score_val = 1.0F)
            : _docs(std::move(docs)), _score_val(score_val) {}

    ScorerPtr scorer(const QueryExecutionContext& /*context*/) override {
        return std::make_shared<MockScorer>(_docs, _score_val);
    }

private:
    std::vector<uint32_t> _docs;
    float _score_val;
};

class MockQuery : public Query {
public:
    explicit MockQuery(std::vector<uint32_t> docs, float score_val = 1.0F)
            : _docs(std::move(docs)), _score_val(score_val) {}

    WeightPtr weight(bool /*enable_scoring*/) override {
        return std::make_shared<MockWeight>(_docs, _score_val);
    }

private:
    std::vector<uint32_t> _docs;
    float _score_val;
};

// A clause that lists its rows, recording the candidates it is asked about, and whether it was
// asked about every row (no candidates).
struct ListedCalls {
    std::vector<roaring::Roaring> candidates;
    std::vector<bool> unrestricted;
    // When set, each call also appends its calls object here, to tell clauses' order apart.
    std::shared_ptr<std::vector<const ListedCalls*>> sequence;
};

class ListedWeight : public Weight {
public:
    ListedWeight(std::vector<uint32_t> docs, std::shared_ptr<ListedCalls> calls,
                 std::optional<uint64_t> bound)
            : _docs(std::move(docs)), _calls(std::move(calls)), _bound(bound) {}

    ScorerPtr scorer(const QueryExecutionContext& /*context*/) override {
        return std::make_shared<MockScorer>(_docs);
    }
    bool lists_rows(const QueryExecutionContext& /*context*/,
                    const std::string& /*binding_key*/) const override {
        return true;
    }
    std::optional<uint64_t> estimated_cost(const QueryExecutionContext& /*context*/,
                                           const std::string& /*binding_key*/) const override {
        return _bound;
    }
    index_query::TruthSet listed_rows(const QueryExecutionContext& context,
                                      const std::string& /*binding_key*/,
                                      const roaring::Roaring* candidates) override {
        _calls->unrestricted.push_back(candidates == nullptr);
        if (_calls->sequence != nullptr) {
            _calls->sequence->push_back(_calls.get());
        }
        roaring::Roaring asked;
        if (candidates != nullptr) {
            asked = *candidates;
        } else {
            asked.addRange(0, context.segment_num_rows);
        }
        _calls->candidates.push_back(asked);
        index_query::TruthSet result;
        result.true_rows.addMany(_docs.size(), _docs.data());
        result.true_rows &= asked;
        return result;
    }

private:
    std::vector<uint32_t> _docs;
    std::shared_ptr<ListedCalls> _calls;
    std::optional<uint64_t> _bound;
};

class ListedQuery : public Query {
public:
    ListedQuery(std::vector<uint32_t> docs, std::shared_ptr<ListedCalls> calls,
                std::optional<uint64_t> bound = std::nullopt)
            : _docs(std::move(docs)), _calls(std::move(calls)), _bound(bound) {}
    WeightPtr weight(bool /*enable_scoring*/) override {
        return std::make_shared<ListedWeight>(_docs, _calls, _bound);
    }

private:
    std::vector<uint32_t> _docs;
    std::shared_ptr<ListedCalls> _calls;
    std::optional<uint64_t> _bound;
};

} // anonymous namespace

class OccurBooleanQueryTest : public testing::Test {
protected:
    QueryExecutionContext _ctx;

public:
    std::vector<uint32_t> collect_docs(ScorerPtr scorer) {
        std::vector<uint32_t> result;
        uint32_t doc = scorer->doc();
        while (doc != TERMINATED) {
            result.push_back(doc);
            doc = scorer->advance();
        }
        return result;
    }

    std::set<uint32_t> to_set(const std::vector<uint32_t>& v) {
        return std::set<uint32_t>(v.begin(), v.end());
    }

    std::vector<uint32_t> set_union(const std::vector<uint32_t>& a,
                                    const std::vector<uint32_t>& b) {
        std::set<uint32_t> result;
        result.insert(a.begin(), a.end());
        result.insert(b.begin(), b.end());
        return std::vector<uint32_t>(result.begin(), result.end());
    }

    std::vector<uint32_t> set_intersection(const std::vector<uint32_t>& a,
                                           const std::vector<uint32_t>& b) {
        std::set<uint32_t> sa(a.begin(), a.end());
        std::set<uint32_t> sb(b.begin(), b.end());
        std::vector<uint32_t> result;
        std::set_intersection(sa.begin(), sa.end(), sb.begin(), sb.end(),
                              std::back_inserter(result));
        return result;
    }

    std::vector<uint32_t> set_difference(const std::vector<uint32_t>& a,
                                         const std::vector<uint32_t>& b) {
        std::set<uint32_t> sa(a.begin(), a.end());
        std::set<uint32_t> sb(b.begin(), b.end());
        std::vector<uint32_t> result;
        std::set_difference(sa.begin(), sa.end(), sb.begin(), sb.end(), std::back_inserter(result));
        return result;
    }

    std::vector<uint32_t> generate_random_docs(size_t count, uint32_t max_doc, uint32_t seed) {
        std::mt19937 gen(seed);
        std::uniform_int_distribution<uint32_t> dis(0, max_doc - 1);
        std::set<uint32_t> doc_set;
        while (doc_set.size() < count) {
            doc_set.insert(dis(gen));
        }
        return std::vector<uint32_t>(doc_set.begin(), doc_set.end());
    }

    std::vector<uint32_t> generate_range_docs(uint32_t start, uint32_t end, uint32_t step = 1) {
        std::vector<uint32_t> result;
        for (uint32_t i = start; i < end; i += step) {
            result.push_back(i);
        }
        return result;
    }
};

TEST_F(OccurBooleanQueryTest, EmptyQuery) {
    std::vector<std::pair<Occur, QueryPtr>> clauses;
    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);

    EXPECT_EQ(scorer->doc(), TERMINATED);
}

TEST_F(OccurBooleanQueryTest, SingleMustClause) {
    auto docs = generate_range_docs(0, 100, 2);
    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, docs);
}

TEST_F(OccurBooleanQueryTest, SingleShouldClause) {
    auto docs = generate_range_docs(0, 100, 3);
    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, docs);
}

TEST_F(OccurBooleanQueryTest, SingleMustNotClauseReturnsEmpty) {
    auto docs = generate_range_docs(0, 100);
    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);

    EXPECT_EQ(scorer->doc(), TERMINATED);
}

TEST_F(OccurBooleanQueryTest, TwoMustClausesIntersection) {
    auto docs1 = generate_range_docs(0, 1000, 2);
    auto docs2 = generate_range_docs(0, 1000, 3);
    auto expected = set_intersection(docs1, docs2);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs2));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(result, expected);
}

TEST_F(OccurBooleanQueryTest, TwoShouldClausesUnion) {
    auto docs1 = generate_range_docs(0, 500, 2);
    auto docs2 = generate_range_docs(250, 750, 2);
    auto expected = set_union(docs1, docs2);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs2));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, MustWithMustNotExclusion) {
    auto must_docs = generate_range_docs(0, 1000);
    auto must_not_docs = generate_range_docs(0, 1000, 3);
    auto expected = set_difference(must_docs, must_not_docs);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, ShouldWithMustNotExclusion) {
    auto should_docs = generate_range_docs(0, 1000, 2);
    auto must_not_docs = generate_range_docs(0, 500);
    auto expected = set_difference(should_docs, must_not_docs);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should_docs));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, MustAndShouldCombined) {
    auto must_docs = generate_range_docs(0, 500);
    auto should_docs = generate_range_docs(250, 750);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should_docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, must_docs);
}

TEST_F(OccurBooleanQueryTest, MultipleMustClausesIntersection) {
    auto docs1 = generate_range_docs(0, 10000, 2);
    auto docs2 = generate_range_docs(0, 10000, 3);
    auto docs3 = generate_range_docs(0, 10000, 5);
    auto expected = set_intersection(set_intersection(docs1, docs2), docs3);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs2));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs3));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, MultipleShouldClausesUnion) {
    auto docs1 = generate_range_docs(0, 3000, 7);
    auto docs2 = generate_range_docs(1000, 4000, 11);
    auto docs3 = generate_range_docs(2000, 5000, 13);
    auto expected = set_union(set_union(docs1, docs2), docs3);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs2));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs3));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, ComplexMustShouldMustNot) {
    auto must_docs1 = generate_range_docs(0, 2000);
    auto must_docs2 = generate_range_docs(500, 2500);
    auto should_docs = generate_range_docs(0, 3000, 3);
    auto must_not_docs = generate_range_docs(1000, 1500);

    auto must_intersection = set_intersection(must_docs1, must_docs2);
    auto expected = set_difference(must_intersection, must_not_docs);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs1));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs2));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should_docs));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, LargeScaleIntersection) {
    auto docs1 = generate_random_docs(5000, 100000, 42);
    auto docs2 = generate_random_docs(5000, 100000, 123);
    auto expected = set_intersection(docs1, docs2);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs2));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, LargeScaleUnion) {
    auto docs1 = generate_random_docs(3000, 50000, 1);
    auto docs2 = generate_random_docs(3000, 50000, 2);
    auto docs3 = generate_random_docs(3000, 50000, 3);
    auto expected = set_union(set_union(docs1, docs2), docs3);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs2));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs3));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, LargeScaleExclusion) {
    auto must_docs = generate_range_docs(0, 50000);
    auto must_not_docs = generate_random_docs(10000, 50000, 999);
    auto expected = set_difference(must_docs, must_not_docs);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, DisjointMustClausesEmpty) {
    auto docs1 = generate_range_docs(0, 100);
    auto docs2 = generate_range_docs(200, 300);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs2));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_TRUE(result.empty());
}

TEST_F(OccurBooleanQueryTest, MustNotExcludesAllMust) {
    auto must_docs = generate_range_docs(0, 100);
    auto must_not_docs = generate_range_docs(0, 200);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_TRUE(result.empty());
}

TEST_F(OccurBooleanQueryTest, EmptyMustClause) {
    std::vector<uint32_t> empty_docs;
    auto docs2 = generate_range_docs(0, 100);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(empty_docs));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs2));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_TRUE(result.empty());
}

TEST_F(OccurBooleanQueryTest, EmptyShouldClause) {
    std::vector<uint32_t> empty_docs;
    auto docs2 = generate_range_docs(0, 100);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(empty_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs2));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, docs2);
}

TEST_F(OccurBooleanQueryTest, ScoringEnabled) {
    auto docs1 = generate_range_docs(0, 100, 2);
    auto docs2 = generate_range_docs(0, 100, 3);
    auto overlap = set_intersection(docs1, docs2);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs1, 1.0F));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs2, 2.0F));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(true);
    auto scorer = weight->scorer(_ctx);

    std::set<uint32_t> overlap_set(overlap.begin(), overlap.end());
    bool found_overlap_with_higher_score = false;
    bool found_single_match = false;

    uint32_t doc = scorer->seek(0);
    while (doc != TERMINATED) {
        float s = scorer->score();
        if (overlap_set.count(doc) > 0) {
            EXPECT_FLOAT_EQ(s, 3.0F);
            found_overlap_with_higher_score = true;
        } else {
            EXPECT_TRUE(s == 1.0F || s == 2.0F);
            found_single_match = true;
        }
        doc = scorer->advance();
    }

    EXPECT_TRUE(found_overlap_with_higher_score);
    EXPECT_TRUE(found_single_match);
}

TEST_F(OccurBooleanQueryTest, ManyMustClausesStress) {
    std::vector<std::vector<uint32_t>> doc_sets;
    for (int i = 0; i < 10; ++i) {
        doc_sets.push_back(generate_range_docs(0, 10000, i + 2));
    }

    auto expected = doc_sets[0];
    for (size_t i = 1; i < doc_sets.size(); ++i) {
        expected = set_intersection(expected, doc_sets[i]);
    }

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    for (const auto& docs : doc_sets) {
        clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs));
    }

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, ManyShouldClausesStress) {
    std::vector<std::vector<uint32_t>> doc_sets;
    for (int i = 0; i < 20; ++i) {
        doc_sets.push_back(generate_random_docs(500, 20000, i * 100));
    }

    std::set<uint32_t> expected_set;
    for (const auto& docs : doc_sets) {
        expected_set.insert(docs.begin(), docs.end());
    }

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    for (const auto& docs : doc_sets) {
        clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs));
    }

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected_set.size());
    EXPECT_EQ(to_set(result), expected_set);
}

TEST_F(OccurBooleanQueryTest, MultipleMustNotClauses) {
    auto must_docs = generate_range_docs(0, 5000);
    auto must_not_docs1 = generate_range_docs(0, 1000);
    auto must_not_docs2 = generate_range_docs(2000, 3000);
    auto must_not_docs3 = generate_range_docs(4000, 5000);

    auto expected = set_difference(must_docs, must_not_docs1);
    expected = set_difference(expected, must_not_docs2);
    expected = set_difference(expected, must_not_docs3);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs1));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs2));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs3));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), expected.size());
    EXPECT_EQ(to_set(result), to_set(expected));
}

TEST_F(OccurBooleanQueryTest, SeekOperations) {
    auto docs1 = generate_range_docs(0, 10000, 2);
    auto docs2 = generate_range_docs(0, 10000, 3);
    auto expected = set_intersection(docs1, docs2);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs2));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);

    EXPECT_EQ(scorer->seek(100), 102);
    EXPECT_EQ(scorer->seek(500), 504);
    EXPECT_EQ(scorer->seek(1000), 1002);

    uint32_t current = scorer->doc();
    while (current != TERMINATED && current < 5000) {
        current = scorer->advance();
    }

    EXPECT_EQ(scorer->seek(6000), 6000);
    EXPECT_EQ(scorer->seek(9999), TERMINATED);
}

TEST_F(OccurBooleanQueryTest, IdenticalDocSets) {
    auto docs = generate_range_docs(0, 1000);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, docs);
}

TEST_F(OccurBooleanQueryTest, OverlappingShouldClauses) {
    auto docs = generate_range_docs(0, 100);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, docs);
}

TEST_F(OccurBooleanQueryTest, SparseDocIds) {
    std::vector<uint32_t> docs1 = {0, 10000, 20000, 30000, 40000};
    std::vector<uint32_t> docs2 = {0, 5000, 10000, 15000, 20000, 25000, 30000};
    auto expected = set_intersection(docs1, docs2);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(docs2));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, expected);
}

TEST_F(OccurBooleanQueryTest, OnlyMustNotClausesEmpty) {
    auto docs1 = generate_range_docs(0, 100);
    auto docs2 = generate_range_docs(50, 150);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(docs1));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(docs2));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);

    EXPECT_EQ(scorer->doc(), TERMINATED);
}

TEST_F(OccurBooleanQueryTest, MinimumShouldMatchExceedsShouldClausesReturnsEmpty) {
    {
        auto must_docs1 = generate_range_docs(0, 100);
        auto must_docs2 = generate_range_docs(50, 150);
        std::vector<std::pair<Occur, QueryPtr>> clauses;
        clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs1));
        clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs2));

        OccurBooleanQuery query(std::move(clauses), {}, 2);
        auto weight = query.weight(false);
        auto scorer = weight->scorer(_ctx);

        EXPECT_EQ(scorer->doc(), TERMINATED);
    }

    {
        auto must_docs = generate_range_docs(0, 100);
        auto should_docs = generate_range_docs(0, 100);
        std::vector<std::pair<Occur, QueryPtr>> clauses;
        clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
        clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should_docs));

        OccurBooleanQuery query(std::move(clauses), {}, 2);
        auto weight = query.weight(false);
        auto scorer = weight->scorer(_ctx);

        EXPECT_EQ(scorer->doc(), TERMINATED);
    }

    {
        auto should_docs1 = generate_range_docs(0, 100);
        auto should_docs2 = generate_range_docs(50, 150);
        auto expected = set_intersection(should_docs1, should_docs2);

        std::vector<std::pair<Occur, QueryPtr>> clauses;
        clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should_docs1));
        clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should_docs2));

        OccurBooleanQuery query(std::move(clauses), {}, 2);
        auto weight = query.weight(false);
        auto scorer = weight->scorer(_ctx);
        auto result = collect_docs(scorer);

        EXPECT_EQ(result.size(), expected.size());
        EXPECT_EQ(to_set(result), to_set(expected));
    }

    {
        auto must_docs = generate_range_docs(0, 100);
        auto must_not_docs = generate_range_docs(50, 150);

        std::vector<std::pair<Occur, QueryPtr>> clauses;
        clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
        clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs));

        OccurBooleanQuery query(std::move(clauses), {}, 2);
        auto weight = query.weight(false);
        auto scorer = weight->scorer(_ctx);

        EXPECT_EQ(scorer->doc(), TERMINATED);
    }
}

TEST_F(OccurBooleanQueryTest, MinimumShouldMatchZeroWithNoShouldClausesReturnsIgnored) {
    auto must_docs1 = generate_range_docs(0, 100);
    auto must_docs2 = generate_range_docs(50, 150);
    auto expected = set_intersection(must_docs1, must_docs2);

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs1));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs2));

    OccurBooleanQuery query(std::move(clauses), {}, 0);
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, expected);
}

TEST_F(OccurBooleanQueryTest, MinimumShouldMatchEqualsNumShouldWithMustClause) {
    auto must_docs = std::vector<uint32_t> {10, 20};
    auto should1_docs = std::vector<uint32_t> {10, 20, 30, 100};
    auto should2_docs = std::vector<uint32_t> {10, 20, 30, 200};
    auto expected = std::vector<uint32_t> {10, 20};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should1_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should2_docs));

    OccurBooleanQuery query(std::move(clauses), {}, 2);
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, expected);
}

TEST_F(OccurBooleanQueryTest, MinimumShouldMatchEqualsNumShouldWithMultipleMustClauses) {
    auto must1_docs = std::vector<uint32_t> {10, 20, 30, 40, 50};
    auto must2_docs = std::vector<uint32_t> {10, 20, 30, 60, 70};
    auto should1_docs = std::vector<uint32_t> {10, 20, 30, 100};
    auto should2_docs = std::vector<uint32_t> {10, 20, 30, 200};
    auto should3_docs = std::vector<uint32_t> {10, 20, 30, 300};
    auto expected = std::vector<uint32_t> {10, 20, 30};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must1_docs));
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must2_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should1_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should2_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should3_docs));

    OccurBooleanQuery query(std::move(clauses), {}, 3);
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, expected);
}

TEST_F(OccurBooleanQueryTest, MinimumShouldMatchEqualsNumShouldOnlyShould) {
    auto should1_docs = std::vector<uint32_t> {10, 20, 30, 40};
    auto should2_docs = std::vector<uint32_t> {20, 30, 40, 50};
    auto should3_docs = std::vector<uint32_t> {30, 40, 50, 60};
    auto expected = std::vector<uint32_t> {30, 40};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should1_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should2_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should3_docs));

    OccurBooleanQuery query(std::move(clauses), {}, 3);
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, expected);
}

TEST_F(OccurBooleanQueryTest, MinimumShouldMatchEqualsNumShouldWithMustNot) {
    auto must_docs = std::vector<uint32_t> {10, 20, 30, 40, 50};
    auto should1_docs = std::vector<uint32_t> {10, 20, 30, 100};
    auto should2_docs = std::vector<uint32_t> {10, 20, 30, 200};
    auto must_not_docs = std::vector<uint32_t> {20, 100, 200};
    auto expected = std::vector<uint32_t> {10, 30};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should1_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should2_docs));
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs));

    OccurBooleanQuery query(std::move(clauses), {}, 2);
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, expected);
}

TEST_F(OccurBooleanQueryTest, AllQueryWithMustClause) {
    _ctx.segment_num_rows = 100;

    auto must_docs = std::vector<uint32_t> {10, 20, 30, 40, 50};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::MUST, std::make_shared<AllQuery>());

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, must_docs);
}

TEST_F(OccurBooleanQueryTest, AllQueryWithShouldClause) {
    _ctx.segment_num_rows = 50;

    auto should_docs = std::vector<uint32_t> {10, 20, 30};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<AllQuery>());

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), 50);
    EXPECT_EQ(result.front(), 0);
    EXPECT_EQ(result.back(), 49);
}

TEST_F(OccurBooleanQueryTest, AllQueryWithMustNotClause) {
    _ctx.segment_num_rows = 100;

    auto must_not_docs = std::vector<uint32_t> {10, 20, 30, 40, 50};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<AllQuery>());
    clauses.emplace_back(Occur::MUST_NOT, std::make_shared<MockQuery>(must_not_docs));

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), 95);
    for (uint32_t doc : must_not_docs) {
        EXPECT_TRUE(std::find(result.begin(), result.end(), doc) == result.end());
    }
}

TEST_F(OccurBooleanQueryTest, MultipleAllQueriesWithMust) {
    _ctx.segment_num_rows = 100;

    auto must_docs = std::vector<uint32_t> {5, 15, 25, 35, 45};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::MUST, std::make_shared<AllQuery>());
    clauses.emplace_back(Occur::MUST, std::make_shared<AllQuery>());

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result, must_docs);
}

TEST_F(OccurBooleanQueryTest, AllQueryOnlyMust) {
    _ctx.segment_num_rows = 50;

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<AllQuery>());

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), 50);
    for (uint32_t i = 0; i < 50; ++i) {
        EXPECT_EQ(result[i], i);
    }
}

TEST_F(OccurBooleanQueryTest, AllQueryWithMustAndShouldMinMatch) {
    _ctx.segment_num_rows = 100;

    auto must_docs = std::vector<uint32_t> {10, 20, 30, 40, 50};
    auto should1_docs = std::vector<uint32_t> {10, 20, 30};
    auto should2_docs = std::vector<uint32_t> {10, 20, 40};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs));
    clauses.emplace_back(Occur::MUST, std::make_shared<AllQuery>());
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should1_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should2_docs));

    OccurBooleanQuery query(std::move(clauses), {}, 2);
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    auto expected = std::vector<uint32_t> {10, 20};
    EXPECT_EQ(result, expected);
}

TEST_F(OccurBooleanQueryTest, ScoringWithMinimumShouldMatchEqualsNumShould) {
    auto must_docs = std::vector<uint32_t> {10, 20, 30};
    auto should1_docs = std::vector<uint32_t> {10, 20, 30, 100};
    auto should2_docs = std::vector<uint32_t> {10, 20, 30, 200};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(must_docs, 1.0F));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should1_docs, 2.0F));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should2_docs, 3.0F));

    OccurBooleanQuery query(std::move(clauses), {}, 2);
    auto weight = query.weight(true);
    auto scorer = weight->scorer(_ctx);

    std::vector<uint32_t> result;
    uint32_t doc = scorer->doc();
    while (doc != TERMINATED) {
        result.push_back(doc);
        float s = scorer->score();
        EXPECT_FLOAT_EQ(s, 6.0F);
        doc = scorer->advance();
    }

    auto expected = std::vector<uint32_t> {10, 20, 30};
    EXPECT_EQ(result, expected);
}

TEST_F(OccurBooleanQueryTest, ShouldOnlyWithAllQueryMinShouldMatch) {
    _ctx.segment_num_rows = 50;

    auto should_docs = std::vector<uint32_t> {10, 20, 30, 40, 45};

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(should_docs));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<AllQuery>());

    OccurBooleanQuery query(std::move(clauses), {}, 2);
    auto weight = query.weight(false);
    auto scorer = weight->scorer(_ctx);
    auto result = collect_docs(scorer);

    EXPECT_EQ(result.size(), 5);
    EXPECT_EQ(result, should_docs);
}

TEST_F(OccurBooleanQueryTest, ShouldOnlyAllQueryScoring) {
    _ctx.segment_num_rows = 10;

    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD,
                         std::make_shared<MockQuery>(std::vector<uint32_t> {1, 2}, 2.0F));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<AllQuery>());

    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(true);
    auto scorer = weight->scorer(_ctx);

    uint32_t doc = scorer->doc();
    while (doc != TERMINATED) {
        float s = scorer->score();
        if (doc == 1 || doc == 2) {
            EXPECT_FLOAT_EQ(s, 3.0F);
        } else {
            EXPECT_FLOAT_EQ(s, 1.0F);
        }
        doc = scorer->advance();
    }
}

// Unscored, an OR of SHOULD clauses one of which lists its rows lists the rows its scorer would
// match, among the candidates when it is given some.
TEST_F(OccurBooleanQueryTest, ShouldOnlyBooleanListsTheRowsOfItsScorer) {
    _ctx.segment_num_rows = 1000;
    auto calls = std::make_shared<ListedCalls>();
    for (uint32_t seed = 1; seed <= 10; ++seed) {
        std::vector<std::pair<Occur, QueryPtr>> clauses;
        for (uint32_t c = 0; c < 4; ++c) {
            auto docs = generate_random_docs(30 + 40 * c, 1000, seed * 10 + c);
            if (c == 1) {
                clauses.emplace_back(Occur::SHOULD,
                                     std::make_shared<ListedQuery>(std::move(docs), calls));
            } else {
                clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(std::move(docs)));
            }
        }
        OccurBooleanQuery query(std::move(clauses));
        auto weight = query.weight(false);
        ASSERT_TRUE(weight->lists_rows(_ctx, ""));
        const auto expected = collect_docs(weight->scorer(_ctx));
        roaring::Roaring rows;
        rows.addMany(expected.size(), expected.data());
        const auto listed = weight->listed_rows(_ctx, "", nullptr);
        EXPECT_EQ(listed.true_rows, rows) << seed;
        EXPECT_TRUE(listed.null_rows.isEmpty());
        roaring::Roaring candidates;
        for (uint32_t row = seed; row < 1000; row += 7) {
            candidates.add(row);
        }
        EXPECT_EQ(weight->listed_rows(_ctx, "", &candidates).true_rows, rows & candidates) << seed;
    }
}

// A clause that lists its rows reads only the rows the clauses read through their scorers left
// unmatched, even when it is written first, and none once every candidate matched.
TEST_F(OccurBooleanQueryTest, LaterShouldClausesReadOnlyTheRowsLeftUnmatched) {
    _ctx.segment_num_rows = 100;
    auto calls = std::make_shared<ListedCalls>();
    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD,
                         std::make_shared<ListedQuery>(generate_range_docs(40, 70), calls));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(generate_range_docs(10, 50)));
    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);

    roaring::Roaring candidates;
    candidates.addRange(0, 80);
    roaring::Roaring expected;
    expected.addRange(10, 70);
    EXPECT_EQ(weight->listed_rows(_ctx, "", &candidates).true_rows, expected);
    ASSERT_EQ(calls->candidates.size(), 1);
    roaring::Roaring left = candidates;
    left.removeRange(10, 50);
    EXPECT_EQ(calls->candidates[0], left);

    roaring::Roaring covered;
    covered.addRange(20, 30);
    EXPECT_EQ(weight->listed_rows(_ctx, "", &covered).true_rows, covered);
    EXPECT_EQ(calls->candidates.size(), 1);
}

// A clause matching every row makes the OR match every candidate; an empty one adds none.
TEST_F(OccurBooleanQueryTest, ShouldOnlyBooleanListsAllAndEmptyClauses) {
    _ctx.segment_num_rows = 60;
    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(std::vector<uint32_t> {}));
    clauses.emplace_back(Occur::SHOULD,
                         std::make_shared<ListedQuery>(std::vector<uint32_t> {5},
                                                       std::make_shared<ListedCalls>()));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<AllQuery>());
    OccurBooleanQuery query(std::move(clauses));
    auto weight = query.weight(false);
    ASSERT_TRUE(weight->lists_rows(_ctx, ""));
    const auto expected = collect_docs(weight->scorer(_ctx));
    EXPECT_EQ(expected.size(), 60);
    roaring::Roaring all;
    all.addRange(0, 60);
    EXPECT_EQ(weight->listed_rows(_ctx, "", nullptr).true_rows, all);
    const roaring::Roaring some = roaring::Roaring::bitmapOf(3, 1, 5, 59);
    EXPECT_EQ(weight->listed_rows(_ctx, "", &some).true_rows, some);
}

// Only an unscored OR of two or more SHOULD clauses that one match satisfies, one of which lists
// its rows, lists its rows. An OR of clauses read through their scorers keeps its union.
TEST_F(OccurBooleanQueryTest, OnlyAnUnscoredOrOfShouldClausesListsItsRows) {
    _ctx.segment_num_rows = 100;
    const auto make = [](std::vector<Occur> occurs, std::optional<size_t> minimum,
                         bool listing = true) {
        std::vector<std::pair<Occur, QueryPtr>> clauses;
        for (Occur occur : occurs) {
            const std::vector<uint32_t> docs {1, 2, 3};
            if (listing && clauses.empty()) {
                clauses.emplace_back(occur, std::make_shared<ListedQuery>(
                                                    docs, std::make_shared<ListedCalls>()));
            } else {
                clauses.emplace_back(occur, std::make_shared<MockQuery>(docs));
            }
        }
        if (minimum.has_value()) {
            return std::make_shared<OccurBooleanQuery>(std::move(clauses),
                                                       std::vector<std::string> {}, *minimum);
        }
        return std::make_shared<OccurBooleanQuery>(std::move(clauses));
    };
    EXPECT_TRUE(make({Occur::SHOULD, Occur::SHOULD}, std::nullopt)
                        ->weight(false)
                        ->lists_rows(_ctx, ""));
    EXPECT_TRUE(make({Occur::SHOULD, Occur::SHOULD}, 0)->weight(false)->lists_rows(_ctx, ""));
    EXPECT_FALSE(make({Occur::SHOULD, Occur::SHOULD}, std::nullopt, /*listing=*/false)
                         ->weight(false)
                         ->lists_rows(_ctx, ""));
    EXPECT_FALSE(
            make({Occur::SHOULD, Occur::SHOULD}, std::nullopt)->weight(true)->lists_rows(_ctx, ""));
    EXPECT_FALSE(make({Occur::SHOULD, Occur::SHOULD}, 2)->weight(false)->lists_rows(_ctx, ""));
    EXPECT_FALSE(make({Occur::SHOULD}, std::nullopt)->weight(false)->lists_rows(_ctx, ""));
    EXPECT_FALSE(
            make({Occur::MUST, Occur::SHOULD}, std::nullopt)->weight(false)->lists_rows(_ctx, ""));
    EXPECT_FALSE(make({Occur::SHOULD, Occur::MUST_NOT}, std::nullopt)
                         ->weight(false)
                         ->lists_rows(_ctx, ""));
}

// Unscored, an AND of MUST clauses one of which lists its rows lists the rows its scorer would
// match. Its other clauses run together as their intersection, which costs its cheapest clause;
// the cheapest step runs first, as the clause leading the intersection did, and the others only
// on the rows it kept. A listing clause without an estimate joins the intersection.
TEST_F(OccurBooleanQueryTest, AnAndReadsItsCheapestStepFirst) {
    _ctx.segment_num_rows = 1000;
    const auto wide = generate_random_docs(600, 1000, 1);
    const auto narrow = generate_random_docs(50, 1000, 2);
    const auto listed = generate_random_docs(300, 1000, 3);
    const auto expected = set_intersection(set_intersection(wide, narrow), listed);
    roaring::Roaring expected_rows;
    expected_rows.addMany(expected.size(), expected.data());
    roaring::Roaring kept;
    const auto both = set_intersection(wide, narrow);
    kept.addMany(both.size(), both.data());
    const auto make = [&](std::optional<uint64_t> cost, const std::shared_ptr<ListedCalls>& calls) {
        std::vector<std::pair<Occur, QueryPtr>> clauses;
        clauses.emplace_back(Occur::MUST, std::make_shared<ListedQuery>(listed, calls, cost));
        clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(wide));
        clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(narrow));
        return OccurBooleanQuery(std::move(clauses)).weight(false);
    };

    auto calls = std::make_shared<ListedCalls>();
    auto weight = make(5, calls);
    ASSERT_TRUE(weight->lists_rows(_ctx, ""));
    EXPECT_EQ(weight->listed_rows(_ctx, "", nullptr).true_rows, expected_rows);
    EXPECT_EQ(calls->unrestricted, std::vector<bool>({true}));

    calls = std::make_shared<ListedCalls>();
    weight = make(5000, calls);
    EXPECT_EQ(weight->listed_rows(_ctx, "", nullptr).true_rows, expected_rows);
    ASSERT_EQ(calls->candidates.size(), 1);
    EXPECT_EQ(calls->candidates[0], kept);
    roaring::Roaring candidates;
    for (uint32_t row = 0; row < 1000; row += 3) {
        candidates.add(row);
    }
    calls->candidates.clear();
    EXPECT_EQ(weight->listed_rows(_ctx, "", &candidates).true_rows, expected_rows & candidates);
    ASSERT_EQ(calls->candidates.size(), 1);
    EXPECT_EQ(calls->candidates[0], kept & candidates);

    calls = std::make_shared<ListedCalls>();
    weight = make(std::nullopt, calls);
    EXPECT_EQ(weight->listed_rows(_ctx, "", nullptr).true_rows, expected_rows);
    EXPECT_EQ(collect_docs(weight->scorer(_ctx)), expected);
    EXPECT_TRUE(calls->candidates.empty());
}

// An AND asked to match a SHOULD clause has none, so it matches no row and keeps its scorer.
TEST_F(OccurBooleanQueryTest, MustOnlyBooleanWithAMinimumShouldMatchListsNoRows) {
    _ctx.segment_num_rows = 1000;
    auto calls = std::make_shared<ListedCalls>();
    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::MUST,
                         std::make_shared<ListedQuery>(generate_random_docs(300, 1000, 3), calls));
    clauses.emplace_back(Occur::MUST,
                         std::make_shared<MockQuery>(generate_random_docs(600, 1000, 1)));
    OccurBooleanQuery query(std::move(clauses), {}, 1);
    auto weight = query.weight(false);
    EXPECT_FALSE(weight->lists_rows(_ctx, ""));
    EXPECT_TRUE(collect_docs(weight->scorer(_ctx)).empty());
}

// An AND whose clauses are all read through their scorers keeps its intersection, and so do
// Booleans mixing MUST with other clauses.
TEST_F(OccurBooleanQueryTest, OtherAndsKeepTheirScorer) {
    _ctx.segment_num_rows = 100;
    auto calls = std::make_shared<ListedCalls>();
    const std::vector<uint32_t> docs {1, 2, 3};
    const auto make = [&](std::vector<std::pair<Occur, bool>> spec) {
        std::vector<std::pair<Occur, QueryPtr>> clauses;
        for (const auto& [occur, listing] : spec) {
            if (listing) {
                clauses.emplace_back(occur, std::make_shared<ListedQuery>(docs, calls));
            } else {
                clauses.emplace_back(occur, std::make_shared<MockQuery>(docs));
            }
        }
        return OccurBooleanQuery(std::move(clauses)).weight(false);
    };
    EXPECT_FALSE(make({{Occur::MUST, false}, {Occur::MUST, false}})->lists_rows(_ctx, ""));
    EXPECT_TRUE(make({{Occur::MUST, false}, {Occur::MUST, true}})->lists_rows(_ctx, ""));
    EXPECT_FALSE(make({{Occur::MUST, true}, {Occur::SHOULD, true}})->lists_rows(_ctx, ""));
    EXPECT_FALSE(make({{Occur::MUST, true}, {Occur::MUST_NOT, true}})->lists_rows(_ctx, ""));
}

// Until a clause decides a row, the next clause is asked about every row (no candidates), which
// costs it nothing to narrow to; once one does, the next is asked about the rows left.
TEST_F(OccurBooleanQueryTest, ClausesAreAskedAboutEveryRowUntilARowIsDecided) {
    _ctx.segment_num_rows = 100;
    const auto listed = generate_range_docs(40, 70);
    roaring::Roaring listed_rows;
    listed_rows.addMany(listed.size(), listed.data());
    const auto run = [&](Occur occur, std::vector<uint32_t> scored,
                         const std::shared_ptr<ListedCalls>& calls) {
        std::vector<std::pair<Occur, QueryPtr>> clauses;
        clauses.emplace_back(occur, std::make_shared<MockQuery>(std::move(scored)));
        clauses.emplace_back(occur, std::make_shared<ListedQuery>(listed, calls));
        OccurBooleanQuery query(std::move(clauses));
        return query.weight(false)->listed_rows(_ctx, "", nullptr).true_rows;
    };

    // An OR clause matching no row decides none.
    auto calls = std::make_shared<ListedCalls>();
    EXPECT_EQ(run(Occur::SHOULD, {}, calls), listed_rows);
    EXPECT_EQ(calls->unrestricted, std::vector<bool>({true}));

    // An OR clause matching most rows leaves the others to the next one.
    calls = std::make_shared<ListedCalls>();
    roaring::Roaring expected;
    expected.addRange(10, 95);
    EXPECT_EQ(run(Occur::SHOULD, generate_range_docs(10, 95), calls), expected);
    EXPECT_EQ(calls->unrestricted, std::vector<bool>({false}));
    roaring::Roaring left;
    left.addRange(0, 100);
    left.removeRange(10, 95);
    EXPECT_EQ(calls->candidates[0], left);

    // Rows left holding most of the segment are not listed: the next clause reads every row,
    // and the OR keeps what it matched among them.
    calls = std::make_shared<ListedCalls>();
    expected = roaring::Roaring();
    expected.addRange(10, 70);
    EXPECT_EQ(run(Occur::SHOULD, generate_range_docs(10, 50), calls), expected);
    EXPECT_EQ(calls->unrestricted, std::vector<bool>({true}));
}

// The estimate of an OR is its clauses' together, none when one has none; of an AND its
// cheapest MUST clause's.
TEST_F(OccurBooleanQueryTest, BooleansEstimateFromTheirClauses) {
    _ctx.segment_num_rows = 100;
    auto calls = std::make_shared<ListedCalls>();
    const auto lucene = [&](Occur occur, std::vector<std::optional<uint64_t>> costs) {
        std::vector<std::pair<Occur, QueryPtr>> clauses;
        for (const auto cost : costs) {
            clauses.emplace_back(
                    occur, std::make_shared<ListedQuery>(generate_range_docs(0, 10), calls, cost));
        }
        clauses.emplace_back(Occur::MUST_NOT,
                             std::make_shared<ListedQuery>(generate_range_docs(0, 1), calls, 1));
        return OccurBooleanQuery(std::move(clauses)).weight(false)->estimated_cost(_ctx, "");
    };
    EXPECT_EQ(lucene(Occur::SHOULD, {5, 7}), 12U);
    EXPECT_EQ(lucene(Occur::SHOULD, {5, std::nullopt}), std::nullopt);
    EXPECT_EQ(lucene(Occur::MUST, {5, 7}), 5U);
    EXPECT_EQ(lucene(Occur::MUST, {std::nullopt, 7}), 7U);

    const auto standard = [&](OperatorType type, std::vector<std::optional<uint64_t>> costs) {
        auto builder = create_operator_boolean_query_builder(type);
        for (const auto cost : costs) {
            builder->add(std::make_shared<ListedQuery>(generate_range_docs(0, 10), calls, cost));
        }
        return builder->build()->weight(false)->estimated_cost(_ctx, "");
    };
    EXPECT_EQ(standard(OperatorType::OP_OR, {5, 7}), 12U);
    EXPECT_EQ(standard(OperatorType::OP_OR, {5, std::nullopt}), std::nullopt);
    EXPECT_EQ(standard(OperatorType::OP_AND, {std::nullopt, 7}), 7U);

    // Leaves that know their rows, as a field missing from the segment compiles to, estimate them.
    auto known = create_operator_boolean_query_builder(OperatorType::OP_OR);
    known->add(std::make_shared<ListedQuery>(generate_range_docs(0, 10), calls, 5));
    known->add(std::make_shared<EmptyQuery>(L"f"));
    known->add(std::make_shared<BitSetQuery>(
            std::make_shared<roaring::Roaring>(roaring::Roaring::bitmapOf(3, 1U, 2U, 3U))));
    EXPECT_EQ(known->build()->weight(false)->estimated_cost(_ctx, ""), 8U);
    EXPECT_EQ(AllQuery().weight(false)->estimated_cost(_ctx, ""), 100U);
}

// An OR asks no clause for its estimate, which only orders an AND.
TEST_F(OccurBooleanQueryTest, AnOrReadsItsListingClausesAfterItsScorers) {
    _ctx.segment_num_rows = 100;
    auto calls = std::make_shared<ListedCalls>();
    std::vector<std::pair<Occur, QueryPtr>> clauses;
    clauses.emplace_back(Occur::SHOULD,
                         std::make_shared<ListedQuery>(generate_range_docs(40, 70), calls, 0));
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(generate_range_docs(10, 90)));
    OccurBooleanQuery query(std::move(clauses));
    roaring::Roaring expected;
    expected.addRange(10, 90);
    EXPECT_EQ(query.weight(false)->listed_rows(_ctx, "", nullptr).true_rows, expected);
    EXPECT_EQ(calls->unrestricted, std::vector<bool>({false}));
}

// A standard AND reads a clause listing its rows that is not an OR last, on the rows the others
// kept, as before, whatever its estimate: a phrase's estimate assumes its words independent.
TEST_F(OccurBooleanQueryTest, AStandardAndReadsAClauseListingItsRowsLast) {
    _ctx.segment_num_rows = 1000;
    const auto wide = generate_random_docs(600, 1000, 1);
    const auto rare = generate_random_docs(5, 1000, 4);
    const auto expected = set_intersection(wide, rare);
    roaring::Roaring kept;
    kept.addMany(wide.size(), wide.data());
    const auto run = [&](std::optional<uint64_t> bound, const std::shared_ptr<ListedCalls>& calls) {
        auto builder = create_operator_boolean_query_builder(OperatorType::OP_AND);
        builder->add(std::make_shared<MockQuery>(wide));
        builder->add(std::make_shared<ListedQuery>(rare, calls, bound));
        return collect_docs(builder->build()->weight(false)->scorer(_ctx));
    };

    for (const std::optional<uint64_t> bound :
         {std::optional<uint64_t>(rare.size()), std::optional<uint64_t>(700),
          std::optional<uint64_t>()}) {
        auto calls = std::make_shared<ListedCalls>();
        EXPECT_EQ(run(bound, calls), expected);
        EXPECT_EQ(calls->unrestricted, std::vector<bool>({false}));
        EXPECT_EQ(calls->candidates[0], kept);
    }
}

namespace {

// A standard OR of a clause listing `docs` at `cost` and one listing no row.
QueryPtr listing_or(std::vector<uint32_t> docs, const std::shared_ptr<ListedCalls>& calls,
                    std::optional<uint64_t> cost) {
    auto builder = create_operator_boolean_query_builder(OperatorType::OP_OR);
    builder->add(std::make_shared<ListedQuery>(std::move(docs), calls, cost));
    builder->add(std::make_shared<ListedQuery>(std::vector<uint32_t> {}, calls, 0));
    return builder->build();
}

} // namespace

// A standard AND reads its ORs listing their rows first, as it read them in full as it built
// their scorers: even an OR without an estimate runs before a narrow term, on every row.
TEST_F(OccurBooleanQueryTest, AStandardAndReadsItsOrsFirst) {
    _ctx.segment_num_rows = 1000;
    const auto wide = generate_random_docs(600, 1000, 1);
    const auto rare = generate_random_docs(20, 1000, 4);
    auto calls = std::make_shared<ListedCalls>();
    auto both = create_operator_boolean_query_builder(OperatorType::OP_AND);
    both->add(std::make_shared<MockQuery>(rare));
    both->add(listing_or(wide, calls, std::nullopt));
    EXPECT_EQ(collect_docs(both->build()->weight(false)->scorer(_ctx)),
              set_intersection(wide, rare));
    ASSERT_FALSE(calls->unrestricted.empty());
    EXPECT_TRUE(calls->unrestricted.front());
}

// Of two ORs, the cheaper by its estimate runs first and the other on the rows it kept; an OR
// without an estimate runs first, as every OR was read in full before.
TEST_F(OccurBooleanQueryTest, AStandardAndReadsItsCheapestOrFirst) {
    _ctx.segment_num_rows = 1000;
    const auto wide = generate_random_docs(600, 1000, 1);
    const auto some = generate_random_docs(300, 1000, 2);
    roaring::Roaring some_rows;
    some_rows.addMany(some.size(), some.data());
    for (const auto& [wide_cost, some_cost] :
         {std::pair<std::optional<uint64_t>, std::optional<uint64_t>>(900, 40),
          std::pair<std::optional<uint64_t>, std::optional<uint64_t>>(40, std::nullopt)}) {
        auto wide_calls = std::make_shared<ListedCalls>();
        auto some_calls = std::make_shared<ListedCalls>();
        auto ors = create_operator_boolean_query_builder(OperatorType::OP_AND);
        ors->add(listing_or(wide, wide_calls, wide_cost));
        ors->add(listing_or(some, some_calls, some_cost));
        EXPECT_EQ(collect_docs(ors->build()->weight(false)->scorer(_ctx)),
                  set_intersection(wide, some));
        ASSERT_FALSE(some_calls->unrestricted.empty());
        EXPECT_TRUE(some_calls->unrestricted.front());
        ASSERT_FALSE(wide_calls->candidates.empty());
        EXPECT_EQ(wide_calls->candidates.front(), some_rows);
    }
}

// An OR left most of the segment by the one before reads every row, and keeps what it matched
// among them.
TEST_F(OccurBooleanQueryTest, AStandardOrLeftMostRowsReadsEveryRow) {
    _ctx.segment_num_rows = 1000;
    const auto wide = generate_random_docs(600, 1000, 1);
    const auto some = generate_random_docs(300, 1000, 2);
    auto sequence = std::make_shared<std::vector<const ListedCalls*>>();
    auto wide_calls = std::make_shared<ListedCalls>();
    auto some_calls = std::make_shared<ListedCalls>();
    wide_calls->sequence = sequence;
    some_calls->sequence = sequence;
    auto dense = create_operator_boolean_query_builder(OperatorType::OP_AND);
    dense->add(listing_or(some, some_calls, 900));
    dense->add(listing_or(wide, wide_calls, 40));
    EXPECT_EQ(collect_docs(dense->build()->weight(false)->scorer(_ctx)),
              set_intersection(wide, some));
    // The cheaper "wide" OR runs first, on every row; "some" then on every row too, as "wide"
    // left most of the segment.
    ASSERT_FALSE(sequence->empty());
    EXPECT_EQ(sequence->front(), wide_calls.get());
    EXPECT_EQ(sequence->back(), some_calls.get());
    ASSERT_FALSE(wide_calls->unrestricted.empty());
    EXPECT_TRUE(wide_calls->unrestricted.front());
    ASSERT_FALSE(some_calls->unrestricted.empty());
    EXPECT_TRUE(some_calls->unrestricted.front());
}

} // namespace doris::segment_v2::inverted_index::query_v2
