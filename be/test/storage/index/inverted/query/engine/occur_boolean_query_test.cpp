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
#include <roaring/roaring.hh>
#include <set>
#include <vector>

#include "storage/index/inverted/analysis/analyzer/custom_analyzer.h"
#include "storage/index/inverted/query/engine/all_query/all_query.h"
#include "storage/index/inverted/query/engine/boolean_query/occur.h"
#include "storage/index/inverted/query/engine/boolean_query/occur_boolean_weight.h"
#include "storage/index/inverted/query/engine/query.h"
#include "storage/index/inverted/query/engine/scorer.h"
#include "storage/index/inverted/query/engine/segment_postings.h"
#include "storage/index/inverted/query/engine/weight.h"
#include "storage/index/inverted/query/exec/truth_set.h"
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

namespace {

// What a clause reading last was asked: the rows of each listing (none for every row), in order.
struct LastCalls {
    std::vector<std::optional<roaring::Roaring>> asked;
    // How often the clause's scorer was built.
    size_t scorers = 0;
};

// A clause that reads last, as a phrase does: it lists its rows among the rows asked about, and
// its scorer reads the same rows.
class LastWeight : public Weight {
public:
    LastWeight(std::vector<uint32_t> docs, std::shared_ptr<LastCalls> calls,
               std::optional<uint64_t> rows)
            : _docs(std::move(docs)), _calls(std::move(calls)), _rows(rows) {}

    ScorerPtr scorer(const QueryExecutionContext& /*context*/) override {
        ++_calls->scorers;
        return std::make_shared<MockScorer>(_docs);
    }
    bool reads_last(const QueryExecutionContext& /*context*/,
                    const std::string& /*binding_key*/) const override {
        return true;
    }
    std::optional<uint64_t> estimated_rows(const QueryExecutionContext& /*context*/,
                                           const std::string& /*binding_key*/) const override {
        return _rows;
    }
    index_query::TruthSet listed_rows(const QueryExecutionContext& /*context*/,
                                      const std::string& /*binding_key*/,
                                      const roaring::Roaring* candidates) override {
        _calls->asked.push_back(candidates == nullptr
                                        ? std::nullopt
                                        : std::optional<roaring::Roaring>(*candidates));
        index_query::TruthSet result;
        result.true_rows.addMany(_docs.size(), _docs.data());
        if (candidates != nullptr) {
            result.true_rows &= *candidates;
        }
        return result;
    }

private:
    std::vector<uint32_t> _docs;
    std::shared_ptr<LastCalls> _calls;
    std::optional<uint64_t> _rows;
};

class LastQuery : public Query {
public:
    LastQuery(std::vector<uint32_t> docs, std::shared_ptr<LastCalls> calls,
              std::optional<uint64_t> rows = std::nullopt)
            : _docs(std::move(docs)), _calls(std::move(calls)), _rows(rows) {}

    WeightPtr weight(bool /*enable_scoring*/) override {
        return std::make_shared<LastWeight>(_docs, _calls, _rows);
    }

private:
    std::vector<uint32_t> _docs;
    std::shared_ptr<LastCalls> _calls;
    std::optional<uint64_t> _rows;
};

// A clause read through its scorer that tells how many rows it matches, as a term does.
class CountedWeight : public MockWeight {
public:
    explicit CountedWeight(std::vector<uint32_t> docs) : MockWeight(docs), _rows(docs.size()) {}
    std::optional<uint64_t> estimated_rows(const QueryExecutionContext& /*context*/,
                                           const std::string& /*binding_key*/) const override {
        return _rows;
    }

private:
    uint64_t _rows;
};

class CountedQuery : public Query {
public:
    explicit CountedQuery(std::vector<uint32_t> docs) : _docs(std::move(docs)) {}
    WeightPtr weight(bool /*enable_scoring*/) override {
        return std::make_shared<CountedWeight>(_docs);
    }

private:
    std::vector<uint32_t> _docs;
};

roaring::Roaring rows_between(uint32_t from, uint32_t to) {
    roaring::Roaring rows;
    rows.addRange(from, to);
    return rows;
}

using Clauses = std::vector<std::pair<Occur, QueryPtr>>;

} // namespace

// An unscored OR reads a clause that reads last only on the rows its other clauses did not match.
TEST_F(OccurBooleanQueryTest, AnOrReadsAClauseReadingLastOnTheRowsTheOthersLeft) {
    _ctx.segment_num_rows = 100;
    auto calls = std::make_shared<LastCalls>();
    const auto weight = [&]() {
        Clauses clauses;
        clauses.emplace_back(Occur::SHOULD,
                             std::make_shared<MockQuery>(generate_range_docs(10, 20)));
        clauses.emplace_back(Occur::SHOULD,
                             std::make_shared<LastQuery>(generate_range_docs(15, 40), calls));
        return OccurBooleanQuery(std::move(clauses)).weight(false);
    };
    ASSERT_TRUE(weight()->lists_rows(_ctx, ""));
    EXPECT_EQ(weight()->listed_rows(_ctx, "", nullptr).true_rows, rows_between(10, 40));
    ASSERT_EQ(calls->asked.size(), 1);
    EXPECT_EQ(calls->asked[0], rows_between(0, 100) - rows_between(10, 20));

    const roaring::Roaring candidates = roaring::Roaring::bitmapOf(4, 12, 18, 30, 50);
    EXPECT_EQ(weight()->listed_rows(_ctx, "", &candidates).true_rows,
              roaring::Roaring::bitmapOf(3, 12, 18, 30));
    ASSERT_EQ(calls->asked.size(), 2);
    EXPECT_EQ(calls->asked[1], roaring::Roaring::bitmapOf(2, 30, 50));
}

// While the other clauses match no row, the clause is asked about every row, as its scorer read
// it; once they match every row asked about, it is not read.
TEST_F(OccurBooleanQueryTest, AnOrAsksAboutEveryRowUntilOneIsDecidedAndNoneOnceAllAre) {
    _ctx.segment_num_rows = 100;
    for (const bool decided : {false, true}) {
        auto calls = std::make_shared<LastCalls>();
        Clauses clauses;
        clauses.emplace_back(Occur::SHOULD,
                             std::make_shared<MockQuery>(decided ? generate_range_docs(0, 100)
                                                                 : std::vector<uint32_t> {}));
        clauses.emplace_back(Occur::SHOULD,
                             std::make_shared<LastQuery>(generate_range_docs(15, 40), calls));
        EXPECT_EQ(OccurBooleanQuery(std::move(clauses))
                          .weight(false)
                          ->listed_rows(_ctx, "", nullptr)
                          .true_rows,
                  decided ? rows_between(0, 100) : rows_between(15, 40));
        if (decided) {
            // Left unread, it builds its scorer as before, and raises what building it raised.
            EXPECT_TRUE(calls->asked.empty());
            EXPECT_EQ(calls->scorers, 1);
        } else {
            ASSERT_EQ(calls->asked.size(), 1);
            EXPECT_FALSE(calls->asked[0].has_value());
        }
    }
}

// An unscored AND reads its clauses from the fewest rows up, each on the rows kept so far: its
// clauses reading last one by one, and its other clauses together, first while they cannot tell
// their rows and else before the clauses matching no fewer rows than their rarest.
TEST_F(OccurBooleanQueryTest, AnAndReadsItsClausesFromTheFewestRowsUp) {
    _ctx.segment_num_rows = 100;
    for (const bool counted : {false, true}) {
        auto many = std::make_shared<LastCalls>();
        auto few = std::make_shared<LastCalls>();
        Clauses clauses;
        clauses.emplace_back(Occur::MUST,
                             std::make_shared<LastQuery>(generate_range_docs(0, 60), many, 60));
        clauses.emplace_back(Occur::MUST,
                             std::make_shared<LastQuery>(generate_range_docs(50, 70), few, 20));
        // 40 rows: more than `few` matches, fewer than `many`.
        const auto others = generate_range_docs(40, 80);
        clauses.emplace_back(Occur::MUST, counted ? QueryPtr(std::make_shared<CountedQuery>(others))
                                                  : QueryPtr(std::make_shared<MockQuery>(others)));
        EXPECT_EQ(OccurBooleanQuery(std::move(clauses))
                          .weight(false)
                          ->listed_rows(_ctx, "", nullptr)
                          .true_rows,
                  rows_between(50, 60));
        ASSERT_EQ(few->asked.size(), 1);
        ASSERT_EQ(many->asked.size(), 1);
        if (counted) {
            EXPECT_FALSE(few->asked[0].has_value());
        } else {
            EXPECT_EQ(few->asked[0], rows_between(40, 80));
        }
        EXPECT_EQ(many->asked[0], rows_between(50, 70));
    }
}

// An AND left no row builds the scorers of the clauses it does not read, as before.
TEST_F(OccurBooleanQueryTest, AnAndLeftNoRowBuildsTheScorersOfItsUnreadClauses) {
    _ctx.segment_num_rows = 100;
    auto calls = std::make_shared<LastCalls>();
    Clauses clauses;
    clauses.emplace_back(Occur::MUST, std::make_shared<MockQuery>(std::vector<uint32_t> {}));
    clauses.emplace_back(Occur::MUST,
                         std::make_shared<LastQuery>(generate_range_docs(0, 60), calls, 60));
    EXPECT_TRUE(OccurBooleanQuery(std::move(clauses))
                        .weight(false)
                        ->listed_rows(_ctx, "", nullptr)
                        .true_rows.isEmpty());
    EXPECT_TRUE(calls->asked.empty());
    EXPECT_EQ(calls->scorers, 1);
}

// A Boolean that is scored, excludes rows, needs two optional clauses or holds no clause reading
// last keeps its scorer.
TEST_F(OccurBooleanQueryTest, OtherBooleansKeepTheirScorers) {
    auto calls = std::make_shared<LastCalls>();
    const auto clauses = [&](Occur first, Occur second, bool last) {
        Clauses result;
        result.emplace_back(first, std::make_shared<MockQuery>(generate_range_docs(0, 10)));
        if (last) {
            result.emplace_back(second,
                                std::make_shared<LastQuery>(generate_range_docs(5, 15), calls));
        } else {
            result.emplace_back(second, std::make_shared<MockQuery>(generate_range_docs(5, 15)));
        }
        return result;
    };
    const auto lists = [&](const WeightPtr& weight) { return weight->lists_rows(_ctx, ""); };
    EXPECT_TRUE(lists(OccurBooleanQuery(clauses(Occur::MUST, Occur::MUST, true)).weight(false)));
    EXPECT_FALSE(lists(OccurBooleanQuery(clauses(Occur::MUST, Occur::MUST, true)).weight(true)));
    EXPECT_FALSE(lists(OccurBooleanQuery(clauses(Occur::MUST, Occur::MUST, false)).weight(false)));
    EXPECT_FALSE(
            lists(OccurBooleanQuery(clauses(Occur::MUST, Occur::MUST_NOT, true)).weight(false)));
    EXPECT_FALSE(lists(OccurBooleanQuery(clauses(Occur::MUST, Occur::SHOULD, true)).weight(false)));
    EXPECT_FALSE(lists(
            OccurBooleanQuery(clauses(Occur::SHOULD, Occur::SHOULD, true), {}, 2).weight(false)));
    EXPECT_TRUE(calls->asked.empty());
}

// An OR of more clauses than it merges at once lists every clause's rows.
TEST_F(OccurBooleanQueryTest, AWideOrListsEveryClausesRows) {
    _ctx.segment_num_rows = 1000;
    Clauses clauses;
    clauses.emplace_back(Occur::SHOULD, std::make_shared<MockQuery>(generate_range_docs(0, 3)));
    for (uint32_t i = 0; i < 200; ++i) {
        clauses.emplace_back(Occur::SHOULD,
                             std::make_shared<LastQuery>(generate_range_docs(5 * i, 5 * i + 2),
                                                         std::make_shared<LastCalls>()));
    }
    roaring::Roaring expected = rows_between(0, 3);
    for (uint32_t i = 0; i < 200; ++i) {
        expected.addRange(5 * i, 5 * i + 2);
    }
    EXPECT_EQ(OccurBooleanQuery(std::move(clauses))
                      .weight(false)
                      ->listed_rows(_ctx, "", nullptr)
                      .true_rows,
              expected);
}

// Listed, random ANDs and ORs, nested and not, return the rows their scorers return.
TEST_F(OccurBooleanQueryTest, ListedRowsAreTheScorersRows) {
    _ctx.segment_num_rows = 300;
    std::mt19937 random(17);
    const auto leaf = [&](bool last) -> QueryPtr {
        auto docs = generate_random_docs(random() % 200, 300, random());
        if (last) {
            return std::make_shared<LastQuery>(
                    std::move(docs), std::make_shared<LastCalls>(),
                    random() % 2 == 0 ? std::optional<uint64_t>(docs.size()) : std::nullopt);
        }
        if (random() % 2 == 0) {
            return std::make_shared<CountedQuery>(std::move(docs));
        }
        return std::make_shared<MockQuery>(std::move(docs));
    };
    for (int round = 0; round < 200; ++round) {
        const auto boolean = [&](Occur occur, bool nests) {
            Clauses clauses;
            const size_t count = 2 + random() % 4;
            for (size_t i = 0; i < count; ++i) {
                if (nests && random() % 3 == 0) {
                    Clauses inner;
                    inner.emplace_back(Occur::SHOULD, leaf(random() % 2 == 0));
                    inner.emplace_back(Occur::SHOULD, leaf(true));
                    clauses.emplace_back(occur,
                                         std::make_shared<OccurBooleanQuery>(std::move(inner)));
                } else {
                    clauses.emplace_back(occur, leaf(i == 0 || random() % 2 == 0));
                }
            }
            return OccurBooleanQuery(std::move(clauses)).weight(false);
        };
        const WeightPtr weight = boolean(round % 2 == 0 ? Occur::MUST : Occur::SHOULD, true);
        ASSERT_TRUE(weight->lists_rows(_ctx, ""));
        roaring::Roaring expected;
        for (const uint32_t doc : collect_docs(weight->scorer(_ctx))) {
            expected.add(doc);
        }
        EXPECT_EQ(weight->listed_rows(_ctx, "", nullptr).true_rows, expected) << round;
        roaring::Roaring candidates;
        for (const uint32_t doc : generate_random_docs(1 + random() % 150, 300, random())) {
            candidates.add(doc);
        }
        EXPECT_EQ(weight->listed_rows(_ctx, "", &candidates).true_rows, expected & candidates)
                << round;
    }
}

} // namespace doris::segment_v2::inverted_index::query_v2
