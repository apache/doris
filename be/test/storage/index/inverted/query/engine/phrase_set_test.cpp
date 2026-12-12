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

#include "storage/index/inverted/query/engine/phrase_query/phrase_set.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <map>
#include <memory>
#include <random>
#include <roaring/roaring.hh>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "storage/index/index_query_context.h"
#include "storage/index/inverted/common/query_info.h"
#include "storage/index/inverted/common/string_helper.h"
#include "storage/index/inverted/query/engine/boolean_query/boolean_query_builder.h"
#include "storage/index/inverted/query/engine/complete_null_bitmap.h"
#include "storage/index/inverted/query/engine/phrase_query/phrase_query.h"
#include "storage/index/inverted/query/engine/phrase_query/phrase_scorer.h"
#include "storage/index/inverted/query/spi/fake_index_source.h"

namespace doris::segment_v2 {

using namespace inverted_index;
using index_query::testing::FakeIndexSource;

namespace {

const std::wstring kField = L"content";
const std::vector<std::string> kWords = {"hr",     "human", "resources", "coordinator",
                                         "intern", "co",    "ordinator", "payroll"};

// Rows of 2 to `max_length` words drawn mostly from the first few, so phrases share words and
// their words often meet without forming the phrase.
std::shared_ptr<FakeIndexSource> random_source(uint32_t seed, uint32_t rows,
                                               uint32_t max_length = 24) {
    std::mt19937 random(seed);
    std::map<std::string, std::vector<FakeIndexSource::Posting>> postings;
    auto source = std::make_shared<FakeIndexSource>();
    source->set_doc_count(rows);
    for (uint32_t doc = 0; doc < rows; ++doc) {
        const uint32_t length = 2 + random() % (max_length - 1);
        std::map<std::string, std::vector<uint32_t>> positions;
        for (uint32_t position = 0; position < length; ++position) {
            const double r = std::uniform_real_distribution<double>(0, 1)(random);
            const auto word = static_cast<size_t>(r * r * static_cast<double>(kWords.size()));
            positions[kWords[word]].push_back(position);
        }
        for (auto& [word, at] : positions) {
            postings[word].push_back({.doc = doc, .positions = std::move(at)});
        }
        source->norms[doc] = length;
    }
    for (auto& [word, list] : postings) {
        source->add(word, std::move(list));
    }
    return source;
}

std::vector<TermInfo> clauses(const std::vector<std::string>& words) {
    std::vector<TermInfo> result;
    for (size_t i = 0; i < words.size(); ++i) {
        TermInfo clause;
        clause.term = words[i];
        clause.position = static_cast<int32_t>(i);
        result.push_back(std::move(clause));
    }
    return result;
}

// Phrases sharing words, one repeating a word, one with a word no row holds, and sloppy ones.
std::vector<query_v2::PhraseSetPhrase> test_phrases() {
    return {{.clauses = clauses({"hr", "intern"})},
            {.clauses = clauses({"human", "resources", "coordinator"})},
            {.clauses = clauses({"hr", "coordinator", "intern"})},
            {.clauses = clauses({"hr", "co", "ordinator"})},
            {.clauses = clauses({"hr", "hr"})},
            {.clauses = clauses({"hr", "absent"})},
            {.clauses = clauses({"human", "resources", "coordinator"})},
            {.clauses = clauses({"intern", "hr"}), .slop = 2},
            {.clauses = clauses({"coordinator", "human"}), .slop = 3, .ordered = true}};
}

query_v2::QueryExecutionContext exec_context(const std::shared_ptr<FakeIndexSource>& source) {
    query_v2::QueryExecutionContext ctx;
    ctx.segment_num_rows = source->doc_count();
    ctx.field_sources.emplace(kField, source);
    return ctx;
}

query_v2::QueryPtr phrase_query(const IndexQueryContextPtr& context,
                                const query_v2::PhraseSetPhrase& phrase) {
    return std::make_shared<query_v2::PhraseQuery>(
            context, kField, phrase.clauses,
            index_query::PhraseQueryOptions {.slop = phrase.slop, .ordered = phrase.ordered});
}

std::vector<uint32_t> docs_of(const query_v2::ScorerPtr& scorer) {
    std::vector<uint32_t> docs;
    for (uint32_t doc = scorer->doc(); doc != query_v2::TERMINATED; doc = scorer->advance()) {
        docs.push_back(doc);
    }
    return docs;
}

// The rows any of the phrases matches, each run as its own phrase query.
roaring::Roaring expected_rows(const std::shared_ptr<FakeIndexSource>& source,
                               const std::vector<query_v2::PhraseSetPhrase>& phrases) {
    const auto context = std::make_shared<IndexQueryContext>();
    roaring::Roaring rows;
    for (const auto& phrase : phrases) {
        for (uint32_t doc :
             docs_of(phrase_query(context, phrase)->weight(false)->scorer(exec_context(source)))) {
            rows.add(doc);
        }
    }
    return rows;
}

std::vector<uint32_t> to_vector(const roaring::Roaring& rows) {
    std::vector<uint32_t> result(rows.cardinality());
    rows.toUint32Array(result.data());
    return result;
}

// The field's NULL rows, as the segment's null bitmap reports them.
class FieldNulls final : public query_v2::NullBitmapResolver {
public:
    explicit FieldNulls(roaring::Roaring rows)
            : _rows(std::make_shared<roaring::Roaring>(std::move(rows))) {}
    std::shared_ptr<roaring::Roaring> bitmap_for(const query_v2::Scorer& /*scorer*/,
                                                 const std::string& logical_field) const override {
        return logical_field == StringHelper::to_string(kField) ? _rows : nullptr;
    }

private:
    std::shared_ptr<roaring::Roaring> _rows;
};

query_v2::WeightPtr set_weight(const std::vector<query_v2::PhraseSetPhrase>& phrases,
                               size_t max_row_bytes = query_v2::PhraseSetEngine::kMaxRowBytes) {
    const auto context = std::make_shared<IndexQueryContext>();
    std::vector<query_v2::QueryPtr> each_phrase;
    for (const auto& phrase : phrases) {
        each_phrase.push_back(phrase_query(context, phrase));
    }
    return query_v2::PhraseSetQuery(kField, phrases, std::move(each_phrase), max_row_bytes)
            .weight(false);
}

// The rows the set lists, asked about every row.
std::vector<uint32_t> listed(const query_v2::WeightPtr& weight,
                             const std::shared_ptr<FakeIndexSource>& source,
                             const roaring::Roaring* candidates = nullptr) {
    return to_vector(weight->listed_rows(exec_context(source), "", candidates).true_rows);
}

} // namespace

TEST(PhraseSetTest, MatchesTheRowsOfItsPhrases) {
    for (uint32_t seed = 1; seed <= 20; ++seed) {
        auto source = random_source(seed, 400);
        const auto phrases = test_phrases();
        const roaring::Roaring expected = expected_rows(source, phrases);
        ASSERT_GT(expected.cardinality(), 20) << seed;
        auto weight = set_weight(phrases);

        EXPECT_EQ(docs_of(weight->scorer(exec_context(source))), to_vector(expected)) << seed;

        // Listed for a conjunction, only the candidates are checked.
        ASSERT_TRUE(weight->lists_rows(exec_context(source), ""));
        EXPECT_EQ(weight->listed_rows(exec_context(source), "", nullptr).true_rows, expected);
        roaring::Roaring candidates;
        for (uint32_t row = seed % 3; row < 400; row += 3) {
            candidates.add(row);
        }
        EXPECT_EQ(weight->listed_rows(exec_context(source), "", &candidates).true_rows,
                  expected & candidates)
                << seed;
        // A few candidates are looked up row by row in each common word.
        roaring::Roaring few;
        for (uint32_t row = seed % 37; row < 400; row += 37) {
            few.add(row);
        }
        few |= roaring::Roaring::bitmapOf(2, 1, 399);
        EXPECT_EQ(weight->listed_rows(exec_context(source), "", &few).true_rows, expected & few)
                << seed;
        const roaring::Roaring none;
        EXPECT_TRUE(weight->listed_rows(exec_context(source), "", &none).true_rows.isEmpty());
    }
}

TEST(PhraseSetTest, SeeksLandOnTheFirstMatchAtOrAfterTheTarget) {
    auto source = random_source(7, 400);
    const auto phrases = test_phrases();
    const roaring::Roaring expected = expected_rows(source, phrases);
    auto weight = set_weight(phrases);
    for (uint32_t step : {1U, 5U, 17U, 60U}) {
        auto scorer = weight->scorer(exec_context(source));
        for (uint32_t target = scorer->doc() + 1; target < 400; target += step) {
            if (target <= scorer->doc()) {
                continue;
            }
            auto it = expected.begin();
            it.equalorlarger(target);
            const uint32_t want = it == expected.end() ? query_v2::TERMINATED : *it;
            ASSERT_EQ(scorer->seek(target), want) << step << " " << target;
            if (want == query_v2::TERMINATED) {
                break;
            }
        }
    }
}

// Many phrases, most holding their words on different rows: every pair of words, both ways.
TEST(PhraseSetTest, ManyPhrasesMatchTheRowsOfTheirPhrases) {
    std::vector<query_v2::PhraseSetPhrase> phrases;
    for (const auto& first : kWords) {
        for (const auto& second : kWords) {
            phrases.push_back({.clauses = clauses({first, second})});
        }
    }
    for (uint32_t seed = 1; seed <= 5; ++seed) {
        auto source = random_source(seed, 500);
        const roaring::Roaring expected = expected_rows(source, phrases);
        auto weight = set_weight(phrases);
        EXPECT_EQ(docs_of(weight->scorer(exec_context(source))), to_vector(expected)) << seed;
        EXPECT_EQ(weight->listed_rows(exec_context(source), "", nullptr).true_rows, expected)
                << seed;
    }
}

// A word in every row beside rare ones seeks to the rows of the rare words instead of listing
// all its documents, as an intersection would skip through it: once for its documents, and once
// for its positions at the rows checked.
TEST(PhraseSetTest, ACommonWordSeeksToTheRowsOfTheRareOnes) {
    auto source = std::make_shared<FakeIndexSource>();
    source->set_doc_count(1000);
    std::vector<FakeIndexSource::Posting> the;
    for (uint32_t doc = 0; doc < 1000; ++doc) {
        the.push_back({.doc = doc, .positions = {0, 3}});
    }
    source->add("the", std::move(the));
    source->add("zebra", std::vector<FakeIndexSource::Posting> {{.doc = 10, .positions = {1}},
                                                                {.doc = 500, .positions = {2}},
                                                                {.doc = 900, .positions = {4}}});
    source->add("yak", std::vector<FakeIndexSource::Posting> {{.doc = 20, .positions = {1}},
                                                              {.doc = 501, .positions = {5}}});
    const std::vector<query_v2::PhraseSetPhrase> phrases = {{.clauses = clauses({"the", "zebra"})},
                                                            {.clauses = clauses({"the", "yak"})}};
    const roaring::Roaring expected = expected_rows(source, phrases);
    EXPECT_EQ(expected, roaring::Roaring::bitmapOf(3, 10, 20, 900));
    source->opened.clear();
    source->collected.clear();
    auto weight = set_weight(phrases);
    EXPECT_EQ(listed(weight, source), to_vector(expected));
    std::map<std::string, size_t> opens;
    for (const auto& term : source->opened) {
        ++opens[term];
    }
    EXPECT_EQ(opens["the"], 2);
    EXPECT_EQ(opens["zebra"], 2);
    EXPECT_EQ(opens["yak"], 2);
    // The rare words are read whole; "the" is sought to their rows.
    EXPECT_EQ(source->collected, (std::vector<std::string> {"yak", "zebra"}));
}

// A set no row holds the words of matches nothing, as its phrases do.
TEST(PhraseSetTest, PhrasesOfAbsentWordsMatchNothing) {
    auto source = random_source(3, 200);
    const std::vector<query_v2::PhraseSetPhrase> phrases = {
            {.clauses = clauses({"hr", "absent"})}, {.clauses = clauses({"missing", "intern"})}};
    auto weight = set_weight(phrases);
    EXPECT_EQ(weight->scorer(exec_context(source))->doc(), query_v2::TERMINATED);
    EXPECT_TRUE(weight->listed_rows(exec_context(source), "", nullptr).true_rows.isEmpty());
    const roaring::Roaring few = roaring::Roaring::bitmapOf(2, 5, 150);
    EXPECT_TRUE(weight->listed_rows(exec_context(source), "", &few).true_rows.isEmpty());
}

// The NULL rows of the field are UNKNOWN where no phrase matches, as the OR of the phrase queries
// reports them, for the rows listed and for the scorer.
TEST(PhraseSetTest, NullRowsAreUnknownWhereNoPhraseMatches) {
    auto source = random_source(9, 300);
    const auto phrases = test_phrases();
    roaring::Roaring null_rows;
    for (uint32_t row = 0; row < 300; row += 7) {
        null_rows.add(row);
    }
    const FieldNulls nulls(null_rows);
    auto ctx = exec_context(source);
    ctx.null_resolver = &nulls;

    auto builder = query_v2::create_operator_boolean_query_builder(query_v2::OperatorType::OP_OR);
    const auto context = std::make_shared<IndexQueryContext>();
    for (const auto& phrase : phrases) {
        builder->add(phrase_query(context, phrase));
    }
    const auto expected =
            query_v2::collect_truth_set(builder->build()->weight(false)->scorer(ctx), &nulls);
    ASSERT_FALSE(expected.null_rows.isEmpty());

    auto weight = set_weight(phrases);
    const auto listed = weight->listed_rows(ctx, "", nullptr);
    EXPECT_EQ(listed.true_rows, expected.true_rows);
    EXPECT_EQ(listed.null_rows, expected.null_rows);
    // The scorer reports the field's NULL rows as a phrase scorer does; the ones it matches are
    // TRUE.
    const auto scored = query_v2::collect_truth_set(weight->scorer(ctx), &nulls);
    EXPECT_EQ(scored.true_rows, expected.true_rows);
    EXPECT_EQ(scored.null_rows - scored.true_rows, expected.null_rows);

    const roaring::Roaring few = roaring::Roaring::bitmapOf(4, 0, 7, 8, 299);
    const auto within = weight->listed_rows(ctx, "", &few);
    EXPECT_EQ(within.true_rows, expected.true_rows & few);
    EXPECT_EQ(within.null_rows, expected.null_rows & few);
}

// A source that batches its reads runs the phrase queries (see compiles_phrase_sets); the set
// refuses one rather than read it a document at a time. DORIS_CHECK aborts in debug builds and
// throws in release builds.
TEST(PhraseSetTest, RefusesASourceThatBatchesItsReads) {
    auto source = random_source(1, 50);
    source->batches = true;
    auto weight = set_weight(test_phrases());
#ifndef NDEBUG
    EXPECT_DEATH(static_cast<void>(weight->listed_rows(exec_context(source), "", nullptr)),
                 "batches_reads");
#else
    EXPECT_THROW(weight->listed_rows(exec_context(source), "", nullptr), Exception);
#endif
}

// The set opens each word once for its documents and once for its positions, where the phrases
// open their words once each.
TEST(PhraseSetTest, OpensEachWordAtMostTwice) {
    auto source = random_source(5, 300);
    const auto phrases = test_phrases();
    EXPECT_FALSE(listed(set_weight(phrases), source).empty());
    std::map<std::string, size_t> opens;
    for (const auto& term : source->opened) {
        ++opens[term];
    }
    for (const auto& [term, count] : opens) {
        EXPECT_LE(count, 2) << term;
    }
    // A word the segment lacks is only looked up in the dictionary, and the other words of its
    // phrase are not read for it.
    EXPECT_EQ(opens["absent"], 0);
}

// Asked about a few rows, the set seeks a word much more common than them to each of them, and
// still opens it at most twice: once for its documents and once for its positions.
TEST(PhraseSetTest, AFewCandidatesSeekACommonWord) {
    auto source = random_source(5, 300);
    const auto phrases = test_phrases();
    const roaring::Roaring expected = expected_rows(source, phrases);
    const roaring::Roaring few = roaring::Roaring::bitmapOf(4, 3, 7, 150, 299);
    std::map<std::string, uint64_t> rows;
    for (const auto& phrase : phrases) {
        for (const TermInfo& clause : phrase.clauses) {
            uint64_t count = 0;
            ASSERT_TRUE(source->doc_freq(clause.get_single_term(), &count).ok());
            rows[clause.get_single_term()] = count;
        }
    }
    source->opened.clear();
    source->collected.clear();
    EXPECT_EQ(set_weight(phrases)->listed_rows(exec_context(source), "", &few).true_rows,
              expected & few);
    std::map<std::string, size_t> opens;
    for (const auto& term : source->opened) {
        ++opens[term];
    }
    size_t common = 0;
    for (const auto& [term, count] : opens) {
        // More than twice as common as the rows asked about: sought, not read whole.
        if (rows[term] > few.cardinality() * 2) {
            ++common;
            EXPECT_EQ(std::ranges::count(source->collected, term), 0) << term;
        }
        EXPECT_LE(count, 2) << term;
    }
    EXPECT_GT(common, 0);
}

// A word sought on the rows its phrases may match reads no positions there: a later, more common
// word can still rule every row out, as "z" does here for both phrases.
TEST(PhraseSetTest, ARowRuledOutReadsNoPositions) {
    auto source = std::make_shared<FakeIndexSource>();
    source->set_doc_count(1000);
    const auto postings = [](uint32_t from, uint32_t to, uint32_t position) {
        std::vector<FakeIndexSource::Posting> list;
        for (uint32_t doc = from; doc < to; ++doc) {
            list.push_back({.doc = doc, .positions = {position}});
        }
        return list;
    };
    // "a" and "b" share 50 rows; "x" holds them and 300 more, so it is sought on them; the more
    // common "z" holds none of them.
    source->add("a", postings(0, 50, 0));
    source->add("b", postings(0, 50, 0));
    auto x = postings(0, 50, 1);
    for (auto& posting : postings(100, 400, 1)) {
        x.push_back(std::move(posting));
    }
    source->add("x", std::move(x));
    source->add("z", postings(500, 1000, 2));
    const std::vector<query_v2::PhraseSetPhrase> phrases = {{.clauses = clauses({"a", "x", "z"})},
                                                            {.clauses = clauses({"b", "x", "z"})}};
    EXPECT_TRUE(set_weight(phrases)
                        ->listed_rows(exec_context(source), "", nullptr)
                        .true_rows.isEmpty());
    EXPECT_EQ(source->positions_read, 0);
}

// Rows of hundreds of words hold the common words many times, more than a word reads at once:
// the phrases read further into them, sharing what one read, and match as their phrase queries.
TEST(PhraseSetTest, LongRowsMatchTheRowsOfTheirPhrases) {
    auto phrases = test_phrases();
    // Every order of three words, exact: phrases of the same words share their rows.
    std::vector<std::string> words = {"coordinator", "hr", "intern"};
    do {
        phrases.push_back({.clauses = clauses(words)});
    } while (std::ranges::next_permutation(words).found);
    phrases.push_back({.clauses = clauses({"hr", "intern"}), .slop = 1});
    for (uint32_t seed = 1; seed <= 10; ++seed) {
        auto source = random_source(seed, 120, 400);
        const roaring::Roaring expected = expected_rows(source, phrases);
        const auto weight = set_weight(phrases);
        EXPECT_EQ(to_vector(expected), listed(weight, source)) << seed;
        EXPECT_EQ(source->positions_reopened, 0) << seed;
        roaring::Roaring some;
        for (uint32_t row = seed % 3; row < 120; row += 3) {
            some.add(row);
        }
        EXPECT_EQ(weight->listed_rows(exec_context(source), "", &some).true_rows, expected & some)
                << seed;
    }
}

// An exact phrase that matches early in a row leaves the rest of a long position list unread,
// as its phrase query streams it, while the other phrases of the set share what was read.
TEST(PhraseSetTest, AnEarlyMatchLeavesALongPositionListUnread) {
    auto source = std::make_shared<FakeIndexSource>();
    source->set_doc_count(2);
    std::vector<uint32_t> anchors = {0};
    for (uint32_t position = 3; position < 100003; ++position) {
        anchors.push_back(position);
    }
    source->add("anchor", std::vector<FakeIndexSource::Posting> {{.doc = 0, .positions = anchors},
                                                                 {.doc = 1, .positions = {5}}});
    source->add("marker", std::vector<FakeIndexSource::Posting> {{.doc = 0, .positions = {1}},
                                                                 {.doc = 1, .positions = {1}}});
    source->add("tail", std::vector<FakeIndexSource::Posting> {{.doc = 0, .positions = {2}}});
    const std::vector<query_v2::PhraseSetPhrase> phrases = {
            {.clauses = clauses({"anchor", "marker"})}, {.clauses = clauses({"marker", "tail"})}};
    EXPECT_EQ(listed(set_weight(phrases), source), (std::vector<uint32_t> {0}));
    EXPECT_LT(source->positions_read, 100);
}

// Read through a scorer, as a reader that seeks it does, the set runs its phrase queries, which
// read only the rows sought, instead of listing every row of its words first.
TEST(PhraseSetTest, AScorerRunsThePhraseQueries) {
    auto source = random_source(5, 300);
    const auto phrases = test_phrases();
    const roaring::Roaring expected = expected_rows(source, phrases);
    source->opened.clear();
    EXPECT_EQ(docs_of(set_weight(phrases)->scorer(exec_context(source))), to_vector(expected));
    std::map<std::string, size_t> opens;
    for (const auto& term : source->opened) {
        ++opens[term];
    }
    // Each phrase opens its own words: "hr" is in five phrases, one of them repeating it.
    EXPECT_GE(opens["hr"], 4);
}

// Phrases keeping more rows at once than the set allows run as their phrase queries, each on
// the candidates the ones before left unmatched.
TEST(PhraseSetTest, TooManyRowsRunThePhraseQueries) {
    for (uint32_t seed = 1; seed <= 5; ++seed) {
        auto source = random_source(seed, 400);
        const auto phrases = test_phrases();
        const roaring::Roaring expected = expected_rows(source, phrases);
        EXPECT_EQ(query_v2::PhraseSetEngine::open(*source, phrases, nullptr, 1), nullptr);
        const auto weight = set_weight(phrases, /*max_row_bytes=*/1);
        EXPECT_EQ(listed(weight, source), to_vector(expected)) << seed;
        roaring::Roaring some;
        for (uint32_t row = seed % 3; row < 400; row += 3) {
            some.add(row);
        }
        EXPECT_EQ(listed(weight, source, &some), to_vector(expected & some)) << seed;
    }
}

// The set estimates what its phrase queries cost together: the costs their scorers report.
TEST(PhraseSetTest, EstimatesWhatItsPhraseQueriesCost) {
    for (uint32_t seed = 1; seed <= 5; ++seed) {
        auto source = random_source(seed, 300);
        const auto phrases = test_phrases();
        const auto context = std::make_shared<IndexQueryContext>();
        uint64_t cost = 0;
        for (const auto& phrase : phrases) {
            cost += phrase_query(context, phrase)
                            ->weight(false)
                            ->scorer(exec_context(source))
                            ->cost();
        }
        EXPECT_EQ(set_weight(phrases)->estimated_cost(exec_context(source), ""), cost) << seed;
    }
}

// Each row's positions of a word are opened once and in order, as CLucene requires.
TEST(PhraseSetTest, OpensEachRowsPositionsOnceInOrder) {
    for (uint32_t seed = 1; seed <= 10; ++seed) {
        auto source = random_source(seed, 400);
        const auto weight = set_weight(test_phrases());
        EXPECT_EQ(listed(weight, source), to_vector(expected_rows(source, test_phrases()))) << seed;
        EXPECT_EQ(source->positions_reopened, 0) << seed;
    }
}

} // namespace doris::segment_v2
