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

#include <algorithm>
#include <functional>
#include <limits>
#include <numeric>
#include <span>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "common/check.h"
#include "common/exception.h"
#include "storage/index/inverted/common/string_helper.h"
#include "storage/index/inverted/query/engine/null_bitmap_fetcher.h"
#include "storage/index/inverted/query/engine/nullable_scorer.h"
#include "storage/index/inverted/query/exec/roaring_docid_sink.h"

namespace doris::segment_v2::inverted_index::query_v2 {

namespace {

// A word this many times more common than the rows its phrases may still match on seeks to each
// of them instead of listing all its documents: listing a block of documents costs less than
// seeking into it, so a word about as common as those rows lists them.
constexpr uint64_t kSeekFactor = 2;

} // namespace

// The words of a set's phrases while the engine opens them, and the rows each phrase may still
// match on.
struct PhraseSetEngine::Plan {
    // The distinct words, the engine word of each clause, and the phrases holding each word.
    std::vector<std::string_view> words;
    std::vector<std::vector<size_t>> clause_words;
    std::vector<std::vector<size_t>> word_phrases;
    // Each word's postings with positions, opened once and read at the rows checked; null when
    // the segment lacks the word.
    std::vector<SegmentPostingsPtr> postings;
    std::vector<uint64_t> doc_counts;
    std::vector<uint64_t> costs;
    // A phrase is alive while some row may hold every word of it. Its rows are those holding
    // every word of it read so far: unset before its first word.
    std::vector<bool> alive;
    std::vector<std::optional<roaring::Roaring>> rows;

    explicit Plan(const std::vector<PhraseSetPhrase>& phrases)
            : clause_words(phrases.size()), alive(phrases.size()), rows(phrases.size()) {
        std::unordered_map<std::string_view, size_t> index;
        for (size_t p = 0; p < phrases.size(); ++p) {
            for (const TermInfo& clause : phrases[p].clauses) {
                const auto [it, added] = index.try_emplace(clause.get_single_term(), words.size());
                if (added) {
                    words.push_back(it->first);
                    word_phrases.emplace_back();
                }
                const size_t w = it->second;
                clause_words[p].push_back(w);
                if (word_phrases[w].empty() || word_phrases[w].back() != p) {
                    word_phrases[w].push_back(p);
                }
            }
        }
    }

    // Opens each word once; its document count orders the reads. A phrase with a word the
    // segment lacks matches no row, as its phrase query.
    void open(index_query::IndexSource& source) {
        postings.resize(words.size());
        doc_counts.assign(words.size(), 0);
        costs.assign(words.size(), 0);
        for (size_t w = 0; w < words.size(); ++w) {
            std::unique_ptr<index_query::PostingsCursor> cursor;
            THROW_IF_ERROR(
                    source.open_term(words[w], /*positions=*/true, /*scoring=*/false, &cursor));
            if (cursor != nullptr) {
                postings[w] = make_segment_postings(std::move(cursor), /*scoring=*/false, nullptr);
                doc_counts[w] = postings[w]->size_hint();
                costs[w] = postings[w]->cost();
            }
        }
        for (size_t p = 0; p < clause_words.size(); ++p) {
            alive[p] = std::ranges::none_of(clause_words[p],
                                            [&](size_t w) { return doc_counts[w] == 0; });
        }
    }

    bool wanted(size_t w) const {
        return std::ranges::any_of(word_phrases[w],
                                   [&](size_t p) { return static_cast<bool>(alive[p]); });
    }

    // The rows the word's phrases may still match on, or none when one of them starts with it
    // and is not asked about some rows: every row of `within`, or every row.
    std::optional<roaring::Roaring> needed(size_t w, const roaring::Roaring* within) const {
        roaring::Roaring rows_needed;
        for (const size_t p : word_phrases[w]) {
            if (!alive[p]) {
                continue;
            }
            if (rows[p].has_value()) {
                rows_needed |= *rows[p];
            } else if (within != nullptr) {
                rows_needed |= *within;
            } else {
                return std::nullopt;
            }
        }
        return rows_needed;
    }

    // Narrows the word's phrases to the rows holding it.
    void narrow(size_t w, const roaring::Roaring& docs, const roaring::Roaring* within) {
        for (const size_t p : word_phrases[w]) {
            if (!alive[p]) {
                continue;
            }
            if (rows[p].has_value()) {
                *rows[p] &= docs;
            } else {
                rows[p] = within != nullptr ? docs & *within : docs;
            }
            alive[p] = !rows[p]->isEmpty();
        }
    }
};

std::unique_ptr<PhraseSetEngine> PhraseSetEngine::open(index_query::IndexSource& source,
                                                       const std::vector<PhraseSetPhrase>& phrases,
                                                       const roaring::Roaring* within) {
    std::unique_ptr<PhraseSetEngine> engine(new PhraseSetEngine());
    if (within != nullptr && within->isEmpty()) {
        return engine;
    }
    Plan plan(phrases);
    plan.open(source);
    engine->read_words(source, plan, within);
    engine->add_phrases(phrases, plan);
    engine->start();
    return engine;
}

// The words are read from the rarest up, for their documents only. A word much more common than
// the rows its phrases may still match on seeks to each of them; any other lists all its
// documents. Every word keeps its postings to read positions from on the rows checked, so no
// position is read on a row a later word rules out.
void PhraseSetEngine::read_words(index_query::IndexSource& source, Plan& plan,
                                 const roaring::Roaring* within) {
    std::vector<size_t> order(plan.words.size());
    std::iota(order.begin(), order.end(), 0);
    std::ranges::stable_sort(order, {}, [&](size_t w) { return plan.doc_counts[w]; });
    _words.resize(plan.words.size());
    for (const size_t w : order) {
        if (!plan.wanted(w)) {
            continue;
        }
        const std::optional<roaring::Roaring> needed = plan.needed(w, within);
        roaring::Roaring docs;
        if (needed.has_value() && needed->cardinality() * kSeekFactor < plan.doc_counts[w]) {
            seek_docs(source, plan.words[w], *needed, &docs);
        } else {
            const std::string term(plan.words[w]);
            index_query::RoaringDocIdSink sink(docs);
            THROW_IF_ERROR(source.collect_terms(std::span(&term, 1), sink));
        }
        _words[w].postings = std::move(plan.postings[w]);
        plan.narrow(w, docs, within);
    }
    plan.postings.clear();
}

void PhraseSetEngine::seek_docs(index_query::IndexSource& source, std::string_view word,
                                const roaring::Roaring& needed, roaring::Roaring* docs) {
    std::unique_ptr<index_query::PostingsCursor> cursor;
    THROW_IF_ERROR(source.open_term(word, /*positions=*/false, /*scoring=*/false, &cursor));
    if (cursor == nullptr) {
        return;
    }
    auto postings = make_segment_postings(std::move(cursor), /*scoring=*/false, nullptr);
    std::vector<uint32_t> held;
    for (const uint32_t row : needed) {
        uint32_t doc = postings->doc();
        if (doc < row) {
            doc = postings->seek(row);
        }
        if (doc == TERMINATED) {
            break;
        }
        if (doc == row) {
            held.push_back(row);
        }
    }
    docs->addMany(held.size(), held.data());
}

// Each phrase some row holds every word of checks positions as its phrase query would, its
// clauses reading the engine's words.
void PhraseSetEngine::add_phrases(const std::vector<PhraseSetPhrase>& phrases, Plan& plan) {
    roaring::Roaring candidates;
    for (size_t p = 0; p < phrases.size(); ++p) {
        if (!plan.alive[p]) {
            continue;
        }
        Phrase& phrase = _phrases.emplace_back();
        std::vector<size_t> clause_terms;
        std::vector<uint32_t> offsets;
        std::vector<uint64_t> clause_costs;
        for (size_t c = 0; c < plan.clause_words[p].size(); ++c) {
            const size_t w = plan.clause_words[p][c];
            const auto local = std::ranges::find(phrase.words, w);
            clause_terms.push_back(static_cast<size_t>(local - phrase.words.begin()));
            if (local == phrase.words.end()) {
                phrase.words.push_back(w);
            }
            offsets.push_back(static_cast<uint32_t>(phrases[p].clauses[c].position));
            clause_costs.push_back(plan.costs[w]);
        }
        phrase.verifier.emplace(std::move(clause_terms), offsets, clause_costs, phrases[p].slop,
                                phrases[p].ordered);
        phrase.rows = std::move(*plan.rows[p]);
        candidates |= phrase.rows;
    }
    _candidate_count = candidates.cardinality();
}

// Drops the words of the phrases left out, which are not read again, and queues the phrases by
// their first row.
void PhraseSetEngine::start() {
    std::vector<bool> used(_words.size(), false);
    for (const Phrase& phrase : _phrases) {
        for (const size_t w : phrase.words) {
            used[w] = true;
        }
    }
    for (size_t w = 0; w < _words.size(); ++w) {
        if (!used[w]) {
            _words[w] = Word();
        }
    }
    for (uint32_t p = 0; p < _phrases.size(); ++p) {
        Phrase& phrase = _phrases[p];
        phrase.next.emplace(phrase.rows.begin());
        _queue.emplace_back(phrase.rows.minimum(), p);
    }
    std::ranges::make_heap(_queue, std::greater<> {});
}

PhraseSetEngine::~PhraseSetEngine() = default;

uint32_t PhraseSetEngine::Phrase::advance_to(uint32_t target) {
    auto& it = *next;
    const auto end = rows.end();
    // The rows asked about are close together, so stepping is cheaper than a seek, which looks
    // up the maximum of the container it lands in.
    for (int step = 0; step < 8 && it != end && *it < target; ++step) {
        ++it;
    }
    if (it != end && *it < target) {
        it.equalorlarger(target);
    }
    return it == end ? TERMINATED : *it;
}

Status PhraseSetEngine::load(size_t word, uint32_t row, index_query::PhrasePositionSpan* span) {
    Word& w = _words[word];
    if (w.loaded_row != row) {
        if (w.postings->doc() < row) {
            w.postings->seek(row);
        }
        DCHECK_EQ(w.postings->doc(), row);
        w.positions.clear();
        w.postings->append_positions_with_offset(0, w.positions);
        w.loaded_row = row;
    }
    *span = {w.positions.data(), w.positions.data() + w.positions.size()};
    return Status::OK();
}

bool PhraseSetEngine::verify(Phrase& phrase, uint32_t row) {
    float frequency = 0.0F;
    THROW_IF_ERROR(phrase.verifier->verify(
            [this, &phrase, row](size_t term, index_query::PhrasePositionSpan* span) {
                return load(phrase.words[term], row, span);
            },
            /*collect_frequency=*/false, &frequency));
    return frequency > 0.0F;
}

void PhraseSetEngine::skip_to(uint32_t target) {
    while (!_queue.empty() && _queue.front().first < target) {
        std::ranges::pop_heap(_queue, std::greater<> {});
        auto& [row, phrase] = _queue.back();
        row = _phrases[phrase].advance_to(target);
        if (row == TERMINATED) {
            _queue.pop_back();
        } else {
            std::ranges::push_heap(_queue, std::greater<> {});
        }
    }
}

uint32_t PhraseSetEngine::next_match(uint32_t target) {
    skip_to(target);
    while (!_queue.empty()) {
        // The phrases holding all their words at the next row, checked in the order written,
        // then moved past it.
        const uint32_t row = _queue.front().first;
        _at_row.clear();
        while (!_queue.empty() && _queue.front().first == row) {
            std::ranges::pop_heap(_queue, std::greater<> {});
            _at_row.push_back(_queue.back().second);
            _queue.pop_back();
        }
        std::ranges::sort(_at_row);
        bool matched = false;
        for (const uint32_t p : _at_row) {
            matched = matched || verify(_phrases[p], row);
            const uint32_t next = _phrases[p].advance_to(row + 1);
            if (next != TERMINATED) {
                _queue.emplace_back(next, p);
                std::ranges::push_heap(_queue, std::greater<> {});
            }
        }
        if (matched) {
            return row;
        }
    }
    return TERMINATED;
}

void PhraseSetEngine::match_rows(roaring::Roaring* out) {
    std::vector<uint32_t> matched;
    for (uint32_t row = next_match(0); row != TERMINATED; row = next_match(row + 1)) {
        matched.push_back(row);
    }
    out->addMany(matched.size(), matched.data());
}

namespace {

// The unscored OR of a set's phrases over one engine.
class PhraseSetScorer final : public Scorer {
public:
    explicit PhraseSetScorer(std::unique_ptr<PhraseSetEngine> engine)
            : _engine(std::move(engine)), _doc(_engine->next_match(0)) {}

    uint32_t advance() override {
        if (_doc != TERMINATED) {
            _doc = _engine->next_match(_doc + 1);
        }
        return _doc;
    }
    uint32_t seek(uint32_t target) override {
        if (target > _doc) {
            _doc = _engine->next_match(target);
        }
        return _doc;
    }
    uint32_t doc() const override { return _doc; }
    uint32_t size_hint() const override {
        return static_cast<uint32_t>(_engine->candidate_count());
    }
    // Checking positions costs like a phrase does (PhraseScorer::cost): ten per row and word, for
    // the two words every phrase of a set has at least.
    uint64_t cost() const override {
        return static_cast<uint64_t>(size_hint()) * kPositionCostPerWord * kMinWordsPerPhrase;
    }
    uint32_t norm() const override { return 1; }
    float score() override { return 1.0F; }

private:
    static constexpr uint64_t kPositionCostPerWord = 10;
    static constexpr uint64_t kMinWordsPerPhrase = 2;

    std::unique_ptr<PhraseSetEngine> _engine;
    uint32_t _doc = TERMINATED;
};

class PhraseSetWeight final : public Weight {
public:
    PhraseSetWeight(std::wstring field, std::shared_ptr<const std::vector<PhraseSetPhrase>> phrases)
            : _field(std::move(field)), _phrases(std::move(phrases)) {}

    ScorerPtr scorer(const QueryExecutionContext& ctx, const std::string& binding_key) override {
        auto source = _source(ctx, binding_key);
        auto engine = PhraseSetEngine::open(*source, *_phrases);
        return make_nullable_scorer(std::make_shared<PhraseSetScorer>(std::move(engine)),
                                    logical_field_or_fallback(ctx, binding_key, _field),
                                    ctx.null_resolver);
    }

    bool lists_rows(const QueryExecutionContext& ctx,
                    const std::string& binding_key) const override {
        return lookup_source(_field, ctx, binding_key) != nullptr;
    }

    // A phrase matches only rows holding its rarest word, and the set the rows of any phrase:
    // the sum over the phrases of their rarest word's documents, from the dictionary.
    std::optional<uint64_t> listed_rows_bound(const QueryExecutionContext& ctx,
                                              const std::string& binding_key) const override {
        auto source = _source(ctx, binding_key);
        std::unordered_map<std::string_view, uint64_t> docs_of;
        uint64_t bound = 0;
        for (const PhraseSetPhrase& phrase : *_phrases) {
            uint64_t rarest = std::numeric_limits<uint64_t>::max();
            for (const TermInfo& clause : phrase.clauses) {
                const std::string& word = clause.get_single_term();
                auto [it, added] = docs_of.try_emplace(word, 0);
                if (added) {
                    THROW_IF_ERROR(source->doc_freq(word, &it->second));
                }
                rarest = std::min(rarest, it->second);
            }
            bound += rarest;
        }
        return bound;
    }

    // The rows any phrase matches among `candidates`, and the field's NULL rows among them,
    // as the phrase queries report them.
    index_query::TruthSet listed_rows(const QueryExecutionContext& ctx,
                                      const std::string& binding_key,
                                      const roaring::Roaring* candidates) override {
        auto source = _source(ctx, binding_key);
        index_query::TruthSet result;
        // Opened within the candidates, the engine's own candidates are among them.
        auto engine = PhraseSetEngine::open(*source, *_phrases, candidates);
        engine->match_rows(&result.true_rows);
        auto nulls = FieldNullBitmapFetcher::fetch(
                ctx.null_resolver, logical_field_or_fallback(ctx, binding_key, _field));
        if (nulls != nullptr) {
            result.null_rows = candidates == nullptr ? *nulls : *nulls & *candidates;
            result.null_rows -= result.true_rows;
        }
        return result;
    }

private:
    // The set reads a source one document at a time (see compiles_phrase_sets).
    index_query::IndexSourcePtr _source(const QueryExecutionContext& ctx,
                                        const std::string& binding_key) const {
        auto source = lookup_source(_field, ctx, binding_key);
        if (!source) {
            throw Exception(ErrorCode::NOT_FOUND, "Reader not found for field '{}'",
                            StringHelper::to_string(_field));
        }
        DORIS_CHECK(!source->batches_reads());
        return source;
    }

    std::wstring _field;
    std::shared_ptr<const std::vector<PhraseSetPhrase>> _phrases;
};

} // namespace

WeightPtr PhraseSetQuery::weight(bool enable_scoring) {
    DORIS_CHECK(!enable_scoring);
    return std::make_shared<PhraseSetWeight>(_field, _phrases);
}

} // namespace doris::segment_v2::inverted_index::query_v2
