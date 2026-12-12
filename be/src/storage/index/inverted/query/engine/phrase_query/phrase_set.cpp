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
#include <map>
#include <numeric>
#include <span>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "common/check.h"
#include "common/exception.h"
#include "common/logging.h"
#include "storage/index/inverted/common/string_helper.h"
#include "storage/index/inverted/query/engine/buffered_union_scorer.h"
#include "storage/index/inverted/query/engine/complete_null_bitmap.h"
#include "storage/index/inverted/query/engine/null_bitmap_fetcher.h"
#include "storage/index/inverted/query/engine/phrase_query/phrase_scorer.h"
#include "storage/index/inverted/query/exec/roaring_docid_sink.h"

namespace doris::segment_v2::inverted_index::query_v2 {

namespace {

// A word this many times more common than the rows its phrases may still match on seeks to each
// of them instead of listing all its documents: listing a block of documents costs less than
// seeking into it, so a word about as common as those rows lists them.
constexpr uint64_t kSeekFactor = 2;

// The positions a word reads first at a row checked, and the fewest it reads more at a time:
// enough for most rows of a short field in one read.
constexpr size_t kFirstPositions = 16;

// The most words a set reads positions of at once, each through its own cursor holding input and
// decode buffers of some 16 KB.
constexpr size_t kMaxWords = 1024;

} // namespace

// The words of a set's phrases while the engine opens them, and the rows each group of phrases
// of the same words may still match on.
struct PhraseSetEngine::Plan {
    // The distinct words, the engine word of each clause, and the group of each phrase.
    std::vector<std::string_view> words;
    std::vector<std::vector<size_t>> clause_words;
    std::vector<size_t> phrase_group;
    // The distinct words of each group, and the groups holding each word.
    std::vector<std::vector<size_t>> group_words;
    std::vector<std::vector<size_t>> word_groups;
    // The documents holding each word, from the dictionary.
    std::vector<uint64_t> doc_counts;
    // A group is alive while some row may hold every word of it. Its rows are those holding
    // every word of it read so far: unset before its first word.
    std::vector<bool> alive;
    std::vector<std::optional<roaring::Roaring>> rows;

    explicit Plan(const std::vector<PhraseSetPhrase>& phrases)
            : clause_words(phrases.size()), phrase_group(phrases.size()) {
        std::unordered_map<std::string_view, size_t> index;
        std::map<std::vector<size_t>, size_t> groups;
        for (size_t p = 0; p < phrases.size(); ++p) {
            for (const TermInfo& clause : phrases[p].clauses) {
                const auto [it, added] = index.try_emplace(clause.get_single_term(), words.size());
                if (added) {
                    words.push_back(it->first);
                    word_groups.emplace_back();
                }
                clause_words[p].push_back(it->second);
            }
            std::vector<size_t> distinct = clause_words[p];
            std::ranges::sort(distinct);
            distinct.erase(std::ranges::unique(distinct).begin(), distinct.end());
            const auto [group, added] = groups.try_emplace(std::move(distinct), group_words.size());
            if (added) {
                for (const size_t w : group->first) {
                    word_groups[w].push_back(group->second);
                }
                group_words.push_back(group->first);
            }
            phrase_group[p] = group->second;
        }
        alive.resize(group_words.size());
        rows.resize(group_words.size());
    }

    // Looks each word up; its document count orders the reads. A phrase with a word the
    // segment lacks matches no row, as its phrase query.
    void look_up(index_query::IndexSource& source) {
        doc_counts.assign(words.size(), 0);
        for (size_t w = 0; w < words.size(); ++w) {
            THROW_IF_ERROR(source.doc_freq(words[w], &doc_counts[w]));
        }
        for (size_t g = 0; g < group_words.size(); ++g) {
            alive[g] = std::ranges::none_of(group_words[g],
                                            [&](size_t w) { return doc_counts[w] == 0; });
        }
    }

    // At most what the rows of the groups take. The words are read from the rarest up, so a
    // group never holds more rows than its rarest word's documents among `within`; a roaring
    // bitmap takes two bytes a row, or a bit a row of the segment once dense.
    size_t row_bytes_bound(const roaring::Roaring* within, uint32_t segment_rows) const {
        const uint64_t dense = segment_rows / 8 + 8192;
        const uint64_t asked = within != nullptr ? within->cardinality() : segment_rows;
        uint64_t bytes = 0;
        for (size_t g = 0; g < group_words.size(); ++g) {
            if (!alive[g]) {
                continue;
            }
            uint64_t rarest = asked;
            for (const size_t w : group_words[g]) {
                rarest = std::min(rarest, doc_counts[w]);
            }
            bytes += std::min(rarest * 2, dense);
        }
        return bytes;
    }

    // The words of the groups that may match, each read through a cursor of its own at once.
    size_t live_words() const {
        std::vector<bool> live(words.size(), false);
        for (size_t g = 0; g < group_words.size(); ++g) {
            if (alive[g]) {
                for (const size_t w : group_words[g]) {
                    live[w] = true;
                }
            }
        }
        return std::ranges::count(live, true);
    }

    bool wanted(size_t w) const {
        return std::ranges::any_of(word_groups[w],
                                   [&](size_t g) { return static_cast<bool>(alive[g]); });
    }

    // The rows the word's groups may still match on, in `buffer` or `within`, or none when one
    // of them starts with it and is not asked about some rows. A group starting with it may
    // match on every row of `within`, which holds the rows of the others.
    const roaring::Roaring* needed(size_t w, const roaring::Roaring* within,
                                   roaring::Roaring* buffer) const {
        *buffer = roaring::Roaring();
        for (const size_t g : word_groups[w]) {
            if (!alive[g]) {
                continue;
            }
            if (!rows[g].has_value()) {
                return within;
            }
            *buffer |= *rows[g];
        }
        return buffer;
    }

    // Narrows the word's groups to the rows holding it.
    void narrow(size_t w, const roaring::Roaring& docs, const roaring::Roaring* within) {
        for (const size_t g : word_groups[w]) {
            if (!alive[g]) {
                continue;
            }
            if (rows[g].has_value()) {
                *rows[g] &= docs;
            } else {
                rows[g] = within != nullptr ? docs & *within : docs;
            }
            alive[g] = !rows[g]->isEmpty();
        }
    }
};

std::unique_ptr<PhraseSetEngine> PhraseSetEngine::open(index_query::IndexSource& source,
                                                       const std::vector<PhraseSetPhrase>& phrases,
                                                       const roaring::Roaring* within,
                                                       size_t max_row_bytes) {
    std::unique_ptr<PhraseSetEngine> engine(new PhraseSetEngine());
    if (within != nullptr && within->isEmpty()) {
        return engine;
    }
    Plan plan(phrases);
    plan.look_up(source);
    if (plan.row_bytes_bound(within, source.doc_count()) > max_row_bytes ||
        plan.live_words() > kMaxWords) {
        return nullptr;
    }
    engine->read_words(source, plan, within);
    engine->add_phrases(phrases, plan);
    engine->start(source, plan);
    return engine;
}

// The words are read from the rarest up, for their documents only. A word much more common than
// the rows its phrases may still match on seeks to each of them; any other lists all its
// documents. Positions are read later, on the rows checked only, so no position is read on a
// row a later word rules out.
void PhraseSetEngine::read_words(index_query::IndexSource& source, Plan& plan,
                                 const roaring::Roaring* within) {
    std::vector<size_t> order(plan.words.size());
    std::iota(order.begin(), order.end(), 0);
    std::ranges::stable_sort(order, {}, [&](size_t w) { return plan.doc_counts[w]; });
    roaring::Roaring buffer;
    for (const size_t w : order) {
        if (!plan.wanted(w)) {
            continue;
        }
        const roaring::Roaring* needed = plan.needed(w, within, &buffer);
        roaring::Roaring docs;
        if (needed != nullptr && needed->cardinality() * kSeekFactor < plan.doc_counts[w]) {
            seek_docs(source, plan.words[w], *needed, &docs);
        } else {
            const std::string term(plan.words[w]);
            index_query::RoaringDocIdSink sink(docs);
            THROW_IF_ERROR(source.collect_terms(std::span(&term, 1), sink));
        }
        plan.narrow(w, docs, within);
    }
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
// clauses reading the engine's words; the phrases of the same words share their rows.
void PhraseSetEngine::add_phrases(const std::vector<PhraseSetPhrase>& phrases, Plan& plan) {
    std::vector<std::optional<uint32_t>> engine_group(plan.group_words.size());
    for (size_t p = 0; p < phrases.size(); ++p) {
        const size_t g = plan.phrase_group[p];
        if (!plan.alive[g]) {
            continue;
        }
        if (!engine_group[g].has_value()) {
            engine_group[g] = static_cast<uint32_t>(_groups.size());
            Group& group = _groups.emplace_back();
            group.rows = std::move(*plan.rows[g]);
        }
        _groups[*engine_group[g]].phrases.push_back(static_cast<uint32_t>(_phrases.size()));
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
            clause_costs.push_back(plan.doc_counts[w]);
        }
        phrase.verifier.emplace(std::move(clause_terms), offsets, clause_costs, phrases[p].slop,
                                phrases[p].ordered);
        if (phrase.verifier->can_stream()) {
            phrase.verifier->validate_stream(phrase.words.size());
        }
    }
}

// Opens the positions of the words of the phrases kept, and queues the groups by their first
// row.
void PhraseSetEngine::start(index_query::IndexSource& source, const Plan& plan) {
    _words.resize(plan.words.size());
    for (const Phrase& phrase : _phrases) {
        for (const size_t w : phrase.words) {
            if (_words[w].postings != nullptr) {
                continue;
            }
            std::unique_ptr<index_query::PostingsCursor> cursor;
            THROW_IF_ERROR(source.open_term(plan.words[w], /*positions=*/true, /*scoring=*/false,
                                            &cursor));
            // A row holds the word.
            DORIS_CHECK(cursor != nullptr);
            _words[w].postings =
                    make_segment_postings(std::move(cursor), /*scoring=*/false, nullptr);
        }
    }
    for (uint32_t g = 0; g < _groups.size(); ++g) {
        Group& group = _groups[g];
        group.next.emplace(group.rows.begin());
        _queue.emplace_back(group.rows.minimum(), g);
    }
    std::ranges::make_heap(_queue, std::greater<> {});
}

PhraseSetEngine::~PhraseSetEngine() = default;

uint32_t PhraseSetEngine::Group::advance_to(uint32_t target) {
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

// The positions of the row left unread are skipped, not decoded.
Status PhraseSetEngine::Word::open_row(uint32_t row) {
    if (rest != nullptr) {
        RETURN_IF_ERROR(rest->finish_doc());
        rest = nullptr;
    }
    if (postings->doc() < row) {
        postings->seek(row);
    }
    DCHECK_EQ(postings->doc(), row);
    positions.resize(kFirstPositions);
    size_t count = 0;
    RETURN_IF_ERROR(postings->cursor().open_position_stream(
            static_cast<uint32_t>(postings->doc_set().ordinal()), std::span(positions), &count,
            &rest));
    positions.resize(count);
    loaded_row = row;
    // Fewer positions than asked for are all the row has.
    if (rest != nullptr && count < kFirstPositions) {
        RETURN_IF_ERROR(rest->finish_doc());
        rest = nullptr;
    }
    return Status::OK();
}

Status PhraseSetEngine::Word::read_more() {
    DCHECK(rest != nullptr);
    const size_t read = positions.size();
    const size_t wanted = std::max(read, kFirstPositions);
    positions.resize(read + wanted);
    size_t count = 0;
    RETURN_IF_ERROR(rest->next_positions(std::span(positions).subspan(read), &count));
    positions.resize(read + count);
    if (count < wanted) {
        RETURN_IF_ERROR(rest->finish_doc());
        rest = nullptr;
    }
    return Status::OK();
}

Status PhraseSetEngine::Word::read_all() {
    if (rest != nullptr) {
        // Draining the row finishes it.
        RETURN_IF_ERROR(rest->append_remaining_positions(0, positions));
        rest = nullptr;
    }
    return Status::OK();
}

Status PhraseSetEngine::WordStream::advance_to(uint32_t target) {
    _open();
    while (true) {
        const std::vector<uint32_t>& positions = _word->positions;
        _next = static_cast<size_t>(
                std::lower_bound(positions.begin() + static_cast<ptrdiff_t>(_next), positions.end(),
                                 target) -
                positions.begin());
        if (_next < positions.size() || _word->rest == nullptr) {
            return Status::OK();
        }
        RETURN_IF_ERROR(_word->read_more());
    }
}

Status PhraseSetEngine::load(size_t word, uint32_t row, index_query::PhrasePositionSpan* span) {
    Word& w = _words[word];
    if (w.loaded_row != row) {
        RETURN_IF_ERROR(w.open_row(row));
    }
    RETURN_IF_ERROR(w.read_all());
    *span = {w.positions.data(), w.positions.data() + w.positions.size()};
    return Status::OK();
}

// An exact phrase of distinct words streams their positions, as its phrase query does; any
// other reads them all.
bool PhraseSetEngine::verify(Phrase& phrase, uint32_t row) {
    if (phrase.verifier->can_stream()) {
        _streams.clear();
        for (const size_t w : phrase.words) {
            _streams.emplace_back(&_words[w], row);
        }
        bool matched = false;
        THROW_IF_ERROR(phrase.verifier->verify_stream(std::span(_streams), &matched));
        return matched;
    }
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
        auto& [row, group] = _queue.back();
        row = _groups[group].advance_to(target);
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
        // The phrases of the groups holding all their words at the next row, checked in the
        // order written until one matches; then the groups move past it.
        const uint32_t row = _queue.front().first;
        _groups_at_row.clear();
        _at_row.clear();
        while (!_queue.empty() && _queue.front().first == row) {
            std::ranges::pop_heap(_queue, std::greater<> {});
            const uint32_t g = _queue.back().second;
            _queue.pop_back();
            _groups_at_row.push_back(g);
            _at_row.insert(_at_row.end(), _groups[g].phrases.begin(), _groups[g].phrases.end());
        }
        std::ranges::sort(_at_row);
        const bool matched =
                std::ranges::any_of(_at_row, [&](uint32_t p) { return verify(_phrases[p], row); });
        for (const uint32_t g : _groups_at_row) {
            const uint32_t next = _groups[g].advance_to(row + 1);
            if (next != TERMINATED) {
                _queue.emplace_back(next, g);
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

class PhraseSetWeight final : public Weight {
public:
    PhraseSetWeight(std::wstring field, std::shared_ptr<const std::vector<PhraseSetPhrase>> phrases,
                    std::vector<WeightPtr> each_phrase, size_t max_row_bytes)
            : _field(std::move(field)),
              _phrases(std::move(phrases)),
              _each_phrase(std::move(each_phrase)),
              _max_row_bytes(max_row_bytes) {
        DORIS_CHECK_EQ(_each_phrase.size(), _phrases->size());
    }

    // A reader of the scorer seeks it, which the phrase queries answer reading only the rows
    // sought; the set would list every row first.
    ScorerPtr scorer(const QueryExecutionContext& ctx, const std::string& binding_key) override {
        std::vector<ScorerPtr> scorers;
        for (const WeightPtr& phrase : _each_phrase) {
            if (auto scorer = phrase->scorer(ctx, binding_key); scorer != nullptr) {
                scorers.push_back(std::move(scorer));
            }
        }
        if (scorers.empty()) {
            return std::make_shared<EmptyScorer>();
        }
        if (scorers.size() == 1) {
            return std::move(scorers.front());
        }
        return buffered_union_scorer_build(std::move(scorers),
                                           std::make_shared<DoNothingCombiner>(),
                                           ctx.segment_num_rows, ctx.null_resolver);
    }

    bool lists_rows(const QueryExecutionContext& ctx,
                    const std::string& binding_key) const override {
        return lookup_source(_field, ctx, binding_key) != nullptr;
    }

    // What the phrase queries cost together (the union of PhraseScorer::cost), as a reader
    // choosing which clause leads would have read them: from the dictionary.
    std::optional<uint64_t> estimated_cost(const QueryExecutionContext& ctx,
                                           const std::string& binding_key) const override {
        auto source = _source(ctx, binding_key);
        std::unordered_map<std::string_view, uint64_t> docs_of;
        uint64_t cost = 0;
        std::vector<uint32_t> sizes;
        for (const PhraseSetPhrase& phrase : *_phrases) {
            sizes.clear();
            for (const TermInfo& clause : phrase.clauses) {
                const std::string& word = clause.get_single_term();
                auto [it, added] = docs_of.try_emplace(word, 0);
                if (added) {
                    THROW_IF_ERROR(source->doc_freq(word, &it->second));
                }
                sizes.push_back(static_cast<uint32_t>(
                        std::min<uint64_t>(it->second, ctx.segment_num_rows)));
            }
            cost += phrase_cost(sizes, ctx.segment_num_rows);
        }
        return cost;
    }

    bool is_disjunction() const override { return true; }

    // The rows any phrase matches among `candidates`, and the field's NULL rows among them,
    // as the phrase queries report them.
    index_query::TruthSet listed_rows(const QueryExecutionContext& ctx,
                                      const std::string& binding_key,
                                      const roaring::Roaring* candidates) override {
        auto source = _source(ctx, binding_key);
        // Opened within the candidates, the engine's own candidates are among them.
        auto engine = PhraseSetEngine::open(*source, *_phrases, candidates, _max_row_bytes);
        if (engine == nullptr) {
            VLOG_DEBUG << "search: a set of " << _phrases->size()
                       << " phrases would keep too many rows and runs its phrase queries";
            return _each_phrase_rows(ctx, binding_key, candidates);
        }
        index_query::TruthSet result;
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

    // The rows of the phrase queries, each read on the candidates no phrase before matched.
    index_query::TruthSet _each_phrase_rows(const QueryExecutionContext& ctx,
                                            const std::string& binding_key,
                                            const roaring::Roaring* candidates) {
        index_query::TruthSet result;
        std::optional<roaring::Roaring> undecided;
        if (candidates != nullptr) {
            undecided = *candidates;
        }
        for (const WeightPtr& phrase : _each_phrase) {
            const roaring::Roaring* asked = undecided.has_value() ? &*undecided : nullptr;
            index_query::TruthSet rows =
                    phrase->lists_rows(ctx, binding_key)
                            ? phrase->listed_rows(ctx, binding_key, asked)
                            : collect_truth_set(phrase->scorer(ctx, binding_key), ctx.null_resolver,
                                                asked);
            result.union_with(rows);
            if (undecided.has_value()) {
                *undecided -= rows.true_rows;
                if (undecided->isEmpty()) {
                    break;
                }
            }
        }
        return result;
    }

    std::wstring _field;
    std::shared_ptr<const std::vector<PhraseSetPhrase>> _phrases;
    std::vector<WeightPtr> _each_phrase;
    size_t _max_row_bytes;
};

} // namespace

WeightPtr PhraseSetQuery::weight(bool enable_scoring) {
    DORIS_CHECK(!enable_scoring);
    std::vector<WeightPtr> each_phrase;
    each_phrase.reserve(_each_phrase.size());
    for (const QueryPtr& phrase : _each_phrase) {
        each_phrase.push_back(phrase->weight(/*enable_scoring=*/false));
    }
    return std::make_shared<PhraseSetWeight>(_field, _phrases, std::move(each_phrase),
                                             _max_row_bytes);
}

} // namespace doris::segment_v2::inverted_index::query_v2
