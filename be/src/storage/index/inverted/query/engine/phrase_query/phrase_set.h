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

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <roaring/roaring.hh>
#include <string>
#include <utility>
#include <vector>

#include "storage/index/inverted/common/query_info.h"
#include "storage/index/inverted/query/engine/query.h"
#include "storage/index/inverted/query/engine/segment_postings.h"
#include "storage/index/inverted/query/phrase/phrase_verifier.h"
#include "storage/index/inverted/query/spi/index_source.h"

// Several phrases of single terms on one field, OR'ed and unscored: `f:"a b" OR f:"b c" OR ...`.
//
// Run as separate phrase queries, each phrase opens its own postings of every word, intersects
// them and reads positions on the rows they share, so a word that several phrases hold is looked
// up, decoded and position-read once per phrase. Here every distinct word is opened once for the
// whole set, and the words are read from the rarest up: a row may match a phrase only when it
// holds every word of it, so a word much more common than the rows its phrases may still match
// on seeks to those rows instead of reading all its documents. Positions are read once per word
// and row, and a row is checked only for the phrases whose words it holds; the first phrase that
// matches settles it.
//
// The set is one two-valued scorer, and it also lists its rows for a set of candidates (a
// conjunction's, or the scan's at a SEARCH root), which leaves the other rows unread. It reads a
// source one document at a time; a source that batches its reads runs the phrase queries instead.
namespace doris::segment_v2::inverted_index::query_v2 {

// One phrase of a set: its single-term clauses at their positions.
struct PhraseSetPhrase {
    std::vector<TermInfo> clauses;
    uint32_t slop = 0;
    bool ordered = false;
};

// The words of a set opened once on one segment, and the rows that hold every word of a phrase.
class PhraseSetEngine {
public:
    // Opens the distinct words of `phrases` on `source`, for the rows in `within` only when it is
    // given.
    static std::unique_ptr<PhraseSetEngine> open(index_query::IndexSource& source,
                                                 const std::vector<PhraseSetPhrase>& phrases,
                                                 const roaring::Roaring* within = nullptr);

    PhraseSetEngine(const PhraseSetEngine&) = delete;
    PhraseSetEngine& operator=(const PhraseSetEngine&) = delete;
    ~PhraseSetEngine();

    // The number of rows holding every word of some phrase.
    uint64_t candidate_count() const { return _candidate_count; }

    // The first row at or after `target` some phrase matches, or TERMINATED. Rows are asked
    // for in ascending order.
    uint32_t next_match(uint32_t target);
    // Adds the rows some phrase matches to `out`.
    void match_rows(roaring::Roaring* out);

private:
    struct Word {
        // The postings with positions, read at the rows checked; null for a word read ahead.
        SegmentPostingsPtr postings;
        // A word read ahead, at the few rows its phrases may match on: the ones it holds,
        // ascending, and its positions at rows[i] from offsets[i] up to offsets[i + 1].
        std::vector<uint32_t> rows;
        std::vector<uint32_t> offsets;
        std::vector<uint32_t> held;
        size_t at = 0;
        // The positions at the last row read from the postings.
        std::vector<uint32_t> positions;
        uint32_t loaded_row = TERMINATED;
    };
    struct Phrase {
        // The engine word of each distinct word of the phrase, in the verifier's term order.
        std::vector<size_t> words;
        std::optional<index_query::PhraseVerifier> verifier;
        // The rows holding every word of the phrase, and the first of them not yet passed. The
        // iterator is set once the phrases no longer move.
        roaring::Roaring rows;
        std::optional<roaring::Roaring::const_iterator> next;

        // Moves to the first row at or after `target`; TERMINATED once there is none.
        uint32_t advance_to(uint32_t target);
    };

    struct Plan;

    PhraseSetEngine() = default;

    // Reads the words of `plan` from the rarest up, narrowing each phrase to the rows holding
    // its words read so far.
    void read_words(index_query::IndexSource& source, Plan& plan, const roaring::Roaring* within);
    // Seeks `cursor` to each row of `needed` and keeps the rows it holds with their positions.
    static void read_ahead(SegmentPostings& cursor, const roaring::Roaring& needed, Word* word);
    // Adds the phrases some row holds every word of.
    void add_phrases(const std::vector<PhraseSetPhrase>& phrases, Plan& plan);
    // Drops the words no phrase reads and queues the phrases by their first row.
    void start();

    // The positions of `word` at `row`; rows are asked about in ascending order.
    Status load(size_t word, uint32_t row, index_query::PhrasePositionSpan* span);
    // Whether `phrase` matches at `row`, which holds all its words.
    bool verify(Phrase& phrase, uint32_t row);
    // Moves every phrase to its first row at or after `target`.
    void skip_to(uint32_t target);

    std::vector<Word> _words;
    // The phrases some row holds every word of.
    std::vector<Phrase> _phrases;
    // The phrases by the next row they hold their words at: a min-heap of (row, phrase).
    std::vector<std::pair<uint32_t, uint32_t>> _queue;
    // The phrases at the row being checked.
    std::vector<uint32_t> _at_row;
    uint64_t _candidate_count = 0;
};

// The OR of a set's phrases, unscored.
class PhraseSetQuery final : public Query {
public:
    PhraseSetQuery(std::wstring field, std::vector<PhraseSetPhrase> phrases)
            : _field(std::move(field)),
              _phrases(std::make_shared<const std::vector<PhraseSetPhrase>>(std::move(phrases))) {}
    WeightPtr weight(bool enable_scoring) override;

private:
    std::wstring _field;
    std::shared_ptr<const std::vector<PhraseSetPhrase>> _phrases;
};

} // namespace doris::segment_v2::inverted_index::query_v2
