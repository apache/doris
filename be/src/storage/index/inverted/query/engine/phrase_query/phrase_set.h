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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <roaring/roaring.hh>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "common/status.h"
#include "storage/index/inverted/common/query_info.h"
#include "storage/index/inverted/query/engine/query.h"
#include "storage/index/inverted/query/engine/segment_postings.h"
#include "storage/index/inverted/query/phrase/phrase_verifier.h"
#include "storage/index/inverted/query/phrase/position_span.h"
#include "storage/index/inverted/query/spi/index_source.h"
#include "storage/index/inverted/query/spi/position_cursor.h"

// Several phrases of single terms on one field, OR'ed and unscored: `f:"a b" OR f:"b c" OR ...`.
//
// Run as separate phrase queries, each phrase opens its own postings of every word, intersects
// them and reads positions on the rows they share, so a word that several phrases hold is looked
// up, decoded and position-read once per phrase. Here every distinct word is looked up for the
// whole set, its documents read once and its positions read once per row checked, only as far as
// the phrases checked there look, and the words are read from the rarest up: a row may match a
// phrase only when it holds every word of it, so a word much more common than the rows its
// phrases may still match on seeks to those rows instead of reading all its documents. Phrases of
// the same words keep those rows once. A row is checked only for the phrases whose words it
// holds; the first phrase that matches settles it.
//
// The set lists its rows for a set of candidates (a conjunction's, or the scan's at a SEARCH
// root), which leaves the other rows unread. Read through a scorer, as a reader that seeks it
// does, and when its phrases would keep too many rows at once, it runs the phrase queries, as
// they ran before. It reads a source one document at a time; a source that batches its reads
// runs the phrase queries instead.
namespace doris::segment_v2::inverted_index::query_v2 {

// One phrase of a set: its single-term clauses at their positions.
struct PhraseSetPhrase {
    std::vector<TermInfo> clauses;
    uint32_t slop = 0;
    bool ordered = false;
};

// The words of a set read on one segment, and the rows that hold every word of a phrase.
class PhraseSetEngine {
public:
    // Opens the distinct words of `phrases` on `source`, for the rows in `within` only when it is
    // given; none, before reading a posting, when the rows its phrases may match on could take
    // more than `max_row_bytes`, or it would read the positions of too many words at once.
    static std::unique_ptr<PhraseSetEngine> open(index_query::IndexSource& source,
                                                 const std::vector<PhraseSetPhrase>& phrases,
                                                 const roaring::Roaring* within = nullptr,
                                                 size_t max_row_bytes = kMaxRowBytes);

    // The most the rows a set's phrases may match on take while it runs.
    static constexpr size_t kMaxRowBytes = 16 << 20;

    PhraseSetEngine(const PhraseSetEngine&) = delete;
    PhraseSetEngine& operator=(const PhraseSetEngine&) = delete;
    ~PhraseSetEngine();

    // The first row at or after `target` some phrase matches, or TERMINATED. Rows are asked
    // for in ascending order.
    uint32_t next_match(uint32_t target);
    // Adds the rows some phrase matches to `out`.
    void match_rows(roaring::Roaring* out);

private:
    struct Word {
        // The postings with positions, read only at the rows checked.
        SegmentPostingsPtr postings;
        // The positions read so far at `loaded_row`, and the cursor reading the rest of them:
        // null once all are read. A row is read only as far as the phrases checked look.
        std::vector<uint32_t> positions;
        index_query::PositionCursor* rest = nullptr;
        uint32_t loaded_row = TERMINATED;

        // Moves to `row`, which holds the word, and reads its first positions.
        Status open_row(uint32_t row);
        // Reads about as many more positions as were read; at least one unless none is left.
        Status read_more();
        // Reads every position left.
        Status read_all();
    };
    // A cursor of PhraseVerifier::verify_stream over a word's positions at the row checked. It
    // shares them with the other phrases checked there and reads more only as far as its phrase
    // looks, so an early match leaves a long position list unread, as a phrase query streams it.
    class WordStream {
    public:
        WordStream(Word* word, uint32_t row) : _word(word), _row(row) {}

        bool whole(index_query::PhrasePositionSpan* span) {
            _open();
            if (_word->rest != nullptr) {
                return false;
            }
            *span = {_word->positions.data() + _next,
                     _word->positions.data() + _word->positions.size()};
            return true;
        }
        bool available() {
            _open();
            return _next < _word->positions.size();
        }
        bool needs_finish() const { return false; }
        uint32_t position() const { return _word->positions[_next]; }
        Status advance_to(uint32_t target);
        // The word stays at the row for the other phrases there.
        Status finish_doc() { return Status::OK(); }

    private:
        // The word is moved to the row only when the phrase first reads it: an exact phrase
        // whose first clauses do not line up reads no later word.
        void _open() {
            if (!_opened) {
                if (_word->loaded_row != _row) {
                    THROW_IF_ERROR(_word->open_row(_row));
                }
                _opened = true;
            }
        }

        Word* _word;
        uint32_t _row;
        size_t _next = 0;
        bool _opened = false;
    };
    struct Phrase {
        // The engine word of each distinct word of the phrase, in the verifier's term order.
        std::vector<size_t> words;
        std::optional<index_query::PhraseVerifier> verifier;
    };
    // The phrases of the same distinct words, which hold them all on the same rows: the rows are
    // kept once for all of them, with the first not yet passed. The iterator is set once the
    // groups no longer move.
    struct Group {
        roaring::Roaring rows;
        std::vector<uint32_t> phrases;
        std::optional<roaring::Roaring::const_iterator> next;

        // Moves to the first row at or after `target`; TERMINATED once there is none.
        uint32_t advance_to(uint32_t target);
    };

    struct Plan;

    PhraseSetEngine() = default;

    // Reads the words of `plan` from the rarest up, narrowing each group to the rows holding
    // its words read so far.
    void read_words(index_query::IndexSource& source, Plan& plan, const roaring::Roaring* within);
    // Adds to `docs` the rows of `needed` holding `word`, seeking its documents to each of them
    // without reading positions.
    static void seek_docs(index_query::IndexSource& source, std::string_view word,
                          const roaring::Roaring& needed, roaring::Roaring* docs);
    // Adds the phrases some row holds every word of, in groups of the same words.
    void add_phrases(const std::vector<PhraseSetPhrase>& phrases, Plan& plan);
    // Opens the positions of the words the phrases kept read, and queues the groups by their
    // first row.
    void start(index_query::IndexSource& source, const Plan& plan);

    // Every position of `word` at `row`; rows are asked about in ascending order.
    Status load(size_t word, uint32_t row, index_query::PhrasePositionSpan* span);
    // Whether `phrase` matches at `row`, which holds all its words.
    bool verify(Phrase& phrase, uint32_t row);
    // Moves every group to its first row at or after `target`.
    void skip_to(uint32_t target);

    std::vector<Word> _words;
    // The phrases some row holds every word of, and their groups.
    std::vector<Phrase> _phrases;
    std::vector<Group> _groups;
    // The groups by the next row they hold their words at: a min-heap of (row, group).
    std::vector<std::pair<uint32_t, uint32_t>> _queue;
    // The groups and the phrases at the row being checked.
    std::vector<uint32_t> _groups_at_row;
    std::vector<uint32_t> _at_row;
    std::vector<WordStream> _streams;
};

// The OR of a set's phrases, unscored. `each_phrase` holds each phrase as its own query, the
// set's way to read them through a scorer or when they keep too many rows.
class PhraseSetQuery final : public Query {
public:
    PhraseSetQuery(std::wstring field, std::vector<PhraseSetPhrase> phrases,
                   std::vector<QueryPtr> each_phrase,
                   size_t max_row_bytes = PhraseSetEngine::kMaxRowBytes)
            : _field(std::move(field)),
              _phrases(std::make_shared<const std::vector<PhraseSetPhrase>>(std::move(phrases))),
              _each_phrase(std::move(each_phrase)),
              _max_row_bytes(max_row_bytes) {}
    WeightPtr weight(bool enable_scoring) override;

private:
    std::wstring _field;
    std::shared_ptr<const std::vector<PhraseSetPhrase>> _phrases;
    std::vector<QueryPtr> _each_phrase;
    size_t _max_row_bytes;
};

} // namespace doris::segment_v2::inverted_index::query_v2
