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
#include <array>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/check.h"
#include "common/status.h"
#include "storage/index/inverted/query/exec/term_pattern.h"
#include "storage/index/inverted/snii/reader/logical_index_reader.h"
#include "storage/index/inverted/snii/reader/snii_index_source.h"
#include "storage/index/inverted/snii/reader/snii_segment_reader.h"
#include "storage/index/inverted/snii/snii_query_test_util.h"
#include "storage/index/inverted/snii/writer/memory_reporter.h"
#include "storage/index/inverted/snii/writer/snii_compound_writer.h"
#include "storage/index/inverted/snii/writer/spimi_term_buffer.h"
#include "storage/index/inverted/snii/writer/term_posting_source.h"

namespace doris::snii::reader {
namespace {

using snii_test::assert_ok;
using snii_test::make_term;
using snii_test::MemoryFile;
using snii_test::PostingDoc;

constexpr uint64_t kIndexId = 7;
constexpr const char* kIndexSuffix = "Body";

// Three thousand keys without the literal and three with it, far apart in key order, cut into
// small DICT blocks so the literal's blocks are a few among many.
std::vector<std::string> corpus() {
    std::vector<std::string> terms;
    for (uint32_t i = 0; i < 3000; ++i) {
        char key[16];
        std::snprintf(key, sizeof(key), "k%05u", i);
        terms.emplace_back(key);
    }
    terms.emplace_back("acache");
    terms.emplace_back("mcached");
    terms.emplace_back("zcache");
    std::ranges::sort(terms);
    return terms;
}

// Three thousand random base62 keys of twenty bytes: no literal structure, so nearly every gram
// is its own, and a summary would cost more than the dictionary.
std::vector<std::string> random_corpus(uint32_t count = 3000) {
    constexpr std::string_view kAlphabet =
            "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    uint64_t state = 0x9E3779B97F4A7C15ULL;
    std::vector<std::string> terms;
    for (uint32_t i = 0; i < count; ++i) {
        std::string key;
        for (int j = 0; j < 20; ++j) {
            state = state * 6364136223846793005ULL + 1442695040888963407ULL;
            key.push_back(kAlphabet[(state >> 33) % kAlphabet.size()]);
        }
        terms.push_back(std::move(key));
    }
    std::ranges::sort(terms);
    terms.erase(std::ranges::unique(terms).begin(), terms.end());
    return terms;
}

writer::SniiIndexInput index_input(const std::vector<std::string>& terms, bool with_summary) {
    writer::SniiIndexInput input;
    input.index_id = kIndexId;
    input.index_suffix = kIndexSuffix;
    input.config = format::IndexConfig::kDocsPositions;
    input.doc_count = static_cast<uint32_t>(terms.size());
    for (uint32_t docid = 0; docid < terms.size(); ++docid) {
        input.terms.push_back(
                make_term(terms[docid], {PostingDoc {.docid = docid, .positions = {0}}}));
    }
    input.target_dict_block_bytes = 512;
    input.dict_gram_summary = with_summary;
    return input;
}

Status build_terms(const std::vector<std::string>& terms, bool with_summary, MemoryFile* file,
                   SniiSegmentReader* segment_reader, LogicalIndexReader* index_reader,
                   bool resident_dict = false) {
    const writer::SniiIndexInput input = index_input(terms, with_summary);
    writer::SniiCompoundWriter writer(file);
    RETURN_IF_ERROR(writer.add_logical_index(input));
    RETURN_IF_ERROR(writer.finish());
    RETURN_IF_ERROR(SniiSegmentReader::open(file, segment_reader));
    if (resident_dict) {
        return segment_reader->open_index(kIndexId, kIndexSuffix, index_reader);
    }
    snii_test::ScopedEnv on_demand("SNII_DICT_RESIDENT_MAX", "0");
    return segment_reader->open_index(kIndexId, kIndexSuffix, index_reader);
}

Status build(bool with_summary, MemoryFile* file, SniiSegmentReader* segment_reader,
             LogicalIndexReader* index_reader) {
    return build_terms(corpus(), with_summary, file, segment_reader, index_reader);
}

// Expands `pattern` through `source`, keeping at most `max_expansions` terms (0 for all), and
// counts the DICT blocks the expansion opened. The first expansion of a source with an empty
// enumeration prefix also opens one block to check for internal terms, so every test warms its
// source with a literal no key holds before counting.
Status expand(SniiIndexSource& source, index_query::TermPatternKind kind, std::string_view pattern,
              std::vector<std::string>* terms, uint64_t* blocks_visited,
              int32_t max_expansions = 0) {
    index_query::TermPattern term_pattern;
    RETURN_IF_ERROR(index_query::TermPattern::create(kind, pattern, &term_pattern));
    const uint64_t before = prefix_walk_block_count();
    RETURN_IF_ERROR(source.expand_terms(term_pattern, max_expansions, terms));
    *blocks_visited = prefix_walk_block_count() - before;
    return Status::OK();
}

Status warm(SniiIndexSource& source) {
    std::vector<std::string> terms;
    uint64_t visited = 0;
    RETURN_IF_ERROR(
            expand(source, index_query::TermPatternKind::kContains, "zqzqz", &terms, &visited));
    return terms.empty() ? Status::OK()
                         : Status::InternalError("the warm-up pattern matched a term");
}

// "acache" sorts first and "mcached" / "zcache" after every "k" key, so the literal sits in the
// first block and in the last one or two.
const std::vector<std::string> kLiteralTerms {"acache", "mcached", "zcache"};

// The reads of `file` that touch `region`.
size_t reads_of(const MemoryFile& file, const format::RegionRef& region) {
    return std::ranges::count_if(file.reads(), [&region](const MemoryFile::Read& read) {
        return read.offset < region.offset + region.length &&
               region.offset < read.offset + read.len;
    });
}

// Native compaction shares one hard-limit reporter between its destination sessions, and another
// session takes what this one frees. Streams corpus() into a session and finishes it with
// `headroom` bytes left under the cap; *reserved is what the session reserved while finishing.
Status finish_with_headroom(uint64_t headroom, MemoryFile* file, uint64_t* reserved) {
    constexpr uint64_t kCap = uint64_t {1} << 30;
    writer::MemoryReporter::Reservation* others = nullptr;
    bool finishing = false;
    bool taking = false;
    *reserved = 0;
    writer::MemoryReporter reporter(
            [&](int64_t delta) {
                if (!finishing || taking) {
                    return;
                }
                if (delta > 0) {
                    *reserved += delta;
                    return;
                }
                taking = true;
                // The bytes were just freed under the cap, so taking them cannot fail.
                DORIS_CHECK(others->set_bytes(others->bytes() - delta).ok());
                taking = false;
            },
            kCap, writer::MemoryReporter::CapPolicy::kHardLimit);
    writer::MemoryReporter::Reservation taken = reporter.make_reservation();
    others = &taken;

    writer::SniiIndexInput input = index_input(corpus(), /*with_summary=*/true);
    std::vector<writer::TermPostings> terms = std::move(input.terms);
    input.terms.clear();
    input.mem_reporter = &reporter;
    writer::SniiCompoundWriter compound(file);
    writer::SniiStreamedIndexSession* session = nullptr;
    RETURN_IF_ERROR(compound.begin_streamed_index(std::move(input), &session));
    for (writer::TermPostings& term : terms) {
        writer::SpanTermPostingSource source(term.docids, term.freqs, term.positions_flat);
        RETURN_IF_ERROR(session->push_term(
                writer::StreamedTermPostings {.term = std::move(term.term),
                                              .retain_positions = term.retain_positions,
                                              .source = &source}));
    }
    RETURN_IF_ERROR(taken.set_bytes(kCap - reporter.current_bytes() - headroom));
    finishing = true;
    const Status finished = session->finish();
    finishing = false;
    RETURN_IF_ERROR(finished);
    return compound.finish();
}

} // namespace

TEST(SniiDictGramSummaryWalk, ExpansionOpensOnlyTheBlocksWithTheLiteral) {
    MemoryFile file;
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(build(/*with_summary=*/true, &file, &segment_reader, &index_reader));
    ASSERT_GT(index_reader.n_dict_blocks(), 20U);
    SniiIndexSource source(index_reader);
    assert_ok(warm(source));

    std::vector<std::string> terms;
    uint64_t visited = 0;
    assert_ok(expand(source, index_query::TermPatternKind::kContains, "cache", &terms, &visited));
    EXPECT_EQ(terms, kLiteralTerms);
    EXPECT_GE(visited, 2U);
    EXPECT_LE(visited, 3U);

    // A suffix (the first token of MATCH_PHRASE_EDGE) names its text the same way.
    assert_ok(expand(source, index_query::TermPatternKind::kSuffix, "cache", &terms, &visited));
    EXPECT_EQ(terms, (std::vector<std::string> {"acache", "zcache"}));
    EXPECT_GE(visited, 2U);
    EXPECT_LE(visited, 3U);

    // The literal's last gram sits in one block only.
    assert_ok(expand(source, index_query::TermPatternKind::kContains, "cached", &terms, &visited));
    EXPECT_EQ(terms, (std::vector<std::string> {"mcached"}));
    EXPECT_EQ(visited, 1U);

    // A gram no key holds opens no block.
    assert_ok(expand(source, index_query::TermPatternKind::kContains, "zqzqz", &terms, &visited));
    EXPECT_TRUE(terms.empty());
    EXPECT_EQ(visited, 0U);

    // A literal shorter than a gram cannot use the summary: the whole dictionary is walked.
    assert_ok(expand(source, index_query::TermPatternKind::kContains, "ca", &terms, &visited));
    EXPECT_EQ(terms, kLiteralTerms);
    EXPECT_EQ(visited, index_reader.n_dict_blocks());

    // A prefix glob keeps its prefix seek and never consults the summary: its ten keys span a
    // few of the small blocks, starting at the block the sampled-term index names.
    assert_ok(expand(source, index_query::TermPatternKind::kWildcard, "k0299*", &terms, &visited));
    EXPECT_EQ(terms.size(), 10U);
    EXPECT_EQ(terms.front(), "k02990");
    EXPECT_LE(visited, 4U);
}

// Random keys get no summary: it would exceed its share of the dictionary, so the whole
// dictionary is walked as before, and the expansion is still right.
TEST(SniiDictGramSummaryWalk, RandomKeysGetNoSummary) {
    MemoryFile file;
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    const std::vector<std::string> terms = random_corpus();
    assert_ok(build_terms(terms, /*with_summary=*/true, &file, &segment_reader, &index_reader));
    ASSERT_GT(index_reader.n_dict_blocks(), 20U);
    SniiIndexSource source(index_reader);
    assert_ok(warm(source));

    const std::string literal = terms[terms.size() / 2].substr(5, 6);
    std::vector<std::string> expanded;
    uint64_t visited = 0;
    assert_ok(
            expand(source, index_query::TermPatternKind::kContains, literal, &expanded, &visited));
    EXPECT_FALSE(expanded.empty());
    for (const std::string& term : expanded) {
        EXPECT_NE(term.find(literal), std::string::npos) << term;
    }
    EXPECT_EQ(visited, index_reader.n_dict_blocks());
}

// Keys spreading over more grams than kDictGramSummaryMaxGrams stop the collection: no summary,
// the whole dictionary is walked, the expansion is still right.
TEST(SniiDictGramSummaryWalk, TooManyGramsStopTheSummary) {
    MemoryFile file;
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    const std::vector<std::string> terms = random_corpus(12000);
    assert_ok(build_terms(terms, /*with_summary=*/true, &file, &segment_reader, &index_reader));
    SniiIndexSource source(index_reader);
    assert_ok(warm(source));

    const std::string literal = terms[terms.size() / 3].substr(7, 5);
    std::vector<std::string> expanded;
    uint64_t visited = 0;
    assert_ok(
            expand(source, index_query::TermPatternKind::kContains, literal, &expanded, &visited));
    EXPECT_FALSE(expanded.empty());
    EXPECT_EQ(visited, index_reader.n_dict_blocks());
}

// A rewrite copies the sections it knows as one byte prefix and keeps the core metadata, so a
// BE that predates the summary would cut off a summary written last. Every index with a summary
// has keys and so a bsbf; the summary goes before it and stays inside that prefix.
TEST(SniiDictGramSummaryWalk, SummarySitsBeforeTheBsbf) {
    MemoryFile file;
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(build(/*with_summary=*/true, &file, &segment_reader, &index_reader));
    const format::SectionRefs& refs = index_reader.section_refs();
    ASSERT_GT(refs.dict_gram_summary.length, 0U);
    ASSERT_GT(refs.bsbf.length, 0U);
    EXPECT_LE(refs.dict_gram_summary.offset + refs.dict_gram_summary.length, refs.bsbf.offset);
}

// BUILD INDEX inherits a kept index by copying its sections byte for byte. The bytes after the
// copied prefix belong to the new index, so the prefix must carry the summary for the kept
// index to keep skipping blocks.
TEST(SniiDictGramSummaryWalk, RewriteKeepsTheSummary) {
    MemoryFile source;
    SniiSegmentReader source_segment;
    LogicalIndexReader source_index;
    assert_ok(build(/*with_summary=*/true, &source, &source_segment, &source_index));
    const format::RegionRef summary = source_index.section_refs().dict_gram_summary;
    ASSERT_GT(summary.length, 0U);
    const auto doc_count = static_cast<uint32_t>(corpus().size());

    SniiRewriteSnapshot snapshot;
    assert_ok(source_segment.prepare_rewrite_snapshot(
            {LogicalIndexKey {.index_id = kIndexId, .index_suffix = kIndexSuffix}}, doc_count,
            &snapshot));
    EXPECT_GE(snapshot.physical_prefix_end(), summary.offset + summary.length);

    MemoryFile rewritten;
    writer::SniiCompoundWriter compound(&rewritten);
    assert_ok(compound.inherit(snapshot, &source));
    writer::SniiIndexInput fresh;
    fresh.index_id = kIndexId + 1;
    fresh.index_suffix = kIndexSuffix;
    fresh.config = format::IndexConfig::kDocsPositions;
    fresh.doc_count = doc_count;
    fresh.terms.push_back(make_term("fresh", {PostingDoc {.docid = 0, .positions = {0}}}));
    assert_ok(compound.add_logical_index(fresh));
    assert_ok(compound.finish());

    const auto summary_bytes = [&summary](const MemoryFile& file) {
        const auto begin = file.data().begin() + static_cast<std::ptrdiff_t>(summary.offset);
        return std::vector<uint8_t>(begin, begin + static_cast<std::ptrdiff_t>(summary.length));
    };
    ASSERT_LE(summary.offset + summary.length, rewritten.size());
    EXPECT_EQ(summary_bytes(rewritten), summary_bytes(source));

    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(SniiSegmentReader::open(&rewritten, &segment_reader));
    {
        snii_test::ScopedEnv on_demand("SNII_DICT_RESIDENT_MAX", "0");
        assert_ok(segment_reader.open_index(kIndexId, kIndexSuffix, &index_reader));
    }
    SniiIndexSource index_source(index_reader);
    assert_ok(warm(index_source));
    std::vector<std::string> terms;
    uint64_t visited = 0;
    assert_ok(expand(index_source, index_query::TermPatternKind::kContains, "cache", &terms,
                     &visited));
    EXPECT_EQ(terms, kLiteralTerms);
    EXPECT_LE(visited, 3U);
}

TEST(SniiDictGramSummaryWalk, WithoutTheSummaryEveryBlockIsWalked) {
    MemoryFile file;
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(build(/*with_summary=*/false, &file, &segment_reader, &index_reader));
    SniiIndexSource source(index_reader);
    assert_ok(warm(source));

    std::vector<std::string> terms;
    uint64_t visited = 0;
    assert_ok(expand(source, index_query::TermPatternKind::kContains, "cache", &terms, &visited));
    EXPECT_EQ(terms, kLiteralTerms);
    EXPECT_EQ(visited, index_reader.n_dict_blocks());
}

// A bounded wildcard whose first matches fill the first block stops there, as without a summary:
// a walk that may end early opens its first block before it reads the summary.
TEST(SniiDictGramSummaryWalk, BoundedExpansionEndingInItsFirstBlockSkipsTheSummary) {
    std::vector<std::string> terms = corpus();
    for (uint32_t i = 0; i < 100; ++i) {
        char key[16];
        std::snprintf(key, sizeof(key), "acache%03u", i);
        terms.emplace_back(key);
    }
    std::ranges::sort(terms);
    MemoryFile file;
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(build_terms(terms, /*with_summary=*/true, &file, &segment_reader, &index_reader));
    const format::RegionRef summary = index_reader.section_refs().dict_gram_summary;
    ASSERT_GT(summary.length, 0U);
    SniiIndexSource source(index_reader);
    assert_ok(warm(source));

    file.clear_reads();
    std::vector<std::string> expanded;
    uint64_t visited = 0;
    assert_ok(expand(source, index_query::TermPatternKind::kWildcard, "*cache*", &expanded,
                     &visited,
                     /*max_expansions=*/5));
    EXPECT_EQ(expanded, (std::vector<std::string> {"acache", "acache000", "acache001", "acache002",
                                                   "acache003"}));
    EXPECT_EQ(visited, 1U);
    EXPECT_EQ(reads_of(file, summary), 0U);
}

// A bounded wildcard that has to go on past its first block reads the summary once and skips the
// blocks without the literal from there.
TEST(SniiDictGramSummaryWalk, BoundedExpansionThatGoesOnStillSkipsBlocks) {
    MemoryFile file;
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(build(/*with_summary=*/true, &file, &segment_reader, &index_reader));
    const format::RegionRef summary = index_reader.section_refs().dict_gram_summary;
    ASSERT_GT(summary.length, 0U);
    SniiIndexSource source(index_reader);
    assert_ok(warm(source));

    file.clear_reads();
    std::vector<std::string> terms;
    uint64_t visited = 0;
    assert_ok(expand(source, index_query::TermPatternKind::kWildcard, "*cache*", &terms, &visited,
                     /*max_expansions=*/50));
    EXPECT_EQ(terms, kLiteralTerms);
    EXPECT_LE(visited, 3U);
    EXPECT_EQ(reads_of(file, summary), 1U);
}

// The summary is the last thing a session reserves as it finishes, and it is optional: one byte
// short of what finishing takes, the session finishes without the summary rather than failing.
TEST(SniiDictGramSummaryWalk, SummaryThatCannotBeReservedIsLeftOut) {
    MemoryFile roomy;
    uint64_t needed = 0;
    assert_ok(finish_with_headroom(uint64_t {256} << 20, &roomy, &needed));
    {
        SniiSegmentReader segment_reader;
        LogicalIndexReader index_reader;
        assert_ok(SniiSegmentReader::open(&roomy, &segment_reader));
        assert_ok(segment_reader.open_index(kIndexId, kIndexSuffix, &index_reader));
        ASSERT_GT(index_reader.section_refs().dict_gram_summary.length, 0U);
    }

    MemoryFile tight;
    uint64_t reserved = 0;
    assert_ok(finish_with_headroom(needed - 1, &tight, &reserved));
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(SniiSegmentReader::open(&tight, &segment_reader));
    assert_ok(segment_reader.open_index(kIndexId, kIndexSuffix, &index_reader));
    EXPECT_EQ(index_reader.section_refs().dict_gram_summary.length, 0U);

    SniiIndexSource source(index_reader);
    assert_ok(warm(source));
    std::vector<std::string> terms;
    uint64_t visited = 0;
    assert_ok(expand(source, index_query::TermPatternKind::kContains, "cache", &terms, &visited));
    EXPECT_EQ(terms, kLiteralTerms);
    EXPECT_EQ(visited, index_reader.n_dict_blocks());
}

// Optional gram collection belongs to dictionary vocabulary workspace, not the hard postings
// workspace shared with StreamingTermEncoder.
TEST(SniiDictGramSummaryWalk, GramCollectionDoesNotConsumePostingsWorkspace) {
    writer::MemoryReporter reporter(nullptr, /*cap_bytes=*/64ULL << 20,
                                    writer::MemoryReporter::CapPolicy::kSpillThreshold,
                                    /*postings_cap_bytes=*/160ULL * 1024);
    writer::SniiIndexInput input = index_input(corpus(), /*with_summary=*/true);
    std::vector<writer::TermPostings> terms = std::move(input.terms);
    input.terms.clear();
    input.mem_reporter = &reporter;

    MemoryFile file;
    writer::SniiCompoundWriter compound(&file);
    writer::SniiStreamedIndexSession* session = nullptr;
    assert_ok(compound.begin_streamed_index(std::move(input), &session));
    for (size_t i = 0; i < terms.size(); ++i) {
        writer::SpanTermPostingSource source(terms[i].docids, terms[i].freqs,
                                             terms[i].positions_flat);
        assert_ok(session->push_term(
                writer::StreamedTermPostings {.term = std::move(terms[i].term),
                                              .retain_positions = terms[i].retain_positions,
                                              .source = &source}));
        if (i == 0) {
            // DictGramSet holds >= 64 KiB after the first term; postings_current_bytes() must
            // reflect only block metadata and inline postings, not gram collection.
            EXPECT_LT(reporter.postings_current_bytes(), 16ULL * 1024);
        }
    }
    assert_ok(session->finish());
    assert_ok(compound.finish());

    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(SniiSegmentReader::open(&file, &segment_reader));
    assert_ok(segment_reader.open_index(kIndexId, kIndexSuffix, &index_reader));
    EXPECT_GT(index_reader.section_refs().dict_gram_summary.length, 0U);
}

// A long repetitive term (e.g. "aaaa...") has tens of thousands of 3-byte windows but only one
// distinct trigram, so collection must not pre-reserve slots for every window occurrence.
TEST(SniiDictGramSummaryWalk, LongRepetitiveTermReservesOnlyDistinctGrams) {
    int64_t live = 0;
    int64_t peak = 0;
    writer::MemoryReporter reporter(
            [&](int64_t delta) {
                live += delta;
                peak = std::max(peak, live);
            },
            /*cap_bytes=*/16ULL << 20, writer::MemoryReporter::CapPolicy::kHardLimit);

    std::vector<std::string> terms = corpus();
    terms.emplace_back(256 * 1024, 'a');
    std::ranges::sort(terms);
    writer::SniiIndexInput input = index_input(terms, /*with_summary=*/true);
    input.mem_reporter = &reporter;

    MemoryFile file;
    writer::SniiCompoundWriter compound(&file);
    assert_ok(compound.add_logical_index(input));
    assert_ok(compound.finish());

    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(SniiSegmentReader::open(&file, &segment_reader));
    {
        snii_test::ScopedEnv on_demand("SNII_DICT_RESIDENT_MAX", "0");
        assert_ok(segment_reader.open_index(kIndexId, kIndexSuffix, &index_reader));
    }
    EXPECT_GT(index_reader.section_refs().dict_gram_summary.length, 0U);
    EXPECT_LT(peak, 3ULL << 20);
}

// When remaining headroom under a hard cap at finish/finalize cannot satisfy mandatory dictionary,
// null-bitmap, or BSBF reservations, the writer must make room rather than fail the session: first
// by moving a resident dictionary to disk, then by giving up the optional gram_summary_.
TEST(SniiDictGramSummaryWalk, MandatoryFinalizeReclaimsOptionalSummaryUnderTightCap) {
    struct TightFinish {
        uint32_t term_count;
        uint64_t headroom;
        uint64_t dict_resident_cap;
        bool keeps_summary;
    };
    constexpr uint64_t kCap = uint64_t {1} << 30;
    constexpr uint64_t kResident = std::numeric_limits<uint64_t>::max();
    for (const auto& [term_count, headroom, dict_resident_cap, keeps_summary] :
         {TightFinish {.term_count = 3003,
                      .headroom = 0,
                      .dict_resident_cap = kResident,
                      .keeps_summary = false},
          TightFinish {.term_count = 60000,
                      .headroom = 32ULL * 1024,
                      .dict_resident_cap = 1,
                      .keeps_summary = false},
          TightFinish {.term_count = 60000,
                      .headroom = 32ULL * 1024,
                      .dict_resident_cap = kResident,
                      .keeps_summary = true}}) {
        SCOPED_TRACE(::testing::Message() << term_count << " " << dict_resident_cap);
        writer::MemoryReporter reporter(nullptr, kCap,
                                        writer::MemoryReporter::CapPolicy::kHardLimit);
        writer::MemoryReporter::Reservation taken = reporter.make_reservation();

        std::vector<std::string> vocab;
        vocab.reserve(term_count);
        for (uint32_t i = 0; i < term_count; ++i) {
            char key[16];
            std::snprintf(key, sizeof(key), "k%05u", i);
            vocab.emplace_back(key);
        }
        writer::SniiIndexInput input = index_input(vocab, /*with_summary=*/true);
        input.null_docids = {0, 2, 4};
        input.dict_resident_cap_bytes = dict_resident_cap;
        std::vector<writer::TermPostings> terms = std::move(input.terms);
        input.terms.clear();
        input.mem_reporter = &reporter;

        MemoryFile file;
        writer::SniiCompoundWriter compound(&file);
        writer::SniiStreamedIndexSession* session = nullptr;
        ASSERT_TRUE(compound.begin_streamed_index(std::move(input), &session).ok());
        for (writer::TermPostings& term : terms) {
            writer::SpanTermPostingSource source(term.docids, term.freqs, term.positions_flat);
            assert_ok(session->push_term(
                    writer::StreamedTermPostings {.term = std::move(term.term),
                                                  .retain_positions = term.retain_positions,
                                                  .source = &source}));
        }
        // 3003 terms + 0 B headroom leaves a trailing open DICT block and forces reclaim during
        // trailing-block flush; 60000 terms + 32 KiB headroom lets trailing-block flush pass and
        // runs out inside finalize_build() when reserving the BSBF section.
        assert_ok(
                taken.set_bytes(kCap - static_cast<uint64_t>(reporter.current_bytes()) - headroom));
        assert_ok(session->finish());
        assert_ok(compound.finish());

        SniiSegmentReader segment_reader;
        LogicalIndexReader index_reader;
        assert_ok(SniiSegmentReader::open(&file, &segment_reader));
        assert_ok(segment_reader.open_index(kIndexId, kIndexSuffix, &index_reader));
        EXPECT_EQ(index_reader.section_refs().dict_gram_summary.length > 0, keeps_summary);
        EXPECT_GT(index_reader.section_refs().bsbf.length, 0U);
        EXPECT_GT(index_reader.section_refs().null_bitmap.length, 0U);
    }
}

namespace {

// `count` short terms of one gram each, followed by one long posting list, whose buffers grow after
// the summary has taken its memory.
std::vector<writer::TermPostings> short_terms_then_a_long_one(uint32_t count) {
    std::vector<writer::TermPostings> terms;
    for (uint32_t i = 0; i < count; ++i) {
        const std::string key {static_cast<char>('a' + i / 26), static_cast<char>('a' + i % 26),
                               'k'};
        std::vector<PostingDoc> docs;
        for (uint32_t docid = i; docid < 40 * count; docid += count) {
            docs.push_back({.docid = docid, .positions = {docid % 7, 9 + docid * 13 % 200}});
        }
        terms.push_back(make_term(key, std::move(docs)));
    }
    std::vector<PostingDoc> docs;
    for (uint32_t i = 0; i < 3000; ++i) {
        docs.push_back({.docid = i * 20 + i % 13, .positions = {i % 5, 9 + i % 200, 300}});
    }
    terms.push_back(make_term("zzzz", std::move(docs)));
    return terms;
}

Status push_all(const std::vector<writer::TermPostings>& terms,
                writer::SniiStreamedIndexSession* session) {
    for (const writer::TermPostings& term : terms) {
        writer::SpanTermPostingSource source(term.docids, term.freqs, term.positions_flat);
        RETURN_IF_ERROR(session->push_term(writer::StreamedTermPostings {
                .term = term.term, .retain_positions = term.retain_positions, .source = &source}));
    }
    return Status::OK();
}

writer::SniiIndexInput streamed_input(uint32_t dict_block_bytes, bool with_summary,
                                      writer::MemoryReporter* reporter) {
    writer::SniiIndexInput input;
    input.index_id = kIndexId;
    input.index_suffix = kIndexSuffix;
    input.config = format::IndexConfig::kDocsPositions;
    input.doc_count = 100000;
    input.target_dict_block_bytes = dict_block_bytes;
    input.dict_gram_summary = with_summary;
    input.mem_reporter = reporter;
    return input;
}

bool has_summary(MemoryFile* file) {
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(SniiSegmentReader::open(file, &segment_reader));
    assert_ok(segment_reader.open_index(kIndexId, kIndexSuffix, &index_reader));
    return index_reader.section_refs().dict_gram_summary.length > 0;
}

// Streams `terms` into an index while a hard limit leaves `left` bytes for it.
Status build_with_memory_left(const std::vector<writer::TermPostings>& terms,
                              uint32_t dict_block_bytes, uint64_t left, bool with_summary,
                              MemoryFile* file, std::vector<uint32_t> null_docids = {}) {
    constexpr uint64_t kCap = uint64_t {1} << 40;
    writer::MemoryReporter reporter(nullptr, kCap, writer::MemoryReporter::CapPolicy::kHardLimit);
    writer::MemoryReporter::Reservation taken = reporter.make_reservation();
    RETURN_IF_ERROR(taken.set_bytes(kCap - left));

    writer::SniiCompoundWriter compound(file);
    writer::SniiStreamedIndexSession* session = nullptr;
    writer::SniiIndexInput input = streamed_input(dict_block_bytes, with_summary, &reporter);
    input.null_docids = std::move(null_docids);
    RETURN_IF_ERROR(compound.begin_streamed_index(std::move(input), &session));
    RETURN_IF_ERROR(push_all(terms, session));
    RETURN_IF_ERROR(session->finish());
    return compound.finish();
}

// Whether a build under a limit worked. If not, the limit must be the reason.
bool fits(const Status& status) {
    EXPECT_TRUE(status.ok() || status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    return status.ok();
}

void write_and_check_optional_memory(const std::vector<writer::TermPostings>& terms,
                                     uint32_t dict_block_bytes, bool with_summary) {
    writer::MemoryReporter reporter(nullptr, uint64_t {1} << 40);
    MemoryFile file;
    writer::SniiCompoundWriter compound(&file);
    writer::SniiStreamedIndexSession* session = nullptr;
    ASSERT_NO_FATAL_FAILURE(assert_ok(compound.begin_streamed_index(
            streamed_input(dict_block_bytes, with_summary, &reporter), &session)));
    EXPECT_EQ(reporter.optional_holders_.size(), with_summary ? 1 : 0);
    assert_ok(push_all(terms, session));
    assert_ok(session->finish());
    EXPECT_TRUE(reporter.optional_holders_.empty());
    EXPECT_EQ(reporter.optional_current_.load(), 0U);
    assert_ok(compound.finish());
    EXPECT_EQ(has_summary(&file), with_summary && dict_block_bytes == 256);
}

} // namespace

// The summary is optional, so every hard limit that is enough for an index without it must also be
// enough for the same index with it.
TEST(SniiDictGramSummaryWalk, SummaryFailsNoBuildThatFitsWithoutIt) {
    for (const auto& [term_count, dict_block_bytes] :
         {std::pair<uint32_t, uint32_t> {3, 64}, std::pair<uint32_t, uint32_t> {40, 256}}) {
        SCOPED_TRACE(term_count);
        const std::vector<writer::TermPostings> terms = short_terms_then_a_long_one(term_count);
        uint32_t fit_without = 0;
        uint32_t kept = 0;
        uint32_t dropped = 0;
        for (uint64_t left = 2048; left <= 512 * 1024; left += 2048) {
            SCOPED_TRACE(left);
            MemoryFile plain;
            MemoryFile summarized;
            const bool without = fits(build_with_memory_left(terms, dict_block_bytes, left,
                                                             /*with_summary=*/false, &plain));
            const bool with = fits(build_with_memory_left(terms, dict_block_bytes, left,
                                                          /*with_summary=*/true, &summarized));
            EXPECT_TRUE(with || !without);
            EXPECT_FALSE(without && has_summary(&plain));
            fit_without += without ? 1 : 0;
            if (with) {
                ++(has_summary(&summarized) ? kept : dropped);
            }
        }
        EXPECT_GT(fit_without, 0U);
        EXPECT_GT(kept, 0U);
        EXPECT_GT(dropped, 0U);
    }
}

// A dictionary that is still in memory moves to disk when a section written after it needs the room.
// So once a limit is enough, every larger one is, although fewer dictionaries spill while they grow.
TEST(SniiDictGramSummaryWalk, FinalSectionsMoveTheDictionaryToDisk) {
    // The block of the long key keeps a large buffer, and the NULL bitmap needs another.
    std::vector<PostingDoc> docs;
    for (uint32_t i = 0; i < 512; ++i) {
        docs.push_back({.docid = 2 * i + 1, .positions = {i % 7}});
    }
    const std::vector<writer::TermPostings> terms = {
            make_term(std::string(256 << 10, 'a'), std::move(docs))};
    std::vector<uint32_t> null_docids;
    for (uint32_t i = 0; i < 8192; ++i) {
        null_docids.push_back(2 * i);
    }
    MemoryFile roomy;
    assert_ok(build_with_memory_left(terms, 1 << 20, uint64_t {1} << 30, /*with_summary=*/false,
                                     &roomy, null_docids));

    uint32_t fit = 0;
    for (uint64_t left = 200 * 1024; left <= 400 * 1024; left += 2048) {
        SCOPED_TRACE(left);
        MemoryFile tight;
        if (fits(build_with_memory_left(terms, 1 << 20, left, /*with_summary=*/false, &tight,
                                        null_docids))) {
            ++fit;
            EXPECT_EQ(tight.data(), roomy.data());
        } else {
            EXPECT_EQ(fit, 0U);
        }
    }
    EXPECT_GT(fit, 0U);
}

// Moving an empty dictionary to disk frees nothing, so optional memory gives way at once.
TEST(SniiDictGramSummaryWalk, AnEmptyDictionaryIsNotMovedToDisk) {
    constexpr uint64_t kCap = uint64_t {1} << 40;
    writer::MemoryReporter reporter(nullptr, kCap);
    writer::MemoryReporter::Reservation optional = reporter.make_optional_reservation();
    const auto holder = reporter.add_optional_holder([&optional] { optional.reset(); });
    MemoryFile file;
    writer::SniiCompoundWriter compound(&file);
    writer::SniiStreamedIndexSession* session = nullptr;
    // Every row is NULL.
    writer::SniiIndexInput input = streamed_input(256, /*with_summary=*/false, &reporter);
    input.doc_count = 8192;
    for (uint32_t docid = 0; docid < input.doc_count; ++docid) {
        input.null_docids.push_back(docid);
    }
    ASSERT_NO_FATAL_FAILURE(assert_ok(compound.begin_streamed_index(std::move(input), &session)));
    assert_ok(optional.set_bytes(1 << 20));
    writer::MemoryReporter::Reservation taken = reporter.make_reservation();
    assert_ok(taken.try_set_bytes(kCap - reporter.current_bytes()));
    assert_ok(session->finish());
    EXPECT_EQ(optional.bytes(), 0U);
    ASSERT_EQ(compound.indexes_.size(), 1U);
    EXPECT_FALSE(compound.indexes_.front()->dict_buf_.spilled());
    assert_ok(compound.finish());
    reporter.remove_optional_holder(holder);
}

// A merge opens all its destinations before it routes the first term. One that is still empty when
// another needs memory has none to give, so it keeps its chance of a summary.
TEST(SniiDictGramSummaryWalk, AnEmptyIndexKeepsItsSummaryWhenAnotherNeedsRoom) {
    constexpr uint64_t kCap = uint64_t {1} << 40;
    writer::MemoryReporter reporter(nullptr, kCap);
    const std::vector<writer::TermPostings> terms = short_terms_then_a_long_one(40);
    std::array<MemoryFile, 2> files;
    std::array<std::unique_ptr<writer::SniiCompoundWriter>, 2> compounds;
    std::array<writer::SniiStreamedIndexSession*, 2> sessions = {nullptr, nullptr};
    for (size_t i = 0; i < files.size(); ++i) {
        compounds[i] = std::make_unique<writer::SniiCompoundWriter>(&files[i]);
        ASSERT_NO_FATAL_FAILURE(assert_ok(compounds[i]->begin_streamed_index(
                streamed_input(256, /*with_summary=*/true, &reporter), &sessions[i])));
    }
    assert_ok(push_all(terms, sessions[1]));
    {
        writer::MemoryReporter::Reservation pressure = reporter.make_reservation();
        assert_ok(pressure.set_bytes(kCap - reporter.current_bytes()));
        assert_ok(pressure.set_bytes(pressure.bytes() + 1));
    }
    assert_ok(push_all(terms, sessions[0]));
    for (size_t i = 0; i < files.size(); ++i) {
        assert_ok(sessions[i]->finish());
        assert_ok(compounds[i]->finish());
    }
    EXPECT_TRUE(has_summary(files.data()));
    EXPECT_FALSE(has_summary(&files[1]));
}

// The reporter of a merge serves many indexes, so one that is written leaves its list of holders.
TEST(SniiDictGramSummaryWalk, AWrittenIndexHoldsNoOptionalMemory) {
    const std::vector<writer::TermPostings> terms = short_terms_then_a_long_one(40);
    for (const bool with_summary : {false, true}) {
        // A block of 1 MiB takes all the terms, and a single block needs no summary.
        for (const uint32_t dict_block_bytes : {256U, 1U << 20}) {
            SCOPED_TRACE(::testing::Message() << with_summary << " " << dict_block_bytes);
            write_and_check_optional_memory(terms, dict_block_bytes, with_summary);
        }
    }
}

namespace {

// Writes blocks of about 64 KiB, most of it postings that are staged beside the block. Compressing a
// block makes the largest reservation: *largest gets its size, *held the posting memory around it.
Status build_blocks_of_staged_postings(uint64_t postings_limit, int64_t* largest, int64_t* held) {
    *largest = 0;
    *held = 0;
    writer::MemoryReporter reporter(
            [&](int64_t delta) {
                if (delta > *largest) {
                    *largest = delta;
                    *held = static_cast<int64_t>(reporter.postings_current_bytes()) - delta;
                }
            },
            uint64_t {1} << 40, writer::MemoryReporter::CapPolicy::kHardLimit, postings_limit);
    // Each term brings about 200 bytes of postings to its dictionary entry.
    std::vector<writer::TermPostings> terms(200);
    for (uint32_t i = 0; i < terms.size(); ++i) {
        terms[i].term = {'k', static_cast<char>('a' + i / 26), static_cast<char>('a' + i % 26)};
        terms[i].retain_positions = false;
        for (uint32_t doc = 0; doc < 110; ++doc) {
            terms[i].docids.push_back(i + doc * 20011);
        }
    }
    writer::SniiIndexInput input = streamed_input(32 * 1024, /*with_summary=*/true, &reporter);
    input.config = format::IndexConfig::kDocsOnly;
    input.doc_count = 3'000'000;
    MemoryFile file;
    writer::SniiCompoundWriter compound(&file);
    writer::SniiStreamedIndexSession* session = nullptr;
    RETURN_IF_ERROR(compound.begin_streamed_index(std::move(input), &session));
    RETURN_IF_ERROR(push_all(terms, session));
    RETURN_IF_ERROR(session->finish());
    return compound.finish();
}

} // namespace

// The buffers that stage the postings of a block serve the next block too, unless compression needs
// their room.
TEST(SniiDictGramSummaryWalk, StagingBuffersMakeWayForCompressionOnly) {
    int64_t largest = 0;
    int64_t held = 0;
    assert_ok(build_blocks_of_staged_postings(32ULL << 20, &largest, &held));
    // The 64 KiB of plain bytes and the staging buffers.
    EXPECT_GT(held, 96 * 1024);

    int64_t retried = 0;
    int64_t held_by_retry = 0;
    assert_ok(build_blocks_of_staged_postings(largest + held - 1, &retried, &held_by_retry));
    EXPECT_EQ(retried, largest);
    EXPECT_LT(held_by_retry, held);
}

// An import hands its reporter over only after the index is added, so the writer that the compound
// keeps must not use the reporter afterwards.
TEST(SniiDictGramSummaryWalk, ImportReporterMayGoBeforeTheWriter) {
    auto reporter = std::make_unique<writer::MemoryReporter>(
            nullptr, uint64_t {1} << 30, writer::MemoryReporter::CapPolicy::kSpillThreshold);
    writer::SniiIndexInput input = index_input(corpus(), /*with_summary=*/true);
    input.mem_reporter = reporter.get();
    MemoryFile file;
    writer::SniiCompoundWriter compound(&file);
    assert_ok(compound.add_logical_index(input));
    EXPECT_EQ(reporter->current_bytes(), 0);
    reporter.reset();
    assert_ok(compound.finish());
}

// When all dictionary blocks fit in resident_dict_blocks_ (<= 256 KiB), scanning them in memory
// performs zero file I/O and must not issue a read_at for dict_gram_summary.
TEST(SniiDictGramSummaryWalk, ResidentDictionarySkipsSummaryFileRead) {
    MemoryFile file;
    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(build_terms(corpus(), /*with_summary=*/true, &file, &segment_reader, &index_reader,
                          /*resident_dict=*/true));
    const format::RegionRef summary = index_reader.section_refs().dict_gram_summary;
    ASSERT_GT(summary.length, 0U);
    SniiIndexSource source(index_reader);
    assert_ok(warm(source));

    file.clear_reads();
    std::vector<std::string> terms;
    uint64_t visited = 0;
    assert_ok(expand(source, index_query::TermPatternKind::kContains, "cache", &terms, &visited));
    EXPECT_EQ(terms, kLiteralTerms);
    EXPECT_EQ(reads_of(file, summary), 0U);
    EXPECT_TRUE(file.reads().empty());
}

namespace {

std::string make_high_entropy_gram_term(char prefix, uint32_t start_id, uint32_t record_count) {
    std::string out;
    out.reserve(1 + static_cast<size_t>(record_count) * 4);
    out.push_back(prefix);
    for (uint32_t k = 0; k < record_count; ++k) {
        const uint32_t id = start_id + k;
        out.push_back(static_cast<char>(2 + (id % 126)));
        out.push_back(static_cast<char>(2 + ((id / 126) % 126)));
        out.push_back(static_cast<char>(2 + ((id / (126 * 126)) % 126)));
        out.push_back('\x01');
    }
    return out;
}

int64_t build_with_spill_reporter_peak(std::vector<std::string> vocab, uint32_t* summary_length) {
    int64_t live = 0;
    int64_t peak = 0;
    writer::MemoryReporter reporter(
            [&](int64_t delta) {
                live += delta;
                peak = std::max(peak, live);
            },
            /*cap_bytes=*/512ULL << 20, writer::MemoryReporter::CapPolicy::kSpillThreshold);
    std::ranges::sort(vocab);
    writer::SniiIndexInput input = index_input(vocab, /*with_summary=*/true);
    input.mem_reporter = &reporter;

    MemoryFile file;
    writer::SniiCompoundWriter compound(&file);
    assert_ok(compound.add_logical_index(input));
    assert_ok(compound.finish());

    SniiSegmentReader segment_reader;
    LogicalIndexReader index_reader;
    assert_ok(SniiSegmentReader::open(&file, &segment_reader));
    assert_ok(segment_reader.open_index(kIndexId, kIndexSuffix, &index_reader));
    *summary_length = index_reader.section_refs().dict_gram_summary.length;
    return peak;
}

} // namespace

// Under a spill-threshold reporter (ordinary ingestion, where no cap/64 hard byte limit applies),
// crossing kDictGramSummaryMaxGrams (131,072) must stop gram collection before doubling block or
// summary storage past the ceiling, both within a single block and across blocks.
TEST(SniiDictGramSummaryWalk, HighEntropyGramCeilingStopsBeforeGrowingSummary) {
    uint32_t single_block_summary_len = 1;
    const int64_t single_block_peak = build_with_spill_reporter_peak(
            {make_high_entropy_gram_term('a', 0, 350000), "zcache_probe"},
            &single_block_summary_len);
    EXPECT_EQ(single_block_summary_len, 0U);
    EXPECT_LT(single_block_peak, static_cast<int64_t>(8ULL << 20));

    uint32_t two_block_summary_len = 1;
    const int64_t two_block_peak = build_with_spill_reporter_peak(
            {make_high_entropy_gram_term('a', 0, 60000),
             make_high_entropy_gram_term('b', 200000, 60000), "zcache_probe"},
            &two_block_summary_len);
    EXPECT_EQ(two_block_summary_len, 0U);
    EXPECT_LT(two_block_peak, static_cast<int64_t>(10ULL << 20));
}

} // namespace doris::snii::reader
