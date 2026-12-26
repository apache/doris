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

// The SNII text read path must reject bytes whose checksums pass but whose meaning is wrong: a
// posting that disagrees with its dictionary entry or leaves the document domain, a section or a
// posting address outside where it may lie, and a dictionary block other than the one its
// directory entry names. The cases below build such bytes with valid checksums; one tests
// `check_window_docids` directly.

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/status.h"
#include "storage/index/inverted/query/exec/docid_sink.h"
#include "storage/index/inverted/snii/format/core_metadata.h"
#include "storage/index/inverted/snii/format/dict_block_directory.h"
#include "storage/index/inverted/snii/format/dict_entry.h"
#include "storage/index/inverted/snii/format/frq_prelude.h"
#include "storage/index/inverted/snii/query/internal/docid_posting_reader.h"
#include "storage/index/inverted/snii/reader/dict_block_cache.h"
#include "storage/index/inverted/snii/reader/logical_index_reader.h"
#include "storage/index/inverted/snii/reader/snii_postings_cursor.h"
#include "storage/index/inverted/snii/reader/snii_segment_reader.h"
#include "storage/index/inverted/snii/reader/windowed_posting.h"
#include "storage/index/inverted/snii/snii_container_test_util.h"
#include "storage/index/inverted/snii/snii_query_test_util.h"
#include "storage/index/inverted/snii/writer/snii_compound_writer.h"

namespace doris::snii::reader::snii_text_read_safety_test {

using snii_test::make_term;
using snii_test::MemoryFile;
using snii_test::PostingDoc;
using snii_test::ScopedEnv;
using snii_test::TextIndexMetadata;

constexpr uint64_t kBodyId = 41;
constexpr uint64_t kTitleId = 42;
constexpr const char* kBody = "body";
constexpr const char* kTitle = "title";
constexpr uint32_t kDocCount = 8000;
constexpr uint32_t kBodyGap = 1500;
constexpr uint32_t kTitleGap = 1501;
constexpr uint32_t kRareDoc = kDocCount - 10;
constexpr uint32_t kFillerTerms = 120;
constexpr uint32_t kBodyPosition = 1;
constexpr uint32_t kTitlePosition = 2;

bool is_corrupted(const Status& status) {
    return status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>();
}

// Rows [begin, end) holding the term once at `position`, except `missing`.
std::vector<PostingDoc> rows_holding(uint32_t begin, uint32_t end, uint32_t position,
                                     std::optional<uint32_t> missing = std::nullopt) {
    std::vector<PostingDoc> docs;
    for (uint32_t row = begin; row < end; ++row) {
        if (row != missing) {
            docs.push_back({.docid = row, .positions = {position}});
        }
    }
    return docs;
}

// About every 17th row: fewer rows than a windowed posting holds, with gaps too uneven to pack
// into the few bytes an inline posting may take.
std::vector<uint32_t> slim_rows() {
    std::vector<uint32_t> rows;
    for (uint32_t i = 0; i * 17 + 2 < kDocCount; ++i) {
        rows.push_back(i * 17 + i % 3);
    }
    return rows;
}

// The posting shapes the terms of text_index() take.
struct Shape {
    const char* term;
    format::DictEntryKind kind;
    format::DictEntryEnc enc;
};
constexpr Shape kShapes[] = {{.term = "gap",
                              .kind = format::DictEntryKind::kPodRef,
                              .enc = format::DictEntryEnc::kWindowed},
                             {.term = "rare",
                              .kind = format::DictEntryKind::kInline,
                              .enc = format::DictEntryEnc::kSlim},
                             {.term = "slim",
                              .kind = format::DictEntryKind::kPodRef,
                              .enc = format::DictEntryEnc::kSlim},
                             {.term = "wide",
                              .kind = format::DictEntryKind::kPodRef,
                              .enc = format::DictEntryEnc::kWindowed}};

// A text index over kDocCount rows. "gap" misses row `gap` and "wide" holds every row, both
// windowed; "slim" holds slim_rows() as one flat posting and "rare" one row inline. The filler
// terms spread the dictionary over many blocks.
writer::SniiIndexInput text_index(uint64_t index_id, const char* suffix, uint32_t gap,
                                  uint32_t position) {
    writer::SniiIndexInput input;
    input.index_id = index_id;
    input.index_suffix = suffix;
    input.config = format::IndexConfig::kDocsPositions;
    input.doc_count = kDocCount;
    input.encoded_norms.assign(kDocCount, 7);
    input.target_dict_block_bytes = 256;
    std::vector<PostingDoc> slim;
    for (uint32_t row : slim_rows()) {
        slim.push_back({.docid = row, .positions = {position}});
    }
    input.terms = {make_term("gap", rows_holding(0, kDocCount, position, gap)),
                   make_term("rare", {{.docid = kRareDoc, .positions = {position}}}),
                   make_term("slim", std::move(slim)),
                   make_term("wide", rows_holding(0, kDocCount, position))};
    for (uint32_t i = 0; i < kFillerTerms; ++i) {
        input.terms.push_back(
                make_term(fmt::format("filler_{:03}", i), {{.docid = i, .positions = {position}}}));
    }
    std::ranges::sort(input.terms, {}, &writer::TermPostings::term);
    return input;
}

writer::SniiIndexInput body_index() {
    return text_index(kBodyId, kBody, kBodyGap, kBodyPosition);
}

// Writes the indexes into one container, in order.
Status write_container(const std::vector<writer::SniiIndexInput>& inputs,
                       std::vector<uint8_t>* image) {
    MemoryFile file;
    writer::SniiCompoundWriter writer(&file);
    for (const writer::SniiIndexInput& input : inputs) {
        RETURN_IF_ERROR(writer.add_logical_index(input));
    }
    RETURN_IF_ERROR(writer.finish());
    *image = file.data();
    return Status::OK();
}

// One text index of a container, opened the way a query opens it.
struct OpenedIndex {
    MemoryFile file;
    SniiSegmentReader segment;
    LogicalIndexReader index;
};

Status open_text_index(const std::vector<uint8_t>& image, OpenedIndex* out,
                       uint64_t index_id = kBodyId, const char* suffix = kBody) {
    RETURN_IF_ERROR(out->file.append(Slice(image)));
    RETURN_IF_ERROR(SniiSegmentReader::open(&out->file, &out->segment));
    return out->segment.open_index(index_id, suffix, &out->index);
}

struct TermHit {
    format::DictEntry entry;
    uint64_t frq_base = 0;
    uint64_t prx_base = 0;
};

Status find_term(const LogicalIndexReader& index, std::string_view term, TermHit* out) {
    bool found = false;
    RETURN_IF_ERROR(index.lookup(term, &found, &out->entry, &out->frq_base, &out->prx_base));
    if (!found) {
        return Status::InternalError("term {} is not in the index", term);
    }
    return Status::OK();
}

// The rows a postings cursor lists for a term.
Status cursor_rows(const LogicalIndexReader& index, const TermHit& hit,
                   std::vector<uint32_t>* out) {
    out->clear();
    SniiPostingsCursor cursor(index, hit.entry, hit.frq_base, hit.prx_base, /*positions=*/false,
                              /*scoring=*/false, /*norms=*/nullptr);
    RETURN_IF_ERROR(cursor.open());
    while (true) {
        index_query::PostingsBlock block;
        bool eof = false;
        RETURN_IF_ERROR(cursor.next_block(&block, &eof));
        if (eof) {
            return Status::OK();
        }
        for (uint64_t i = 0; i < block.size(); ++i) {
            out->push_back(block.doc_at(i));
        }
    }
}

// The rows the docid union of a MATCH_ANY lists for a term.
Status streamed_rows(const LogicalIndexReader& index, const TermHit& hit,
                     std::vector<uint32_t>* out) {
    out->clear();
    const std::vector<query::internal::ResolvedDocidPosting> postings {
            {.entry = hit.entry, .frq_base = hit.frq_base, .prx_base = hit.prx_base}};
    index_query::VectorDocIdSink sink(*out);
    return query::internal::emit_docid_postings_streamed(index, postings, &sink);
}

// The positions a cursor reads for `row` after a prefetch of the window that holds it, the way a
// phrase query reads them.
Status prefetched_positions(SniiPostingsCursor* cursor, uint32_t row, std::vector<uint32_t>* out) {
    out->clear();
    const std::vector<uint32_t> candidates {row};
    RETURN_IF_ERROR(cursor->prefetch(&candidates, /*positions=*/true));
    index_query::PostingsBlock block;
    bool eof = false;
    RETURN_IF_ERROR(cursor->seek_block(row, &block, &eof));
    for (uint32_t ordinal = 0; !eof && ordinal < block.size(); ++ordinal) {
        if (block.doc_at(ordinal) == row) {
            index_query::PositionCursor* positions = nullptr;
            RETURN_IF_ERROR(cursor->open_positions(ordinal, &positions));
            return positions->append_remaining_positions(0, *out);
        }
    }
    return Status::InternalError("row {} is not in its block", row);
}

Status read_prelude(const std::vector<uint8_t>& image, const LogicalIndexReader& index,
                    const TermHit& hit, uint64_t* offset, format::FrqPreludeReader* out) {
    RETURN_IF_ERROR(prelude_abs_offset(index, hit.entry, hit.frq_base, offset));
    return format::FrqPreludeReader::open(
            Slice(image.data() + *offset, static_cast<size_t>(hit.entry.prelude_len)), out);
}

TextIndexMetadata& metadata_of(std::vector<TextIndexMetadata>* groups, uint64_t index_id) {
    const auto it = std::ranges::find(
            *groups, index_id, [](const TextIndexMetadata& group) { return group.entry.index_id; });
    DORIS_CHECK(it != groups->end());
    return *it;
}

// The cases below rely on these shapes; a metadata rewrite leaves the dictionary as it is.
TEST(SniiTextReadSafety, FixtureTermsTakeEveryPostingShape) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(write_container({body_index()}, &image).ok());
    OpenedIndex opened;
    ASSERT_TRUE(open_text_index(image, &opened).ok());
    for (const Shape& shape : kShapes) {
        TermHit hit;
        ASSERT_TRUE(find_term(opened.index, shape.term, &hit).ok()) << shape.term;
        EXPECT_EQ(hit.entry.kind, shape.kind) << shape.term;
        EXPECT_EQ(hit.entry.enc, shape.enc) << shape.term;
    }
}

TEST(SniiTextReadSafety, IntactPostingsListTheirRows) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(write_container({body_index()}, &image).ok());
    OpenedIndex opened;
    ASSERT_TRUE(open_text_index(image, &opened).ok());

    std::vector<uint32_t> wide(kDocCount);
    std::iota(wide.begin(), wide.end(), 0U);
    std::vector<uint32_t> gap = wide;
    std::erase(gap, kBodyGap);
    const std::vector<std::pair<const char*, std::vector<uint32_t>>> expected {
            {"gap", gap}, {"rare", {kRareDoc}}, {"slim", slim_rows()}, {"wide", wide}};
    for (const auto& [term, rows] : expected) {
        TermHit hit;
        ASSERT_TRUE(find_term(opened.index, term, &hit).ok()) << term;
        std::vector<uint32_t> listed;
        ASSERT_TRUE(cursor_rows(opened.index, hit, &listed).ok()) << term;
        EXPECT_EQ(listed, rows) << term;
        ASSERT_TRUE(streamed_rows(opened.index, hit, &listed).ok()) << term;
        EXPECT_EQ(listed, rows) << term;
    }
}

TEST(SniiTextReadSafety, SharedPreludeIsCheckedAgainstEachEntry) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(write_container({body_index()}, &image).ok());
    OpenedIndex opened;
    ASSERT_TRUE(open_text_index(image, &opened).ok());
    TermHit gap;
    ASSERT_TRUE(find_term(opened.index, "gap", &gap).ok());
    uint64_t offset = 0;
    format::FrqPreludeReader prelude;
    ASSERT_TRUE(read_prelude(image, opened.index, gap, &offset, &prelude).ok());
    ASSERT_TRUE(check_window_directory(prelude, gap.entry, kDocCount).ok());

    auto entry = gap.entry;
    ++entry.prx_len;
    EXPECT_TRUE(is_corrupted(check_window_directory(prelude, entry, kDocCount)));
    entry = gap.entry;
    ++entry.frq_len;
    EXPECT_TRUE(is_corrupted(check_window_directory(prelude, entry, kDocCount)));
    entry = gap.entry;
    // Without a bounds check, unsigned subtraction would recover the expected DD length.
    ASSERT_GT(prelude.dd_block_len(), 0);
    entry.prelude_len = std::numeric_limits<uint64_t>::max();
    entry.frq_len = prelude.dd_block_len() - 1;
    EXPECT_TRUE(is_corrupted(check_window_directory(prelude, entry, kDocCount)));
    EXPECT_TRUE(is_corrupted(check_window_directory(prelude, gap.entry, kDocCount - 1)));
}

// Raising the document count of the window that misses a row makes it claim every row of its
// range, so a reader that does not add the counts up against df lists the missing row.
TEST(SniiTextReadSafety, WindowedPostingHoldingMoreRowsThanDfIsCorrupted) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(write_container({body_index()}, &image).ok());
    const Status patched = snii_test::raise_sparse_window_doc_count(&image, kBodyId, kBody, "gap");
    ASSERT_TRUE(patched.ok()) << patched;

    OpenedIndex opened;
    ASSERT_TRUE(open_text_index(image, &opened).ok());
    TermHit gap;
    ASSERT_TRUE(find_term(opened.index, "gap", &gap).ok());
    std::vector<uint32_t> rows;
    Status status = cursor_rows(opened.index, gap, &rows);
    EXPECT_TRUE(is_corrupted(status))
            << status << "; listed the missing row: " << std::ranges::binary_search(rows, kBodyGap);
    status = streamed_rows(opened.index, gap, &rows);
    EXPECT_TRUE(is_corrupted(status))
            << status << "; listed the missing row: " << std::ranges::binary_search(rows, kBodyGap);

    // A prelude another cursor of the term parsed is checked the same way.
    auto shared = std::make_shared<format::FrqPreludeReader>();
    uint64_t prelude_offset = 0;
    ASSERT_TRUE(read_prelude(image, opened.index, gap, &prelude_offset, shared.get()).ok());
    SniiPostingsCursor cursor(opened.index, gap.entry, gap.frq_base, gap.prx_base,
                              /*positions=*/false, /*scoring=*/false, /*norms=*/nullptr);
    cursor.set_prelude(std::move(shared));
    status = cursor.open();
    EXPECT_TRUE(is_corrupted(status)) << status;
}

// Lowering the last docid of the window that misses a row makes that window look full, and the
// next window then decodes from a base one lower. Every count still adds up, so only a reader that
// checks the decoded docids against their window row refuses the shifted rows.
TEST(SniiTextReadSafety, DecodedDocidsOutsideTheirWindowRowAreCorrupted) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(write_container({body_index()}, &image).ok());
    const Status patched = snii_test::patch_window_rows(
            &image, kBodyId, kBody, "gap", [](std::vector<format::WindowMeta>* windows) {
                uint32_t sparse = 0;
                RETURN_IF_ERROR(snii_test::find_sparse_window(*windows, "gap", &sparse));
                --(*windows)[sparse].last_docid;
                return Status::OK();
            });
    ASSERT_TRUE(patched.ok()) << patched;

    OpenedIndex opened;
    ASSERT_TRUE(open_text_index(image, &opened).ok());
    TermHit gap;
    ASSERT_TRUE(find_term(opened.index, "gap", &gap).ok());
    std::vector<uint32_t> rows;
    Status status = cursor_rows(opened.index, gap, &rows);
    EXPECT_TRUE(is_corrupted(status))
            << status << "; listed the missing row: " << std::ranges::binary_search(rows, kBodyGap);
    status = streamed_rows(opened.index, gap, &rows);
    EXPECT_TRUE(is_corrupted(status))
            << status << "; listed the missing row: " << std::ranges::binary_search(rows, kBodyGap);
    DecodedPosting posting;
    status = read_windowed_posting(opened.index, gap.entry, gap.frq_base, gap.prx_base,
                                   /*want_positions=*/true, &posting);
    EXPECT_TRUE(is_corrupted(status)) << status << "; decoded " << posting.docids.size() << " rows";
}

// A decoded window must hold its row's count, end at its row's last docid and, after window 0,
// start above its row's base.
TEST(SniiTextReadSafety, WindowDocidCheckComparesTheDocidsWithTheWindowRow) {
    const format::WindowMeta first {.last_docid = 9, .win_base = 0, .doc_count = 3};
    const format::WindowMeta later {.last_docid = 20, .win_base = 9, .doc_count = 3};
    EXPECT_TRUE(check_window_docids(std::vector<uint32_t> {0, 4, 9}, first, 0).ok());
    EXPECT_TRUE(check_window_docids(std::vector<uint32_t> {10, 15, 20}, later, 1).ok());

    const std::pair<std::vector<uint32_t>, const format::WindowMeta*> wrong[] = {
            {{4, 9}, &first},      {{0, 4, 8}, &first},    {{0, 4, 10}, &first},
            {{9, 15, 20}, &later}, {{10, 15, 19}, &later}, {{}, &later}};
    for (const auto& [docids, meta] : wrong) {
        const uint32_t window = meta == &first ? 0 : 1;
        EXPECT_TRUE(is_corrupted(check_window_docids(docids, *meta, window)))
                << fmt::format("window {}: {}", window, fmt::join(docids, ","));
    }
}

// Core counts fewer rows than the postings reach. Every posting shape must refuse the rows past
// the count instead of handing them on.
TEST(SniiTextReadSafety, PostingRowsPastTheDocumentCountAreCorrupted) {
    constexpr uint32_t kShrunkDocCount = 3000;
    std::vector<uint8_t> image;
    ASSERT_TRUE(write_container({body_index()}, &image).ok());
    std::vector<uint8_t> shrunk;
    ASSERT_TRUE(snii_test::rewrite_metadata(
                        image,
                        [](std::vector<TextIndexMetadata>* groups) {
                            format::CoreMetadata& core = groups->front().core;
                            core.stats.doc_count = kShrunkDocCount;
                            core.stats.indexed_doc_count = kShrunkDocCount;
                            // Norms describe rows by docid, so they go with the rows.
                            core.section_refs.norms = {};
                            core.section_refs.sparse_norms = {};
                        },
                        &shrunk)
                        .ok());
    OpenedIndex opened;
    ASSERT_TRUE(open_text_index(shrunk, &opened).ok());

    for (const Shape& shape : kShapes) {
        TermHit hit;
        ASSERT_TRUE(find_term(opened.index, shape.term, &hit).ok()) << shape.term;
        std::vector<uint32_t> rows;
        Status status = cursor_rows(opened.index, hit, &rows);
        EXPECT_TRUE(is_corrupted(status)) << shape.term << ": " << status << "; last row "
                                          << (rows.empty() ? 0 : rows.back());
        status = streamed_rows(opened.index, hit, &rows);
        EXPECT_TRUE(is_corrupted(status)) << shape.term << ": " << status << "; last row "
                                          << (rows.empty() ? 0 : rows.back());
    }
}

using SectionField = format::RegionRef format::SectionRefs::*;

constexpr std::pair<const char*, SectionField> kSections[] = {
        {"dict_region", &format::SectionRefs::dict_region},
        {"posting_region", &format::SectionRefs::posting_region},
        {"norms", &format::SectionRefs::norms},
        {"null_bitmap", &format::SectionRefs::null_bitmap},
        {"bsbf", &format::SectionRefs::bsbf},
        {"sparse_norms", &format::SectionRefs::sparse_norms},
        {"dict_gram_summary", &format::SectionRefs::dict_gram_summary}};

// Sets one section ref of the first index. An index has dense or sparse norms, not both, so
// setting one drops the other.
void set_section(std::vector<TextIndexMetadata>* groups, SectionField field,
                 const format::RegionRef& ref) {
    format::SectionRefs& sections = groups->front().core.section_refs;
    if (field == &format::SectionRefs::norms) {
        sections.sparse_norms = {};
    } else if (field == &format::SectionRefs::sparse_norms) {
        sections.norms = {};
    }
    sections.*field = ref;
}

// Every section of a Core lies before the metadata groups. One that reaches into them would read
// metadata, or another index's bytes, as its own.
TEST(SniiTextReadSafety, OpenRejectsSectionsReachingIntoTheMetadataArea) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(write_container({body_index()}, &image).ok());
    uint64_t area_end = 0;
    ASSERT_TRUE(snii_test::metadata_area_begin(image, &area_end).ok());
    for (const auto& [name, field] : kSections) {
        std::vector<uint8_t> bad;
        const Status rewritten = snii_test::rewrite_metadata(
                image,
                [&](std::vector<TextIndexMetadata>* groups) {
                    const format::RegionRef& section = groups->front().core.section_refs.*field;
                    const uint64_t begin = section.length == 0 ? area_end - 1 : section.offset;
                    set_section(groups, field, {.offset = begin, .length = area_end + 1 - begin});
                },
                &bad);
        ASSERT_TRUE(rewritten.ok()) << name << ": " << rewritten;
        OpenedIndex opened;
        const Status status = open_text_index(bad, &opened);
        EXPECT_TRUE(is_corrupted(status)) << name << ": " << status;
    }
}

// The section starts inside the physical area, and its end, offset + length, wraps past 2^64 back
// into the area, so only the length check can reject it.
TEST(SniiTextReadSafety, OpenRejectsASectionWhoseEndWraps) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(write_container({body_index()}, &image).ok());
    uint64_t area_end = 0;
    ASSERT_TRUE(snii_test::metadata_area_begin(image, &area_end).ok());
    for (const auto& [name, field] : kSections) {
        std::vector<uint8_t> bad;
        const Status rewritten = snii_test::rewrite_metadata(
                image,
                [&](std::vector<TextIndexMetadata>* groups) {
                    set_section(groups, field,
                                {.offset = area_end - 1,
                                 .length = std::numeric_limits<uint64_t>::max()});
                },
                &bad);
        ASSERT_TRUE(rewritten.ok()) << name << ": " << rewritten;
        OpenedIndex opened;
        const Status status = open_text_index(bad, &opened);
        EXPECT_TRUE(is_corrupted(status)) << name << ": " << status;
    }
}

// An index without norms or a bloom filter records those sections with zero length.
TEST(SniiTextReadSafety, OpenAcceptsEmptyOptionalSections) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(write_container({body_index()}, &image).ok());
    std::vector<uint8_t> bare;
    ASSERT_TRUE(snii_test::rewrite_metadata(
                        image,
                        [](std::vector<TextIndexMetadata>* groups) {
                            format::SectionRefs& sections = groups->front().core.section_refs;
                            sections.norms = {};
                            sections.sparse_norms = {};
                            sections.bsbf = {};
                        },
                        &bare)
                        .ok());
    OpenedIndex opened;
    const Status status = open_text_index(bare, &opened);
    ASSERT_TRUE(status.ok()) << status;
    TermHit wide;
    ASSERT_TRUE(find_term(opened.index, "wide", &wide).ok());
    std::vector<uint32_t> rows;
    ASSERT_TRUE(cursor_rows(opened.index, wide, &rows).ok());
    EXPECT_EQ(rows.size(), kDocCount);
}

// The prelude address of a windowed posting was only checked against overflow. Pointed at the
// same term of the next index, the posting reads that index's rows.
TEST(SniiTextReadSafety, WindowedPostingOutsideThePostingRegionIsCorrupted) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(
            write_container({body_index(), text_index(kTitleId, kTitle, kTitleGap, kBodyPosition)},
                            &image)
                    .ok());
    OpenedIndex body;
    ASSERT_TRUE(open_text_index(image, &body).ok());
    OpenedIndex title;
    ASSERT_TRUE(open_text_index(image, &title, kTitleId, kTitle).ok());
    TermHit body_gap;
    ASSERT_TRUE(find_term(body.index, "gap", &body_gap).ok());
    TermHit title_gap;
    ASSERT_TRUE(find_term(title.index, "gap", &title_gap).ok());
    ASSERT_EQ(body_gap.entry.prelude_len, title_gap.entry.prelude_len);
    ASSERT_EQ(body_gap.entry.frq_len, title_gap.entry.frq_len);
    uint64_t title_prelude = 0;
    ASSERT_TRUE(prelude_abs_offset(title.index, title_gap.entry, title_gap.frq_base, &title_prelude)
                        .ok());

    TermHit redirected = body_gap;
    redirected.entry.frq_off_delta =
            title_prelude - body.index.section_refs().posting_region.offset - body_gap.frq_base;
    std::vector<uint32_t> rows;
    Status status = streamed_rows(body.index, redirected, &rows);
    EXPECT_TRUE(is_corrupted(status))
            << status
            << "; lists the title's rows: " << !std::ranges::binary_search(rows, kTitleGap);

    SniiPostingsCursor cursor(body.index, redirected.entry, redirected.frq_base,
                              redirected.prx_base, /*positions=*/false, /*scoring=*/false,
                              /*norms=*/nullptr);
    const std::vector<uint32_t> candidates {kBodyGap, kTitleGap};
    status = cursor.prefetch(&candidates, /*positions=*/false);
    index_query::PostingsBlock block;
    bool eof = false;
    if (status.ok()) {
        status = cursor.seek_block(kTitleGap, &block, &eof);
    }
    EXPECT_TRUE(is_corrupted(status)) << status;
}

// The prx address of a windowed posting was summed without an overflow check, so a wrapped
// offset reached the positions of the index written before this one.
TEST(SniiTextReadSafety, WindowedPositionsAddressThatWrapsIsCorrupted) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(
            write_container({text_index(kTitleId, kTitle, kBodyGap, kTitlePosition), body_index()},
                            &image)
                    .ok());
    OpenedIndex body;
    ASSERT_TRUE(open_text_index(image, &body).ok());
    OpenedIndex title;
    ASSERT_TRUE(open_text_index(image, &title, kTitleId, kTitle).ok());
    TermHit body_gap;
    ASSERT_TRUE(find_term(body.index, "gap", &body_gap).ok());
    TermHit title_gap;
    ASSERT_TRUE(find_term(title.index, "gap", &title_gap).ok());
    // Row 10 is in the first window, whose positions frame is as long in the title as in the body.
    // A read through the wrong address lands on a valid frame, so only the address tells them
    // apart.
    uint64_t prelude_offset = 0;
    format::FrqPreludeReader body_prelude;
    ASSERT_TRUE(read_prelude(image, body.index, body_gap, &prelude_offset, &body_prelude).ok());
    format::FrqPreludeReader title_prelude;
    ASSERT_TRUE(read_prelude(image, title.index, title_gap, &prelude_offset, &title_prelude).ok());
    format::WindowMeta body_first;
    format::WindowMeta title_first;
    ASSERT_TRUE(body_prelude.window(0, &body_first).ok());
    ASSERT_TRUE(title_prelude.window(0, &title_first).ok());
    ASSERT_EQ(body_first.prx_off, title_first.prx_off);
    ASSERT_EQ(body_first.prx_len, title_first.prx_len);
    uint64_t title_prx = 0;
    uint64_t title_prx_len = 0;
    ASSERT_TRUE(title.index
                        .resolve_prx_window(title_gap.entry, title_gap.prx_base, &title_prx,
                                            &title_prx_len)
                        .ok());
    ASSERT_LT(title_prx, body.index.section_refs().posting_region.offset);

    TermHit redirected = body_gap;
    redirected.entry.prx_off_delta =
            title_prx - body.index.section_refs().posting_region.offset - body_gap.prx_base;
    SniiPostingsCursor cursor(body.index, redirected.entry, redirected.frq_base,
                              redirected.prx_base, /*positions=*/true, /*scoring=*/false,
                              /*norms=*/nullptr);
    std::vector<uint32_t> positions;
    const Status status = prefetched_positions(&cursor, 10, &positions);
    EXPECT_TRUE(is_corrupted(status))
            << status << "; positions " << fmt::format("{}", fmt::join(positions, ","));
}

// The first term of block `ordinal` of the body index.
Status first_term_of_block(const std::vector<uint8_t>& image, uint32_t ordinal, std::string* out) {
    OpenedIndex opened;
    RETURN_IF_ERROR(open_text_index(image, &opened));
    std::vector<format::DictEntry> entries;
    uint64_t frq_base = 0;
    uint64_t prx_base = 0;
    RETURN_IF_ERROR(opened.index.decode_dict_block(ordinal, &entries, &frq_base, &prx_base));
    *out = entries.front().term;
    return Status::OK();
}

// Moves the body's directory refs from block 1 on to the next block, and its last ref to the
// first block of the title. The refs stay ascending, so the directory still decodes.
void shift_body_blocks(std::vector<TextIndexMetadata>* groups) {
    std::vector<format::BlockRef>& blocks = metadata_of(groups, kBodyId).blocks;
    DORIS_CHECK_GE(blocks.size(), 4);
    std::move(blocks.begin() + 2, blocks.end(), blocks.begin() + 1);
    blocks.back() = metadata_of(groups, kTitleId).blocks.front();
}

// Also lets the body's dictionary region run over the title's first block, so the shifted refs
// stay inside it.
void shift_body_blocks_within_region(std::vector<TextIndexMetadata>* groups) {
    shift_body_blocks(groups);
    const format::BlockRef& last = metadata_of(groups, kBodyId).blocks.back();
    format::RegionRef& region = metadata_of(groups, kBodyId).core.section_refs.dict_region;
    region.length = last.offset + last.length - region.offset;
}

Status two_index_image(std::vector<uint8_t>* image) {
    return write_container({body_index(), text_index(kTitleId, kTitle, kTitleGap, kTitlePosition)},
                           image);
}

// Opens the body index and looks `term` up, returning the first error.
Status open_and_lookup(const std::vector<uint8_t>& image, std::string_view term, bool* found) {
    OpenedIndex opened;
    RETURN_IF_ERROR(open_text_index(image, &opened));
    TermHit hit;
    return opened.index.lookup(term, found, &hit.entry, &hit.frq_base, &hit.prx_base);
}

// A block directory ref past the index's dictionary region reaches another index's block, and the
// lookup would answer from the wrong dictionary. With no block kept in memory, the open reads no
// block, so only the region check can fail it.
TEST(SniiTextReadSafety, BlockRefPastTheDictionaryRegionIsCorrupted) {
    const ScopedEnv on_demand("SNII_DICT_RESIDENT_MAX", "0");
    std::vector<uint8_t> image;
    ASSERT_TRUE(two_index_image(&image).ok());
    std::vector<uint8_t> bad;
    ASSERT_TRUE(snii_test::rewrite_metadata(image, shift_body_blocks, &bad).ok());

    OpenedIndex opened;
    const Status status = open_text_index(bad, &opened);
    EXPECT_TRUE(is_corrupted(status)) << status;
}

// Inside the region, a shifted ref still leads to a valid block; only its first term and its
// entry count show that it is not the block the directory entry names.
TEST(SniiTextReadSafety, BlockOtherThanTheDirectoryEntrysBlockIsCorrupted) {
    std::vector<uint8_t> image;
    ASSERT_TRUE(two_index_image(&image).ok());
    std::string term;
    ASSERT_TRUE(first_term_of_block(image, 1, &term).ok());
    std::vector<uint8_t> bad;
    ASSERT_TRUE(snii_test::rewrite_metadata(image, shift_body_blocks_within_region, &bad).ok());

    for (const char* resident_max : {"0", "1048576"}) {
        const ScopedEnv resident("SNII_DICT_RESIDENT_MAX", resident_max);
        bool found = false;
        const Status status = open_and_lookup(bad, term, &found);
        EXPECT_TRUE(is_corrupted(status))
                << "resident max " << resident_max << ": " << status << "; found " << found;
    }
}

TEST(SniiTextReadSafety, BatchLookupRejectsABlockOtherThanTheDirectoryEntrysBlock) {
    const ScopedEnv on_demand("SNII_DICT_RESIDENT_MAX", "0");
    std::vector<uint8_t> image;
    ASSERT_TRUE(two_index_image(&image).ok());
    std::string second;
    ASSERT_TRUE(first_term_of_block(image, 1, &second).ok());
    std::string fourth;
    ASSERT_TRUE(first_term_of_block(image, 3, &fourth).ok());
    const std::vector<std::string> terms {second, fourth};
    std::vector<uint8_t> bad;
    ASSERT_TRUE(snii_test::rewrite_metadata(image, shift_body_blocks_within_region, &bad).ok());

    OpenedIndex opened;
    ASSERT_TRUE(open_text_index(bad, &opened).ok());
    std::vector<LogicalIndexReader::BatchLookupResult> results;
    const Status status = opened.index.lookup_batch(terms, &results);
    EXPECT_TRUE(is_corrupted(status))
            << status << "; found "
            << std::ranges::count_if(results, &LogicalIndexReader::BatchLookupResult::found);
}

// A lookup that failed on a wrong block is kept neither by the term lookup cache nor by the
// request's block cache, so the next lookup reads the block again and fails again.
TEST(SniiTextReadSafety, FailedBlockLookupIsNotKept) {
    const ScopedEnv on_demand("SNII_DICT_RESIDENT_MAX", "0");
    std::vector<uint8_t> image;
    ASSERT_TRUE(two_index_image(&image).ok());
    std::string term;
    ASSERT_TRUE(first_term_of_block(image, 1, &term).ok());
    std::vector<uint8_t> bad;
    ASSERT_TRUE(snii_test::rewrite_metadata(image, shift_body_blocks_within_region, &bad).ok());

    OpenedIndex opened;
    ASSERT_TRUE(open_text_index(bad, &opened).ok());
    opened.index.enable_term_lookup_cache();
    DictBlockCache blocks;
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool found = false;
        TermHit hit;
        const Status status = opened.index.lookup(term, &found, &hit.entry, &hit.frq_base,
                                                  &hit.prx_base, &blocks);
        EXPECT_TRUE(is_corrupted(status))
                << "attempt " << attempt << ": " << status << "; found " << found;
    }
    EXPECT_EQ(blocks.size(), 0);
}

} // namespace doris::snii::reader::snii_text_read_safety_test
