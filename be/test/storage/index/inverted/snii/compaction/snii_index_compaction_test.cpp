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

#include "storage/index/inverted/snii/compaction/snii_index_compaction.h"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "storage/index/inverted/query/exec/term_pattern.h"
#include "storage/index/inverted/snii/compaction/posting_run_merger.h"
#include "storage/index/inverted/snii/format/norms_pod.h"
#include "storage/index/inverted/snii/io/file_writer.h"
#include "storage/index/inverted/snii/reader/logical_index_reader.h"
#include "storage/index/inverted/snii/reader/snii_index_source.h"
#include "storage/index/inverted/snii/reader/snii_segment_reader.h"
#include "storage/index/inverted/snii/snii_query_oracle.h"
#include "storage/index/inverted/snii/snii_query_test_util.h"
#include "storage/index/inverted/snii/writer/snii_compound_writer.h"
#include "storage/rowid_conversion.h"

namespace {

using namespace doris::snii;            // NOLINT
using namespace doris::snii::snii_test; // NOLINT
using compaction::RowIdConversionMap;
using compaction::SniiPlainT2MergePlan;
using compaction::ValidatedRowIdConversion;
using query::phrase_query;
using query::term_query;
using writer::SniiCompoundWriter;
using writer::SniiIndexInput;
using writer::SniiStreamedIndexSession;
using writer::TermPostings;
using writer::MemoryReporter;
namespace index_query = doris::index_query;
namespace inverted_index = doris::segment_v2::inverted_index;

constexpr uint64_t kIndexId = 41;
constexpr std::string_view kIndexSuffix = "body";
constexpr std::pair<uint32_t, uint32_t> kDeleted = {std::numeric_limits<uint32_t>::max(),
                                                    std::numeric_limits<uint32_t>::max()};

struct OpenedIndex {
    MemoryFile file;
    reader::SniiSegmentReader segment;
    reader::LogicalIndexReader index;
};

SniiIndexInput make_input(uint32_t doc_count, std::vector<uint32_t> null_docids,
                          std::vector<TermPostings> terms) {
    SniiIndexInput input;
    input.index_id = kIndexId;
    input.index_suffix = kIndexSuffix;
    input.config = format::IndexConfig::kDocsPositions;
    input.doc_count = doc_count;
    input.null_docids = std::move(null_docids);
    input.terms = std::move(terms);
    return input;
}

SniiIndexInput make_docs_only_input(uint32_t doc_count, std::vector<uint32_t> null_docids,
                                    std::vector<TermPostings> terms) {
    SniiIndexInput input = make_input(doc_count, std::move(null_docids), std::move(terms));
    input.config = format::IndexConfig::kDocsOnly;
    return input;
}

// T2 input with norms (A2: analyzed indexes with positions always write norms). Caller-supplied
// norms must match per-document posting frequencies so compaction can rebuild identical bytes.
SniiIndexInput make_norms_input(uint32_t doc_count, std::vector<uint32_t> null_docids,
                                std::vector<uint8_t> norms, std::vector<TermPostings> terms) {
    SniiIndexInput input = make_input(doc_count, std::move(null_docids), std::move(terms));
    input.encoded_norms = std::move(norms);
    return input;
}

void build_index(SniiIndexInput input, OpenedIndex* out,
                 reader::LogicalIndexOpenMode open_mode = reader::LogicalIndexOpenMode::kQuery) {
    SniiCompoundWriter compound(&out->file);
    assert_ok(compound.add_logical_index(input));
    assert_ok(compound.finish());
    assert_ok(reader::SniiSegmentReader::open(&out->file, &out->segment));
    assert_ok(out->segment.open_index(kIndexId, kIndexSuffix, &out->index, open_mode));
}

std::vector<uint8_t> copy_region(const MemoryFile& file, const format::RegionRef& region) {
    EXPECT_LE(region.offset + region.length, file.data().size());
    if (region.offset + region.length > file.data().size()) {
        return {};
    }
    return {file.data().begin() + static_cast<ptrdiff_t>(region.offset),
            file.data().begin() + static_cast<ptrdiff_t>(region.offset + region.length)};
}

void expect_identical_index_image(MemoryFile* actual, MemoryFile* expected) {
    reader::SniiSegmentReader actual_segment;
    reader::SniiSegmentReader expected_segment;
    reader::LogicalIndexReader actual_index;
    reader::LogicalIndexReader expected_index;
    assert_ok(reader::SniiSegmentReader::open(actual, &actual_segment));
    assert_ok(reader::SniiSegmentReader::open(expected, &expected_segment));
    assert_ok(actual_segment.open_index(kIndexId, kIndexSuffix, &actual_index));
    assert_ok(expected_segment.open_index(kIndexId, kIndexSuffix, &expected_index));

    const format::SectionRefs& actual_refs = actual_index.section_refs();
    const format::SectionRefs& expected_refs = expected_index.section_refs();
    auto expect_region = [&](std::string_view name, const format::RegionRef& actual_region,
                             const format::RegionRef& expected_region) {
        SCOPED_TRACE(name);
        EXPECT_EQ(actual_region.offset, expected_region.offset);
        EXPECT_EQ(actual_region.length, expected_region.length);
        EXPECT_EQ(copy_region(*actual, actual_region), copy_region(*expected, expected_region));
    };
    expect_region("posting", actual_refs.posting_region, expected_refs.posting_region);
    expect_region("DICT", actual_refs.dict_region, expected_refs.dict_region);
    expect_region("norms", actual_refs.norms, expected_refs.norms);
    expect_region("null bitmap", actual_refs.null_bitmap, expected_refs.null_bitmap);
    expect_region("BSBF", actual_refs.bsbf, expected_refs.bsbf);

    EXPECT_EQ(actual->data(), expected->data()) << "complete SNII image differs";
}

std::unique_ptr<ValidatedRowIdConversion> make_validated_conversion(
        const RowIdConversionMap* conversion, const std::vector<uint32_t>& source_rows,
        const std::vector<uint32_t>& destination_rows) {
    std::unique_ptr<ValidatedRowIdConversion> validated;
    const Status status =
            ValidatedRowIdConversion::create(conversion, source_rows, destination_rows, &validated);
    EXPECT_TRUE(status.ok()) << status;
    return validated;
}

struct MergedPostingCopy {
    uint32_t destination = 0;
    uint32_t docid = 0;
    uint32_t frequency = 0;
    std::vector<uint32_t> positions;

    bool operator==(const MergedPostingCopy&) const = default;
};

struct MergedRunHarness {
    std::vector<std::unique_ptr<compaction::SniiPostingReadContext>> read_contexts;
    std::vector<std::unique_ptr<compaction::SniiPostingCursor>> cursors;
};

Status make_merged_run_harness(const std::vector<OpenedIndex*>& sources, std::string_view term,
                               const ValidatedRowIdConversion* rowid_conversion,
                               MergedRunHarness* harness) {
    for (size_t source_ordinal = 0; source_ordinal < sources.size(); ++source_ordinal) {
        bool found = false;
        format::DictEntry entry;
        uint64_t frq_base = 0;
        uint64_t prx_base = 0;
        RETURN_IF_ERROR(
                sources[source_ordinal]->index.lookup(term, &found, &entry, &frq_base, &prx_base));
        if (!found) {
            continue;
        }
        auto read_context = std::make_unique<compaction::SniiPostingReadContext>(
                &sources[source_ordinal]->index, /*total_read_ahead_budget_bytes=*/1U << 20);
        RETURN_IF_ERROR(read_context->init());
        auto cursor = std::make_unique<compaction::SniiPostingCursor>(
                read_context.get(), std::move(entry), frq_base, prx_base,
                static_cast<uint32_t>(source_ordinal), rowid_conversion);
        RETURN_IF_ERROR(cursor->init());
        harness->read_contexts.push_back(std::move(read_context));
        harness->cursors.push_back(std::move(cursor));
    }
    return Status::OK();
}

Status drain_merged_runs(compaction::MergedPostingRuns* runs, uint32_t max_run_docs,
                         std::vector<MergedPostingCopy>* output) {
    while (!runs->empty()) {
        const uint32_t destination = runs->next_destination();
        RETURN_IF_ERROR(runs->begin_destination(destination));
        while (true) {
            writer::PostingRunView run;
            bool has_run = false;
            RETURN_IF_ERROR(runs->next_run(max_run_docs, &run, &has_run));
            if (!has_run) {
                break;
            }
            EXPECT_FALSE(run.docids.empty());
            EXPECT_TRUE(run.freqs.empty() || run.freqs.size() == run.docids.size());
            EXPECT_TRUE(run.position_offsets.empty() ||
                        run.position_offsets.size() == run.docids.size() + 1);
            if (!run.position_offsets.empty()) {
                EXPECT_EQ(run.position_offsets.back() - run.position_offsets.front(),
                          run.positions_flat.size());
            }
            for (size_t ordinal = 0; ordinal < run.docids.size(); ++ordinal) {
                std::vector<uint32_t> positions;
                if (!run.position_offsets.empty()) {
                    const uint32_t position_base = run.position_offsets.front();
                    const uint32_t begin = run.position_offsets[ordinal] - position_base;
                    const uint32_t end = run.position_offsets[ordinal + 1] - position_base;
                    positions.assign(run.positions_flat.begin() + begin,
                                     run.positions_flat.begin() + end);
                }
                output->push_back({.destination = destination,
                                   .docid = run.docids[ordinal],
                                   .frequency = run.freqs.empty() ? 0 : run.freqs[ordinal],
                                   .positions = std::move(positions)});
            }
        }
    }
    return Status::OK();
}

std::vector<MergedPostingCopy> merge_posting_oracle(
        const std::vector<std::vector<PostingDoc>>& source_postings,
        const RowIdConversionMap& conversion) {
    std::vector<MergedPostingCopy> output;
    for (size_t source = 0; source < source_postings.size(); ++source) {
        for (const PostingDoc& posting : source_postings[source]) {
            const auto [destination, docid] = conversion[source][posting.docid];
            if (std::pair(destination, docid) == kDeleted) {
                continue;
            }
            output.push_back({.destination = destination,
                              .docid = docid,
                              .frequency = static_cast<uint32_t>(posting.positions.size()),
                              .positions = posting.positions});
        }
    }
    std::ranges::sort(output, [](const MergedPostingCopy& lhs, const MergedPostingCopy& rhs) {
        return std::pair(lhs.destination, lhs.docid) < std::pair(rhs.destination, rhs.docid);
    });
    return output;
}

// The terms of `index` that hold `literal`, found by walking its dictionary. *blocks_visited is the
// number of dictionary blocks the walk opened.
std::vector<std::string> terms_containing(const reader::LogicalIndexReader& index,
                                          std::string_view literal, uint64_t* blocks_visited) {
    reader::SniiIndexSource source(index);
    std::vector<std::string> terms;
    const auto walk = [&](std::string_view text) {
        index_query::TermPattern pattern;
        assert_ok(index_query::TermPattern::create(index_query::TermPatternKind::kContains, text,
                                                   &pattern));
        assert_ok(source.expand_terms(pattern, /*max_expansions=*/0, &terms));
    };
    // The first walk of a source also opens a block to look for internal terms.
    walk("zqzqz");
    EXPECT_TRUE(terms.empty());
    const uint64_t before = reader::prefix_walk_block_count();
    walk(literal);
    *blocks_visited = reader::prefix_walk_block_count() - before;
    return terms;
}

std::vector<TermPostings> source_zero_terms() {
    return {
            make_term("alpha", {{.docid = 0, .positions = {0}}, {.docid = 3, .positions = {0, 2}}}),
            make_term("beta", {{.docid = 0, .positions = {1}},
                               {.docid = 2, .positions = {0}},
                               {.docid = 3, .positions = {3}}}),
            make_term("gamma", {{.docid = 0, .positions = {2}}, {.docid = 2, .positions = {1}}}),
    };
}

std::vector<TermPostings> source_one_terms() {
    return {
            make_term("alpha", {{.docid = 0, .positions = {0}}}),
            make_term("beta", {{.docid = 1, .positions = {0}}}),
            make_term("gamma", {{.docid = 0, .positions = {1}}}),
    };
}

std::vector<TermPostings> destination_zero_terms() {
    return {
            make_term("alpha", {{.docid = 0, .positions = {0}}, {.docid = 1, .positions = {0}}}),
            make_term("beta", {{.docid = 0, .positions = {1}}, {.docid = 3, .positions = {0}}}),
            make_term("gamma", {{.docid = 0, .positions = {2}}, {.docid = 1, .positions = {1}}}),
    };
}

std::vector<TermPostings> destination_one_terms() {
    return {
            make_term("beta", {{.docid = 0, .positions = {0}}}),
            make_term("gamma", {{.docid = 0, .positions = {1}}}),
    };
}

void expect_query_semantics(const reader::LogicalIndexReader& index,
                            const std::vector<uint32_t>& alpha,
                            const std::vector<uint32_t>& alpha_beta,
                            const std::vector<uint32_t>& alpha_beta_gamma) {
    std::vector<uint32_t> docs;
    assert_ok(term_query(index, "alpha", &docs));
    EXPECT_EQ(docs, alpha);
    assert_ok(phrase_query(index, {"alpha", "beta"}, &docs));
    EXPECT_EQ(docs, alpha_beta);
    assert_ok(phrase_query(index, {"alpha", "beta", "gamma"}, &docs));
    EXPECT_EQ(docs, alpha_beta_gamma);
}

TEST(SniiIndexCompactionTest, DirectPostingRunsMatchPositionedOracleAcrossSources) {
    const std::vector<PostingDoc> source_zero_postings = {
            {.docid = 0, .positions = {1, 4}}, {.docid = 2, .positions = {8}},
            {.docid = 3, .positions = {2}},    {.docid = 4, .positions = {3, 8, 9}},
            {.docid = 6, .positions = {6}},
    };
    const std::vector<PostingDoc> source_one_postings = {
            {.docid = 0, .positions = {0}},     {.docid = 1, .positions = {1, 5}},
            {.docid = 2, .positions = {4}},     {.docid = 4, .positions = {11}},
            {.docid = 5, .positions = {7, 10}},
    };
    OpenedIndex source_zero;
    OpenedIndex source_one;
    build_index(make_input(/*doc_count=*/7, /*null_docids=*/ {},
                           {make_term("shared", source_zero_postings)}),
                &source_zero, reader::LogicalIndexOpenMode::kCompaction);
    build_index(make_input(/*doc_count=*/6, /*null_docids=*/ {},
                           {make_term("shared", source_one_postings)}),
                &source_one, reader::LogicalIndexOpenMode::kCompaction);

    const RowIdConversionMap conversion = {
            {{0, 0}, {0, 2}, kDeleted, {0, 4}, {1, 0}, {1, 2}, {1, 4}},
            {{0, 1}, {0, 3}, {0, 5}, {1, 1}, kDeleted, {1, 3}},
    };
    const std::vector<uint32_t> destination_rows = {6, 5};
    auto validated = make_validated_conversion(&conversion, {7, 6}, destination_rows);
    ASSERT_NE(validated, nullptr);

    MergedRunHarness harness;
    assert_ok(make_merged_run_harness({&source_zero, &source_one}, "shared", validated.get(),
                                      &harness));
    compaction::testing::reset_posting_run_merge_counters();
    compaction::MergedPostingRuns runs(std::move(harness.cursors), /*retain_positions=*/true,
                                       destination_rows, /*destination_doc_lengths=*/ {});
    assert_ok(runs.init());
    std::vector<MergedPostingCopy> got;
    assert_ok(drain_merged_runs(&runs, /*max_run_docs=*/2, &got));

    const std::vector<MergedPostingCopy> expected =
            merge_posting_oracle({source_zero_postings, source_one_postings}, conversion);
    EXPECT_EQ(got, expected);
    EXPECT_EQ(compaction::testing::posting_run_documents(), expected.size());
    EXPECT_EQ(compaction::testing::posting_run_shape_scan_documents(), expected.size());
    EXPECT_GT(compaction::testing::posting_run_emitted_runs(), 1U);
    EXPECT_EQ(compaction::testing::posting_run_legacy_fill_calls(), 0U);
    EXPECT_EQ(compaction::testing::posting_run_copied_documents(), 0U);
}

TEST(SniiIndexCompactionTest, MergesDeletesNullsAndInterleavedSourcesByteIdenticallyToRebuild) {
    OpenedIndex source_zero;
    OpenedIndex source_one;
    build_index(make_input(/*doc_count=*/4, /*null_docids=*/ {1}, source_zero_terms()),
                &source_zero, reader::LogicalIndexOpenMode::kCompaction);
    build_index(make_input(/*doc_count=*/3, /*null_docids=*/ {2}, source_one_terms()), &source_one);

    const RowIdConversionMap conversion = {
            {{0, 0}, {0, 2}, {1, 0}, kDeleted},
            {{0, 1}, {0, 3}, {1, 1}},
    };
    const std::vector<uint32_t> destination_rows = {4, 2};
    auto validated = make_validated_conversion(&conversion, {4, 3}, destination_rows);
    ASSERT_NE(validated, nullptr);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source_zero.index, &source_one.index}, *validated,
                                            /*total_read_ahead_budget_bytes=*/1U << 20, &plan));
    ASSERT_NE(plan, nullptr);
    EXPECT_EQ(plan->destination_null_docids(0), (std::vector<uint32_t> {2}));
    EXPECT_EQ(plan->destination_null_docids(1), (std::vector<uint32_t> {1}));

    std::array<MemoryFile, 2> merged_files;
    std::array<std::unique_ptr<SniiCompoundWriter>, 2> compounds;
    std::array<SniiStreamedIndexSession*, 2> sessions = {nullptr, nullptr};
    for (size_t i = 0; i < compounds.size(); ++i) {
        compounds[i] = std::make_unique<SniiCompoundWriter>(&merged_files[i]);
        SniiIndexInput input =
                make_input(destination_rows[i], plan->destination_null_docids(i), {});
        assert_ok(compounds[i]->begin_streamed_index(std::move(input), &sessions[i]));
    }
    assert_ok(plan->execute(sessions));
    for (auto& compound : compounds) {
        assert_ok(compound->finish());
    }

    std::array<OpenedIndex, 2> expected;
    build_index(make_input(/*doc_count=*/4, /*null_docids=*/ {2}, destination_zero_terms()),
                &expected[0]);
    build_index(make_input(/*doc_count=*/2, /*null_docids=*/ {1}, destination_one_terms()),
                &expected[1]);
    expect_identical_index_image(&merged_files[0], &expected[0].file);
    expect_identical_index_image(&merged_files[1], &expected[1].file);

    std::array<reader::SniiSegmentReader, 2> merged_segments;
    std::array<reader::LogicalIndexReader, 2> merged_indexes;
    for (size_t i = 0; i < merged_files.size(); ++i) {
        assert_ok(reader::SniiSegmentReader::open(&merged_files[i], &merged_segments[i]));
        assert_ok(merged_segments[i].open_index(kIndexId, kIndexSuffix, &merged_indexes[i]));
    }
    expect_query_semantics(merged_indexes[0], /*alpha=*/ {0, 1}, /*alpha_beta=*/ {0},
                           /*alpha_beta_gamma=*/ {0});
    expect_query_semantics(merged_indexes[1], /*alpha=*/ {}, /*alpha_beta=*/ {},
                           /*alpha_beta_gamma=*/ {});
    EXPECT_EQ(merged_indexes[0].stats().doc_count, 4U);
    EXPECT_EQ(merged_indexes[0].stats().indexed_doc_count, 3U);
    EXPECT_EQ(merged_indexes[0].stats().null_count, 1U);
    EXPECT_EQ(merged_indexes[1].stats().doc_count, 2U);
    EXPECT_EQ(merged_indexes[1].stats().indexed_doc_count, 1U);
    EXPECT_EQ(merged_indexes[1].stats().null_count, 1U);
}

TEST(SniiIndexCompactionTest, CompressedMappingMergesNullsAndPostingsByteIdenticallyToRebuild) {
    OpenedIndex source_zero;
    OpenedIndex source_one;
    build_index(make_input(/*doc_count=*/4, /*null_docids=*/ {1}, source_zero_terms()),
                &source_zero, reader::LogicalIndexOpenMode::kCompaction);
    build_index(make_input(/*doc_count=*/3, /*null_docids=*/ {2}, source_one_terms()), &source_one);

    doris::RowsetId rowset;
    rowset.init(83);
    doris::RowIdConversion conversion(doris::RowIdConversion::Mode::COMPRESSED);
    assert_ok(conversion.init_segment_map(rowset, {7, 19}, {4, 3}));
    const std::vector<uint32_t> destination_rows {4, 2};
    assert_ok(conversion.add({{rowset, 7, 0},
                              {rowset, 19, 0},
                              {rowset, 7, 1},
                              {rowset, 19, 1},
                              {rowset, 7, 2},
                              {rowset, 19, 2}},
                             destination_rows));
    assert_ok(conversion.finalize(destination_rows));
    std::unique_ptr<ValidatedRowIdConversion> validated;
    const std::vector<uint32_t> source_rows {4, 3};
    assert_ok(ValidatedRowIdConversion::create(&conversion, source_rows, destination_rows,
                                               &validated));
    ASSERT_NE(validated, nullptr);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source_zero.index, &source_one.index}, *validated,
                                            /*total_read_ahead_budget_bytes=*/1U << 20, &plan));
    ASSERT_NE(plan, nullptr);
    EXPECT_EQ(plan->destination_null_docids(0), (std::vector<uint32_t> {2}));
    EXPECT_EQ(plan->destination_null_docids(1), (std::vector<uint32_t> {1}));

    std::array<MemoryFile, 2> merged_files;
    std::array<std::unique_ptr<SniiCompoundWriter>, 2> compounds;
    std::array<SniiStreamedIndexSession*, 2> sessions = {nullptr, nullptr};
    for (size_t i = 0; i < compounds.size(); ++i) {
        compounds[i] = std::make_unique<SniiCompoundWriter>(&merged_files[i]);
        SniiIndexInput input =
                make_input(destination_rows[i], plan->destination_null_docids(i), {});
        assert_ok(compounds[i]->begin_streamed_index(std::move(input), &sessions[i]));
    }
    assert_ok(plan->execute(sessions));
    for (auto& compound : compounds) {
        assert_ok(compound->finish());
    }

    std::array<OpenedIndex, 2> expected;
    build_index(make_input(/*doc_count=*/4, /*null_docids=*/ {2}, destination_zero_terms()),
                &expected[0]);
    build_index(make_input(/*doc_count=*/2, /*null_docids=*/ {1}, destination_one_terms()),
                &expected[1]);
    expect_identical_index_image(&merged_files[0], &expected[0].file);
    expect_identical_index_image(&merged_files[1], &expected[1].file);

    std::array<reader::SniiSegmentReader, 2> merged_segments;
    std::array<reader::LogicalIndexReader, 2> merged_indexes;
    for (size_t i = 0; i < merged_files.size(); ++i) {
        assert_ok(reader::SniiSegmentReader::open(&merged_files[i], &merged_segments[i]));
        assert_ok(merged_segments[i].open_index(kIndexId, kIndexSuffix, &merged_indexes[i]));
    }
    expect_query_semantics(merged_indexes[0], /*alpha=*/ {0, 1}, /*alpha_beta=*/ {0},
                           /*alpha_beta_gamma=*/ {0});
    expect_query_semantics(merged_indexes[1], /*alpha=*/ {}, /*alpha_beta=*/ {},
                           /*alpha_beta_gamma=*/ {});
    EXPECT_EQ(merged_indexes[0].stats().doc_count, 4U);
    EXPECT_EQ(merged_indexes[0].stats().indexed_doc_count, 3U);
    EXPECT_EQ(merged_indexes[0].stats().null_count, 1U);
    EXPECT_EQ(merged_indexes[1].stats().doc_count, 2U);
    EXPECT_EQ(merged_indexes[1].stats().indexed_doc_count, 1U);
    EXPECT_EQ(merged_indexes[1].stats().null_count, 1U);
}

TEST(SniiIndexCompactionTest, MergesDocsOnlySourcesByteIdenticallyToRebuild) {
    OpenedIndex source_zero;
    OpenedIndex source_one;
    build_index(make_docs_only_input(4, {1}, source_zero_terms()), &source_zero,
                reader::LogicalIndexOpenMode::kCompaction);
    build_index(make_docs_only_input(3, {2}, source_one_terms()), &source_one,
                reader::LogicalIndexOpenMode::kCompaction);

    const RowIdConversionMap conversion = {
            {{0, 0}, {0, 2}, {1, 0}, kDeleted},
            {{0, 1}, {0, 3}, {1, 1}},
    };
    const std::vector<uint32_t> destination_rows = {4, 2};
    auto validated = make_validated_conversion(&conversion, {4, 3}, destination_rows);
    ASSERT_NE(validated, nullptr);

    compaction::SniiCompactionEligibility eligibility;
    eligibility.destination_has_positions = false;
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source_zero.index, &source_one.index}, *validated,
                                            eligibility, 1U << 20, &plan));
    ASSERT_NE(plan, nullptr);
    EXPECT_EQ(plan->destination_index_config(), format::IndexConfig::kDocsOnly);

    std::array<MemoryFile, 2> merged_files;
    std::array<std::unique_ptr<SniiCompoundWriter>, 2> compounds;
    std::array<SniiStreamedIndexSession*, 2> sessions = {nullptr, nullptr};
    for (size_t i = 0; i < compounds.size(); ++i) {
        compounds[i] = std::make_unique<SniiCompoundWriter>(&merged_files[i]);
        SniiIndexInput input =
                make_docs_only_input(destination_rows[i], plan->destination_null_docids(i), {});
        assert_ok(compounds[i]->begin_streamed_index(std::move(input), &sessions[i]));
    }
    assert_ok(plan->execute(sessions));
    for (auto& compound : compounds) {
        assert_ok(compound->finish());
    }

    std::array<OpenedIndex, 2> expected;
    build_index(make_docs_only_input(4, {2}, destination_zero_terms()), expected.data());
    build_index(make_docs_only_input(2, {1}, destination_one_terms()), &expected[1]);
    expect_identical_index_image(merged_files.data(), &expected[0].file);
    expect_identical_index_image(&merged_files[1], &expected[1].file);
}

TEST(SniiIndexCompactionTest, MergesTwentyFourRunSourcesByteIdenticallyToReferenceRebuild) {
    constexpr size_t kSourceCount = 24;
    constexpr uint32_t kDocsPerSource = 400;
    constexpr uint32_t kSourceRunDocs = 17;

    std::array<OpenedIndex, kSourceCount> sources;
    std::array<std::vector<PostingDoc>, kSourceCount> source_docs;
    for (size_t source = 0; source < kSourceCount; ++source) {
        source_docs[source].reserve(kDocsPerSource);
        for (uint32_t docid = 0; docid < kDocsPerSource; ++docid) {
            const uint32_t first_position = static_cast<uint32_t>((source + docid) % 19);
            source_docs[source].push_back(
                    {.docid = docid, .positions = {first_position, first_position + 3}});
        }
        std::vector<TermPostings> terms;
        if (source == 0) {
            terms.push_back(make_term("first-destination-only", {{.docid = 0, .positions = {1}}}));
        }
        terms.push_back(make_term("shared", source_docs[source]));
        build_index(make_input(kDocsPerSource, {}, std::move(terms)), &sources[source],
                    reader::LogicalIndexOpenMode::kCompaction);
    }

    RowIdConversionMap conversion(kSourceCount);
    for (auto& source_mapping : conversion) {
        source_mapping.assign(kDocsPerSource, kDeleted);
    }
    std::vector<std::pair<size_t, uint32_t>> reference_order;
    reference_order.reserve(kSourceCount * kDocsPerSource);
    for (uint32_t run_begin = 0; run_begin < kDocsPerSource; run_begin += kSourceRunDocs) {
        const uint32_t run_end = std::min(kDocsPerSource, run_begin + kSourceRunDocs);
        for (size_t source = 0; source < kSourceCount; ++source) {
            for (uint32_t docid = run_begin; docid < run_end; ++docid) {
                const bool deleted = source == kSourceCount - 1 ||
                                     (source * 31 + static_cast<size_t>(docid) * 17) % 113 == 7;
                if (!deleted) {
                    reference_order.emplace_back(source, docid);
                }
            }
        }
    }
    ASSERT_GT(reference_order.size(), 8500U);
    const uint32_t first_destination_rows = 8500;
    const std::vector<uint32_t> destination_rows = {
            first_destination_rows,
            static_cast<uint32_t>(reference_order.size() - first_destination_rows)};
    std::array<std::vector<PostingDoc>, 2> reference_docs;
    for (size_t ordinal = 0; ordinal < reference_order.size(); ++ordinal) {
        const auto [source, source_docid] = reference_order[ordinal];
        const uint32_t destination = ordinal < first_destination_rows ? 0 : 1;
        const uint32_t destination_docid =
                destination == 0 ? static_cast<uint32_t>(ordinal)
                                 : static_cast<uint32_t>(ordinal - first_destination_rows);
        conversion[source][source_docid] = {destination, destination_docid};
        reference_docs[destination].push_back(
                {.docid = destination_docid,
                 .positions = source_docs[source][source_docid].positions});
    }
    ASSERT_EQ(conversion[0][0].first, 0U);

    std::vector<const reader::LogicalIndexReader*> source_indexes;
    source_indexes.reserve(kSourceCount);
    for (const OpenedIndex& source : sources) {
        source_indexes.push_back(&source.index);
    }
    auto validated = make_validated_conversion(
            &conversion, std::vector<uint32_t>(kSourceCount, kDocsPerSource), destination_rows);
    ASSERT_NE(validated, nullptr);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare(
            std::move(source_indexes), *validated,
            kSourceCount * SniiPlainT2MergePlan::kMinReadAheadBudgetPerSource, &plan));

    std::array<MemoryFile, 2> merged_files;
    std::array<std::unique_ptr<SniiCompoundWriter>, 2> compounds;
    std::array<SniiStreamedIndexSession*, 2> sessions = {nullptr, nullptr};
    for (size_t destination = 0; destination < compounds.size(); ++destination) {
        compounds[destination] = std::make_unique<SniiCompoundWriter>(&merged_files[destination]);
        assert_ok(compounds[destination]->begin_streamed_index(
                make_input(destination_rows[destination], {}, {}), &sessions[destination]));
    }

    compaction::testing::reset_posting_run_merge_counters();
    assert_ok(plan->execute(sessions));
    EXPECT_GT(compaction::testing::posting_run_frontier_updates(), 0U);
    EXPECT_LE(compaction::testing::posting_run_frontier_updates(),
              compaction::testing::posting_run_emitted_runs());
    EXPECT_GT(compaction::testing::posting_run_frontier_comparisons(), 0U);
    EXPECT_EQ(compaction::testing::posting_run_documents(), reference_order.size() + 1);
    EXPECT_LE(compaction::testing::posting_run_boundary_searches(),
              compaction::testing::posting_run_emitted_runs());
    for (auto& compound : compounds) {
        assert_ok(compound->finish());
    }

    for (size_t destination = 0; destination < merged_files.size(); ++destination) {
        std::vector<TermPostings> expected_terms;
        if (destination == 0) {
            expected_terms.push_back(
                    make_term("first-destination-only",
                              {{.docid = conversion[0][0].second, .positions = {1}}}));
        }
        expected_terms.push_back(make_term("shared", reference_docs[destination]));
        OpenedIndex expected;
        build_index(make_input(destination_rows[destination], {}, std::move(expected_terms)),
                    &expected);
        expect_identical_index_image(&merged_files[destination], &expected.file);
    }
}

// Verify A2: compaction rebuilds destination norms from per-document frequency sums in the
// posting merge pass, without reanalysis. The result must be byte-identical to a segment rebuilt
// from the same postings and matching norms.
TEST(SniiIndexCompactionTest, NormsMergeMatchesRebuildAfterDeletesAndRemap) {
    OpenedIndex source_zero;
    OpenedIndex source_one;
    // Source 0: doc0 = alpha*2, doc1 = alpha*1, doc2 (null with a posting) = beta*1; norms {2, 1, 1}.
    build_index(make_norms_input(
                        /*doc_count=*/3, /*null_docids=*/ {2}, /*norms=*/ {2, 1, 1},
                        {make_term("alpha", {{.docid = 0, .positions = {0, 2}},
                                             {.docid = 1, .positions = {0}}}),
                         make_term("beta", {{.docid = 2, .positions = {0}}})}),
                &source_zero, reader::LogicalIndexOpenMode::kCompaction);
    // Source 1: doc0 = alpha*1, doc1 = gamma*2; norms {1, 2}.
    build_index(make_norms_input(
                        /*doc_count=*/2, /*null_docids=*/ {}, /*norms=*/ {1, 2},
                        {make_term("alpha", {{.docid = 0, .positions = {0}}}),
                         make_term("gamma", {{.docid = 1, .positions = {0, 2}}})}),
                &source_one, reader::LogicalIndexOpenMode::kCompaction);

    const RowIdConversionMap conversion = {
            {{0, 0}, kDeleted, {1, 0}},
            {{0, 1}, {0, 2}},
    };
    const std::vector<uint32_t> destination_rows = {3, 1};
    auto validated = make_validated_conversion(&conversion, {3, 2}, destination_rows);
    ASSERT_NE(validated, nullptr);
    compaction::SniiCompactionEligibility eligibility {.destination_writes_norms = true};
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source_zero.index, &source_one.index}, *validated,
                                            eligibility,
                                            /*total_read_ahead_budget_bytes=*/1U << 20, &plan));
    ASSERT_NE(plan, nullptr);
    EXPECT_TRUE(plan->destination_writes_norms());
    EXPECT_EQ(plan->destination_null_docids(0), (std::vector<uint32_t> {}));
    EXPECT_EQ(plan->destination_null_docids(1), (std::vector<uint32_t> {0}));

    std::array<MemoryFile, 2> merged_files;
    std::array<std::unique_ptr<SniiCompoundWriter>, 2> compounds;
    std::array<SniiStreamedIndexSession*, 2> sessions = {nullptr, nullptr};
    for (size_t i = 0; i < compounds.size(); ++i) {
        compounds[i] = std::make_unique<SniiCompoundWriter>(&merged_files[i]);
        SniiIndexInput input = make_input(destination_rows[i], {}, {});
        input.config = plan->destination_index_config();
        input.write_norms = true;
        assert_ok(compounds[i]->begin_streamed_index(
                std::move(input), plan->take_destination_null_docids(i), &sessions[i]));
    }
    assert_ok(plan->execute(sessions));
    for (auto& compound : compounds) {
        assert_ok(compound->finish());
    }

    // Destination 0 = [source0 doc0, source1 doc0, source1 doc1], norms {2, 1, 2}.
    // Destination 1 = [source0 doc2], norms {1}.
    std::array<OpenedIndex, 2> rebuilt;
    build_index(make_norms_input(
                        /*doc_count=*/3, /*null_docids=*/ {}, /*norms=*/ {2, 1, 2},
                        {make_term("alpha", {{.docid = 0, .positions = {0, 2}},
                                             {.docid = 1, .positions = {0}}}),
                         make_term("gamma", {{.docid = 2, .positions = {0, 2}}})}),
                &rebuilt[0]);
    build_index(make_norms_input(/*doc_count=*/1, /*null_docids=*/ {0}, /*norms=*/ {1},
                                 {make_term("beta", {{.docid = 0, .positions = {0}}})}),
                &rebuilt[1]);
    expect_identical_index_image(&merged_files[0], &rebuilt[0].file);
    expect_identical_index_image(&merged_files[1], &rebuilt[1].file);

    std::array<reader::SniiSegmentReader, 2> merged_segments;
    std::array<reader::LogicalIndexReader, 2> merged_indexes;
    for (size_t i = 0; i < merged_files.size(); ++i) {
        assert_ok(reader::SniiSegmentReader::open(&merged_files[i], &merged_segments[i]));
        assert_ok(merged_segments[i].open_index(kIndexId, kIndexSuffix, &merged_indexes[i]));
        EXPECT_TRUE(merged_indexes[i].has_norms());
    }
    EXPECT_EQ(merged_indexes[0].stats().sum_total_term_freq, 5U);
    EXPECT_EQ(merged_indexes[1].stats().sum_total_term_freq, 1U);
    format::NormsPodReader first_norms;
    format::NormsPodReader second_norms;
    assert_ok(merged_indexes[0].open_norms(&first_norms));
    assert_ok(merged_indexes[1].open_norms(&second_norms));
    EXPECT_EQ(first_norms.encoded_norm(0), 2U);
    EXPECT_EQ(first_norms.encoded_norm(1), 1U);
    EXPECT_EQ(first_norms.encoded_norm(2), 2U);
    EXPECT_EQ(second_norms.encoded_norm(0), 1U);

    std::vector<uint32_t> merged_docs;
    std::vector<uint32_t> rebuilt_docs;
    assert_ok(term_query(merged_indexes[0], "alpha", &merged_docs));
    assert_ok(term_query(rebuilt[0].index, "alpha", &rebuilt_docs));
    EXPECT_EQ(merged_docs, rebuilt_docs);
    assert_ok(phrase_query(merged_indexes[0], {"alpha", "gamma"}, &merged_docs));
    assert_ok(phrase_query(rebuilt[0].index, {"alpha", "gamma"}, &rebuilt_docs));
    EXPECT_EQ(merged_docs, rebuilt_docs);
}

// Compaction also rebuilds norms from older T2 segments without norms, enabling scoring after
// a production upgrade without rebuilding indexes. Empty documents encode as 1; token counts
// above 255 saturate at 255.
TEST(SniiIndexCompactionTest, NormsAreReconstructedFromLegacySourcesWithSaturation) {
    std::vector<uint32_t> long_positions(300);
    std::iota(long_positions.begin(), long_positions.end(), 0U);
    OpenedIndex legacy_source;
    build_index(make_input(/*doc_count=*/3, /*null_docids=*/ {},
                           {make_term("alpha", {{.docid = 0, .positions = long_positions},
                                                {.docid = 2, .positions = {0}}})}),
                &legacy_source, reader::LogicalIndexOpenMode::kCompaction);
    ASSERT_FALSE(legacy_source.index.has_norms());

    const RowIdConversionMap conversion = {{{0, 0}, {0, 1}, {0, 2}}};
    auto validated = make_validated_conversion(&conversion, {3}, {3});
    ASSERT_NE(validated, nullptr);
    compaction::SniiCompactionEligibility eligibility {.destination_writes_norms = true};
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&legacy_source.index}, *validated, eligibility,
                                            /*total_read_ahead_budget_bytes=*/1U << 20, &plan));
    ASSERT_NE(plan, nullptr);

    MemoryFile merged_file;
    SniiCompoundWriter compound(&merged_file);
    SniiIndexInput input = make_input(/*doc_count=*/3, {}, {});
    input.config = plan->destination_index_config();
    input.write_norms = true;
    SniiStreamedIndexSession* session = nullptr;
    assert_ok(compound.begin_streamed_index(std::move(input), plan->take_destination_null_docids(0),
                                            &session));
    std::array<SniiStreamedIndexSession*, 1> sessions = {session};
    assert_ok(plan->execute(sessions));
    assert_ok(compound.finish());

    OpenedIndex rebuilt;
    build_index(make_norms_input(/*doc_count=*/3, /*null_docids=*/ {}, /*norms=*/ {255, 1, 1},
                                 {make_term("alpha", {{.docid = 0, .positions = long_positions},
                                                      {.docid = 2, .positions = {0}}})}),
                &rebuilt);
    expect_identical_index_image(&merged_file, &rebuilt.file);

    reader::SniiSegmentReader merged_segment;
    reader::LogicalIndexReader merged_index;
    assert_ok(reader::SniiSegmentReader::open(&merged_file, &merged_segment));
    assert_ok(merged_segment.open_index(kIndexId, kIndexSuffix, &merged_index));
    ASSERT_TRUE(merged_index.has_norms());
    format::NormsPodReader norms;
    assert_ok(merged_index.open_norms(&norms));
    EXPECT_EQ(norms.encoded_norm(0), 255U);
    EXPECT_EQ(norms.encoded_norm(1), 1U);
    EXPECT_EQ(norms.encoded_norm(2), 1U);
}

TEST(SniiIndexCompactionTest, NormsMergeReclaimsResidentDictBeforeLargePlainTerm) {
    constexpr size_t kGramPositions = 4096;
    constexpr size_t kPlainPositions = 16384;
    auto make_positions = [](size_t count, uint32_t salt) {
        std::vector<uint32_t> positions;
        positions.reserve(count);
        uint32_t position = salt;
        for (size_t i = 0; i < count; ++i) {
            position += 17 + static_cast<uint32_t>((i * 257 + salt) & 1023);
            positions.push_back(position);
        }
        return positions;
    };

    std::vector<TermPostings> source_terms;
    for (uint32_t i = 0; i < 32; ++i) {
        source_terms.push_back(
                make_term(std::string("the-gram-") + std::to_string(100 + i),
                          {{.docid = 0, .positions = make_positions(kGramPositions, i + 1)}}));
    }
    source_terms.push_back(make_term(
            "zeta", {{.docid = 0, .positions = make_positions(kPlainPositions, /*salt=*/99)}}));

    // The document contains far more than 255 tokens, so its norm saturates at 255.
    SniiIndexInput source_input = make_norms_input(/*doc_count=*/1, /*null_docids=*/ {},
                                                   /*norms=*/ {255}, std::move(source_terms));
    source_input.target_dict_block_bytes = 1;
    OpenedIndex source;
    build_index(std::move(source_input), &source, reader::LogicalIndexOpenMode::kCompaction);
    const RowIdConversionMap conversion = {{{0, 0}}};
    auto validated = make_validated_conversion(&conversion, {1}, {1});
    ASSERT_NE(validated, nullptr);

    constexpr size_t kReadAhead = SniiPlainT2MergePlan::kMinReadAheadBudgetPerSource;
    // The postings budget now includes the compressor's real workspace. Keep
    // the original 32 KiB DICT limit to exercise reclaim, while allowing the
    // bounded encoder and its ZSTD context to coexist with source read-ahead.
    constexpr size_t kHardCap = 1U << 20;
    constexpr size_t kDictCap = 32U << 10;
    auto reporter = std::make_shared<MemoryReporter>(nullptr, kHardCap);
    compaction::SniiCompactionEligibility eligibility {.destination_writes_norms = true};
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source.index}, *validated, eligibility, kReadAhead,
                                            reporter, &plan));
    ASSERT_NE(plan, nullptr);

    MemoryFile merged_file;
    SniiCompoundWriter compound(&merged_file);
    SniiIndexInput input = make_input(/*doc_count=*/1, {}, {});
    input.config = plan->destination_index_config();
    input.target_dict_block_bytes = 1;
    input.dict_resident_cap_bytes = kDictCap;
    input.mem_reporter = reporter.get();
    input.write_norms = true;
    SniiStreamedIndexSession* session = nullptr;
    assert_ok(compound.begin_streamed_index(std::move(input), plan->take_destination_null_docids(0),
                                            &session));
    std::array<SniiStreamedIndexSession*, 1> sessions = {session};
    assert_ok(plan->execute(sessions));
    assert_ok(compound.finish());

    reader::SniiSegmentReader merged_segment;
    reader::LogicalIndexReader merged_index;
    assert_ok(reader::SniiSegmentReader::open(&merged_file, &merged_segment));
    assert_ok(merged_segment.open_index(kIndexId, kIndexSuffix, &merged_index));
    std::vector<uint32_t> docs;
    assert_ok(term_query(merged_index, "zeta", &docs));
    EXPECT_EQ(docs, (std::vector<uint32_t> {0}));
    format::NormsPodReader norms;
    assert_ok(merged_index.open_norms(&norms));
    EXPECT_EQ(norms.encoded_norm(0), 255U);
}

// The merge's own buffers come from the same hard limit as the optional gram summary, so every limit
// that is enough for a merge without the summary must also be enough for the merge with it.
TEST(SniiIndexCompactionTest, GramSummaryFailsNoMergeThatFitsWithoutIt) {
    constexpr uint32_t kDocs = 3000;
    // Rows of both destinations hold every short term, so each destination writes a summary.
    std::vector<PostingDoc> short_docs;
    for (uint32_t i = 0; i < 40; ++i) {
        short_docs.push_back({.docid = i * 70 + i % 7, .positions = {i % 7, 9 + i * 13 % 200}});
    }
    std::vector<PostingDoc> long_docs;
    for (uint32_t docid = 0; docid < kDocs; ++docid) {
        long_docs.push_back({.docid = docid, .positions = {docid % 5, 9 + docid % 200, 300}});
    }
    const std::vector<TermPostings> source_terms = {
            make_term("cache", short_docs), make_term("mcached", short_docs),
            make_term("memory", short_docs), make_term("zzzz", long_docs)};
    std::array<OpenedIndex, 2> sources;
    for (OpenedIndex& source : sources) {
        build_index(make_input(kDocs, /*null_docids=*/ {}, source_terms), &source,
                    reader::LogicalIndexOpenMode::kCompaction);
    }
    RowIdConversionMap conversion(sources.size());
    for (uint32_t source = 0; source < sources.size(); ++source) {
        for (uint32_t docid = 0; docid < kDocs; ++docid) {
            conversion[source].emplace_back(docid / (kDocs / 2), docid % (kDocs / 2) * 2 + source);
        }
    }
    const std::vector<uint32_t> destination_rows = {kDocs, kDocs};
    auto validated = make_validated_conversion(&conversion, {kDocs, kDocs}, destination_rows);
    ASSERT_NE(validated, nullptr);

    const auto merge = [&](uint64_t left, bool with_summary,
                           std::array<OpenedIndex, 2>* outputs) -> Status {
        constexpr uint64_t kCap = uint64_t {1} << 40;
        auto reporter = std::make_shared<MemoryReporter>(nullptr, kCap);
        MemoryReporter::Reservation taken = reporter->make_reservation();
        RETURN_IF_ERROR(taken.set_bytes(kCap - left));
        std::unique_ptr<SniiPlainT2MergePlan> plan;
        RETURN_IF_ERROR(SniiPlainT2MergePlan::prepare(
                {&sources[0].index, &sources[1].index}, *validated, {},
                sources.size() * SniiPlainT2MergePlan::kMinReadAheadBudgetPerSource, reporter,
                &plan));
        std::array<std::unique_ptr<SniiCompoundWriter>, 2> compounds;
        std::array<SniiStreamedIndexSession*, 2> sessions = {nullptr, nullptr};
        for (size_t i = 0; i < compounds.size(); ++i) {
            compounds[i] = std::make_unique<SniiCompoundWriter>(&(*outputs)[i].file);
            SniiIndexInput input = make_input(destination_rows[i], {}, {});
            input.config = plan->destination_index_config();
            input.target_dict_block_bytes = 64;
            input.dict_gram_summary = with_summary;
            input.mem_reporter = reporter.get();
            RETURN_IF_ERROR(compounds[i]->begin_streamed_index(std::move(input), &sessions[i]));
        }
        RETURN_IF_ERROR(plan->execute(sessions));
        for (const auto& compound : compounds) {
            RETURN_IF_ERROR(compound->finish());
        }
        // Read the dictionary from the file, where a summary saves reads.
        ScopedEnv on_demand("SNII_DICT_RESIDENT_MAX", "0");
        for (OpenedIndex& output : *outputs) {
            RETURN_IF_ERROR(reader::SniiSegmentReader::open(&output.file, &output.segment));
            RETURN_IF_ERROR(output.segment.open_index(kIndexId, kIndexSuffix, &output.index));
        }
        return Status::OK();
    };

    // Decodes the postings of destination `i` and compares them with the source rows.
    const auto expect_postings = [&](OpenedIndex* output, uint32_t i) {
        RowIdConversionMap identity(1);
        for (uint32_t docid = 0; docid < kDocs; ++docid) {
            identity[0].emplace_back(i, docid);
        }
        std::vector<uint32_t> rows(2, 0);
        rows[i] = kDocs;
        auto unchanged = make_validated_conversion(&identity, {kDocs}, rows);
        ASSERT_NE(unchanged, nullptr);
        for (const auto& [term, docs] :
             {std::pair("memory", &short_docs), std::pair("zzzz", &long_docs)}) {
            SCOPED_TRACE(term);
            MergedRunHarness harness;
            ASSERT_NO_FATAL_FAILURE(
                    assert_ok(make_merged_run_harness({output}, term, unchanged.get(), &harness)));
            compaction::MergedPostingRuns runs(std::move(harness.cursors),
                                               /*retain_positions=*/true, rows,
                                               /*destination_doc_lengths=*/ {});
            ASSERT_NO_FATAL_FAILURE(assert_ok(runs.init()));
            std::vector<MergedPostingCopy> decoded;
            assert_ok(drain_merged_runs(&runs, /*max_run_docs=*/512, &decoded));
            std::vector<MergedPostingCopy> wanted =
                    merge_posting_oracle({*docs, *docs}, conversion);
            std::erase_if(wanted, [i](const auto& doc) { return doc.destination != i; });
            EXPECT_EQ(decoded, wanted);
        }
    };
    // Many limits give the same bytes, so each distinct result is decoded once.
    std::array<std::set<std::array<std::vector<uint8_t>, 2>>, 2> decoded_results;
    const auto expect_content = [&](std::array<OpenedIndex, 2>* outputs) {
        for (uint32_t i = 0; i < outputs->size(); ++i) {
            SCOPED_TRACE(i);
            OpenedIndex& output = (*outputs)[i];
            const format::SectionRefs& refs = output.index.section_refs();
            if (decoded_results[i]
                        .insert({copy_region(output.file, refs.posting_region),
                                 copy_region(output.file, refs.dict_region)})
                        .second) {
                expect_postings(&output, i);
            }
            uint64_t visited = 0;
            EXPECT_EQ(terms_containing(output.index, "cache", &visited),
                      (std::vector<std::string> {"cache", "mcached"}));
            // A summary skips the blocks of the other terms.
            EXPECT_EQ(visited,
                      refs.dict_gram_summary.length > 0 ? 2 : output.index.n_dict_blocks());
        }
    };

    uint32_t fit_without = 0;
    std::array<uint32_t, 2> kept = {0, 0};
    std::array<uint32_t, 2> dropped = {0, 0};
    for (uint64_t left = 4096; left <= 768 * 1024; left += 4096) {
        SCOPED_TRACE(left);
        std::array<OpenedIndex, 2> plain;
        const Status without = merge(left, /*with_summary=*/false, &plain);
        std::array<OpenedIndex, 2> summarized;
        const Status with = merge(left, /*with_summary=*/true, &summarized);
        if (without.ok()) {
            ++fit_without;
            EXPECT_TRUE(with.ok()) << with;
            expect_content(&plain);
            for (const OpenedIndex& output : plain) {
                EXPECT_EQ(output.index.section_refs().dict_gram_summary.length, 0U);
            }
        } else {
            EXPECT_TRUE(without.is<doris::ErrorCode::MEM_LIMIT_EXCEEDED>()) << without;
        }
        if (!with.ok()) {
            EXPECT_TRUE(with.is<doris::ErrorCode::MEM_LIMIT_EXCEEDED>()) << with;
            continue;
        }
        expect_content(&summarized);
        for (size_t i = 0; i < summarized.size(); ++i) {
            ++(summarized[i].index.section_refs().dict_gram_summary.length > 0 ? kept[i]
                                                                               : dropped[i]);
        }
    }
    EXPECT_GT(fit_without, 0U);
    for (size_t i = 0; i < kept.size(); ++i) {
        EXPECT_GT(kept[i], 0U) << i;
        EXPECT_GT(dropped[i], 0U) << i;
    }
}

TEST(SniiIndexCompactionTest, DecodesWindowedSourceAndReencodesEachDestination) {
    std::vector<PostingDoc> source_docs;
    source_docs.reserve(600);
    for (uint32_t docid = 0; docid < 600; ++docid) {
        source_docs.push_back({.docid = docid, .positions = {1, 4, 9}});
    }
    OpenedIndex source;
    build_index(make_input(/*doc_count=*/600, /*null_docids=*/ {},
                           {make_term("wide", std::move(source_docs))}),
                &source);
    bool found = false;
    format::DictEntry source_entry;
    uint64_t frq_base = 0;
    uint64_t prx_base = 0;
    assert_ok(source.index.lookup("wide", &found, &source_entry, &frq_base, &prx_base));
    ASSERT_TRUE(found);
    ASSERT_EQ(source_entry.enc, format::DictEntryEnc::kWindowed);

    RowIdConversionMap conversion(1);
    conversion[0].reserve(600);
    for (uint32_t docid = 0; docid < 600; ++docid) {
        conversion[0].emplace_back(docid / 300, docid % 300);
    }
    const std::vector<uint32_t> destination_rows = {300, 300};
    auto validated = make_validated_conversion(&conversion, {600}, destination_rows);
    ASSERT_NE(validated, nullptr);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source.index}, *validated,
                                            /*total_read_ahead_budget_bytes=*/1U << 20, &plan));

    std::array<MemoryFile, 2> merged_files;
    std::array<std::unique_ptr<SniiCompoundWriter>, 2> compounds;
    std::array<SniiStreamedIndexSession*, 2> sessions = {nullptr, nullptr};
    for (size_t i = 0; i < compounds.size(); ++i) {
        compounds[i] = std::make_unique<SniiCompoundWriter>(&merged_files[i]);
        SniiIndexInput input = make_input(destination_rows[i], {}, {});
        assert_ok(compounds[i]->begin_streamed_index(std::move(input), &sessions[i]));
    }
    compaction::testing::reset_posting_run_merge_counters();
    assert_ok(plan->execute(sessions));
    EXPECT_EQ(compaction::testing::posting_run_frontier_comparisons(), 0U);
    EXPECT_GT(compaction::testing::posting_run_documents(), 0U);
    for (auto& compound : compounds) {
        assert_ok(compound->finish());
    }

    std::vector<PostingDoc> expected_docs;
    expected_docs.reserve(300);
    for (uint32_t docid = 0; docid < 300; ++docid) {
        expected_docs.push_back({.docid = docid, .positions = {1, 4, 9}});
    }
    for (size_t i = 0; i < merged_files.size(); ++i) {
        OpenedIndex expected;
        build_index(make_input(/*doc_count=*/300, /*null_docids=*/ {},
                               {make_term("wide", expected_docs)}),
                    &expected);
        expect_identical_index_image(&merged_files[i], &expected.file);
    }
}

TEST(SniiIndexCompactionTest, RejectsInsufficientBudgetBeforeCreatingPlan) {
    OpenedIndex source;
    build_index(make_input(/*doc_count=*/1, /*null_docids=*/ {},
                           {make_term("alpha", {{.docid = 0, .positions = {0}}})}),
                &source);
    const RowIdConversionMap conversion = {{{0, 0}}};
    auto validated = make_validated_conversion(&conversion, {1}, {1});
    ASSERT_NE(validated, nullptr);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    const Status status = SniiPlainT2MergePlan::prepare({&source.index}, *validated,
                                                        /*total_read_ahead_budget_bytes=*/1, &plan);
    EXPECT_TRUE(status.is<doris::ErrorCode::INVALID_ARGUMENT>()) << status;
    EXPECT_EQ(plan, nullptr);
}

TEST(SniiIndexCompactionTest, ReadAheadHardReservationFailureUnwindsAllCharges) {
    OpenedIndex source;
    build_index(make_input(/*doc_count=*/1, /*null_docids=*/ {},
                           {make_term("alpha", {{.docid = 0, .positions = {0}}})}),
                &source);
    const RowIdConversionMap conversion = {{{0, 0}}};
    auto validated = make_validated_conversion(&conversion, {1}, {1});
    ASSERT_NE(validated, nullptr);

    constexpr size_t kReadAhead = SniiPlainT2MergePlan::kMinReadAheadBudgetPerSource;
    auto reporter = std::make_shared<MemoryReporter>(nullptr, kReadAhead - 1);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    const Status status =
            SniiPlainT2MergePlan::prepare({&source.index}, *validated, kReadAhead, reporter, &plan);
    EXPECT_TRUE(status.is<doris::ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    EXPECT_EQ(plan, nullptr);
    EXPECT_EQ(reporter->current_bytes(), 0);
}

TEST(SniiIndexCompactionTest, NullRemapMemoryIsReservedBeforeReadAhead) {
    constexpr uint32_t kDocCount = 128;
    std::vector<uint32_t> null_docids;
    RowIdConversionMap conversion(1);
    null_docids.reserve(kDocCount);
    conversion[0].reserve(kDocCount);
    for (uint32_t docid = 0; docid < kDocCount; ++docid) {
        null_docids.push_back(docid);
        conversion[0].emplace_back(0, docid);
    }

    OpenedIndex source;
    build_index(make_input(kDocCount, std::move(null_docids), {}), &source);
    auto validated = make_validated_conversion(&conversion, {kDocCount}, {kDocCount});
    ASSERT_NE(validated, nullptr);

    constexpr size_t kReadAhead = SniiPlainT2MergePlan::kMinReadAheadBudgetPerSource;
    auto reporter = std::make_shared<MemoryReporter>(nullptr, kReadAhead);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    const Status status =
            SniiPlainT2MergePlan::prepare({&source.index}, *validated, kReadAhead, reporter, &plan);
    EXPECT_TRUE(status.is<doris::ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    EXPECT_EQ(plan, nullptr);
    EXPECT_EQ(reporter->current_bytes(), 0);
}

TEST(SniiIndexCompactionTest, NullRemapExactCapIsRetainedUntilPlanDestruction) {
    constexpr uint32_t kDocCount = 128;
    std::vector<uint32_t> null_docids;
    RowIdConversionMap conversion(1);
    null_docids.reserve(kDocCount);
    conversion[0].reserve(kDocCount);
    for (uint32_t docid = 0; docid < kDocCount; ++docid) {
        null_docids.push_back(docid);
        conversion[0].emplace_back(0, docid);
    }

    OpenedIndex source;
    build_index(make_input(kDocCount, null_docids, {}), &source);
    auto validated = make_validated_conversion(&conversion, {kDocCount}, {kDocCount});
    ASSERT_NE(validated, nullptr);

    constexpr size_t kReadAhead = SniiPlainT2MergePlan::kMinReadAheadBudgetPerSource;
    constexpr size_t kRetainedNullBytes = kDocCount * sizeof(uint32_t);
    constexpr size_t kExactCap = kReadAhead + kRetainedNullBytes;
    auto exact_reporter = std::make_shared<MemoryReporter>(nullptr, kExactCap);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source.index}, *validated, kReadAhead, exact_reporter,
                                            &plan));
    ASSERT_NE(plan, nullptr);
    EXPECT_EQ(plan->destination_null_docids(0), null_docids);
    EXPECT_EQ(exact_reporter->current_bytes(), static_cast<int64_t>(kExactCap));
    writer::TrackedNullDocids transferred = plan->take_destination_null_docids(0);
    EXPECT_EQ(transferred.size(), null_docids.size());
    plan.reset();
    EXPECT_EQ(exact_reporter->current_bytes(), static_cast<int64_t>(kRetainedNullBytes));
    transferred.release();
    EXPECT_EQ(exact_reporter->current_bytes(), 0);

    auto insufficient_reporter = std::make_shared<MemoryReporter>(nullptr, kExactCap - 1);
    const Status status = SniiPlainT2MergePlan::prepare({&source.index}, *validated, kReadAhead,
                                                        insufficient_reporter, &plan);
    EXPECT_TRUE(status.is<doris::ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    EXPECT_EQ(plan, nullptr);
    EXPECT_EQ(insufficient_reporter->current_bytes(), 0);
}

TEST(SniiIndexCompactionTest, ExecuteBudgetFailureAbortsSessionAndKeepsChargeBalanced) {
    OpenedIndex source;
    build_index(make_input(/*doc_count=*/1, /*null_docids=*/ {},
                           {make_term("alpha", {{.docid = 0, .positions = {0}}})}),
                &source);
    const RowIdConversionMap conversion = {{{0, 0}}};
    auto validated = make_validated_conversion(&conversion, {1}, {1});
    ASSERT_NE(validated, nullptr);

    constexpr size_t kReadAhead = SniiPlainT2MergePlan::kMinReadAheadBudgetPerSource;
    auto reporter = std::make_shared<MemoryReporter>(nullptr, kReadAhead);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source.index}, *validated, kReadAhead, reporter,
                                            &plan));
    ASSERT_NE(plan, nullptr);
    EXPECT_EQ(reporter->current_bytes(), static_cast<int64_t>(kReadAhead));

    MemoryFile destination_file;
    SniiCompoundWriter compound(&destination_file);
    SniiIndexInput destination_input = make_input(/*doc_count=*/1, /*null_docids=*/ {}, {});
    destination_input.mem_reporter = reporter.get();
    SniiStreamedIndexSession* session = nullptr;
    assert_ok(compound.begin_streamed_index(std::move(destination_input), &session));
    ASSERT_NE(session, nullptr);

    const Status status = plan->execute(std::span(&session, 1));
    EXPECT_TRUE(status.is<doris::ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    EXPECT_TRUE(session->finish().is<doris::ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_TRUE(compound.finish().is<doris::ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_TRUE(plan->execute(std::span(&session, 1)).is<doris::ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(reporter->current_bytes(), static_cast<int64_t>(kReadAhead));

    plan.reset();
    EXPECT_EQ(reporter->current_bytes(), 0);
}

TEST(SniiIndexCompactionTest, ReusesValidatedConversionAndRejectsLogicalIndexDocCountMismatch) {
    OpenedIndex first;
    OpenedIndex second;
    OpenedIndex mismatched;
    build_index(make_input(/*doc_count=*/1, /*null_docids=*/ {},
                           {make_term("first", {{.docid = 0, .positions = {0}}})}),
                &first);
    build_index(make_input(/*doc_count=*/1, /*null_docids=*/ {},
                           {make_term("second", {{.docid = 0, .positions = {0}}})}),
                &second);
    build_index(make_input(/*doc_count=*/2, /*null_docids=*/ {},
                           {make_term("mismatch", {{.docid = 1, .positions = {0}}})}),
                &mismatched);

    const RowIdConversionMap conversion = {{{0, 0}}};
    auto validated = make_validated_conversion(&conversion, {1}, {1});
    ASSERT_NE(validated, nullptr);
    std::unique_ptr<SniiPlainT2MergePlan> first_plan;
    std::unique_ptr<SniiPlainT2MergePlan> second_plan;
    std::unique_ptr<SniiPlainT2MergePlan> mismatched_plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&first.index}, *validated,
                                            /*total_read_ahead_budget_bytes=*/1U << 20,
                                            &first_plan));
    assert_ok(SniiPlainT2MergePlan::prepare({&second.index}, *validated,
                                            /*total_read_ahead_budget_bytes=*/1U << 20,
                                            &second_plan));
    const Status mismatch_status = SniiPlainT2MergePlan::prepare(
            {&mismatched.index}, *validated, /*total_read_ahead_budget_bytes=*/1U << 20,
            &mismatched_plan);
    EXPECT_TRUE(mismatch_status.is<doris::ErrorCode::INVALID_ARGUMENT>()) << mismatch_status;
    EXPECT_EQ(mismatched_plan, nullptr);
}

TEST(SniiIndexCompactionTest, ExecuteFailureAbortsEveryDestinationSession) {
    OpenedIndex source;
    build_index(make_input(/*doc_count=*/1, /*null_docids=*/ {},
                           {make_term("alpha", {{.docid = 0, .positions = {0}}})}),
                &source);
    const RowIdConversionMap conversion = {{{0, 0}}};
    auto validated = make_validated_conversion(&conversion, {1}, {1});
    ASSERT_NE(validated, nullptr);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source.index}, *validated,
                                            /*total_read_ahead_budget_bytes=*/1U << 20, &plan));

    std::array<MemoryFile, 2> destination_files;
    std::array<std::unique_ptr<SniiCompoundWriter>, 2> compounds;
    std::array<SniiStreamedIndexSession*, 2> sessions = {nullptr, nullptr};
    for (size_t i = 0; i < compounds.size(); ++i) {
        compounds[i] = std::make_unique<SniiCompoundWriter>(&destination_files[i]);
        assert_ok(compounds[i]->begin_streamed_index(make_input(1, {}, {}), &sessions[i]));
    }

    const Status status = plan->execute(sessions);
    EXPECT_TRUE(status.is<doris::ErrorCode::INVALID_ARGUMENT>()) << status;
    for (size_t i = 0; i < sessions.size(); ++i) {
        EXPECT_TRUE(sessions[i]->finish().is<doris::ErrorCode::INVALID_ARGUMENT>());
        EXPECT_TRUE(compounds[i]->finish().is<doris::ErrorCode::INVALID_ARGUMENT>());
        EXPECT_FALSE(destination_files[i].finalized());
    }
}

TEST(SniiIndexCompactionTest, StickyExecuteFailureAbortsNewDestinationSession) {
    OpenedIndex source;
    build_index(make_input(/*doc_count=*/1, /*null_docids=*/ {},
                           {make_term("alpha", {{.docid = 0, .positions = {0}}})}),
                &source);
    const RowIdConversionMap conversion = {{{0, 0}}};
    auto validated = make_validated_conversion(&conversion, {1}, {1});
    ASSERT_NE(validated, nullptr);
    std::unique_ptr<SniiPlainT2MergePlan> plan;
    assert_ok(SniiPlainT2MergePlan::prepare({&source.index}, *validated,
                                            /*total_read_ahead_budget_bytes=*/1U << 20, &plan));

    MemoryFile first_file;
    SniiCompoundWriter first_compound(&first_file);
    SniiStreamedIndexSession* first_session = nullptr;
    assert_ok(first_compound.begin_streamed_index(make_input(1, {}, {}), &first_session));
    std::array<SniiStreamedIndexSession*, 2> mismatched_sessions = {first_session, first_session};
    const Status first_status = plan->execute(mismatched_sessions);
    EXPECT_TRUE(first_status.is<doris::ErrorCode::INVALID_ARGUMENT>()) << first_status;

    MemoryFile retry_file;
    SniiCompoundWriter retry_compound(&retry_file);
    SniiStreamedIndexSession* retry_session = nullptr;
    assert_ok(retry_compound.begin_streamed_index(make_input(1, {}, {}), &retry_session));
    const Status retry_status = plan->execute(std::span(&retry_session, 1));
    EXPECT_EQ(retry_status.to_string(), first_status.to_string());
    EXPECT_TRUE(retry_session->finish().is<doris::ErrorCode::INVALID_ARGUMENT>());
    EXPECT_TRUE(retry_compound.finish().is<doris::ErrorCode::INVALID_ARGUMENT>());
    EXPECT_FALSE(retry_file.finalized());
}

} // namespace
