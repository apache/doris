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
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <latch>
#include <memory>
#include <optional>
#include <semaphore>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/check.h"
#include "common/config.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_string.h"
#include "cpp/sync_point.h"
#include "exprs/function/function_multi_match.h"
#include "exprs/function/match.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_iterator.h" // for IndexIterator
#include "storage/index/inverted/analysis/analyzer/analyzer.h"
#include "storage/index/inverted/analysis/analyzer/custom_analyzer.h"
#include "storage/index/inverted/common/inverted_index_cache.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/index/inverted/query/scoring/bm25_similarity.h"
#include "storage/index/inverted/query/scoring/collection_similarity.h"
#include "storage/index/inverted/query/spi/index_source.h"
#include "storage/index/inverted/reader/collection_statistics.h"
#include "storage/index/inverted/snii/encoding/byte_sink.h"
#include "storage/index/inverted/snii/encoding/crc32c.h"
#include "storage/index/inverted/snii/format/core_metadata.h"
#include "storage/index/inverted/snii/format/dict_block.h"
#include "storage/index/inverted/snii/format/dict_block_directory.h"
#include "storage/index/inverted/snii/format/dict_entry.h"
#include "storage/index/inverted/snii/format/metadata_directory.h"
#include "storage/index/inverted/snii/format/null_bitmap.h"
#include "storage/index/inverted/snii/format/prx_pod.h"
#include "storage/index/inverted/snii/format/sampled_term_index.h"
#include "storage/index/inverted/snii/format/tail_pointer.h"
#include "storage/index/inverted/snii/io/local_file.h"
#include "storage/index/inverted/snii/query/bm25_scorer.h"
#include "storage/index/inverted/snii/snii_container_test_util.h"
#include "storage/index/inverted/snii/snii_doris_adapter.h"
#include "storage/index/inverted/snii/snii_prx_profile.h"
#include "storage/index/inverted/snii/snii_query_oracle.h"
// Exercise the reader router without acquiring process-global query-cache ownership.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#define private public
#include "storage/index/inverted/snii/snii_index_reader.h"
#undef private
#pragma clang diagnostic pop
#include "storage/index/inverted/snii/snii_query_test_util.h"
#include "storage/olap_common.h"
#include "storage/tablet/tablet_schema.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris::segment_v2 {
namespace {

using namespace doris::snii::snii_test;

constexpr int64_t kIndexId = 31;
constexpr const char* kTestDir = "./ut_dir/snii_index_reader_count_fallback_test";
constexpr const char* kIndexPathPrefix =
        "./ut_dir/snii_index_reader_count_fallback_test/positional_segment";

using PrxStatsSnapshot = std::array<int64_t, 10>;

struct SingleFlightFollowerCounts {
    std::atomic<uint32_t> count_consumers {0};
    std::atomic<uint32_t> row_consumers {0};
    std::binary_semaphore* row_follower_joined = nullptr;
};

struct SingleFlightLeaderGate {
    std::binary_semaphore leader_entered {0};
    std::binary_semaphore release_leader {0};
};

thread_local bool is_count_consumer = false;

void record_single_flight_follower(void* opaque) noexcept {
    auto* counts = static_cast<SingleFlightFollowerCounts*>(opaque);
    if (is_count_consumer) {
        counts->count_consumers.fetch_add(1, std::memory_order_relaxed);
    } else {
        counts->row_consumers.fetch_add(1, std::memory_order_relaxed);
        if (counts->row_follower_joined != nullptr) {
            counts->row_follower_joined->release();
        }
    }
}

void block_single_flight_leader_before_compute(void* opaque) noexcept {
    auto* gate = static_cast<SingleFlightLeaderGate*>(opaque);
    gate->leader_entered.release();
    gate->release_leader.acquire();
}

void record_searcher_open(void* opaque) noexcept {
    static_cast<std::atomic<uint32_t>*>(opaque)->fetch_add(1, std::memory_order_relaxed);
}

PrxStatsSnapshot prx_stats_snapshot(const OlapReaderStatistics& stats) {
    return {stats.snii_stats.prx_raw_frames,       stats.snii_stats.prx_zstd_frames,
            stats.snii_stats.prx_pfor_frames,      stats.snii_stats.prx_plaintext_bytes,
            stats.snii_stats.prx_total_docs,       stats.snii_stats.prx_selected_docs,
            stats.snii_stats.prx_total_positions,  stats.snii_stats.prx_selected_positions,
            stats.snii_stats.prx_streaming_frames, stats.snii_stats.prx_decode_ns};
}

void set_prx_stats_sentinel(OlapReaderStatistics* stats) {
    stats->snii_stats.prx_raw_frames = 101;
    stats->snii_stats.prx_zstd_frames = 102;
    stats->snii_stats.prx_pfor_frames = 103;
    stats->snii_stats.prx_plaintext_bytes = 104;
    stats->snii_stats.prx_total_docs = 105;
    stats->snii_stats.prx_selected_docs = 106;
    stats->snii_stats.prx_total_positions = 107;
    stats->snii_stats.prx_selected_positions = 108;
    stats->snii_stats.prx_streaming_frames = 109;
    stats->snii_stats.prx_decode_ns = 110;
}

std::vector<uint32_t> bitmap_docids(const roaring::Roaring& bitmap) {
    return {bitmap.begin(), bitmap.end()};
}

struct QueryExecutionContext {
    explicit QueryExecutionContext(bool enable_query_cache, bool count_on_index_fastpath = false) {
        TQueryOptions query_options;
        query_options.query_type = TQueryType::SELECT;
        query_options.enable_inverted_index_query_cache = enable_query_cache;
        query_options.enable_inverted_index_searcher_cache = false;
        runtime_state.set_query_options(query_options);
        context->io_ctx = &io_ctx;
        context->stats = &stats;
        context->runtime_state = &runtime_state;
        context->count_on_index_fastpath = count_on_index_fastpath;
    }

    OlapReaderStatistics stats;
    io::IOContext io_ctx;
    RuntimeState runtime_state;
    IndexQueryContextPtr context = std::make_shared<IndexQueryContext>();
};

void init_index_meta(TabletIndex* meta, int64_t index_id = kIndexId,
                     std::string parser = "english") {
    TabletIndexPB pb;
    pb.set_index_type(IndexType::INVERTED);
    pb.set_index_id(index_id);
    pb.set_index_name("count_fallback_idx");
    pb.add_col_unique_id(0);
    pb.mutable_properties()->insert({"parser", std::move(parser)});
    pb.mutable_properties()->insert({"lower_case", "true"});
    pb.mutable_properties()->insert({"support_phrase", "true"});
    meta->init_from_pb(pb);
}

// Rows in the segment write_positional_segment() lays down. Named because the
// readers built over it must be told the same number: the count fast path bounds
// the index document domain against the segment row count.
constexpr uint32_t kPositionalSegmentDocCount = 6;

void write_positional_segment() {
    std::vector<doris::snii::writer::TermPostings> terms {
            make_term("failed", {{.docid = 0, .positions = {0}},
                                 {.docid = 1, .positions = {0}},
                                 {.docid = 2, .positions = {0}},
                                 {.docid = 3, .positions = {0}},
                                 {.docid = 4, .positions = {0}},
                                 {.docid = 5, .positions = {0}}}),
            make_term("order", {{.docid = 0, .positions = {1}},
                                {.docid = 1, .positions = {0}},
                                {.docid = 3, .positions = {1}},
                                {.docid = 4, .positions = {0}},
                                {.docid = 5, .positions = {1}}}),
            make_term("ordered", {{.docid = 2, .positions = {1}}}),
            make_term("warehouse", {{.docid = 2, .positions = {2}}}),
    };

    doris::snii::writer::SniiIndexInput input;
    input.index_id = kIndexId;
    input.index_suffix = "";
    input.config = doris::snii::format::IndexConfig::kDocsPositions;
    input.doc_count = kPositionalSegmentDocCount;
    input.terms = std::move(terms);
    input.target_dict_block_bytes = 64;

    MemoryFile memory_file;
    doris::snii::writer::SniiCompoundWriter compound(&memory_file);
    assert_ok(compound.add_logical_index(input));
    assert_ok(compound.finish());

    const std::string path = InvertedIndexDescriptor::get_index_file_path_v2(kIndexPathPrefix);
    doris::snii::io::LocalFileWriter file;
    assert_ok(file.open(path));
    assert_ok(
            file.append(doris::snii::Slice(memory_file.data().data(), memory_file.data().size())));
    assert_ok(file.finalize());
}

std::shared_ptr<inverted_index::CustomAnalyzerProvider> make_plain_provider() {
    inverted_index::Settings tokenizer_settings;
    tokenizer_settings.set("tokenize_on_chars", "[whitespace]");
    inverted_index::CustomAnalyzerConfig::Builder builder;
    builder.with_tokenizer_config("char_group", tokenizer_settings);
    builder.add_token_filter_config("lowercase", {});
    return std::make_shared<inverted_index::CustomAnalyzerProvider>(builder.build());
}

Status write_scoring_segment(std::string_view index_path_prefix, bool corrupt_norms = false) {
    std::vector<doris::snii::writer::TermPostings> terms {
            make_term("alpha",
                      {{.docid = 0, .positions = {0, 1, 2, 3}}, {.docid = 1, .positions = {0, 2}}}),
            make_term("beta",
                      {{.docid = 1, .positions = {1, 3}}, {.docid = 2, .positions = {0, 1}}}),
    };
    std::ranges::sort(terms, [](const auto& lhs, const auto& rhs) { return lhs.term < rhs.term; });

    doris::snii::writer::SniiIndexInput input;
    input.index_id = kIndexId;
    input.index_suffix = "";
    input.config = doris::snii::format::IndexConfig::kDocsPositions;
    input.doc_count = 3;
    input.encoded_norms = {doris::snii::query::encode_norm(4), doris::snii::query::encode_norm(4),
                           doris::snii::query::encode_norm(2)};
    input.terms = std::move(terms);
    input.target_dict_block_bytes = 64;

    MemoryFile memory_file;
    doris::snii::writer::SniiCompoundWriter compound(&memory_file);
    RETURN_IF_ERROR(compound.add_logical_index(input));
    RETURN_IF_ERROR(compound.finish());

    std::vector<uint8_t> bytes = memory_file.data();
    if (corrupt_norms) {
        doris::snii::reader::SniiSegmentReader segment_reader;
        RETURN_IF_ERROR(
                doris::snii::reader::SniiSegmentReader::open(&memory_file, &segment_reader));
        doris::snii::reader::LogicalIndexReader logical_reader;
        RETURN_IF_ERROR(segment_reader.open_index(kIndexId, "", &logical_reader));
        const auto norms = logical_reader.section_refs().norms;
        DORIS_CHECK_GT(norms.length, 0);
        DORIS_CHECK_LE(norms.offset + norms.length, bytes.size());
        bytes[norms.offset + norms.length - 1] ^= 0x01;
    }

    doris::snii::io::LocalFileWriter local_file;
    RETURN_IF_ERROR(local_file.open(
            InvertedIndexDescriptor::get_index_file_path_v2(std::string(index_path_prefix))));
    RETURN_IF_ERROR(local_file.append(doris::snii::Slice(bytes.data(), bytes.size())));
    return local_file.finalize();
}

Status write_nullable_phrase_segment(std::string_view index_path_prefix, bool has_null,
                                     int64_t index_id = kIndexId, bool corrupt_null = false) {
    std::vector<doris::snii::writer::TermPostings> terms {
            make_term("alpha", {{.docid = 0, .positions = {0}},
                                {.docid = 2, .positions = {0}},
                                {.docid = 3, .positions = {1}}}),
            make_term("beta", {{.docid = 0, .positions = {1}}, {.docid = 3, .positions = {0}}}),
            make_term("betamax", {{.docid = 2, .positions = {1}}}),
    };

    doris::snii::writer::SniiIndexInput input;
    input.index_id = index_id;
    input.index_suffix = "";
    input.config = doris::snii::format::IndexConfig::kDocsPositions;
    input.doc_count = 4;
    input.terms = std::move(terms);
    input.target_dict_block_bytes = 64;
    if (has_null) {
        input.null_docids = {1};
    }

    MemoryFile memory_file;
    doris::snii::writer::SniiCompoundWriter compound(&memory_file);
    RETURN_IF_ERROR(compound.add_logical_index(input));
    RETURN_IF_ERROR(compound.finish());

    std::vector<uint8_t> bytes = memory_file.data();
    if (corrupt_null) {
        doris::snii::reader::SniiSegmentReader segment_reader;
        RETURN_IF_ERROR(
                doris::snii::reader::SniiSegmentReader::open(&memory_file, &segment_reader));
        doris::snii::reader::LogicalIndexReader logical_reader;
        RETURN_IF_ERROR(segment_reader.open_index(index_id, "", &logical_reader));
        const auto null_bitmap = logical_reader.section_refs().null_bitmap;
        DORIS_CHECK_GT(null_bitmap.length, 0);
        DORIS_CHECK_LE(null_bitmap.offset + null_bitmap.length, bytes.size());
        bytes[null_bitmap.offset + null_bitmap.length - 1] ^= 0x01;
    }

    doris::snii::io::LocalFileWriter local_file;
    RETURN_IF_ERROR(local_file.open(
            InvertedIndexDescriptor::get_index_file_path_v2(std::string(index_path_prefix))));
    RETURN_IF_ERROR(local_file.append(doris::snii::Slice(bytes.data(), bytes.size())));
    return local_file.finalize();
}

Status write_index_file(std::string_view index_path_prefix, const std::vector<uint8_t>& image) {
    doris::snii::io::LocalFileWriter local_file;
    RETURN_IF_ERROR(local_file.open(
            InvertedIndexDescriptor::get_index_file_path_v2(std::string(index_path_prefix))));
    RETURN_IF_ERROR(local_file.append(doris::snii::Slice(image.data(), image.size())));
    return local_file.finalize();
}

// Rewrites the metadata of the index file under `index_path_prefix` with valid checksums, placing
// `appended` where the metadata groups began.
Status rewrite_index_file_metadata(
        std::string_view index_path_prefix,
        const std::function<void(std::vector<TextIndexMetadata>*)>& change,
        const std::vector<uint8_t>& appended = {}) {
    std::vector<uint8_t> image;
    {
        doris::snii::io::LocalFileReader local_file;
        RETURN_IF_ERROR(local_file.open(
                InvertedIndexDescriptor::get_index_file_path_v2(std::string(index_path_prefix))));
        RETURN_IF_ERROR(local_file.read_at(0, static_cast<size_t>(local_file.size()), &image));
    }
    std::vector<uint8_t> rewritten;
    RETURN_IF_ERROR(rewrite_metadata(image, change, &rewritten, appended));
    return write_index_file(index_path_prefix, rewritten);
}

class FixedCollectionStatistics final : public CollectionStatistics {
public:
    float get_or_calculate_idf(const std::wstring& field_name, const std::wstring& term) override {
        fields.push_back(field_name);
        idf_terms.push_back(term);
        return idfs.at(term);
    }

    float get_or_calculate_avg_dl(const std::wstring& field_name) override {
        fields.push_back(field_name);
        return avgdl;
    }

    // The tablet expanded every prefix to beta.
    std::vector<std::wstring> get_prefix_expansions(const std::wstring& /*field_name*/,
                                                    const std::wstring& prefix) override {
        prefixes.push_back(prefix);
        return {L"beta"};
    }

    float avgdl = 3.0F;
    std::unordered_map<std::wstring, float> idfs {{L"alpha", 1.0F}, {L"beta", 2.0F}};
    std::vector<std::wstring> fields;
    std::vector<std::wstring> idf_terms;
    std::vector<std::wstring> prefixes;
};

std::vector<uint32_t> positive_score_docids(const CollectionSimilarity& similarity,
                                            std::initializer_list<uint32_t> candidates) {
    roaring::Roaring bitmap;
    for (uint32_t docid : candidates) {
        bitmap.add(docid);
    }
    IColumn::MutablePtr scores;
    auto row_ids = std::make_unique<std::vector<uint64_t>>();
    auto positive = std::make_shared<ScoreRangeFilter>(
            ScoreRangeFilter {.op = TExprOpcode::GT, .threshold = 0.0});
    similarity.get_bm25_scores(&bitmap, scores, row_ids, positive);
    return bitmap_docids(bitmap);
}

float score_for_doc(const CollectionSimilarity& similarity, uint32_t docid) {
    roaring::Roaring bitmap;
    bitmap.add(docid);
    IColumn::MutablePtr scores;
    auto row_ids = std::make_unique<std::vector<uint64_t>>();
    similarity.get_bm25_scores(&bitmap, scores, row_ids);
    DORIS_CHECK_EQ(row_ids->size(), 1);
    const auto& nullable = assert_cast<const ColumnNullable&>(*scores);
    const auto& values = assert_cast<const ColumnFloat32&>(nullable.get_nested_column());
    return values.get_data()[0];
}

struct OpenedSniiIndex {
    std::shared_ptr<IndexFileReader> file_reader;
    std::shared_ptr<SniiIndexReader> index_reader;
};

// Opens a reader over a fixture segment. Every fixture in this file writes one
// segment per index file with no rows beyond the indexed ones, so the index's own
// doc count IS the segment row count; production takes it from Segment::_num_rows
// instead, and that independence is exactly what the count fast path's domain
// guard rests on -- cases that need the two to DISAGREE build their reader by hand.
Status open_snii_index(const TabletIndex* meta, std::string index_path_prefix,
                       OpenedSniiIndex* opened, bool column_is_array = false) {
    opened->file_reader = std::make_shared<IndexFileReader>(io::global_local_filesystem(),
                                                            std::move(index_path_prefix),
                                                            InvertedIndexStorageFormatPB::SNII);
    RETURN_IF_ERROR(opened->file_reader->init());
    auto logical_reader = opened->file_reader->open_snii_index(meta);
    if (!logical_reader.has_value()) {
        return logical_reader.error();
    }
    opened->index_reader = SniiIndexReader::create_shared(
            meta, opened->file_reader, InvertedIndexReaderType::FULLTEXT,
            logical_reader.value()->stats().doc_count, column_is_array);
    return Status::OK();
}

bool has_cached_null_bitmap(const TabletIndex& meta, const OpenedSniiIndex& opened) {
    const auto index_file_key = opened.file_reader->get_index_file_cache_key(&meta);
    InvertedIndexQueryCache::CacheKey cache_key {
            index_file_key, "", InvertedIndexQueryType::UNKNOWN_QUERY, "null_bitmap"};
    InvertedIndexQueryCacheHandle cache_handle;
    return InvertedIndexQueryCache::instance()->lookup(cache_key, &cache_handle);
}

uint32_t lookup_df(const doris::snii::reader::LogicalIndexReader& index, const std::string& term) {
    bool found = false;
    doris::snii::format::DictEntry entry;
    uint64_t frq_base = 0;
    uint64_t prx_base = 0;
    assert_ok(index.lookup(term, &found, &entry, &frq_base, &prx_base));
    EXPECT_TRUE(found);
    return entry.df;
}

struct CorruptDfLogicalIndex {
    std::unique_ptr<MemoryFile> file;
    doris::snii::reader::LogicalIndexReader reader;
};

// Rows really present in the segment the corruption fixtures describe, and the
// number of them that are NULL when the fixture is built nullable.
constexpr uint32_t kCorruptSegmentRows = 10;
constexpr uint32_t kCorruptNullCount = 2;

// Which numbers the CRC-valid image lies about. The POSTING is always the real
// two documents {2, 7}, so a rejection a case observes can only come from the
// guard under test -- never from a damaged posting. `stats_doc_count` is written
// into Core; leaving it at kCorruptSegmentRows keeps the document domain honest
// and isolates `df`, while raising it models a rewrite that inflated the domain
// along with df.
struct CorruptDfSpec {
    bool nullable = false;
    uint32_t df = 0;
    uint32_t stats_doc_count = kCorruptSegmentRows;
};

// Keep the CRC-valid Core/STI/DICT/DBD corruption fixture visible as one end-to-end image builder.
// NOLINTNEXTLINE(readability-function-size)
Status build_corrupt_df_logical_index(const CorruptDfSpec& spec, CorruptDfLogicalIndex* out) {
    const uint32_t null_count = spec.nullable ? kCorruptNullCount : 0;

    doris::snii::writer::SniiIndexInput input;
    input.index_id = kIndexId;
    input.index_suffix = "";
    input.config = doris::snii::format::IndexConfig::kDocsPositions;
    input.doc_count = kCorruptSegmentRows;
    input.terms = {
            make_term("alpha", {{.docid = 2, .positions = {0}}, {.docid = 7, .positions = {0}}})};
    if (spec.nullable) {
        input.null_docids = {1, 3};
    }

    MemoryFile source_file;
    doris::snii::writer::SniiCompoundWriter compound(&source_file);
    RETURN_IF_ERROR(compound.add_logical_index(input));
    RETURN_IF_ERROR(compound.finish());
    doris::snii::reader::SniiSegmentReader source_segment;
    RETURN_IF_ERROR(doris::snii::reader::SniiSegmentReader::open(&source_file, &source_segment));
    doris::snii::reader::LogicalIndexReader source_reader;
    RETURN_IF_ERROR(source_segment.open_index(kIndexId, "", &source_reader));

    std::vector<uint32_t> real_docids;
    RETURN_IF_ERROR(doris::snii::query::term_query(source_reader, "alpha", &real_docids));
    DORIS_CHECK(real_docids == (std::vector<uint32_t> {2, 7}));

    std::vector<doris::snii::format::DictEntry> entries;
    uint64_t frq_base = 0;
    uint64_t prx_base = 0;
    RETURN_IF_ERROR(source_reader.decode_dict_block(0, &entries, &frq_base, &prx_base));
    DORIS_CHECK_EQ(entries.size(), 1);
    DORIS_CHECK(entries.front().kind == doris::snii::format::DictEntryKind::kInline);
    entries.front().df = spec.df;

    doris::snii::format::DictBlockBuilder dict_builder(
            source_reader.tier(), source_reader.has_positions(), frq_base, prx_base);
    dict_builder.add_entry(std::move(entries.front()));
    std::vector<uint8_t> dict_block = dict_builder.finish_owned();

    doris::snii::format::SampledTermIndexBuilder sampled_builder;
    sampled_builder.add_block_first_term("alpha");
    doris::snii::ByteSink sampled_frame;
    sampled_builder.finish(&sampled_frame);

    doris::snii::format::BlockRef block_ref;
    block_ref.offset = 0;
    block_ref.length = dict_block.size();
    block_ref.n_entries = 1;
    block_ref.checksum = doris::snii::crc32c(doris::snii::Slice(dict_block));
    doris::snii::format::DictBlockDirectoryBuilder directory_builder;
    directory_builder.add(block_ref);
    doris::snii::ByteSink directory_frame;
    directory_builder.finish(&directory_frame);

    doris::snii::ByteSink null_frame;
    if (spec.nullable) {
        doris::snii::format::NullBitmapWriter null_writer;
        null_writer.add_null(1);
        null_writer.add_null(3);
        // LogicalIndexReader::open cross-checks this against Core stats.doc_count.
        RETURN_IF_ERROR(null_writer.finish(spec.stats_doc_count, &null_frame));
    }

    doris::snii::format::CoreMetadata core;
    core.index_config = doris::snii::format::IndexConfig::kDocsPositions;
    core.stats.doc_count = spec.stats_doc_count;
    core.stats.indexed_doc_count = spec.stats_doc_count - null_count;
    core.stats.term_count = 1;
    core.stats.sum_total_term_freq = 2;
    core.stats.null_count = null_count;
    core.section_refs.dict_region = {.offset = 0, .length = dict_block.size()};
    if (spec.nullable) {
        core.section_refs.null_bitmap = {.offset = dict_block.size(), .length = null_frame.size()};
    }
    doris::snii::ByteSink core_frame;
    RETURN_IF_ERROR(doris::snii::format::encode_core_metadata(core, &core_frame));

    out->file = std::make_unique<MemoryFile>();
    RETURN_IF_ERROR(out->file->append(doris::snii::Slice(dict_block)));
    if (spec.nullable) {
        RETURN_IF_ERROR(out->file->append(null_frame.view()));
    }
    RETURN_IF_ERROR(out->file->finalize());
    return doris::snii::reader::LogicalIndexReader::open(
            out->file.get(), core_frame.view(), sampled_frame.view(), directory_frame.view(),
            /*sections_end=*/out->file->size(), &out->reader);
}

// A reader for the corruption fixtures. The corrupt logical index is handed to
// _try_count_only_fastpath preopened, so nothing is read through `file_reader`;
// what matters is that the reader carries the segment's REAL row count, which is
// the one bound the corrupt image cannot move.
std::shared_ptr<SniiIndexReader> make_corrupt_index_reader(
        const TabletIndex* meta, const std::shared_ptr<IndexFileReader>& file_reader) {
    return SniiIndexReader::create_shared(meta, file_reader, InvertedIndexReaderType::FULLTEXT,
                                          /*rows_of_segment=*/kCorruptSegmentRows,
                                          /*column_is_array=*/false);
}

// Rows in the segment write_array_null_payload_segment() lays down, and the row
// that is NULL at the outer level within it.
constexpr uint32_t kArrayNullPayloadDocCount = 4;
constexpr uint32_t kArrayNullPayloadNullDocid = 1;

// A segment shaped the way a nullable ARRAY column really lands on disk when the
// nested payload survives under the outer null map: docid 1 is NULL, and
// "alpha"'s posting contains it anyway. That is not a corrupt image --
// feed_array_index() hands add_array_values() every row of the
// batch (the offsets come from the nested ColumnArray, which the outer null map
// never touches) and the add_array_nulls() that follows only records the null row
// id. Reachable from SQL because
// PreparedFunctionImpl::default_implementation_for_nulls keeps nested values on
// NULL rows, e.g. array_concat(arr, nullable_arr).
Status write_array_null_payload_segment(std::string_view index_path_prefix) {
    doris::snii::writer::SniiIndexInput input;
    input.index_id = kIndexId;
    input.index_suffix = "";
    input.config = doris::snii::format::IndexConfig::kDocsPositions;
    input.doc_count = kArrayNullPayloadDocCount;
    input.terms = {make_term("alpha", {{.docid = kArrayNullPayloadNullDocid, .positions = {0}},
                                       {.docid = 3, .positions = {0}}})};
    input.null_docids = {kArrayNullPayloadNullDocid};

    MemoryFile memory_file;
    doris::snii::writer::SniiCompoundWriter compound(&memory_file);
    RETURN_IF_ERROR(compound.add_logical_index(input));
    RETURN_IF_ERROR(compound.finish());

    doris::snii::io::LocalFileWriter local_file;
    RETURN_IF_ERROR(local_file.open(
            InvertedIndexDescriptor::get_index_file_path_v2(std::string(index_path_prefix))));
    RETURN_IF_ERROR(local_file.append(
            doris::snii::Slice(memory_file.data().data(), memory_file.data().size())));
    return local_file.finalize();
}

class SniiIndexReaderCountFallback : public testing::Test {
protected:
    void SetUp() override {
        assert_ok(io::global_local_filesystem()->delete_directory(kTestDir));
        assert_ok(io::global_local_filesystem()->create_directory(kTestDir));
        init_index_meta(&_meta);
        write_positional_segment();
        _file_reader =
                std::make_shared<IndexFileReader>(io::global_local_filesystem(), kIndexPathPrefix,
                                                  InvertedIndexStorageFormatPB::SNII);
        assert_ok(_file_reader->init());
        _index_reader = SniiIndexReader::create_shared(
                &_meta, _file_reader, InvertedIndexReaderType::FULLTEXT,
                /*rows_of_segment=*/kPositionalSegmentDocCount, /*column_is_array=*/false);
        _previous_query_cache = ExecEnv::GetInstance()->get_inverted_index_query_cache();
        _query_cache.reset(InvertedIndexQueryCache::create_global_cache(1024 * 1024, 1));
        ExecEnv::GetInstance()->set_inverted_index_query_cache(_query_cache.get());
    }

    void TearDown() override {
        _index_reader.reset();
        _file_reader.reset();
        ExecEnv::GetInstance()->set_inverted_index_query_cache(_previous_query_cache);
        _query_cache.reset();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }

    TabletIndex _meta;
    std::shared_ptr<IndexFileReader> _file_reader;
    std::shared_ptr<SniiIndexReader> _index_reader;
    InvertedIndexQueryCache* _previous_query_cache = nullptr;
    std::unique_ptr<InvertedIndexQueryCache> _query_cache;
};

template <typename MatchFunction>
void expect_function_match_reuses_reader(const TabletIndex& meta, std::string_view path_prefix,
                                         std::string_view query, bool has_null,
                                         std::vector<uint32_t> expected_docids) {
    assert_ok(write_nullable_phrase_segment(path_prefix, has_null));
    OpenedSniiIndex opened;
    assert_ok(open_snii_index(&meta, std::string(path_prefix), &opened));

    std::atomic<uint32_t> searcher_opens {0};
    opened.index_reader->set_searcher_open_observer_for_test(record_searcher_open, &searcher_opens);

    QueryExecutionContext execution(/*enable_query_cache=*/false);
    std::unique_ptr<IndexIterator> iterator;
    assert_ok(opened.index_reader->new_iterator(&iterator));
    iterator->set_context(execution.context);

    auto query_column = ColumnString::create();
    query_column->insert_data(query.data(), query.size());
    ColumnsWithTypeAndName arguments {{ColumnConst::create(std::move(query_column), 1),
                                       std::make_shared<DataTypeString>(), "query"}};
    std::vector<IndexFieldNameAndTypePair> data_type_with_names {
            {"content", std::make_shared<DataTypeString>()}};
    std::vector<IndexIterator*> iterators {iterator.get()};

    MatchFunction function;
    InvertedIndexResultBitmap result;
    assert_ok(function.evaluate_inverted_index(arguments, data_type_with_names, iterators,
                                               /*num_rows=*/4, nullptr, result));

    ASSERT_NE(result.get_data_bitmap(), nullptr);
    EXPECT_EQ(bitmap_docids(*result.get_data_bitmap()), expected_docids);
    ASSERT_NE(result.get_null_bitmap(), nullptr);
    EXPECT_EQ(bitmap_docids(*result.get_null_bitmap()),
              has_null ? std::vector<uint32_t> {1} : std::vector<uint32_t> {});
    EXPECT_EQ(searcher_opens.load(std::memory_order_relaxed), 1);
}

TEST_F(SniiIndexReaderCountFallback, PhraseQueryReusesReaderForNullBitmap) {
    expect_function_match_reuses_reader<FunctionMatchPhrase>(
            _meta, std::string(kTestDir) + "/phrase_nullable", "alpha beta", /*has_null=*/true,
            {0});
    expect_function_match_reuses_reader<FunctionMatchPhrase>(
            _meta, std::string(kTestDir) + "/phrase_null_free", "alpha beta", /*has_null=*/false,
            {0});
}

TEST_F(SniiIndexReaderCountFallback, PhrasePrefixQueryReusesReaderForNullBitmap) {
    expect_function_match_reuses_reader<FunctionMatchPhrasePrefix>(
            _meta, std::string(kTestDir) + "/prefix_nullable", "alpha be", /*has_null=*/true,
            {0, 2});
    expect_function_match_reuses_reader<FunctionMatchPhrasePrefix>(
            _meta, std::string(kTestDir) + "/prefix_null_free", "alpha be", /*has_null=*/false,
            {0, 2});
}

TEST_F(SniiIndexReaderCountFallback, FunctionMatchUsesQuerySelectedReaderForNullBitmap) {
    constexpr int64_t kSelectedIndexId = kIndexId + 1;
    const std::string decoy_path = std::string(kTestDir) + "/affinity_decoy";
    const std::string selected_path = std::string(kTestDir) + "/affinity_selected";
    TabletIndex decoy_meta;
    TabletIndex selected_meta;
    init_index_meta(&decoy_meta, kIndexId, "standard");
    init_index_meta(&selected_meta, kSelectedIndexId, "english");
    assert_ok(write_nullable_phrase_segment(decoy_path, /*has_null=*/true, kIndexId));
    assert_ok(write_nullable_phrase_segment(selected_path, /*has_null=*/false, kSelectedIndexId));

    OpenedSniiIndex decoy;
    OpenedSniiIndex selected;
    assert_ok(open_snii_index(&decoy_meta, decoy_path, &decoy));
    assert_ok(open_snii_index(&selected_meta, selected_path, &selected));
    std::atomic<uint32_t> decoy_opens {0};
    std::atomic<uint32_t> selected_opens {0};
    decoy.index_reader->set_searcher_open_observer_for_test(record_searcher_open, &decoy_opens);
    selected.index_reader->set_searcher_open_observer_for_test(record_searcher_open,
                                                               &selected_opens);

    QueryExecutionContext execution(/*enable_query_cache=*/false);
    std::unique_ptr<IndexIterator> iterator;
    assert_ok(decoy.index_reader->new_iterator(&iterator));
    assert_ok(selected.index_reader->new_iterator(&iterator));
    iterator->set_context(execution.context);

    auto query_column = ColumnString::create();
    query_column->insert_data("alpha beta", 10);
    ColumnsWithTypeAndName arguments {{ColumnConst::create(std::move(query_column), 1),
                                       std::make_shared<DataTypeString>(), "query"}};
    std::vector<IndexFieldNameAndTypePair> data_type_with_names {
            {"content", std::make_shared<DataTypeString>()}};
    std::vector<IndexIterator*> iterators {iterator.get()};
    InvertedIndexAnalyzerCtx analyzer_ctx;
    analyzer_ctx.analyzer_key = "english";
    analyzer_ctx.parser_type = InvertedIndexParserType::PARSER_ENGLISH;

    FunctionMatchPhrase function;
    InvertedIndexResultBitmap result;
    assert_ok(function.evaluate_inverted_index(arguments, data_type_with_names, iterators,
                                               /*num_rows=*/4, &analyzer_ctx, result));

    ASSERT_NE(result.get_data_bitmap(), nullptr);
    EXPECT_EQ(bitmap_docids(*result.get_data_bitmap()), (std::vector<uint32_t> {0}));
    ASSERT_NE(result.get_null_bitmap(), nullptr);
    EXPECT_TRUE(result.get_null_bitmap()->isEmpty());
    EXPECT_EQ(selected_opens.load(std::memory_order_relaxed), 1);
    EXPECT_EQ(decoy_opens.load(std::memory_order_relaxed), 0);
    EXPECT_TRUE(has_cached_null_bitmap(selected_meta, selected));
    EXPECT_FALSE(has_cached_null_bitmap(decoy_meta, decoy));
}

TEST_F(SniiIndexReaderCountFallback, FunctionMultiMatchDoesNotCacheSniiNullBitmap) {
    const std::string path = std::string(kTestDir) + "/multi_match_no_null";
    assert_ok(write_nullable_phrase_segment(path, /*has_null=*/true));
    OpenedSniiIndex opened;
    assert_ok(open_snii_index(&_meta, path, &opened));
    std::atomic<uint32_t> searcher_opens {0};
    opened.index_reader->set_searcher_open_observer_for_test(record_searcher_open, &searcher_opens);

    QueryExecutionContext execution(/*enable_query_cache=*/false);
    std::unique_ptr<IndexIterator> iterator;
    assert_ok(opened.index_reader->new_iterator(&iterator));
    iterator->set_context(execution.context);

    auto type_column = ColumnString::create();
    type_column->insert_data("phrase", 6);
    auto query_column = ColumnString::create();
    query_column->insert_data("alpha beta", 10);
    ColumnsWithTypeAndName arguments {{ColumnConst::create(std::move(type_column), 1),
                                       std::make_shared<DataTypeString>(), "type"},
                                      {ColumnConst::create(std::move(query_column), 1),
                                       std::make_shared<DataTypeString>(), "query"}};
    std::vector<IndexFieldNameAndTypePair> data_type_with_names {
            {"content", std::make_shared<DataTypeString>()}};
    std::vector<IndexIterator*> iterators {iterator.get()};

    FunctionMultiMatch function;
    InvertedIndexResultBitmap result;
    assert_ok(function.evaluate_inverted_index(arguments, data_type_with_names, iterators,
                                               /*num_rows=*/4, nullptr, result));

    ASSERT_NE(result.get_data_bitmap(), nullptr);
    EXPECT_EQ(bitmap_docids(*result.get_data_bitmap()), (std::vector<uint32_t> {0}));
    ASSERT_NE(result.get_null_bitmap(), nullptr);
    EXPECT_TRUE(result.get_null_bitmap()->isEmpty());
    EXPECT_EQ(searcher_opens.load(std::memory_order_relaxed), 1);
    EXPECT_FALSE(has_cached_null_bitmap(_meta, opened));
    EXPECT_EQ(execution.stats.inverted_index_query_null_bitmap_timer, 0);
}

TEST_F(SniiIndexReaderCountFallback, FunctionMatchCacheHitLoadsNullFromSelectedReaderOnce) {
    const std::string path = std::string(kTestDir) + "/function_match_cache_hit";
    assert_ok(write_nullable_phrase_segment(path, /*has_null=*/true));
    OpenedSniiIndex opened;
    assert_ok(open_snii_index(&_meta, path, &opened));
    std::atomic<uint32_t> searcher_opens {0};
    opened.index_reader->set_searcher_open_observer_for_test(record_searcher_open, &searcher_opens);

    const Field query_value = Field::create_field<TYPE_STRING>(std::string("alpha beta"));
    QueryExecutionContext populate(/*enable_query_cache=*/true);
    std::shared_ptr<roaring::Roaring> populated_bitmap;
    assert_ok(opened.index_reader->query(populate.context, "content", query_value,
                                         InvertedIndexQueryType::MATCH_PHRASE_QUERY,
                                         populated_bitmap));
    EXPECT_FALSE(has_cached_null_bitmap(_meta, opened));
    searcher_opens.store(0, std::memory_order_relaxed);

    QueryExecutionContext cache_hit(/*enable_query_cache=*/true);
    std::unique_ptr<IndexIterator> iterator;
    assert_ok(opened.index_reader->new_iterator(&iterator));
    iterator->set_context(cache_hit.context);
    auto query_column = ColumnString::create();
    query_column->insert_data("alpha beta", 10);
    ColumnsWithTypeAndName arguments {{ColumnConst::create(std::move(query_column), 1),
                                       std::make_shared<DataTypeString>(), "query"}};
    std::vector<IndexFieldNameAndTypePair> data_type_with_names {
            {"content", std::make_shared<DataTypeString>()}};
    std::vector<IndexIterator*> iterators {iterator.get()};

    FunctionMatchPhrase function;
    InvertedIndexResultBitmap result;
    assert_ok(function.evaluate_inverted_index(arguments, data_type_with_names, iterators,
                                               /*num_rows=*/4, nullptr, result));

    ASSERT_NE(result.get_data_bitmap(), nullptr);
    EXPECT_EQ(bitmap_docids(*result.get_data_bitmap()), (std::vector<uint32_t> {0}));
    ASSERT_NE(result.get_null_bitmap(), nullptr);
    EXPECT_EQ(bitmap_docids(*result.get_null_bitmap()), (std::vector<uint32_t> {1}));
    EXPECT_EQ(cache_hit.stats.inverted_index_query_cache_hit, 1);
    EXPECT_EQ(searcher_opens.load(std::memory_order_relaxed), 1);
    EXPECT_TRUE(has_cached_null_bitmap(_meta, opened));
}

// The NULL rows must agree with the Core statistics and lie in the document domain before they are
// cached: IS NULL and every NOT form of a MATCH answer from them. Each case keeps all checksums
// valid; the fixture has 4 rows and NULL row 1.
TEST_F(SniiIndexReaderCountFallback, NullBitmapDisagreeingWithCoreIsCorruptedAndNotCached) {
    using Groups = std::vector<TextIndexMetadata>;
    doris::snii::format::NullBitmapWriter outside_domain;
    outside_domain.add_null(1);
    outside_domain.add_null(9);
    doris::snii::ByteSink outside_domain_frame;
    ASSERT_NO_FATAL_FAILURE(
            assert_ok(outside_domain.finish(/*doc_count=*/4, &outside_domain_frame)));

    struct Case {
        const char* name;
        std::function<void(Groups*)> change;
        std::vector<uint8_t> appended;
    };
    const std::vector<Case> cases {
            {.name = "more_nulls_than_the_bitmap",
             .change = [](Groups* groups) { groups->front().core.stats.null_count = 2; },
             .appended = {}},
            {.name = "more_rows_than_the_bitmap",
             .change =
                     [](Groups* groups) {
                         groups->front().core.stats.doc_count = 5;
                         groups->front().core.stats.indexed_doc_count = 5;
                     },
             .appended = {}},
            {.name = "null_row_outside_the_domain",
             .change =
                     [&](Groups* groups) {
                         // The appended frame starts where the metadata groups began.
                         doris::snii::format::CoreMetadata& core = groups->front().core;
                         core.stats.null_count = 2;
                         core.section_refs.null_bitmap = {
                                 .offset = groups->front().entry.core_metadata.offset,
                                 .length = outside_domain_frame.size()};
                     },
             .appended = outside_domain_frame.buffer()},
            {.name = "null_rows_without_a_bitmap",
             .change =
                     [](Groups* groups) {
                         doris::snii::format::CoreMetadata& core = groups->front().core;
                         core.section_refs.null_bitmap = {};
                     },
             .appended = {}},
    };
    for (const Case& c : cases) {
        const std::string path = std::string(kTestDir) + "/" + c.name;
        ASSERT_NO_FATAL_FAILURE(assert_ok(write_nullable_phrase_segment(path, /*has_null=*/true)));
        ASSERT_NO_FATAL_FAILURE(assert_ok(rewrite_index_file_metadata(path, c.change, c.appended)));
        OpenedSniiIndex opened;
        ASSERT_NO_FATAL_FAILURE(assert_ok(open_snii_index(&_meta, path, &opened)));
        QueryExecutionContext execution(/*enable_query_cache=*/true);
        InvertedIndexQueryCacheHandle handle;

        const Status status = opened.index_reader->read_null_bitmap(execution.context, &handle);

        EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                << c.name << ": " << status;
        EXPECT_FALSE(has_cached_null_bitmap(_meta, opened)) << c.name;
    }
}

// A posting whose windows hold more rows than its df fails the query before its rows reach the
// query cache, so the segment iterator evaluates the predicate row by row instead.
TEST_F(SniiIndexReaderCountFallback, PostingHoldingMoreRowsThanDfFailsBeforeTheQueryCache) {
    constexpr uint32_t kRows = 4000;
    std::vector<PostingDoc> docs = docs_with_one_position(0, kRows, 0);
    docs.erase(docs.begin() + 1500);
    doris::snii::writer::SniiIndexInput input;
    input.index_id = kIndexId;
    input.index_suffix = "";
    input.config = doris::snii::format::IndexConfig::kDocsPositions;
    input.doc_count = kRows;
    input.terms = {make_term("gap", std::move(docs))};
    MemoryFile memory_file;
    doris::snii::writer::SniiCompoundWriter compound(&memory_file);
    ASSERT_NO_FATAL_FAILURE(assert_ok(compound.add_logical_index(input)));
    ASSERT_NO_FATAL_FAILURE(assert_ok(compound.finish()));
    std::vector<uint8_t> image = memory_file.data();
    ASSERT_NO_FATAL_FAILURE(assert_ok(raise_sparse_window_doc_count(&image, kIndexId, "", "gap")));
    const std::string path = std::string(kTestDir) + "/raised_window_doc_count";
    ASSERT_NO_FATAL_FAILURE(assert_ok(write_index_file(path, image)));
    OpenedSniiIndex opened;
    ASSERT_NO_FATAL_FAILURE(assert_ok(open_snii_index(&_meta, path, &opened)));

    for (const InvertedIndexQueryType query_type :
         {InvertedIndexQueryType::MATCH_ANY_QUERY, InvertedIndexQueryType::MATCH_PHRASE_QUERY}) {
        QueryExecutionContext execution(/*enable_query_cache=*/true);
        const Field query_value = Field::create_field<TYPE_STRING>(std::string("gap"));
        std::shared_ptr<roaring::Roaring> bitmap;
        const Status status = opened.index_reader->query(execution.context, "content", query_value,
                                                         query_type, bitmap);

        EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                << query_type_to_string(query_type) << ": " << status << "; rows "
                << (bitmap == nullptr ? 0 : bitmap->cardinality());
        EXPECT_EQ(execution.stats.inverted_index_query_cache_insert, 0)
                << query_type_to_string(query_type);
    }
}

TEST_F(SniiIndexReaderCountFallback, PublicPhraseQueryLeaderRecordsPrxWork) {
    QueryExecutionContext execution(/*enable_query_cache=*/false);
    Field query_value = Field::create_field<TYPE_STRING>(std::string("failed order"));
    std::shared_ptr<roaring::Roaring> bitmap;

    assert_ok(_index_reader->query(execution.context, "content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, bitmap));

    ASSERT_NE(bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*bitmap), (std::vector<uint32_t> {0, 3, 5}));
    EXPECT_GT(execution.stats.snii_stats.prx_raw_frames +
                      execution.stats.snii_stats.prx_zstd_frames +
                      execution.stats.snii_stats.prx_pfor_frames,
              0);
    EXPECT_GT(execution.stats.snii_stats.prx_plaintext_bytes, 0);
    EXPECT_GT(execution.stats.snii_stats.prx_total_docs, 0);
}

TEST_F(SniiIndexReaderCountFallback, PublicPhraseEdgeQueryRunsOnTheIndex) {
    // "ailed ord" puts a term ending with "ailed" right before one starting with "ord"; a single
    // token matches the rows holding a term that contains it.
    for (const auto& [value, expected] :
         {std::pair {std::string("ailed ord"), std::vector<uint32_t> {0, 2, 3, 5}},
          std::pair {std::string("iled ordered ware"), std::vector<uint32_t> {2}},
          std::pair {std::string("rdere"), std::vector<uint32_t> {2}}}) {
        QueryExecutionContext execution(/*enable_query_cache=*/false);
        Field query_value = Field::create_field<TYPE_STRING>(value);
        std::shared_ptr<roaring::Roaring> bitmap;

        assert_ok(_index_reader->query(execution.context, "content", query_value,
                                       InvertedIndexQueryType::MATCH_PHRASE_EDGE_QUERY, bitmap));

        ASSERT_NE(bitmap, nullptr) << value;
        EXPECT_EQ(bitmap_docids(*bitmap), expected) << value;
    }
}

TEST_F(SniiIndexReaderCountFallback, KeywordPhraseEdgeQueryDowngradesToEvaluateSkipped) {
    // A keyword index drops values longer than ignore_above, which a contains match may still
    // need, so rows answer MATCH_PHRASE_EDGE there.
    TabletIndex keyword_meta;
    {
        TabletIndexPB pb;
        pb.set_index_type(IndexType::INVERTED);
        pb.set_index_id(kIndexId);
        pb.set_index_name("keyword_idx");
        pb.add_col_unique_id(0);
        keyword_meta.init_from_pb(pb);
    }
    auto keyword_reader = SniiIndexReader::create_shared(
            &keyword_meta, _file_reader, InvertedIndexReaderType::STRING_TYPE,
            /*rows_of_segment=*/kPositionalSegmentDocCount, /*column_is_array=*/false);
    QueryExecutionContext execution(/*enable_query_cache=*/false);
    Field query_value = Field::create_field<TYPE_STRING>(std::string("rdere"));
    std::shared_ptr<roaring::Roaring> bitmap;

    const Status status =
            keyword_reader->query(execution.context, "keyword_content", query_value,
                                  InvertedIndexQueryType::MATCH_PHRASE_EDGE_QUERY, bitmap);

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_EVALUATE_SKIPPED) << status;
}

TEST_F(SniiIndexReaderCountFallback, PublicBooleanQueryStillReturnsNotSupportedFromDefaultBranch) {
    // BOOLEAN_QUERY is a composite query type resolved above this reader; it should never
    // reach SniiIndexReader's leaf query_type switch. Pin the `default:` branch to
    // INVERTED_INDEX_NOT_SUPPORTED so a future refactor cannot silently widen the
    // MATCH_PHRASE_EDGE_QUERY downgrade into a blanket "unknown type -> evaluate skipped".
    QueryExecutionContext execution(/*enable_query_cache=*/false);
    Field query_value = Field::create_field<TYPE_STRING>(std::string("failed order"));
    std::shared_ptr<roaring::Roaring> bitmap;

    const Status status = _index_reader->query(execution.context, "content", query_value,
                                               InvertedIndexQueryType::BOOLEAN_QUERY, bitmap);

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED) << status;
}

TEST_F(SniiIndexReaderCountFallback, PublicBooleanQueriesScoreOnlyFinalBitmapWithPlainTerms) {
    const auto provider = make_plain_provider();
    constexpr std::string_view kPathPrefix =
            "./ut_dir/snii_index_reader_count_fallback_test/scoring_segment";
    assert_ok(write_scoring_segment(kPathPrefix));
    OpenedSniiIndex opened;
    assert_ok(open_snii_index(&_meta, std::string(kPathPrefix), &opened));

    InvertedIndexAnalyzerCtx analyzer_ctx;
    analyzer_ctx.parser_type = InvertedIndexParserType::PARSER_ENGLISH;
    analyzer_ctx.analyzer_provider = provider;
    const Field query_value = Field::create_field<TYPE_STRING>(std::string("alpha beta"));

    auto all_stats = std::make_shared<FixedCollectionStatistics>();
    QueryExecutionContext match_all(/*enable_query_cache=*/true);
    match_all.context->collection_statistics = all_stats;
    match_all.context->collection_similarity = std::make_shared<CollectionSimilarity>();
    std::shared_ptr<roaring::Roaring> all_bitmap;
    assert_ok(opened.index_reader->query(match_all.context, "content", query_value,
                                         InvertedIndexQueryType::MATCH_ALL_QUERY, all_bitmap,
                                         &analyzer_ctx));
    ASSERT_NE(all_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*all_bitmap), (std::vector<uint32_t> {1}));
    EXPECT_EQ(positive_score_docids(*match_all.context->collection_similarity, {0, 1, 2}),
              (std::vector<uint32_t> {1}));
    EXPECT_EQ(all_stats->idf_terms, (std::vector<std::wstring> {L"alpha", L"beta"}));
    // Each term's query reads the average length and its idf.
    EXPECT_EQ(all_stats->fields,
              (std::vector<std::wstring>(4, match_statistics_field(L"content", 31))));
    EXPECT_EQ(match_all.stats.inverted_index_query_cache_lookup, 0);

    auto any_stats = std::make_shared<FixedCollectionStatistics>();
    QueryExecutionContext match_any(/*enable_query_cache=*/true);
    match_any.context->collection_statistics = any_stats;
    match_any.context->collection_similarity = std::make_shared<CollectionSimilarity>();
    std::shared_ptr<roaring::Roaring> any_bitmap;
    assert_ok(opened.index_reader->query(match_any.context, "content", query_value,
                                         InvertedIndexQueryType::MATCH_ANY_QUERY, any_bitmap,
                                         &analyzer_ctx));
    ASSERT_NE(any_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*any_bitmap), (std::vector<uint32_t> {0, 1, 2}));
    EXPECT_EQ(positive_score_docids(*match_any.context->collection_similarity, {0, 1, 2}),
              (std::vector<uint32_t> {0, 1, 2}));
    EXPECT_EQ(any_stats->idf_terms, (std::vector<std::wstring> {L"alpha", L"beta"}));
    EXPECT_EQ(any_stats->fields,
              (std::vector<std::wstring>(4, match_statistics_field(L"content", 31))));
    EXPECT_EQ(match_any.stats.inverted_index_query_cache_lookup, 0);
}

TEST_F(SniiIndexReaderCountFallback, PublicScoringZeroHitDoesNotLoadNorms) {
    const auto provider = make_plain_provider();
    constexpr std::string_view kPathPrefix =
            "./ut_dir/snii_index_reader_count_fallback_test/scoring_zero_hit";
    assert_ok(write_scoring_segment(kPathPrefix, /*corrupt_norms=*/true));
    OpenedSniiIndex opened;
    assert_ok(open_snii_index(&_meta, std::string(kPathPrefix), &opened));
    InvertedIndexAnalyzerCtx analyzer_ctx;
    analyzer_ctx.parser_type = InvertedIndexParserType::PARSER_ENGLISH;
    analyzer_ctx.analyzer_provider = provider;
    QueryExecutionContext execution(/*enable_query_cache=*/true);
    // The engine reads a term's idf when it plans the query, whether or not the term exists.
    auto statistics = std::make_shared<FixedCollectionStatistics>();
    statistics->idfs.emplace(L"missing", 1.0F);
    execution.context->collection_statistics = statistics;
    execution.context->collection_similarity = std::make_shared<CollectionSimilarity>();
    const Field query_value = Field::create_field<TYPE_STRING>(std::string("missing"));
    std::shared_ptr<roaring::Roaring> bitmap;

    const Status status = opened.index_reader->query(
            execution.context, "scoring_zero_hit_content", query_value,
            InvertedIndexQueryType::MATCH_ANY_QUERY, bitmap, &analyzer_ctx);

    ASSERT_TRUE(status.ok()) << status;
    ASSERT_NE(bitmap, nullptr);
    EXPECT_TRUE(bitmap->isEmpty());
}

TEST_F(SniiIndexReaderCountFallback, PublicPhraseQueriesScoreOccurrenceFrequencyWithPlainTerms) {
    const auto provider = make_plain_provider();
    constexpr std::string_view kPathPrefix =
            "./ut_dir/snii_index_reader_count_fallback_test/scoring_phrase";
    assert_ok(write_scoring_segment(kPathPrefix));
    OpenedSniiIndex opened;
    assert_ok(open_snii_index(&_meta, std::string(kPathPrefix), &opened));

    InvertedIndexAnalyzerCtx analyzer_ctx;
    analyzer_ctx.parser_type = InvertedIndexParserType::PARSER_ENGLISH;
    analyzer_ctx.analyzer_provider = provider;

    QueryExecutionContext exact(/*enable_query_cache=*/true);
    auto exact_stats = std::make_shared<FixedCollectionStatistics>();
    exact.context->collection_statistics = exact_stats;
    exact.context->collection_similarity = std::make_shared<CollectionSimilarity>();
    const Field exact_value = Field::create_field<TYPE_STRING>(std::string("alpha beta"));
    std::shared_ptr<roaring::Roaring> exact_bitmap;
    assert_ok(opened.index_reader->query(exact.context, "scoring_phrase_content", exact_value,
                                         InvertedIndexQueryType::MATCH_PHRASE_QUERY, exact_bitmap,
                                         &analyzer_ctx));
    ASSERT_NE(exact_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*exact_bitmap), (std::vector<uint32_t> {1}));
    EXPECT_EQ(exact_stats->idf_terms, (std::vector<std::wstring> {L"alpha", L"beta"}));
    EXPECT_EQ(exact.stats.inverted_index_query_cache_lookup, 0);
    // Two occurrences in a document of length 4, with the phrase's idf 3 and the average
    // length 3, scored as the engine scores an SNII norm.
    BM25Similarity exact_similarity(3.0F, 3.0F);
    exact_similarity.bind_norms(index_query::kByteNormLengths);
    EXPECT_FLOAT_EQ(score_for_doc(*exact.context->collection_similarity, 1),
                    exact_similarity.score(2.0F, doris::snii::query::encode_norm(4)));

    QueryExecutionContext prefix(/*enable_query_cache=*/true);
    auto prefix_stats = std::make_shared<FixedCollectionStatistics>();
    prefix.context->collection_statistics = prefix_stats;
    prefix.context->collection_similarity = std::make_shared<CollectionSimilarity>();
    const Field prefix_value = Field::create_field<TYPE_STRING>(std::string("alpha be"));
    std::shared_ptr<roaring::Roaring> prefix_bitmap;
    assert_ok(opened.index_reader->query(prefix.context, "scoring_phrase_content", prefix_value,
                                         InvertedIndexQueryType::MATCH_PHRASE_PREFIX_QUERY,
                                         prefix_bitmap, &analyzer_ctx));
    ASSERT_NE(prefix_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*prefix_bitmap), (std::vector<uint32_t> {1}));
    // The phrase's idf counts alpha and the term the tablet expanded "be" to.
    EXPECT_EQ(prefix_stats->prefixes, (std::vector<std::wstring> {L"be"}));
    EXPECT_EQ(prefix_stats->idf_terms, (std::vector<std::wstring> {L"alpha", L"beta"}));
    EXPECT_EQ(prefix.stats.inverted_index_query_cache_lookup, 0);
    BM25Similarity prefix_similarity(3.0F, 3.0F);
    prefix_similarity.bind_norms(index_query::kByteNormLengths);
    EXPECT_FLOAT_EQ(score_for_doc(*prefix.context->collection_similarity, 1),
                    prefix_similarity.score(2.0F, doris::snii::query::encode_norm(4)));

    QueryExecutionContext single_prefix(/*enable_query_cache=*/true);
    single_prefix.context->collection_statistics = std::make_shared<FixedCollectionStatistics>();
    single_prefix.context->collection_similarity = std::make_shared<CollectionSimilarity>();
    const Field single_prefix_value = Field::create_field<TYPE_STRING>(std::string("be"));
    std::shared_ptr<roaring::Roaring> single_prefix_bitmap;
    const Status single_prefix_status = opened.index_reader->query(
            single_prefix.context, "scoring_phrase_content", single_prefix_value,
            InvertedIndexQueryType::MATCH_PHRASE_PREFIX_QUERY, single_prefix_bitmap, &analyzer_ctx);
    // A single-token phrase prefix is the terms starting with it, with a constant score.
    ASSERT_TRUE(single_prefix_status.ok()) << single_prefix_status;
    ASSERT_NE(single_prefix_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*single_prefix_bitmap), (std::vector<uint32_t> {1, 2}));
}

TEST_F(SniiIndexReaderCountFallback, PublicPhraseQueryCacheHitLeavesPrxStatsUnchanged) {
    QueryExecutionContext leader(/*enable_query_cache=*/true);
    Field query_value = Field::create_field<TYPE_STRING>(std::string("failed order"));
    std::shared_ptr<roaring::Roaring> leader_bitmap;
    assert_ok(_index_reader->query(leader.context, "cache_content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, leader_bitmap));
    EXPECT_GT(leader.stats.snii_stats.prx_plaintext_bytes, 0);

    QueryExecutionContext cache_hit(/*enable_query_cache=*/true);
    set_prx_stats_sentinel(&cache_hit.stats);
    const PrxStatsSnapshot before = prx_stats_snapshot(cache_hit.stats);
    std::shared_ptr<roaring::Roaring> cached_bitmap;
    assert_ok(_index_reader->query(cache_hit.context, "cache_content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, cached_bitmap));

    ASSERT_NE(cached_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*cached_bitmap), bitmap_docids(*leader_bitmap));
    EXPECT_EQ(cache_hit.stats.inverted_index_query_cache_hit, 1);
    EXPECT_EQ(prx_stats_snapshot(cache_hit.stats), before);
}

TEST_F(SniiIndexReaderCountFallback, CustomAnalyzerWithNoneParserRetainsAnalyzedTermCache) {
    inverted_index::Settings tokenizer_settings;
    tokenizer_settings.set("tokenize_on_chars", "[whitespace]");
    inverted_index::CustomAnalyzerConfig::Builder builder;
    builder.with_tokenizer_config("char_group", tokenizer_settings);
    builder.add_token_filter_config("lowercase", {});
    auto provider = std::make_shared<inverted_index::CustomAnalyzerProvider>(builder.build());

    InvertedIndexAnalyzerCtx analyzer_ctx;
    analyzer_ctx.analyzer_name = "test_custom_analyzer";
    analyzer_ctx.parser_type = InvertedIndexParserType::PARSER_NONE;
    analyzer_ctx.analyzer_provider = std::move(provider);
    const Field query_value = Field::create_field<TYPE_STRING>(std::string("FAILED ORDER"));

    QueryExecutionContext first(/*enable_query_cache=*/true);
    std::shared_ptr<roaring::Roaring> first_bitmap;
    assert_ok(_index_reader->query(first.context, "non_cg_cache_content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, first_bitmap,
                                   &analyzer_ctx));
    ASSERT_NE(first_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*first_bitmap), (std::vector<uint32_t> {0, 3, 5}));
    EXPECT_EQ(first.stats.inverted_index_query_cache_lookup, 1);
    EXPECT_EQ(first.stats.inverted_index_query_cache_miss, 1);
    EXPECT_EQ(first.stats.inverted_index_query_cache_insert, 1);

    QueryExecutionContext second(/*enable_query_cache=*/true);
    std::shared_ptr<roaring::Roaring> second_bitmap;
    assert_ok(_index_reader->query(second.context, "non_cg_cache_content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, second_bitmap,
                                   &analyzer_ctx));
    ASSERT_NE(second_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*second_bitmap), bitmap_docids(*first_bitmap));
    EXPECT_EQ(second.stats.inverted_index_query_cache_lookup, 1);
    EXPECT_EQ(second.stats.inverted_index_query_cache_hit, 1);
    EXPECT_EQ(second.stats.inverted_index_query_cache_miss, 0);
    EXPECT_EQ(second.stats.inverted_index_query_cache_insert, 0);
}

TEST_F(SniiIndexReaderCountFallback, CustomKeywordAnalyzerWithNoneParserNormalizesSingleTerm) {
    inverted_index::CustomAnalyzerConfig::Builder builder;
    builder.with_tokenizer_config("keyword", {});
    builder.add_token_filter_config("lowercase", {});

    InvertedIndexAnalyzerCtx analyzer_ctx;
    analyzer_ctx.analyzer_name = "test_custom_keyword_analyzer";
    analyzer_ctx.parser_type = InvertedIndexParserType::PARSER_NONE;
    analyzer_ctx.analyzer_provider =
            std::make_shared<inverted_index::CustomAnalyzerProvider>(builder.build());

    QueryExecutionContext execution(/*enable_query_cache=*/false);
    const Field query_value = Field::create_field<TYPE_STRING>(std::string("FAILED"));
    std::shared_ptr<roaring::Roaring> bitmap;
    assert_ok(_index_reader->query(execution.context, "content", query_value,
                                   InvertedIndexQueryType::MATCH_ALL_QUERY, bitmap, &analyzer_ctx));

    ASSERT_NE(bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*bitmap), (std::vector<uint32_t> {0, 1, 2, 3, 4, 5}));
}

TEST_F(SniiIndexReaderCountFallback, NoneParserWithoutAnalyzerUsesRawString) {
    InvertedIndexAnalyzerCtx analyzer_ctx;
    analyzer_ctx.analyzer_key = "none";
    analyzer_ctx.parser_type = InvertedIndexParserType::PARSER_NONE;

    QueryExecutionContext lowercase_execution(/*enable_query_cache=*/false);
    const Field lowercase_query = Field::create_field<TYPE_STRING>(std::string("failed"));
    std::shared_ptr<roaring::Roaring> lowercase_bitmap;
    assert_ok(_index_reader->query(lowercase_execution.context, "content", lowercase_query,
                                   InvertedIndexQueryType::MATCH_ALL_QUERY, lowercase_bitmap,
                                   &analyzer_ctx));
    ASSERT_NE(lowercase_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*lowercase_bitmap), (std::vector<uint32_t> {0, 1, 2, 3, 4, 5}));

    QueryExecutionContext uppercase_execution(/*enable_query_cache=*/false);
    const Field uppercase_query = Field::create_field<TYPE_STRING>(std::string("FAILED"));
    std::shared_ptr<roaring::Roaring> uppercase_bitmap;
    assert_ok(_index_reader->query(uppercase_execution.context, "content", uppercase_query,
                                   InvertedIndexQueryType::MATCH_ALL_QUERY, uppercase_bitmap,
                                   &analyzer_ctx));
    ASSERT_NE(uppercase_bitmap, nullptr);
    EXPECT_TRUE(uppercase_bitmap->isEmpty());
}

TEST_F(SniiIndexReaderCountFallback, PublicQueryWithCacheDisabledDoesNotLookupOrInsert) {
    Field query_value = Field::create_field<TYPE_STRING>(std::string("failed order"));

    QueryExecutionContext disabled(/*enable_query_cache=*/false);
    std::shared_ptr<roaring::Roaring> disabled_bitmap;
    assert_ok(_index_reader->query(disabled.context, "disabled_cache_content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, disabled_bitmap));

    ASSERT_NE(disabled_bitmap, nullptr);
    EXPECT_EQ(disabled.stats.inverted_index_query_cache_lookup, 0);
    EXPECT_EQ(disabled.stats.inverted_index_query_cache_hit, 0);
    EXPECT_EQ(disabled.stats.inverted_index_query_cache_miss, 0);
    EXPECT_EQ(disabled.stats.inverted_index_query_cache_insert, 0);

    QueryExecutionContext enabled_miss(/*enable_query_cache=*/true);
    std::shared_ptr<roaring::Roaring> enabled_bitmap;
    assert_ok(_index_reader->query(enabled_miss.context, "disabled_cache_content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, enabled_bitmap));

    ASSERT_NE(enabled_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*enabled_bitmap), bitmap_docids(*disabled_bitmap));
    EXPECT_EQ(enabled_miss.stats.inverted_index_query_cache_lookup, 1);
    EXPECT_EQ(enabled_miss.stats.inverted_index_query_cache_hit, 0);
    EXPECT_EQ(enabled_miss.stats.inverted_index_query_cache_miss, 1);
    EXPECT_EQ(enabled_miss.stats.inverted_index_query_cache_insert, 1);

    QueryExecutionContext enabled_hit(/*enable_query_cache=*/true);
    std::shared_ptr<roaring::Roaring> cached_bitmap;
    assert_ok(_index_reader->query(enabled_hit.context, "disabled_cache_content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, cached_bitmap));

    ASSERT_NE(cached_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*cached_bitmap), bitmap_docids(*disabled_bitmap));
    EXPECT_EQ(enabled_hit.stats.inverted_index_query_cache_lookup, 1);
    EXPECT_EQ(enabled_hit.stats.inverted_index_query_cache_hit, 1);
    EXPECT_EQ(enabled_hit.stats.inverted_index_query_cache_miss, 0);
    EXPECT_EQ(enabled_hit.stats.inverted_index_query_cache_insert, 0);
}

// A plain-only pair is proven gram-free by the wordset pre-proof, so the plan
// decision cache is legitimately never consulted (miss stays 0) -- but the plain
// posting IO is NOT bypassed: the injected adapter failure must surface as the
// query error and nothing may be published.
// GTest assertion macros inflate clang-tidy's branch count; both scenarios below are linear.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(SniiIndexReaderCountFallback, PublicSingleTermCountFastPathLeavesPrxStatsUnchanged) {
    const auto verify_query = [&](std::string query) {
        QueryExecutionContext execution(/*enable_query_cache=*/false,
                                        /*count_on_index_fastpath=*/true);
        set_prx_stats_sentinel(&execution.stats);
        const PrxStatsSnapshot before = prx_stats_snapshot(execution.stats);
        Field query_value = Field::create_field<TYPE_STRING>(std::move(query));
        std::shared_ptr<roaring::Roaring> bitmap;

        assert_ok(_index_reader->query(execution.context, "count_content", query_value,
                                       InvertedIndexQueryType::MATCH_PHRASE_QUERY, bitmap));

        DORIS_CHECK(bitmap != nullptr);
        EXPECT_EQ(bitmap->cardinality(), 6U);
        EXPECT_TRUE(execution.context->count_on_index_fastpath_hit);
        EXPECT_EQ(prx_stats_snapshot(execution.stats), before);
    };

    verify_query("failed");
    verify_query("failed ~1");
}

// Runs the count fast path over a CRC-valid image whose numbers lie, and returns
// what it answered. The reader always knows the segment's real row count.
Status run_count_fastpath_over_corrupt_index(const TabletIndex* meta,
                                             const std::shared_ptr<IndexFileReader>& file_reader,
                                             const CorruptDfSpec& spec) {
    CorruptDfLogicalIndex corrupt;
    RETURN_IF_ERROR(build_corrupt_df_logical_index(spec, &corrupt));
    auto reader = make_corrupt_index_reader(meta, file_reader);
    QueryExecutionContext execution(/*enable_query_cache=*/false,
                                    /*count_on_index_fastpath=*/true);
    const std::vector<std::string> terms {"alpha"};
    bool handled = false;
    std::shared_ptr<roaring::Roaring> bitmap;

    const Status status = reader->_try_count_only_fastpath(execution.context, terms, &handled,
                                                           &bitmap, &corrupt.reader);

    EXPECT_FALSE(handled);
    EXPECT_EQ(bitmap, nullptr);
    return status;
}

TEST_F(SniiIndexReaderCountFallback, CountFastPathRejectsDfBeyondDocumentDomain) {
    // df 100 against an honest 10-document domain.
    const Status status = run_count_fastpath_over_corrupt_index(&_meta, _file_reader,
                                                                {.nullable = false, .df = 100});

    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>()) << status;
}

TEST_F(SniiIndexReaderCountFallback, CountFastPathRejectsDfBeyondNonNullDomain) {
    // Exercises the INDEXED half of the domain check on its own: with
    // doc_count 10 and df 9, `df > doc_count` is false, so the rejection can only
    // come from `df > indexed_doc_count` (10 rows minus 2 nulls = 8). Drop that
    // clause from the guard and this case goes red while the one above stays green.
    const Status status = run_count_fastpath_over_corrupt_index(&_meta, _file_reader,
                                                                {.nullable = true, .df = 9});

    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>()) << status;
}

TEST_F(SniiIndexReaderCountFallback, CountFastPathRejectsADocumentDomainLargerThanTheSegment) {
    // Both in-image limits inflated together with df, which is what a rewrite of
    // the Core frame produces: df == doc_count == indexed_doc_count == 100 clears
    // every comparison that stays inside the image. Only the segment's own row
    // count (10) exposes it -- without that bound the fast path would fabricate
    // 100 ids and SegmentIterator, seeding [0, num_rows) and intersecting, would
    // quietly report 10 for a term that matches 2 documents.
    const Status status = run_count_fastpath_over_corrupt_index(
            &_meta, _file_reader, {.nullable = false, .df = 100, .stats_doc_count = 100});

    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>()) << status;
}

TEST_F(SniiIndexReaderCountFallback, CountFastPathDeclinesAnArrayColumnHoldingANullRowInAPosting) {
    const std::string path = std::string(kTestDir) + "/array_null_payload";
    assert_ok(write_array_null_payload_segment(path));
    const Field query_value = Field::create_field<TYPE_STRING>(std::string("alpha"));
    roaring::Roaring nulls;
    nulls.add(kArrayNullPayloadNullDocid);

    // Declared ARRAY: the fast path steps aside and the posting is decoded, so the
    // mask_out_null the MATCH machinery applies removes the null row -- one match.
    OpenedSniiIndex as_array;
    assert_ok(open_snii_index(&_meta, path, &as_array, /*column_is_array=*/true));
    QueryExecutionContext decoded(/*enable_query_cache=*/false,
                                  /*count_on_index_fastpath=*/true);
    std::shared_ptr<roaring::Roaring> decoded_bitmap;
    assert_ok(as_array.index_reader->query(decoded.context, "count_content", query_value,
                                           InvertedIndexQueryType::MATCH_PHRASE_QUERY,
                                           decoded_bitmap));
    ASSERT_NE(decoded_bitmap, nullptr);
    EXPECT_FALSE(decoded.context->count_on_index_fastpath_hit);
    EXPECT_EQ(bitmap_docids(*decoded_bitmap), (std::vector<uint32_t> {1, 3}));
    EXPECT_EQ((*decoded_bitmap - nulls).cardinality(), 1U);

    // Control on the SAME bytes, declared scalar. df is 2 and the fabricated ids
    // are placed OFF the null row on purpose, so mask_out_null removes nothing and
    // the count comes back 2. That gap is what the ARRAY guard exists to close; if
    // the writer is ever taught to skip outer-null rows, this control loses its
    // premise and should be retired with it.
    OpenedSniiIndex as_scalar;
    assert_ok(open_snii_index(&_meta, path, &as_scalar, /*column_is_array=*/false));
    QueryExecutionContext fabricated(/*enable_query_cache=*/false,
                                     /*count_on_index_fastpath=*/true);
    std::shared_ptr<roaring::Roaring> fabricated_bitmap;
    assert_ok(as_scalar.index_reader->query(fabricated.context, "count_content", query_value,
                                            InvertedIndexQueryType::MATCH_PHRASE_QUERY,
                                            fabricated_bitmap));
    ASSERT_NE(fabricated_bitmap, nullptr);
    EXPECT_TRUE(fabricated.context->count_on_index_fastpath_hit);
    EXPECT_EQ((*fabricated_bitmap - nulls).cardinality(), 2U);
}

TEST_F(SniiIndexReaderCountFallback, CountFastPathPublishesHitAfterRequestedNullBitmap) {
    const std::string path = std::string(kTestDir) + "/count_null_failure";
    assert_ok(write_nullable_phrase_segment(path, /*has_null=*/true, kIndexId,
                                            /*corrupt_null=*/true));
    OpenedSniiIndex opened;
    assert_ok(open_snii_index(&_meta, path, &opened));
    QueryExecutionContext execution(/*enable_query_cache=*/false,
                                    /*count_on_index_fastpath=*/true);
    const Field query_value = Field::create_field<TYPE_STRING>(std::string("missing"));
    std::shared_ptr<roaring::Roaring> bitmap;
    InvertedIndexQueryCacheHandle null_bitmap_cache_handle;

    const Status status = opened.index_reader->query_with_null_bitmap(
            execution.context, "count_content", query_value,
            InvertedIndexQueryType::MATCH_PHRASE_QUERY, bitmap, &null_bitmap_cache_handle);

    EXPECT_FALSE(status.ok()) << status.to_string();
    EXPECT_FALSE(execution.context->count_on_index_fastpath_hit);
}

TEST_F(SniiIndexReaderCountFallback, ConcurrentCountShapedResultsNeverJoinRowAccurateSingleFlight) {
    Field query_value = Field::create_field<TYPE_STRING>(std::string("order"));

    QueryExecutionContext baseline_row(/*enable_query_cache=*/false);
    std::shared_ptr<roaring::Roaring> row_bitmap;
    assert_ok(_index_reader->query(baseline_row.context, "g02_content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, row_bitmap));
    ASSERT_NE(row_bitmap, nullptr);
    const auto expected_row_docids = bitmap_docids(*row_bitmap);

    QueryExecutionContext baseline_count(/*enable_query_cache=*/false,
                                         /*count_on_index_fastpath=*/true);
    std::shared_ptr<roaring::Roaring> count_bitmap;
    assert_ok(_index_reader->query(baseline_count.context, "g02_content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, count_bitmap));
    ASSERT_NE(count_bitmap, nullptr);
    ASSERT_TRUE(baseline_count.context->count_on_index_fastpath_hit);
    const auto expected_count_docids = bitmap_docids(*count_bitmap);

    constexpr size_t kLeader = 0;
    constexpr size_t kCountConsumer = 1;
    constexpr size_t kRowFollower = 2;
    constexpr size_t kConsumerCount = 3;
    std::array<uint8_t, kConsumerCount> status_ok {};
    std::array<uint8_t, kConsumerCount> count_fastpath_hit {};
    std::array<std::vector<uint32_t>, kConsumerCount> docids;
    std::binary_semaphore row_follower_joined {0};
    SingleFlightFollowerCounts follower_counts;
    follower_counts.row_follower_joined = &row_follower_joined;
    SingleFlightLeaderGate leader_gate;
    _index_reader->set_single_flight_follower_joined_observer_for_test(
            record_single_flight_follower, &follower_counts);
    _index_reader->set_single_flight_leader_before_compute_observer_for_test(
            block_single_flight_leader_before_compute, &leader_gate);

    auto run_query = [&](size_t consumer, bool count_consumer) {
        SCOPED_INIT_THREAD_CONTEXT();
        is_count_consumer = count_consumer;
        QueryExecutionContext execution(/*enable_query_cache=*/false,
                                        /*count_on_index_fastpath=*/count_consumer);
        std::shared_ptr<roaring::Roaring> bitmap;
        const Status status =
                _index_reader->query(execution.context, "g02_content", query_value,
                                     InvertedIndexQueryType::MATCH_PHRASE_QUERY, bitmap);
        status_ok[consumer] = status.ok();
        count_fastpath_hit[consumer] = execution.context->count_on_index_fastpath_hit;
        if (bitmap != nullptr) {
            docids[consumer] = bitmap_docids(*bitmap);
        }
        is_count_consumer = false;
    };

    std::vector<std::thread> consumers;
    consumers.emplace_back(run_query, kLeader, false);
    leader_gate.leader_entered.acquire();
    consumers.emplace_back(run_query, kCountConsumer, true);
    consumers.emplace_back(run_query, kRowFollower, false);
    const bool row_joined_while_leader_blocked =
            row_follower_joined.try_acquire_for(std::chrono::seconds(5));
    leader_gate.release_leader.release();
    for (auto& consumer : consumers) {
        consumer.join();
    }
    _index_reader->set_single_flight_follower_joined_observer_for_test(nullptr, nullptr);
    _index_reader->set_single_flight_leader_before_compute_observer_for_test(nullptr, nullptr);

    EXPECT_TRUE(row_joined_while_leader_blocked);
    ASSERT_TRUE(status_ok[kLeader]);
    EXPECT_FALSE(count_fastpath_hit[kLeader]);
    EXPECT_EQ(docids[kLeader], expected_row_docids);
    ASSERT_TRUE(status_ok[kCountConsumer]);
    EXPECT_TRUE(count_fastpath_hit[kCountConsumer]);
    EXPECT_EQ(docids[kCountConsumer], expected_count_docids);
    ASSERT_TRUE(status_ok[kRowFollower]);
    EXPECT_FALSE(count_fastpath_hit[kRowFollower]);
    EXPECT_EQ(docids[kRowFollower], expected_row_docids);
    EXPECT_EQ(follower_counts.count_consumers.load(std::memory_order_relaxed), 0U);
    EXPECT_EQ(follower_counts.row_consumers.load(std::memory_order_relaxed), 1U);
}

TEST_F(SniiIndexReaderCountFallback, DistinctRawQueriesDoNotShareSingleFlight) {
    const std::string lower_query = "failed order";
    const std::string upper_query = "FAILED ORDER";
    const auto index_file_key = _file_reader->get_index_file_cache_key(&_meta);
    const InvertedIndexRawQuerySemantic lower_semantic {
            .raw_query_bytes = lower_query,
            .query_type = InvertedIndexQueryType::MATCH_PHRASE_QUERY};
    const InvertedIndexRawQuerySemantic upper_semantic {
            .raw_query_bytes = upper_query,
            .query_type = InvertedIndexQueryType::MATCH_PHRASE_QUERY};
    const InvertedIndexQueryCache::CacheKey lower_key {index_file_key, "raw_query_content",
                                                       InvertedIndexQueryType::MATCH_PHRASE_QUERY,
                                                       lower_semantic};
    const InvertedIndexQueryCache::CacheKey upper_key {index_file_key, "raw_query_content",
                                                       InvertedIndexQueryType::MATCH_PHRASE_QUERY,
                                                       upper_semantic};
    ASSERT_NE(lower_key.encode(), upper_key.encode());

    std::latch ready(2);
    std::latch start(1);
    std::array<uint8_t, 2> status_ok {};
    std::array<std::vector<uint32_t>, 2> docids;
    SingleFlightFollowerCounts follower_counts;
    _index_reader->set_single_flight_follower_joined_observer_for_test(
            record_single_flight_follower, &follower_counts);
    std::array<std::thread, 2> consumers {
            std::thread([&] {
                SCOPED_INIT_THREAD_CONTEXT();
                QueryExecutionContext execution(/*enable_query_cache=*/false);
                Field query_value = Field::create_field<TYPE_STRING>(lower_query);
                std::shared_ptr<roaring::Roaring> bitmap;
                ready.count_down();
                start.wait();
                const Status status =
                        _index_reader->query(execution.context, "raw_query_content", query_value,
                                             InvertedIndexQueryType::MATCH_PHRASE_QUERY, bitmap);
                status_ok[0] = status.ok();
                if (bitmap != nullptr) {
                    docids[0] = bitmap_docids(*bitmap);
                }
            }),
            std::thread([&] {
                SCOPED_INIT_THREAD_CONTEXT();
                QueryExecutionContext execution(/*enable_query_cache=*/false);
                Field query_value = Field::create_field<TYPE_STRING>(upper_query);
                std::shared_ptr<roaring::Roaring> bitmap;
                ready.count_down();
                start.wait();
                const Status status =
                        _index_reader->query(execution.context, "raw_query_content", query_value,
                                             InvertedIndexQueryType::MATCH_PHRASE_QUERY, bitmap);
                status_ok[1] = status.ok();
                if (bitmap != nullptr) {
                    docids[1] = bitmap_docids(*bitmap);
                }
            })};
    ready.wait();
    start.count_down();
    for (auto& consumer : consumers) {
        consumer.join();
    }
    _index_reader->set_single_flight_follower_joined_observer_for_test(nullptr, nullptr);

    ASSERT_TRUE(status_ok[0]);
    ASSERT_TRUE(status_ok[1]);
    EXPECT_EQ(docids[0], docids[1]);
    EXPECT_EQ(follower_counts.count_consumers.load(std::memory_order_relaxed), 0U);
    EXPECT_EQ(follower_counts.row_consumers.load(std::memory_order_relaxed), 0U);
}

// The rows a phrase matches on the positional segment, through the reader's public entry.
std::vector<uint32_t> phrase_rows(SniiIndexReader& reader, const std::string& phrase) {
    QueryExecutionContext execution(/*enable_query_cache=*/false);
    const Field query_value = Field::create_field<TYPE_STRING>(phrase);
    std::shared_ptr<roaring::Roaring> bitmap;
    assert_ok(reader.query(execution.context, "content", query_value,
                           InvertedIndexQueryType::MATCH_PHRASE_QUERY, bitmap));
    DORIS_CHECK(bitmap != nullptr);
    return bitmap_docids(*bitmap);
}

TEST_F(SniiIndexReaderCountFallback, SloppyPhraseMatchesTermsSeparatedByOnePosition) {
    EXPECT_EQ(phrase_rows(*_index_reader, "failed warehouse ~1"), (std::vector<uint32_t> {2}));
}

TEST_F(SniiIndexReaderCountFallback, OrderedSloppyPhraseRejectsOutOfOrderPositions) {
    EXPECT_EQ(phrase_rows(*_index_reader, "failed order ~1+"), (std::vector<uint32_t> {0, 3, 5}));
}

TEST_F(SniiIndexReaderCountFallback, UnorderedSloppyPhraseUsesWholePhraseWindow) {
    EXPECT_TRUE(phrase_rows(*_index_reader, "failed warehouse ordered ~1").empty());
    EXPECT_EQ(phrase_rows(*_index_reader, "failed warehouse ordered ~2"),
              (std::vector<uint32_t> {2}));
}

// A sloppy phrase scores the distance-weighted frequency: the one match a position apart
// counts a half, on a segment without norms (a length of one).
TEST_F(SniiIndexReaderCountFallback, SloppyPhraseScoringUsesDistanceWeightedFrequency) {
    QueryExecutionContext execution(/*enable_query_cache=*/false);
    auto statistics = std::make_shared<FixedCollectionStatistics>();
    statistics->idfs = {{L"failed", 1.0F}, {L"warehouse", 1.0F}};
    execution.context->collection_statistics = statistics;
    execution.context->collection_similarity = std::make_shared<CollectionSimilarity>();
    const Field query_value = Field::create_field<TYPE_STRING>(std::string("failed warehouse ~1"));
    std::shared_ptr<roaring::Roaring> bitmap;
    assert_ok(_index_reader->query(execution.context, "content", query_value,
                                   InvertedIndexQueryType::MATCH_PHRASE_QUERY, bitmap));

    ASSERT_NE(bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*bitmap), (std::vector<uint32_t> {2}));
    BM25Similarity expected(2.0F, 3.0F);
    expected.bind_norms(index_query::kByteNormLengths);
    EXPECT_FLOAT_EQ(score_for_doc(*execution.context->collection_similarity, 2),
                    expected.score(0.5F, 1));
}

TEST_F(SniiIndexReaderCountFallback, MultiTermPhraseUsesNormalPositionalQuery) {
    auto logical_reader = _file_reader->open_snii_index(&_meta);
    ASSERT_TRUE(logical_reader.has_value()) << logical_reader.error();
    const std::vector<std::string> terms {"failed", "order"};
    EXPECT_EQ(lookup_df(*logical_reader.value(), "failed"), 6U);

    OlapReaderStatistics stats;
    io::IOContext io_ctx;
    RuntimeState runtime_state;
    TQueryOptions query_options;
    query_options.enable_inverted_index_query_cache = false;
    query_options.enable_inverted_index_searcher_cache = false;
    runtime_state.set_query_options(query_options);
    auto context = std::make_shared<IndexQueryContext>();
    context->io_ctx = &io_ctx;
    context->stats = &stats;
    context->runtime_state = &runtime_state;
    context->count_on_index_fastpath = true;

    bool handled = false;
    std::shared_ptr<roaring::Roaring> count_bitmap;
    assert_ok(_index_reader->_try_count_only_fastpath(context, terms, &handled, &count_bitmap));

    EXPECT_FALSE(handled);
    EXPECT_EQ(count_bitmap, nullptr);
    EXPECT_EQ(count_bitmap == nullptr ? 0 : count_bitmap->cardinality(), 0U);

    snii_doris::DorisSniiFileReader::ScopedIOContext io_context_scope(&io_ctx);
    std::vector<uint32_t> phrase_docids;
    assert_ok(doris::snii::query::phrase_query(*logical_reader.value(), terms, &phrase_docids));
    EXPECT_EQ(phrase_docids, (std::vector<uint32_t> {0, 3, 5}));
}

TEST_F(SniiIndexReaderCountFallback, KeywordLaneWarmQueryCacheHitSkipsSegmentOpen) {
    // A physical keyword-lane index carries no analyzer contract for the segment open to
    // validate (should_analyzer() is false, the same split that picks STRING_TYPE over
    // FULLTEXT in ColumnReader). Its warm raw-query cache entry must therefore still be served
    // before the logical reader is opened, including when the independent searcher cache is
    // disabled.
    TabletIndex keyword_meta;
    {
        TabletIndexPB pb;
        pb.set_index_type(IndexType::INVERTED);
        pb.set_index_id(kIndexId);
        pb.set_index_name("keyword_idx");
        pb.add_col_unique_id(0);
        keyword_meta.init_from_pb(pb);
    }
    ASSERT_FALSE(inverted_index::InvertedIndexAnalyzer::should_analyzer(keyword_meta.properties()));

    OpenedSniiIndex opened;
    opened.file_reader = std::make_shared<IndexFileReader>(
            io::global_local_filesystem(), kIndexPathPrefix, InvertedIndexStorageFormatPB::SNII);
    assert_ok(opened.file_reader->init());
    opened.index_reader = SniiIndexReader::create_shared(
            &keyword_meta, opened.file_reader, InvertedIndexReaderType::STRING_TYPE,
            /*rows_of_segment=*/kPositionalSegmentDocCount, /*column_is_array=*/false);

    std::atomic<uint32_t> searcher_opens {0};
    opened.index_reader->set_searcher_open_observer_for_test(record_searcher_open, &searcher_opens);

    const Field query_value = Field::create_field<TYPE_STRING>(std::string("failed"));

    QueryExecutionContext cold(/*enable_query_cache=*/true);
    std::shared_ptr<roaring::Roaring> cold_bitmap;
    assert_ok(opened.index_reader->query(cold.context, "keyword_content", query_value,
                                         InvertedIndexQueryType::EQUAL_QUERY, cold_bitmap));
    ASSERT_NE(cold_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*cold_bitmap), (std::vector<uint32_t> {0, 1, 2, 3, 4, 5}));
    EXPECT_EQ(cold.stats.inverted_index_query_cache_miss, 1);
    EXPECT_EQ(cold.stats.inverted_index_query_cache_insert, 1);
    EXPECT_EQ(searcher_opens.load(std::memory_order_relaxed), 1U);

    QueryExecutionContext warm(/*enable_query_cache=*/true);
    std::shared_ptr<roaring::Roaring> warm_bitmap;
    assert_ok(opened.index_reader->query(warm.context, "keyword_content", query_value,
                                         InvertedIndexQueryType::EQUAL_QUERY, warm_bitmap));
    ASSERT_NE(warm_bitmap, nullptr);
    EXPECT_EQ(bitmap_docids(*warm_bitmap), bitmap_docids(*cold_bitmap));
    EXPECT_EQ(warm.stats.inverted_index_query_cache_hit, 1);
    EXPECT_EQ(searcher_opens.load(std::memory_order_relaxed), 1U)
            << "warm keyword-lane query re-opened the segment before the query-cache hit";
}

// Rows of the segment write_sampled_term_image() lays down: banana in rows 1 and 3, bananas in 2.
constexpr uint32_t kSampledTermRows = 6;

// Writes five terms with a DICT block each, so the sampled term index keeps all five, in order.
Status write_sampled_term_image(std::vector<uint8_t>* image) {
    doris::snii::writer::SniiIndexInput input;
    input.index_id = kIndexId;
    input.index_suffix = "";
    input.config = doris::snii::format::IndexConfig::kDocsPositions;
    input.doc_count = kSampledTermRows;
    input.terms = {
            make_term("apple", {{.docid = 0, .positions = {0}}}),
            make_term("banana", {{.docid = 1, .positions = {0}}, {.docid = 3, .positions = {0}}}),
            make_term("bananas", {{.docid = 2, .positions = {0}}}),
            make_term("cherry", {{.docid = 4, .positions = {0}}}),
            make_term("date", {{.docid = 5, .positions = {0}}})};
    input.target_dict_block_bytes = 1;

    MemoryFile memory_file;
    doris::snii::writer::SniiCompoundWriter compound(&memory_file);
    RETURN_IF_ERROR(compound.add_logical_index(input));
    RETURN_IF_ERROR(compound.finish());
    *image = memory_file.data();
    return Status::OK();
}

// Puts `samples` in place of the sampled term index of the image's only index. The new section,
// metadata directory and tail pointer all carry valid checksums.
Status replace_sampled_terms(const std::vector<uint8_t>& image,
                             const std::vector<std::string>& samples, std::vector<uint8_t>* out) {
    namespace format = doris::snii::format;
    const size_t footer_size = format::tail_pointer_size();
    format::TailPointer tail;
    RETURN_IF_ERROR(format::decode_tail_pointer(
            doris::snii::Slice(image.data() + image.size() - footer_size, footer_size), &tail));
    format::MetadataDirectory directory;
    RETURN_IF_ERROR(format::MetadataDirectory::decode(
            doris::snii::Slice(image.data() + tail.directory_offset, tail.directory_length),
            &directory));
    DORIS_CHECK_EQ(directory.size(), 1U);
    format::LogicalIndexMetadataRef entry = directory.entries().front();
    // Core, the sampled term index and the block directory lie back to back before the directory.
    const auto sampled_offset = static_cast<std::ptrdiff_t>(entry.sampled_term_index.offset);
    const auto dbd_offset = static_cast<std::ptrdiff_t>(entry.dict_block_directory.offset);
    const auto directory_offset = static_cast<std::ptrdiff_t>(tail.directory_offset);
    DORIS_CHECK_EQ(dbd_offset + static_cast<std::ptrdiff_t>(entry.dict_block_directory.length),
                   directory_offset);

    const std::vector<uint8_t> sampled = frame_sampled_terms(samples);
    out->assign(image.begin(), image.begin() + sampled_offset);
    out->insert(out->end(), sampled.begin(), sampled.end());
    out->insert(out->end(), image.begin() + dbd_offset, image.begin() + directory_offset);
    entry.sampled_term_index.length = sampled.size();
    entry.dict_block_directory.offset = entry.sampled_term_index.offset + sampled.size();

    doris::snii::ByteSink directory_bytes;
    RETURN_IF_ERROR(format::encode_metadata_directory({entry}, &directory_bytes));
    const format::TailPointer new_tail {
            .directory_offset = out->size(),
            .directory_length = directory_bytes.size(),
            .directory_crc32c = doris::snii::crc32c(directory_bytes.view())};
    out->insert(out->end(), directory_bytes.buffer().begin(), directory_bytes.buffer().end());
    doris::snii::ByteSink tail_bytes;
    RETURN_IF_ERROR(format::encode_tail_pointer(new_tail, &tail_bytes));
    out->insert(out->end(), tail_bytes.buffer().begin(), tail_bytes.buffer().end());
    return Status::OK();
}

// What a logical index over `image` answers about banana, which only the queries of an index that
// opens can tell.
struct SampledTermAnswers {
    Status open;
    uint32_t n_dict_blocks = 0;
    bool banana_found = false;
    std::vector<std::string> prefix_terms;
    std::vector<std::string> range_terms;
};

Status answer_banana_queries(const std::vector<uint8_t>& image, SampledTermAnswers* answers) {
    MemoryFile file;
    RETURN_IF_ERROR(file.append(doris::snii::Slice(image.data(), image.size())));
    doris::snii::reader::SniiSegmentReader segment;
    RETURN_IF_ERROR(doris::snii::reader::SniiSegmentReader::open(&file, &segment));
    doris::snii::reader::LogicalIndexReader index;
    answers->open = segment.open_index(kIndexId, "", &index);
    if (!answers->open.ok()) {
        return Status::OK();
    }
    answers->n_dict_blocks = index.n_dict_blocks();
    doris::snii::format::DictEntry entry;
    uint64_t frq_base = 0;
    uint64_t prx_base = 0;
    RETURN_IF_ERROR(index.lookup("banana", &answers->banana_found, &entry, &frq_base, &prx_base));
    const auto collect_into = [](std::vector<std::string>* terms) {
        return [terms](doris::snii::reader::LogicalIndexReader::PrefixHit&& hit, bool* /*stop*/) {
            terms->push_back(std::move(hit.term));
            return Status::OK();
        };
    };
    RETURN_IF_ERROR(index.visit_prefix_terms("banana", collect_into(&answers->prefix_terms)));
    return index.visit_term_range("banana", std::string_view("bananaz"),
                                  collect_into(&answers->range_terms));
}

// Writes `image` as the index file of `path_prefix` and returns a reader that opens it on its
// first query, as a scan does.
Status open_sampled_term_reader(const TabletIndex* meta, const std::string& path_prefix,
                                const std::vector<uint8_t>& image,
                                std::shared_ptr<SniiIndexReader>* out) {
    doris::snii::io::LocalFileWriter file;
    RETURN_IF_ERROR(file.open(InvertedIndexDescriptor::get_index_file_path_v2(path_prefix)));
    RETURN_IF_ERROR(file.append(doris::snii::Slice(image.data(), image.size())));
    RETURN_IF_ERROR(file.finalize());
    auto file_reader = std::make_shared<IndexFileReader>(io::global_local_filesystem(), path_prefix,
                                                         InvertedIndexStorageFormatPB::SNII);
    RETURN_IF_ERROR(file_reader->init());
    *out = SniiIndexReader::create_shared(meta, file_reader, InvertedIndexReaderType::FULLTEXT,
                                          kSampledTermRows, /*column_is_array=*/false);
    return Status::OK();
}

// locate() binary-searches the sampled term index for the last sample not above a term, so the
// samples must strictly ascend. Swapped or repeated, they route banana to the bananas block: the
// lookup misses it and a prefix expansion or term range starting at it skips its block, all with
// an OK status. Such an index must fail to open instead.
TEST_F(SniiIndexReaderCountFallback, SampledTermsThatDoNotAscendFailTheOpen) {
    std::vector<uint8_t> intact;
    ASSERT_NO_FATAL_FAILURE(assert_ok(write_sampled_term_image(&intact)));
    SampledTermAnswers intact_answers;
    ASSERT_NO_FATAL_FAILURE(assert_ok(answer_banana_queries(intact, &intact_answers)));
    ASSERT_TRUE(intact_answers.open.ok()) << intact_answers.open;
    ASSERT_EQ(intact_answers.n_dict_blocks, 5U);
    EXPECT_TRUE(intact_answers.banana_found);
    EXPECT_EQ(intact_answers.prefix_terms, (std::vector<std::string> {"banana", "bananas"}));
    EXPECT_EQ(intact_answers.range_terms, (std::vector<std::string> {"banana", "bananas"}));

    const std::vector<std::pair<std::string, std::vector<std::string>>> cases {
            {"swapped", {"apple", "bananas", "banana", "cherry", "date"}},
            {"repeated", {"apple", "banana", "banana", "cherry", "date"}},
    };
    for (const auto& [name, samples] : cases) {
        std::vector<uint8_t> damaged;
        ASSERT_NO_FATAL_FAILURE(assert_ok(replace_sampled_terms(intact, samples, &damaged)));
        SampledTermAnswers answers;
        ASSERT_NO_FATAL_FAILURE(assert_ok(answer_banana_queries(damaged, &answers)));
        EXPECT_TRUE(answers.open.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                << name << ": " << answers.open << "; banana found " << answers.banana_found
                << ", prefix " << testing::PrintToString(answers.prefix_terms) << ", range "
                << testing::PrintToString(answers.range_terms);
        EXPECT_NE(answers.open.to_string().find("not strictly ascending"), std::string::npos)
                << name << ": " << answers.open;
    }
}

// The swapped samples under MATCH: the query must fail with INVERTED_INDEX_FILE_CORRUPTED, which
// makes the segment iterator evaluate the predicate on the rows, before any row is cached.
TEST_F(SniiIndexReaderCountFallback, SampledTermsThatDoNotAscendFailBeforeTheQueryCache) {
    std::vector<uint8_t> intact;
    ASSERT_NO_FATAL_FAILURE(assert_ok(write_sampled_term_image(&intact)));
    std::vector<uint8_t> swapped;
    ASSERT_NO_FATAL_FAILURE(assert_ok(replace_sampled_terms(
            intact, {"apple", "bananas", "banana", "cherry", "date"}, &swapped)));
    std::shared_ptr<SniiIndexReader> intact_reader;
    std::shared_ptr<SniiIndexReader> swapped_reader;
    ASSERT_NO_FATAL_FAILURE(assert_ok(open_sampled_term_reader(
            &_meta, std::string(kTestDir) + "/sampled_terms_intact", intact, &intact_reader)));
    ASSERT_NO_FATAL_FAILURE(assert_ok(open_sampled_term_reader(
            &_meta, std::string(kTestDir) + "/sampled_terms_swapped", swapped, &swapped_reader)));

    // The one-term phrase prefix expands to banana and bananas.
    const std::vector<std::pair<InvertedIndexQueryType, std::vector<uint32_t>>> queries {
            {InvertedIndexQueryType::MATCH_ANY_QUERY, {1, 3}},
            {InvertedIndexQueryType::MATCH_PHRASE_PREFIX_QUERY, {1, 2, 3}},
    };
    const Field query_value = Field::create_field<TYPE_STRING>(std::string("banana"));
    for (const auto& [query_type, rows] : queries) {
        const std::string name = query_type_to_string(query_type);
        QueryExecutionContext intact_query(/*enable_query_cache=*/true);
        std::shared_ptr<roaring::Roaring> intact_rows;
        ASSERT_NO_FATAL_FAILURE(assert_ok(intact_reader->query(
                intact_query.context, "content", query_value, query_type, intact_rows)));
        ASSERT_NE(intact_rows, nullptr) << name;
        EXPECT_EQ(bitmap_docids(*intact_rows), rows) << name;
        EXPECT_EQ(intact_query.stats.inverted_index_query_cache_insert, 1) << name;

        QueryExecutionContext swapped_query(/*enable_query_cache=*/true);
        std::shared_ptr<roaring::Roaring> swapped_rows;
        const Status status = swapped_reader->query(swapped_query.context, "content", query_value,
                                                    query_type, swapped_rows);
        EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                << name << ": " << status << "; rows "
                << testing::PrintToString(swapped_rows == nullptr ? std::vector<uint32_t> {}
                                                                  : bitmap_docids(*swapped_rows));
        EXPECT_EQ(swapped_query.stats.inverted_index_query_cache_insert, 0) << name;
    }
}

} // namespace
} // namespace doris::segment_v2
