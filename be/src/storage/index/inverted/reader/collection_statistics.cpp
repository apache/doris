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

#include "storage/index/inverted/reader/collection_statistics.h"

#include <algorithm>
#include <exception>
#include <iterator>
#include <set>
#include <sstream>
#include <unordered_set>

#include "common/exception.h"
#include "core/column/column_vector.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_factory.hpp"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "runtime/thread_context.h"
#include "storage/index/index_compound_reader.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_reader_helper.h"
#include "storage/index/inverted/analysis/analyzer/analyzer.h"
#include "storage/index/inverted/clucene/clucene_index_reader.h"
#include "storage/index/inverted/clucene/searcher_cache_value.h"
#include "storage/index/inverted/clucene/spi/clucene_index_source.h"
#include "storage/index/inverted/common/inverted_index_cache.h"
#include "storage/index/inverted/common/norm_length_sums.h"
#include "storage/index/inverted/common/string_helper.h"
#include "storage/index/inverted/query/exec/term_pattern.h"
#include "storage/index/inverted/snii/reader/snii_index_source.h"
#include "storage/index/inverted/snii/searcher_cache_value.h"
#include "storage/index/inverted/snii/snii_doris_adapter.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_loader.h"
#include "storage/segment/variant/variant_column_reader.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/utils.h"
#include "util/defer_op.h"
#include "util/uid_util.h"

namespace doris {
namespace {

Result<std::shared_ptr<lucene::search::IndexSearcher>> open_optional_clucene_stats_searcher(
        const segment_v2::IndexFileReader& file_reader, const TabletIndex* index,
        const io::IOContext* io_ctx) {
    auto compound = file_reader.open(index, io_ctx);
    if (!compound.has_value()) {
        // Variant rowsets can contain only `a` or only `b`. Missing `a` must not discard
        // this segment's available `b` statistics when scoring SEARCH('a:hit OR b:hit').
        const auto& status = compound.error();
        if (status.is<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>() ||
            status.is<ErrorCode::INVERTED_INDEX_BYPASS>()) {
            return std::shared_ptr<lucene::search::IndexSearcher> {};
        }
        return ResultError(status);
    }
    // A segment can index a field with BKD although the tablet schema calls it text: a VARIANT
    // path is typed per segment, so CAST(v['n'] AS STRING) MATCH '1' collects statistics for v.n,
    // which a segment holding numbers indexed as BKD. That index has no terms and no segments file
    // to open, so it adds no statistics, as a segment without the path does; its rows match
    // without the index and score nothing.
    if (compound.value()->fileExists(
                InvertedIndexDescriptor::get_temporary_bkd_index_data_file_name())) {
        return std::shared_ptr<lucene::search::IndexSearcher> {};
    }
    lucene::index::IndexReader* reader = nullptr;
    try {
        reader = lucene::index::IndexReader::open(compound.value().get());
    } catch (const CLuceneError& e) {
        return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>(
                "CLuceneError occurred opening the index for BM25 statistics: {}", e.what()));
    }
    // As the query path does once the index meta is read: the searcher may be cached and read
    // by later queries, which must not use this query's I/O context, and later reads are of
    // index data, not meta.
    auto* stream = compound.value()->getDorisIndexInput();
    stream->setIoContext(nullptr);
    stream->setIndexFile(false);
    return std::make_shared<lucene::search::IndexSearcher>(reader, true);
}

// A segment's CLucene searcher of a field as the statistics read it, and the norm length sums kept
// with it, like SniiStatsReader: with the searcher cache on, outside tests, the searcher the query
// path caches; with enable_inverted_index_searcher_cache off, one the query owns. No searcher when
// the segment has no terms for the field.
struct CluceneStatsSearcher {
    std::shared_ptr<lucene::search::IndexSearcher> owned_searcher;
    segment_v2::NormLengthSums owned_norm_length_sums;
    InvertedIndexCacheHandle cache_handle;
    lucene::search::IndexSearcher* searcher = nullptr;
    segment_v2::NormLengthSums* norm_length_sums = nullptr;
};

Status open_clucene_stats_searcher(const segment_v2::IndexFileReader& file_reader,
                                   const TabletIndex* index, const io::IOContext* io_ctx,
                                   [[maybe_unused]] bool use_searcher_cache,
                                   CluceneStatsSearcher* out) {
#ifndef BE_TEST
    if (use_searcher_cache) {
        InvertedIndexSearcherCache::CacheKey cache_key(file_reader.get_index_file_cache_key(index));
        if (!InvertedIndexSearcherCache::instance()->lookup(cache_key, &out->cache_handle)) {
            auto opened =
                    DORIS_TRY(open_optional_clucene_stats_searcher(file_reader, index, io_ctx));
            if (opened == nullptr) {
                return Status::OK();
            }
            const size_t reader_size = opened->getReader()->getTermInfosRAMUsed();
            auto* cache_value = new segment_v2::CluceneSearcherCacheValue(
                    std::move(opened), reader_size, UnixMillis());
            InvertedIndexSearcherCache::instance()->insert(cache_key, cache_value,
                                                           &out->cache_handle);
        }
        auto* cache_value = out->cache_handle.get<segment_v2::CluceneSearcherCacheValue>();
        // CAST(v['n'] AS BIGINT) = 1 caches the BKD searcher of v.n under this key, so a BKD index
        // can also arrive from the cache: no terms, as in open_optional_clucene_stats_searcher.
        const auto* fulltext_searcher =
                std::get_if<segment_v2::FulltextIndexSearcherPtr>(&cache_value->searcher);
        if (fulltext_searcher == nullptr) {
            return Status::OK();
        }
        out->searcher = fulltext_searcher->get();
        out->norm_length_sums = &cache_value->norm_length_sums;
        return Status::OK();
    }
#endif
    out->owned_searcher =
            DORIS_TRY(open_optional_clucene_stats_searcher(file_reader, index, io_ctx));
    out->searcher = out->owned_searcher.get();
    out->norm_length_sums = &out->owned_norm_length_sums;
    return Status::OK();
}

Result<std::unique_ptr<::doris::snii::reader::LogicalIndexReader>> open_snii_stats_reader(
        const segment_v2::IndexFileReader& file_reader, const TabletIndex* index,
        const io::IOContext* io_ctx) {
    auto logical_reader = file_reader.open_snii_index(index, io_ctx);
    if (!logical_reader.has_value()) {
        auto status = std::move(logical_reader.error());
        if (status.code() == ErrorCode::INVERTED_INDEX_SNII_NOT_FOUND ||
            status.code() == ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND ||
            status.code() == ErrorCode::INVERTED_INDEX_BYPASS) {
            return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>(
                    "SNII scoring requires every logical index in the collection: {}",
                    status.msg()));
        }
        return ResultError(std::move(status));
    }
    return std::move(logical_reader.value());
}

// A segment's SNII logical index as the statistics read it, and the norm length sums kept with it.
// With the searcher cache on, outside tests, the reader is the one the query path caches, so the
// sums live and are evicted with it, and a query whose segments are cached opens no index. With
// enable_inverted_index_searcher_cache off, the query owns the reader and its sums, as the query
// path then does.
struct SniiStatsReader {
    std::unique_ptr<::doris::snii::reader::LogicalIndexReader> owned_reader;
    segment_v2::NormLengthSums owned_norm_length_sums;
    InvertedIndexCacheHandle cache_handle;
    const ::doris::snii::reader::LogicalIndexReader* reader = nullptr;
    segment_v2::NormLengthSums* norm_length_sums = nullptr;
};

Status open_snii_stats_reader(const segment_v2::IndexFileReader& file_reader,
                              const TabletIndex* index, const io::IOContext* io_ctx,
                              [[maybe_unused]] bool use_searcher_cache, SniiStatsReader* out) {
#ifndef BE_TEST
    if (use_searcher_cache) {
        InvertedIndexSearcherCache::CacheKey cache_key(file_reader.get_index_file_cache_key(index));
        if (!InvertedIndexSearcherCache::instance()->lookup(cache_key, &out->cache_handle)) {
            auto opened = DORIS_TRY(open_snii_stats_reader(file_reader, index, io_ctx));
            // As the query path does before it charges and shares the reader (SniiIndexReader):
            // the queries that find this reader in the cache look their terms up through it, and
            // a reader cached without the term lookup cache would serve every one of them
            // without it.
            opened->enable_term_lookup_cache();
            const size_t reader_size = std::max<size_t>(opened->memory_usage(), 1);
            // The query path's reader keeps the segment's file reader, which the segment keeps
            // anyway; this one keeps only the bytes it reads, not this query's file reader and
            // its directory of every logical index of the segment.
            auto* cache_value = new segment_v2::SniiLogicalReaderCacheValue(
                    std::move(opened), reader_size, UnixMillis(),
                    file_reader.snii_io_reader_shared());
            InvertedIndexSearcherCache::instance()->insert(cache_key, cache_value,
                                                           &out->cache_handle);
        }
        auto* cache_value = out->cache_handle.get<segment_v2::SniiLogicalReaderCacheValue>();
        out->reader = cache_value->reader.get();
        out->norm_length_sums = &cache_value->norm_length_sums;
        DORIS_CHECK(out->reader != nullptr);
        return Status::OK();
    }
#endif
    out->owned_reader = DORIS_TRY(open_snii_stats_reader(file_reader, index, io_ctx));
    out->reader = out->owned_reader.get();
    out->norm_length_sums = &out->owned_norm_length_sums;
    return Status::OK();
}

// The NULL rows of a SNII index, for exclude_hidden_docs. The memory tracker macros alone make up
// its cognitive complexity.
Status read_snii_null_docs( // NOLINT(readability-function-cognitive-complexity)
        const ::doris::snii::reader::LogicalIndexReader& reader,
        std::shared_ptr<const roaring::Roaring>* out) {
    std::vector<uint32_t> null_doc_ids;
    RETURN_IF_ERROR(reader.read_null_docids(&null_doc_ids));
    // The SNII reader returns a plain vector; charge it while it lives.
    const auto null_doc_id_bytes = static_cast<int64_t>(null_doc_ids.capacity() * sizeof(uint32_t));
    CONSUME_THREAD_MEM_TRACKER(null_doc_id_bytes);
    Defer release_null_doc_ids(
            [null_doc_id_bytes] { RELEASE_THREAD_MEM_TRACKER(null_doc_id_bytes); });
    auto null_docs = std::make_shared<roaring::Roaring>();
    null_docs->addMany(null_doc_ids.size(), null_doc_ids.data());
    *out = std::move(null_docs);
    return Status::OK();
}

// Whether a SNII segment has no terms for this field: it indexed the field with BKD, see
// open_optional_clucene_stats_searcher, or the field is a VARIANT path this segment does not hold,
// as segments of {"a": 1} hold no path b. Any other missing index was not built, and the caller
// refuses to score the collection without it.
Result<bool> snii_field_has_no_terms(const segment_v2::IndexFileReader& file_reader,
                                     const TabletIndex& index, bool* missing) {
    const auto kind = DORIS_TRY(file_reader.snii_logical_index_kind(
            static_cast<uint64_t>(index.index_id()), index.get_index_suffix()));
    *missing = !kind.has_value();
    if (*missing) {
        return !index.get_index_suffix().empty();
    }
    return *kind == ::doris::snii::format::LogicalIndexKind::kBkd;
}

} // namespace

namespace collection_statistics_detail {

Result<SniiScoringSegmentStats> resolve_snii_scoring_segment(uint64_t index_doc_count,
                                                             uint64_t sum_total_term_freq,
                                                             bool has_positions, bool has_norms,
                                                             bool is_analyzed,
                                                             bool single_term_normalizer) {
    // Keywords and lowercase-only normalizers can omit both sections: a matched value
    // contributes one term with unit frequency and length. Other analyzed sources need both.
    if (is_analyzed && !single_term_normalizer && (!has_positions || !has_norms)) {
        return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, false>(
                "SNII scoring requires positions and norms; this segment was written without "
                "positions or without norms. Norms are left out when the index sets \"norms\" = "
                "\"false\" or, for a variant path without an explicit norms property, when "
                "inverted_index_skip_norms_for_variant is on"));
    }
    return SniiScoringSegmentStats {.doc_count = index_doc_count,
                                    .token_count = sum_total_term_freq};
}

void add_term_doc_frequency(
        std::unordered_map<std::wstring, std::unordered_map<std::wstring, uint64_t>>*
                logical_frequencies,
        const std::wstring& field, const std::wstring& logical_term, uint64_t doc_frequency) {
    DORIS_CHECK(logical_frequencies != nullptr);
    (*logical_frequencies)[field][logical_term] += doc_frequency;
}

Status segment_scoring_terms(index_query::IndexSource& source, const CollectInfo& collect_info,
                             const VisibleDocFreq& visible_doc_freq,
                             FieldPrefixExpansions* expansions, std::vector<std::string>* terms) {
    DORIS_CHECK(expansions != nullptr);
    DORIS_CHECK(terms != nullptr);
    *terms = collect_info.unique_terms;
    std::unordered_set<std::string> listed(terms->begin(), terms->end());
    for (const auto& scoring_prefix : collect_info.scoring_prefixes) {
        index_query::TermPattern pattern;
        RETURN_IF_ERROR(index_query::TermPattern::create(index_query::TermPatternKind::kPrefix,
                                                         scoring_prefix.prefix, &pattern));
        const auto wanted = static_cast<size_t>(scoring_prefix.max_expansions);
        std::vector<std::string> visible;
        for (int32_t limit = scoring_prefix.max_expansions;; limit *= 2) {
            std::vector<std::string> expanded;
            RETURN_IF_ERROR(source.expand_terms(pattern, limit, &expanded));
            visible.clear();
            for (auto& term : expanded) {
                // The statistics are keyed by wide string, and StringHelper::to_wstring drops the
                // bytes that are not valid UTF-8, which SNII keeps in a token. Two such terms,
                // "ra\xFF" and "ra\xFE", would share the key "ra" and add their document
                // frequencies up, to more than the documents of the tablet and a negative idf. A
                // term without a key of its own is not scored, and takes no place.
                if (segment_v2::inverted_index::StringHelper::to_string(
                            segment_v2::inverted_index::StringHelper::to_wstring(term)) != term) {
                    continue;
                }
                uint64_t doc_freq = 0;
                RETURN_IF_ERROR(visible_doc_freq(term, &doc_freq));
                if (doc_freq > 0) {
                    visible.push_back(std::move(term));
                }
            }
            // The dictionary ran out of terms, or the first `wanted` visible ones are found.
            if (expanded.size() < static_cast<size_t>(limit) || visible.size() >= wanted) {
                break;
            }
        }
        // A read with doubled limit can find more visible terms than the prefix keeps; the
        // dictionary order puts the ones to keep first.
        if (visible.size() > wanted) {
            visible.resize(wanted);
        }
        auto& prefix_terms =
                expansions
                        ->try_emplace(segment_v2::inverted_index::StringHelper::to_wstring(
                                              scoring_prefix.prefix),
                                      scoring_prefix.max_expansions)
                        .first->second;
        for (auto& term : visible) {
            prefix_terms.insert(segment_v2::inverted_index::StringHelper::to_wstring(term));
            if (listed.insert(term).second) {
                terms->push_back(std::move(term));
            }
        }
    }
    return Status::OK();
}

Status sum_non_null_norm_lengths(index_query::IndexSource& source,
                                 std::span<const uint32_t> null_docs, uint64_t* out) {
    if (!null_docs.empty() && null_docs.back() >= source.doc_count()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>(
                "NULL row {} is beyond the {} documents of the index", null_docs.back(),
                source.doc_count());
    }
    uint64_t all_lengths = 0;
    RETURN_IF_ERROR(source.sum_norm_lengths(&all_lengths));
    uint64_t null_lengths = 0;
    RETURN_IF_ERROR(source.sum_norm_lengths_of(null_docs, &null_lengths));
    DORIS_CHECK(null_lengths <= all_lengths);
    *out = all_lengths - null_lengths;
    return Status::OK();
}

namespace {

// The sum of the lengths the norms of the non-NULL rows among the ascending `hidden_docs` stand
// for. Most segments have no NULL rows, and then every hidden row counts. Otherwise only the
// non-NULL hidden rows count, so a set of hidden rows that differs from a kept one only in NULL
// rows takes the sum `sums` keeps of its non-NULL rows.
Status sum_hidden_norm_lengths(index_query::IndexSource& source, const std::wstring& field,
                               std::span<const uint32_t> hidden_docs,
                               const roaring::Roaring& null_docs, segment_v2::NormLengthSums* sums,
                               uint64_t* out) {
    if (null_docs.isEmpty()) {
        return source.sum_norm_lengths_of(hidden_docs, out);
    }
    DorisVector<uint32_t> hidden_non_null_docs;
    std::ranges::copy_if(hidden_docs, std::back_inserter(hidden_non_null_docs),
                         [&null_docs](uint32_t doc) { return !null_docs.contains(doc); });
    return sums->hidden_non_null_norm_length_sum(
            field, hidden_non_null_docs,
            [&](uint64_t* lengths) {
                return source.sum_norm_lengths_of(hidden_non_null_docs, lengths);
            },
            out);
}

} // namespace

Status exclude_hidden_docs(index_query::IndexSource& source, const std::wstring& field,
                           std::span<const uint32_t> hidden_docs,
                           const ReadNullDocs& read_null_docs, segment_v2::NormLengthSums* sums,
                           index_query::IndexScoringStats* stats) {
    DORIS_CHECK(sums != nullptr);
    DORIS_CHECK(stats != nullptr);
    if (!hidden_docs.empty() && hidden_docs.back() >= stats->doc_count) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>(
                "hidden row {} is beyond the {} documents of the index", hidden_docs.back(),
                stats->doc_count);
    }
    stats->doc_count -= hidden_docs.size();
    if (!stats->has_norms) {
        // Without norms every document stands for one token.
        stats->token_count = stats->doc_count;
        return Status::OK();
    }
    // The exact token count of the hidden rows is not stored anywhere, and norms hold lengths
    // only approximately, so count the lengths the norms of the returned rows stand for. A
    // replica that has compacted the hidden rows away counts the same rows with the same norms.
    // The sums are kept with the index, so a query whose sums are kept reads neither norms nor
    // NULL rows; the NULL rows are read once at most, when a sum is not kept yet.
    std::shared_ptr<const roaring::Roaring> null_docs;
    auto ensure_null_docs = [&]() {
        if (null_docs == nullptr) {
            RETURN_IF_ERROR(read_null_docs(&null_docs));
            DORIS_CHECK(null_docs != nullptr);
        }
        return Status::OK();
    };
    uint64_t non_null_length_sum = 0;
    RETURN_IF_ERROR(sums->non_null_norm_length_sum(
            field,
            [&](uint64_t* out) {
                RETURN_IF_ERROR(ensure_null_docs());
                // Row ID lists are as large as the segment's NULL or hidden rows, so they are
                // charged to the query's memory.
                DorisVector<uint32_t> null_doc_ids(null_docs->cardinality());
                null_docs->toUint32Array(null_doc_ids.data());
                return sum_non_null_norm_lengths(source, null_doc_ids, out);
            },
            &non_null_length_sum));
    uint64_t hidden_length_sum = 0;
    if (!hidden_docs.empty()) {
        RETURN_IF_ERROR(sums->hidden_norm_length_sum(
                field, hidden_docs,
                [&](uint64_t* out) {
                    RETURN_IF_ERROR(ensure_null_docs());
                    return sum_hidden_norm_lengths(source, field, hidden_docs, *null_docs, sums,
                                                   out);
                },
                &hidden_length_sum));
    }
    DORIS_CHECK(hidden_length_sum <= non_null_length_sum);
    stats->token_count = non_null_length_sum - hidden_length_sum;
    return Status::OK();
}

Status exclude_hidden_term_docs(index_query::IndexSource& source, std::string_view term,
                                std::span<const uint32_t> hidden_docs, uint64_t* doc_frequency) {
    DORIS_CHECK(doc_frequency != nullptr);
    uint64_t hidden = 0;
    RETURN_IF_ERROR(source.scoring_doc_freq_among(term, hidden_docs, &hidden));
    if (hidden > *doc_frequency) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>(
                "term lists {} hidden rows but only {} documents", hidden, *doc_frequency);
    }
    *doc_frequency -= hidden;
    return Status::OK();
}

VisibleDocFreq cached_visible_doc_freq(index_query::IndexSource& source,
                                       std::span<const uint32_t> hidden_docs) {
    auto cache = std::make_shared<std::unordered_map<std::string, uint64_t>>();
    return [&source, hidden_docs, cache](const std::string& term,
                                         uint64_t* doc_frequency) -> Status {
        if (const auto cached = cache->find(term); cached != cache->end()) {
            *doc_frequency = cached->second;
            return Status::OK();
        }
        RETURN_IF_ERROR(source.scoring_doc_freq(term, doc_frequency));
        if (!hidden_docs.empty()) {
            RETURN_IF_ERROR(exclude_hidden_term_docs(source, term, hidden_docs, doc_frequency));
        }
        cache->emplace(term, *doc_frequency);
        return Status::OK();
    };
}

} // namespace collection_statistics_detail

namespace {

VariantScoringIndex physical_variant_index(const CollectInfo& info, const std::string& root,
                                           bool escape_percent) {
    auto index = std::make_shared<TabletIndex>(*info.index_meta);
    const std::string path = root + "." + info.variant_relative_path;
    // Only the file suffix is escaped. CLucene indexed the original uid.path field.
    index->set_escaped_escaped_index_suffix_path(path, escape_percent);
    auto field = segment_v2::inverted_index::StringHelper::to_wstring(
            std::to_string(index->col_unique_ids()[0]) + "." + path);
    return {.index = std::move(index), .lucene_field = std::move(field)};
}

void bind_rowset_indexes(const TabletSchema& query_schema, const TabletSchema& written_schema,
                         CollectInfoMap& infos) {
    for (auto& [_, info] : infos) {
        // A scalar or a V1 VARIANT keeps its original binding.
        if (info.variant_relative_path.empty()) {
            continue;
        }
        info.rowset_index = {};
        const auto uid = info.index_meta->col_unique_ids()[0];
        // DROP followed by ADD can reuse a name but never the old root uid.
        if (!written_schema.has_column_unique_id(uid)) {
            continue;
        }
        const auto& root = written_schema.column_by_uid(uid);
        // Reuse the selected index for the common case. Copy only its physical binding
        // for all segments of an old rowset, never the terms or the query's statistics key.
        if (root.is_variant_type() &&
            (root.name_lower_case() != query_schema.column_by_uid(uid).name_lower_case() ||
             written_schema.variant_escape_dots_in_keys() !=
                     query_schema.variant_escape_dots_in_keys())) {
            info.rowset_index = physical_variant_index(
                    info, root.name_lower_case(), written_schema.variant_escape_dots_in_keys());
        }
    }
}

// Called only after a VARIANT index miss. An old rowset can have a backfilled schema,
// so the absence of payload.s alone does not prove the segment never indexed v.s.
Status recover_variant_index(const RowsetSharedPtr& rowset, const RowsetSegmentView& seg,
                             const CollectInfo& info, const io::IOContext* io_ctx, size_t hidden,
                             SegmentCacheHandle* handle, VariantScoringIndex* recovered) {
    const auto& schema = *rowset->tablet_schema();
    const auto uid = info.index_meta->col_unique_ids()[0];
    // The column or index may have been added after this rowset was written.
    if (!schema.has_column_unique_id(uid) ||
        !schema.has_inverted_index_with_index_id(info.index_meta->index_id())) {
        return Status::OK();
    }
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    if (io_ctx != nullptr) {
        options.io_ctx = *io_ctx;
    }
    options.io_ctx.is_inverted_index = false;
    // Share the loaded segment and its UID-keyed root reader across all missing fields.
    if (handle->get_segments().empty()) {
        RETURN_IF_ERROR(SegmentLoader::instance()->load_segment(
                std::static_pointer_cast<BetaRowset>(rowset), seg.ref(), handle, false, false,
                &stats, &options.io_ctx));
    }
    const auto& segment = handle->get_segments().front();
    if (hidden == segment->num_rows()) {
        return Status::OK();
    }
    std::shared_ptr<segment_v2::VariantColumnReader> reader;
    const auto& root = schema.column_by_uid(uid);
    auto status = segment->get_variant_root_reader(root, options, &reader);
    if (status.is<ErrorCode::NOT_FOUND>()) {
        return Status::OK(); // No physical column with this UID.
    }
    RETURN_IF_ERROR(status);
    const auto& stored = reader->stored_root_name();
    if (!stored.empty()) {
        // A matching footer confirms the original lookup. A different one supplies
        // the physical suffix and field without searching unrelated index entries.
        if (stored != root.name_lower_case() ||
            (reader->path_encoding() == 1) != schema.variant_escape_dots_in_keys()) {
            *recovered = physical_variant_index(info, stored, reader->path_encoding() == 1);
        }
        return Status::OK();
    }

    // Without a stored root, a missing physical leaf and a numeric BKD leaf still
    // cannot contribute text statistics. An existing text leaf may contribute even
    // when it contains none of the requested terms, so never report a partial N.
    TabletColumn leaf;
    leaf.set_parent_unique_id(uid);
    leaf.set_path_info(PathInData(root.name_lower_case() + "." + info.variant_relative_path));
    std::shared_ptr<segment_v2::ColumnReader> column;
    status = segment->get_column_reader_for_pruning(leaf, options, &column);
    if (status.is<ErrorCode::NOT_FOUND>()) {
        return Status::OK();
    }
    RETURN_IF_ERROR(status);
    if (!is_string_type(column->get_meta_type()) &&
        column->get_meta_type() != FieldType::OLAP_FIELD_TYPE_ARRAY) {
        return Status::OK();
    }
    return Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>(
            "Cannot identify VARIANT text index for scoring: tablet={}, rowset={}, segment={}, "
            "uid={}, index_id={}",
            rowset->rowset_meta()->tablet_id(), rowset->rowset_id().to_string(), seg.id(), uid,
            info.index_meta->index_id());
}

// The rows of a segment that a scan with `hidden_rows` does not return, ascending.
Status collect_hidden_docs(const RowsetSharedPtr& rowset, const RowsetSegmentView& seg,
                           const TabletSchema& tablet_schema, const MowHiddenRows& hidden_rows,
                           const io::IOContext* io_ctx, DorisVector<uint32_t>* hidden_docs) {
    DORIS_CHECK(hidden_rows.delete_bitmap != nullptr);
    DORIS_CHECK(hidden_rows.version >= 0);
    roaring::Roaring hidden =
            *hidden_rows.delete_bitmap->get_agg(seg.delete_bitmap_key(hidden_rows.version));

    // A row written with the delete sign stays readable until base compaction removes it, while
    // queries filter it out by predicate.
    if (tablet_schema.delete_sign_idx() >= 0) {
        OlapReaderStatistics stats;
        SegmentCacheHandle cache_handle;
        // The delete sign is column data, read as the query reads its columns.
        io::IOContext data_io_ctx;
        if (io_ctx != nullptr) {
            data_io_ctx = *io_ctx;
        }
        data_io_ctx.is_inverted_index = false;
        RETURN_IF_ERROR(SegmentLoader::instance()->load_segment(
                std::static_pointer_cast<BetaRowset>(rowset), seg.ref(), &cache_handle,
                hidden_rows.use_segment_cache, false, &stats, &data_io_ctx));
        DORIS_CHECK(cache_handle.get_segments().size() == 1);
        const auto& segment = cache_handle.get_segments()[0];
        const TabletColumn& delete_sign = tablet_schema.column(tablet_schema.delete_sign_idx());

        StorageReadOptions read_options(stats);
        read_options.version = rowset->version();
        read_options.io_ctx = data_io_ctx;
        std::shared_ptr<segment_v2::ColumnReader> column_reader;
        RETURN_IF_ERROR(
                segment->get_column_reader_for_pruning(delete_sign, read_options, &column_reader));
        bool may_hold_deletes = true;
        if (column_reader->has_zone_map()) {
            segment_v2::ZoneMap zone_map;
            RETURN_IF_ERROR(column_reader->get_segment_zone_map(&zone_map));
            // Any sign other than 0 deletes the row. Bounds the zone map cannot vouch for say
            // nothing.
            may_hold_deletes = zone_map.pass_all || (zone_map.has_not_null &&
                                                     (zone_map.min_value.get<TYPE_TINYINT>() != 0 ||
                                                      zone_map.max_value.get<TYPE_TINYINT>() != 0));
        }
        if (may_hold_deletes) {
            std::unique_ptr<segment_v2::ColumnIterator> iterator;
            RETURN_IF_ERROR(segment->new_column_iterator(delete_sign, &iterator, &read_options));
            segment_v2::ColumnIteratorOptions iterator_options {
                    .use_page_cache =
                            hidden_rows.use_page_cache && !config::disable_storage_page_cache,
                    .file_reader = segment->file_reader().get(),
                    .stats = &stats,
                    .io_ctx = read_options.io_ctx,
            };
            RETURN_IF_ERROR(iterator->init(iterator_options));
            RETURN_IF_ERROR(iterator->seek_to_ordinal(0));
            auto data_type = DataTypeFactory::instance().create_data_type(delete_sign);
            constexpr size_t kBatch = 4096;
            for (uint32_t begin = 0; begin < segment->num_rows();) {
                size_t rows = std::min<size_t>(kBatch, segment->num_rows() - begin);
                MutableColumnPtr column = data_type->create_column();
                bool has_null = false;
                RETURN_IF_ERROR(iterator->next_batch(&rows, column, &has_null));
                if (rows == 0) {
                    return Status::Corruption("segment {} ended after {} of its {} rows",
                                              segment->id(), begin, segment->num_rows());
                }
                const auto& signs = assert_cast<const ColumnInt8&>(*column).get_data();
                for (size_t i = 0; i < rows; ++i) {
                    if (signs[i] != 0) {
                        hidden.add(begin + static_cast<uint32_t>(i));
                    }
                }
                begin += static_cast<uint32_t>(rows);
            }
        }
    }

    hidden_docs->resize(hidden.cardinality());
    hidden.toUint32Array(hidden_docs->data());
    return Status::OK();
}

} // namespace

Status CollectionStatistics::collect(RuntimeState* state,
                                     const std::vector<RowSetSplits>& rs_splits,
                                     const TabletSchemaSPtr& tablet_schema,
                                     const VExprContextSPtrs& common_expr_ctxs_push_down,
                                     io::IOContext* io_ctx, const MowHiddenRows* hidden_rows) {
    std::vector<RowsetSharedPtr> rowsets;
    rowsets.reserve(rs_splits.size());
    for (const auto& rs_split : rs_splits) {
        DORIS_CHECK(rs_split.rs_reader != nullptr);
        auto rowset = rs_split.rs_reader->rowset();
        DORIS_CHECK(rowset != nullptr);
        rowsets.emplace_back(std::move(rowset));
    }
    return collect_full_collection(state, rowsets, tablet_schema, common_expr_ctxs_push_down,
                                   io_ctx, hidden_rows);
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity) Statistics collection spans rowsets and formats.
Status CollectionStatistics::collect_full_collection(
        RuntimeState* state, const std::vector<RowsetSharedPtr>& rowsets,
        const TabletSchemaSPtr& tablet_schema, const VExprContextSPtrs& common_expr_ctxs_push_down,
        io::IOContext* io_ctx, const MowHiddenRows* hidden_rows) {
    clear();
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    RETURN_IF_ERROR(
            extract_collect_info(state, common_expr_ctxs_push_down, tablet_schema, &collect_infos));
    if (collect_infos.empty()) {
        LOG(WARNING) << "Index statistics collection: no collect info extracted.";
        return Status::OK();
    }

    const bool use_searcher_cache = state->query_options().enable_inverted_index_searcher_cache;
    for (const auto& rowset : rowsets) {
        DORIS_CHECK(rowset != nullptr);
        bind_rowset_indexes(*tablet_schema, *rowset->tablet_schema(), collect_infos);
        for (auto seg : rowset->segments()) {
            auto status = process_segment(rowset, seg, tablet_schema.get(), collect_infos,
                                          hidden_rows, io_ctx, use_searcher_cache);
            if (!status.ok()) {
                if (tablet_schema->get_inverted_index_storage_format() !=
                            InvertedIndexStorageFormatPB::SNII &&
                    (status.code() == ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND ||
                     status.code() == ErrorCode::INVERTED_INDEX_BYPASS)) {
                    LOG(ERROR) << "Index statistics collection failed: " << status.to_string();
                    continue;
                }
                clear();
                return status;
            }
        }
    }

    // Build a single-line log with query_id, tablet_ids, and per-field term statistics
    if (VLOG_IS_ON(1)) {
        std::set<int64_t> tablet_ids;
        for (const auto& rowset : rowsets) {
            DORIS_CHECK(rowset != nullptr);
            tablet_ids.insert(rowset->rowset_meta()->tablet_id());
        }

        std::ostringstream oss;
        oss << "CollectionStatistics: query_id=" << print_id(state->query_id());

        oss << ", tablet_ids=[";
        bool first_tablet = true;
        for (int64_t tid : tablet_ids) {
            if (!first_tablet) {
                oss << ",";
            }
            oss << tid;
            first_tablet = false;
        }
        oss << "]";

        oss << ", total_num_docs=" << _total_num_docs;

        for (const auto& [ws_field_name, num_tokens] : _total_num_tokens) {
            oss << ", {field=" << segment_v2::inverted_index::StringHelper::to_string(ws_field_name)
                << ", num_tokens=" << num_tokens << ", terms=[";

            auto field_term_doc_freqs = _term_doc_freqs.find(ws_field_name);
            if (field_term_doc_freqs != _term_doc_freqs.end()) {
                bool first_term = true;
                for (const auto& [term, doc_freq] : field_term_doc_freqs->second) {
                    if (!first_term) {
                        oss << ", ";
                    }
                    oss << "(" << segment_v2::inverted_index::StringHelper::to_string(term) << ":"
                        << doc_freq << ")";
                    first_term = false;
                }
            }
            oss << "]}";
        }

        VLOG(1) << oss.str();
    }

    return Status::OK();
}

Status CollectionStatistics::extract_collect_info(
        RuntimeState* state, const VExprContextSPtrs& common_expr_ctxs_push_down,
        const TabletSchemaSPtr& tablet_schema, CollectInfoMap* collect_infos) {
    DCHECK(collect_infos != nullptr);

    MatchPredicateCollector match_collector;
    std::unordered_map<TExprNodeType::type, PredicateCollector*> collectors;
    collectors[TExprNodeType::MATCH_PRED] = &match_collector;
    if (_search_collector != nullptr) {
        collectors[TExprNodeType::SEARCH_EXPR] = _search_collector.get();
    }

    for (const auto& root_expr_ctx : common_expr_ctxs_push_down) {
        const auto& root_expr = root_expr_ctx->root();
        if (root_expr == nullptr) {
            continue;
        }

        std::stack<VExprSPtr> stack;
        stack.emplace(root_expr);

        while (!stack.empty()) {
            auto expr = stack.top();
            stack.pop();

            if (!expr) {
                continue;
            }

            auto collector_it = collectors.find(expr->node_type());
            if (collector_it != collectors.end()) {
                RETURN_IF_ERROR(
                        collector_it->second->collect(state, tablet_schema, expr, collect_infos));
            }

            const auto& children = expr->children();
            // NOLINTNEXTLINE(modernize-loop-convert) Stack traversal needs reverse child order.
            for (auto child = children.rbegin(); child != children.rend(); ++child) {
                stack.push(*child);
            }
        }
    }

    LOG(INFO) << "Extracted collect info for " << collect_infos->size() << " fields";

    return Status::OK();
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity,readability-function-size) Segment collection handles both formats.
Status CollectionStatistics::process_segment(const RowsetSharedPtr& rowset,
                                             const RowsetSegmentView& seg,
                                             const TabletSchema* tablet_schema,
                                             const CollectInfoMap& collect_infos,
                                             const MowHiddenRows* hidden_rows,
                                             io::IOContext* io_ctx, bool use_searcher_cache) {
    auto seg_path = DORIS_TRY(seg.path());
    auto rowset_meta = rowset->rowset_meta();

    auto idx_file_reader = std::make_shared<IndexFileReader>(
            rowset_meta->fs(),
            std::string {InvertedIndexDescriptor::get_index_file_path_prefix(seg_path)},
            tablet_schema->get_inverted_index_storage_format(), seg.inverted_index_file_info(),
            rowset_meta->tablet_id());
    const bool is_snii =
            idx_file_reader->get_storage_format() == InvertedIndexStorageFormatPB::SNII;
    auto init_status = idx_file_reader->init(config::inverted_index_read_buffer_size, io_ctx);
    if (!init_status.ok()) {
        if (is_snii && (init_status.code() == ErrorCode::NOT_FOUND ||
                        init_status.code() == ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND ||
                        init_status.code() == ErrorCode::INVERTED_INDEX_BYPASS)) {
            return Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>(
                    "SNII scoring requires every collection segment: {}", init_status.msg());
        }
        return init_status;
    }

    // Row ID lists are as large as the segment's hidden or NULL rows, so they are charged to the
    // query's memory.
    DorisVector<uint32_t> hidden_docs;
    if (hidden_rows != nullptr) {
        RETURN_IF_ERROR(collect_hidden_docs(rowset, seg, *tablet_schema, *hidden_rows, io_ctx,
                                            &hidden_docs));
    }

    SegmentCacheHandle segment_handle;
    if (is_snii) {
        segment_v2::snii_doris::DorisSniiFileReader::ScopedIOContext io_context_scope(io_ctx);
        SniiScoringSegmentAccumulator segment_accumulator;
        for (const auto& [ws_field_name, collect_info] : collect_infos) {
            const auto* physical = &collect_info.rowset_index;
            const auto* index = physical->index ? physical->index.get() : collect_info.index_meta;
            bool missing = false;
            bool no_terms = DORIS_TRY(snii_field_has_no_terms(*idx_file_reader, *index, &missing));
            VariantScoringIndex recovered;
            // A present BKD index has no terms and needs no footer lookup.
            if (missing && !collect_info.variant_relative_path.empty()) {
                RETURN_IF_ERROR(recover_variant_index(rowset, seg, collect_info, io_ctx,
                                                      hidden_docs.size(), &segment_handle,
                                                      &recovered));
                if (recovered.index) {
                    physical = &recovered;
                    index = recovered.index.get();
                    no_terms =
                            DORIS_TRY(snii_field_has_no_terms(*idx_file_reader, *index, &missing));
                }
            }
            if (no_terms) {
                continue;
            }
            SniiStatsReader stats_reader;
            RETURN_IF_ERROR(open_snii_stats_reader(*idx_file_reader, index, io_ctx,
                                                   use_searcher_cache, &stats_reader));
            const auto& logical_reader = *stats_reader.reader;
            ::doris::snii::reader::SniiIndexSource source(logical_reader);
            index_query::IndexScoringStats scoring_stats;
            RETURN_IF_ERROR(source.scoring_stats(&scoring_stats));
            if (hidden_rows != nullptr) {
                auto read_null_docs =
                        [&logical_reader](std::shared_ptr<const roaring::Roaring>* out) {
                            return read_snii_null_docs(logical_reader, out);
                        };
                RETURN_IF_ERROR(collection_statistics_detail::exclude_hidden_docs(
                        source,
                        physical->index ? physical->lucene_field : collect_info.lucene_field,
                        hidden_docs, read_null_docs, stats_reader.norm_length_sums,
                        &scoring_stats));
            }
            const uint64_t segment_doc_count = scoring_stats.doc_count;
            RETURN_IF_ERROR(admit_snii_scoring_segment(
                    ws_field_name, segment_doc_count, scoring_stats.token_count,
                    scoring_stats.has_positions, scoring_stats.has_norms, &segment_accumulator,
                    segment_v2::inverted_index::InvertedIndexAnalyzer::should_analyzer(
                            collect_info.index_meta->properties()),
                    segment_v2::IndexReaderHelper::is_normalizer_only(
                            collect_info.index_meta->properties())));

            // The document frequency of a term in this segment, without its hidden rows.
            const auto visible_doc_freq =
                    collection_statistics_detail::cached_visible_doc_freq(source, hidden_docs);
            std::vector<std::string> segment_terms;
            RETURN_IF_ERROR(collection_statistics_detail::segment_scoring_terms(
                    source, collect_info, visible_doc_freq,
                    &segment_accumulator.prefix_expansions[ws_field_name], &segment_terms));
            for (const auto& logical_term_bytes : segment_terms) {
                const auto logical_term =
                        segment_v2::inverted_index::StringHelper::to_wstring(logical_term_bytes);
                uint64_t doc_frequency = 0;
                RETURN_IF_ERROR(visible_doc_freq(logical_term_bytes, &doc_frequency));
                if (doc_frequency > segment_doc_count) {
                    return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>(
                            "SNII term document frequency {} exceeds segment document count {}",
                            doc_frequency, segment_doc_count);
                }
                collection_statistics_detail::add_term_doc_frequency(
                        &segment_accumulator.term_doc_freqs, ws_field_name, logical_term,
                        doc_frequency);
            }
        }

        commit_snii_scoring_segment(std::move(segment_accumulator));
        _counted_hidden_docs = _counted_hidden_docs || !hidden_docs.empty();
        return Status::OK();
    }

    int32_t total_segment_docs = 0;

    for (const auto& [ws_field_name, collect_info] : collect_infos) {
        const auto* physical = &collect_info.rowset_index;
        const auto* index = physical->index ? physical->index.get() : collect_info.index_meta;
        CluceneStatsSearcher stats_searcher;
        RETURN_IF_ERROR(open_clucene_stats_searcher(*idx_file_reader, index, io_ctx,
                                                    use_searcher_cache, &stats_searcher));
        VariantScoringIndex recovered;
        // A null searcher also represents BKD. Consult only the already-open CLucene
        // compound directory before loading the segment on an actual suffix miss.
        if (!stats_searcher.searcher && !collect_info.variant_relative_path.empty() &&
            idx_file_reader->get_storage_format() != InvertedIndexStorageFormatPB::V1) {
            bool exists = false;
            RETURN_IF_ERROR(idx_file_reader->index_file_exist(index, &exists));
            if (!exists) {
                RETURN_IF_ERROR(recover_variant_index(rowset, seg, collect_info, io_ctx,
                                                      hidden_docs.size(), &segment_handle,
                                                      &recovered));
                if (recovered.index) {
                    physical = &recovered;
                    index = recovered.index.get();
                    RETURN_IF_ERROR(open_clucene_stats_searcher(
                            *idx_file_reader, index, io_ctx, use_searcher_cache, &stats_searcher));
                }
            }
        }
        if (stats_searcher.searcher == nullptr) {
            continue; // This field has no terms in this segment; collect the other fields.
        }
        const auto& field = physical->index ? physical->lucene_field : collect_info.lucene_field;
        lucene::index::IndexReader* index_reader = stats_searcher.searcher->getReader();
        auto source = segment_v2::clucene_index_source(segment_v2::non_owning_reader(index_reader),
                                                       field, io_ctx);
        index_query::IndexScoringStats scoring_stats;
        RETURN_IF_ERROR(source->scoring_stats(&scoring_stats));
        if (hidden_rows != nullptr) {
            segment_v2::InvertedIndexQueryCacheHandle null_bitmap_cache_handle;
            auto read_null_docs = [&](std::shared_ptr<const roaring::Roaring>* out) {
                RETURN_IF_ERROR(segment_v2::read_clucene_null_bitmap(
                        *idx_file_reader, *index, io_ctx, &null_bitmap_cache_handle));
                *out = null_bitmap_cache_handle.get_bitmap();
                return Status::OK();
            };
            // The statistics keep no norms, so the norm length sums of a segment are summed once
            // and kept with the searcher.
            RETURN_IF_ERROR(collection_statistics_detail::exclude_hidden_docs(
                    *source, field, hidden_docs, read_null_docs, stats_searcher.norm_length_sums,
                    &scoring_stats));
        }
        total_segment_docs =
                std::max(total_segment_docs, static_cast<int32_t>(scoring_stats.doc_count));
        // BM25 on an analyzed index needs the record length of every row, and CLucene keeps
        // them, together with the field's token count, in the norms. A segment written without
        // norms would feed a zero avgdl, or rank its rows as zero-length documents next to the
        // segments that have norms, so refuse to score the collection, as SNII does.
        // Keywords and lowercase-only normalizers instead use unit document length.
        if (!scoring_stats.has_norms &&
            !segment_v2::IndexReaderHelper::is_normalizer_only(
                    collect_info.index_meta->properties()) &&
            segment_v2::inverted_index::InvertedIndexAnalyzer::should_analyzer(
                    collect_info.index_meta->properties())) {
            return Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>(
                    "BM25 scoring requires norms, but segment {} was written without norms for "
                    "field {}. Norms are left out when the index sets \"norms\" = \"false\" or, "
                    "for a variant path without an explicit norms property, when "
                    "inverted_index_skip_norms_for_variant is on",
                    seg_path, segment_v2::inverted_index::StringHelper::to_string(ws_field_name));
        }
        _total_num_tokens[ws_field_name] +=
                scoring_stats.has_norms ? scoring_stats.token_count : scoring_stats.doc_count;

        // The document frequency of a term in this segment, without its hidden rows.
        const auto visible_doc_freq =
                collection_statistics_detail::cached_visible_doc_freq(*source, hidden_docs);
        std::vector<std::string> segment_terms;
        RETURN_IF_ERROR(collection_statistics_detail::segment_scoring_terms(
                *source, collect_info, visible_doc_freq, &_prefix_expansions[ws_field_name],
                &segment_terms));
        for (const auto& logical_term_bytes : segment_terms) {
            const auto logical_term =
                    segment_v2::inverted_index::StringHelper::to_wstring(logical_term_bytes);
            uint64_t doc_frequency = 0;
            RETURN_IF_ERROR(visible_doc_freq(logical_term_bytes, &doc_frequency));
            collection_statistics_detail::add_term_doc_frequency(&_term_doc_freqs, ws_field_name,
                                                                 logical_term, doc_frequency);
        }
    }

    _total_num_docs += static_cast<uint64_t>(total_segment_docs);
    _counted_hidden_docs = _counted_hidden_docs || !hidden_docs.empty();
    _avg_dl_by_col.clear();
    _idf_by_col_term.clear();

    return Status::OK();
}

Status CollectionStatistics::admit_snii_scoring_segment(
        const std::wstring& field_name, uint64_t index_doc_count, uint64_t sum_total_term_freq,
        bool has_positions, bool has_norms, SniiScoringSegmentAccumulator* segment_accumulator,
        bool is_analyzed, bool single_term_normalizer) {
    DORIS_CHECK(segment_accumulator != nullptr);
    auto segment_stats = collection_statistics_detail::resolve_snii_scoring_segment(
            index_doc_count, sum_total_term_freq, has_positions, has_norms, is_analyzed,
            single_term_normalizer);
    if (!segment_stats.has_value()) {
        clear();
        return segment_stats.error();
    }
    if (!segment_accumulator->token_counts.empty() &&
        segment_accumulator->doc_count != segment_stats->doc_count) {
        clear();
        return Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>(
                "SNII scoring fields in one segment have different document counts: {} and {}",
                segment_accumulator->doc_count, segment_stats->doc_count);
    }
    segment_accumulator->doc_count = segment_stats->doc_count;
    segment_accumulator->token_counts[field_name] += segment_stats->token_count;
    return Status::OK();
}

void CollectionStatistics::commit_snii_scoring_segment(
        SniiScoringSegmentAccumulator&& segment_accumulator) {
    for (const auto& [field_name, token_count] : segment_accumulator.token_counts) {
        _total_num_tokens[field_name] += token_count;
    }
    for (const auto& [field_name, term_doc_freqs] : segment_accumulator.term_doc_freqs) {
        for (const auto& [term, doc_freq] : term_doc_freqs) {
            _term_doc_freqs[field_name][term] += doc_freq;
        }
    }
    for (const auto& [field_name, prefixes] : segment_accumulator.prefix_expansions) {
        for (const auto& [prefix, expansion] : prefixes) {
            auto& merged = _prefix_expansions[field_name]
                                   .try_emplace(prefix, expansion.limit())
                                   .first->second;
            for (const auto& term : expansion.terms()) {
                merged.insert(term);
            }
        }
    }
    _total_num_docs += segment_accumulator.doc_count;
    _avg_dl_by_col.clear();
    _idf_by_col_term.clear();
}

void CollectionStatistics::clear() {
    _total_num_docs = 0;
    _counted_hidden_docs = false;
    _total_num_tokens.clear();
    _term_doc_freqs.clear();
    _prefix_expansions.clear();
    _avg_dl_by_col.clear();
    _idf_by_col_term.clear();
}

void CollectionStatistics::copy_collected_from(const CollectionStatistics& other) {
    _total_num_docs = other._total_num_docs;
    _counted_hidden_docs = other._counted_hidden_docs;
    _total_num_tokens = other._total_num_tokens;
    _term_doc_freqs = other._term_doc_freqs;
    _prefix_expansions = other._prefix_expansions;
    _avg_dl_by_col.clear();
    _idf_by_col_term.clear();
}

Status TabletCollectionStatistics::copy_to(RuntimeState* state,
                                           const TabletSchemaSPtr& tablet_schema,
                                           const VExprContextSPtrs& common_expr_ctxs_push_down,
                                           io::IOContext* io_ctx, const MowHiddenRows* hidden_rows,
                                           CollectionStatistics* statistics) {
    DORIS_CHECK(statistics != nullptr);
    std::lock_guard lock(_mutex);
    if (!_collected) {
        // Every scanner of the tablet reads with the same delete bitmap and version.
        _status = _statistics.collect_full_collection(
                state, _rowsets, tablet_schema, common_expr_ctxs_push_down, io_ctx, hidden_rows);
        _collected = true;
        // Do not hold the rowsets any longer than needed.
        _rowsets.clear();
    }
    RETURN_IF_ERROR(_status);
    statistics->copy_collected_from(_statistics);
    return Status::OK();
}

uint64_t CollectionStatistics::get_term_doc_freq_by_col(const std::wstring& lucene_col_name,
                                                        const std::wstring& term) {
    const auto field = _term_doc_freqs.find(lucene_col_name);
    if (field == _term_doc_freqs.end()) {
        throw Exception(ErrorCode::INVERTED_INDEX_CLUCENE_ERROR,
                        "Index statistics collection failed: Not such column {}",
                        segment_v2::inverted_index::StringHelper::to_string(lucene_col_name));
    }

    const auto term_frequency = field->second.find(term);
    if (term_frequency == field->second.end()) {
        throw Exception(ErrorCode::INVERTED_INDEX_CLUCENE_ERROR,
                        "Index statistics collection failed: Not such term {}",
                        segment_v2::inverted_index::StringHelper::to_string(term));
    }

    return term_frequency->second;
}

uint64_t CollectionStatistics::get_total_term_cnt_by_col(const std::wstring& lucene_col_name) {
    const auto token_count = _total_num_tokens.find(lucene_col_name);
    if (token_count == _total_num_tokens.end()) {
        throw Exception(ErrorCode::INVERTED_INDEX_CLUCENE_ERROR,
                        "Index statistics collection failed: Not such column {}",
                        segment_v2::inverted_index::StringHelper::to_string(lucene_col_name));
    }

    return token_count->second;
}

uint64_t CollectionStatistics::get_doc_num() const {
    // A tablet whose rows are all hidden has no document a query can match, so its statistics
    // are empty rather than missing.
    if (_total_num_docs == 0 && !_counted_hidden_docs) {
        throw Exception(
                ErrorCode::INVERTED_INDEX_CLUCENE_ERROR,
                "Index statistics collection failed: No data available for SimilarityCollector");
    }

    return _total_num_docs;
}

float CollectionStatistics::get_or_calculate_avg_dl(const std::wstring& lucene_col_name) {
    auto iter = _avg_dl_by_col.find(lucene_col_name);
    if (iter != _avg_dl_by_col.end()) {
        return iter->second;
    }

    const uint64_t total_term_cnt = get_total_term_cnt_by_col(lucene_col_name);
    const uint64_t total_doc_cnt = get_doc_num();
    float avg_dl = total_doc_cnt > 0 ? float((double)total_term_cnt / (double)total_doc_cnt) : 1.0F;
    _avg_dl_by_col[lucene_col_name] = avg_dl;
    return avg_dl;
}

std::vector<std::wstring> CollectionStatistics::get_prefix_expansions(
        const std::wstring& lucene_col_name, const std::wstring& prefix) {
    const auto field = _prefix_expansions.find(lucene_col_name);
    if (field == _prefix_expansions.end()) {
        return {};
    }
    const auto expansions = field->second.find(prefix);
    if (expansions == field->second.end()) {
        return {};
    }
    // Only terms that a returned row holds were expanded to (segment_scoring_terms), so each has
    // a document frequency.
    const auto& terms = expansions->second.terms();
    return std::vector<std::wstring>(terms.begin(), terms.end());
}

float CollectionStatistics::get_or_calculate_idf(const std::wstring& lucene_col_name,
                                                 const std::wstring& term) {
    auto iter = _idf_by_col_term.find(lucene_col_name);
    if (iter != _idf_by_col_term.end()) {
        auto term_iter = iter->second.find(term);
        if (term_iter != iter->second.end()) {
            return term_iter->second;
        }
    }

    const uint64_t doc_num = get_doc_num();
    const uint64_t doc_freq = get_term_doc_freq_by_col(lucene_col_name, term);
    auto idf = (float)std::log(1 + ((double)doc_num - (double)doc_freq + 0.5) /
                                           ((double)doc_freq + 0.5));
    _idf_by_col_term[lucene_col_name][term] = idf;
    return idf;
}

} // namespace doris
