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

#include "format_v2/parquet/parquet_profile.h"

#include "format_v2/parquet/parquet_statistics.h"
#include "runtime/file_scan_profile.h"

namespace doris::format::parquet {

const ParquetProfile& ParquetProfileCache::get() {
    std::call_once(_initialized, [this] { _counters.init(_profile); });
    return _counters;
}

ParquetProfileCache* ParquetProfileCache::get_child_cache(RuntimeProfile* child_profile) {
    std::lock_guard lock(_children_mutex);
    auto& cache = _children[child_profile];
    if (cache == nullptr) {
        cache = std::make_unique<ParquetProfileCache>(child_profile);
    }
    return cache.get();
}

namespace {

std::shared_ptr<RuntimeProfile::Counter> add_persistent_counter(RuntimeProfile* profile,
                                                                const std::string& name,
                                                                TUnit::type type,
                                                                const std::string& parent) {
    // A shredded Variant may be materialized after its scanner profile is destroyed. Keep the
    // counter storage alive with the column state instead of retaining a dangling profile pointer.
    return profile->add_shared_counter(name, type, parent, 1);
}

} // namespace

void ParquetProfile::init(RuntimeProfile* profile) {
    if (profile == nullptr) {
        return;
    }

    file_scan_profile::ensure_hierarchy(profile);
    static const char* parquet_profile = "ParquetReader";
    total_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, parquet_profile, file_scan_profile::FILE_READER, 1);
    refresh_scan_request_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "RefreshScanRequestTime", parquet_profile, 1);

    // Row-group counters are part of the long-standing ParquetReader profile contract. Keep them
    // below the format node so profile parsers and operators can attribute pruning to Parquet.
    filtered_row_groups = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "RowGroupsFiltered", TUnit::UNIT,
                                                       parquet_profile, 1);
    filtered_row_groups_by_min_max = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "RowGroupsFilteredByMinMax", TUnit::UNIT, parquet_profile, 1);
    filtered_row_groups_by_dictionary = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "RowGroupsFilteredByDictionary", TUnit::UNIT, parquet_profile, 1);
    filtered_row_groups_by_bloom_filter = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "RowGroupsFilteredByBloomFilter", TUnit::UNIT, parquet_profile, 1);
    filtered_row_groups_by_page_index = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "RowGroupsFilteredByPageIndex", TUnit::UNIT, parquet_profile, 1);
    to_read_row_groups = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "RowGroupsReadNum", TUnit::UNIT,
                                                      parquet_profile, 1);
    total_row_groups = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "RowGroupsTotalNum", TUnit::UNIT,
                                                    parquet_profile, 1);
    selected_row_ranges = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "SelectedRowRanges", TUnit::UNIT,
                                                       parquet_profile, 1);
    filtered_group_rows = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "FilteredRowsByGroup", TUnit::UNIT,
                                                       parquet_profile, 1);
    filtered_page_rows = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "FilteredRowsByPage", TUnit::UNIT,
                                                      parquet_profile, 1);
    variant_leaf_projections = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "VariantLeafProjections",
                                                            TUnit::UNIT, parquet_profile, 1);
    variant_leaf_projection_row_group_columns = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "VariantLeafProjectionRowGroupColumns", TUnit::UNIT, parquet_profile, 1);
    variant_residual_projection_row_group_columns = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "VariantResidualProjectionRowGroupColumns", TUnit::UNIT, parquet_profile, 1);
    variant_full_projection_row_group_columns = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "VariantFullProjectionRowGroupColumns", TUnit::UNIT, parquet_profile, 1);
    pages_skipped_by_data_page_filter = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "PagesSkippedByDataPageFilter", TUnit::UNIT, parquet_profile, 1);
    data_page_filter_skip_bytes = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DataPageFilterSkipBytes",
                                                               TUnit::BYTES, parquet_profile, 1);
    selected_rows =
            ADD_CHILD_COUNTER_WITH_LEVEL(profile, "SelectedRows", TUnit::UNIT, parquet_profile, 1);
    // Keep every Parquet scan metric below the format node: profile consumers extract that
    // subtree and otherwise silently lose this counter even though filtering happened.
    rows_filtered_by_conjunct = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "RowsFilteredByConjunct",
                                                             TUnit::UNIT, parquet_profile, 1);
    total_batches =
            ADD_CHILD_COUNTER_WITH_LEVEL(profile, "TotalBatches", TUnit::UNIT, parquet_profile, 1);
    dense_batches =
            ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DenseBatches", TUnit::UNIT, parquet_profile, 1);
    selected_batches = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "SelectedBatches", TUnit::UNIT,
                                                    parquet_profile, 1);
    empty_selection_batches = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "EmptySelectionBatches",
                                                           TUnit::UNIT, parquet_profile, 1);
    range_gap_skipped_rows = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "RangeGapSkippedRows",
                                                          TUnit::UNIT, parquet_profile, 1);
    reader_read_rows = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "ReaderReadRows", TUnit::UNIT,
                                                    parquet_profile, 1);
    reader_skip_rows = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "ReaderSkipRows", TUnit::UNIT,
                                                    parquet_profile, 1);
    reader_select_rows = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "ReaderSelectRows", TUnit::UNIT,
                                                      parquet_profile, 1);
    level_only_read_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "LevelOnlyReadTime", parquet_profile, 1);
    level_only_skip_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "LevelOnlySkipTime", parquet_profile, 1);
    materialization_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "MaterializationTime", parquet_profile, 1);
    decoded_cache_requests = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DecodedColumnCacheRequests",
                                                          TUnit::UNIT, parquet_profile, 1);
    decoded_cache_hits = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DecodedColumnCacheHits",
                                                      TUnit::UNIT, parquet_profile, 1);
    decoded_cache_misses = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DecodedColumnCacheMisses",
                                                        TUnit::UNIT, parquet_profile, 1);
    decoded_cache_writes = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DecodedColumnCacheWrites",
                                                        TUnit::UNIT, parquet_profile, 1);
    decoded_cache_read_bytes = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DecodedColumnCacheReadBytes",
                                                            TUnit::BYTES, parquet_profile, 1);
    decoded_cache_bypasses = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DecodedColumnCacheBypasses",
                                                          TUnit::UNIT, parquet_profile, 1);
    decoded_cache_read_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "DecodedColumnCacheReadTime", parquet_profile, 1);
    decoded_cache_fill_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "DecodedColumnCacheFillTime", parquet_profile, 1);
    auto variant = std::make_shared<ParquetVariantProfile>();
    variant->variant_reconstruction_time = add_persistent_counter(
            profile, "VariantReconstructionTime", TUnit::TIME_NS, parquet_profile);
    variant->variant_reconstructed_rows = add_persistent_counter(
            profile, "VariantReconstructedRows", TUnit::UNIT, parquet_profile);
    variant->variant_unshredded_direct_import_time = add_persistent_counter(
            profile, "VariantUnshreddedDirectImportTime", TUnit::TIME_NS, parquet_profile);
    variant->variant_unshredded_direct_import_rows = add_persistent_counter(
            profile, "VariantUnshreddedDirectImportRows", TUnit::UNIT, parquet_profile);
    variant->variant_unshredded_direct_import_bytes = add_persistent_counter(
            profile, "VariantUnshreddedDirectImportBytes", TUnit::BYTES, parquet_profile);
    variant->variant_unshredded_direct_seek_time = add_persistent_counter(
            profile, "VariantUnshreddedDirectSeekTime", TUnit::TIME_NS, parquet_profile);
    variant->variant_unshredded_direct_seek_rows = add_persistent_counter(
            profile, "VariantUnshreddedDirectSeekRows", TUnit::UNIT, parquet_profile);
    variant->variant_unshredded_direct_seek_bytes = add_persistent_counter(
            profile, "VariantUnshreddedDirectSeekBytes", TUnit::BYTES, parquet_profile);
    variant->variant_unshredded_prefix_reuse_rows = add_persistent_counter(
            profile, "VariantUnshreddedPrefixReuseRows", TUnit::UNIT, parquet_profile);
    variant->variant_direct_subtree_rows = add_persistent_counter(
            profile, "VariantDirectSubtreeRows", TUnit::UNIT, parquet_profile);
    variant->variant_direct_leaf_rows =
            add_persistent_counter(profile, "VariantDirectLeafRows", TUnit::UNIT, parquet_profile);
    variant->variant_direct_leaf_path_misses = add_persistent_counter(
            profile, "VariantDirectLeafPathMisses", TUnit::UNIT, parquet_profile);
    variant->variant_direct_leaf_residual_fallbacks = add_persistent_counter(
            profile, "VariantDirectLeafResidualFallbacks", TUnit::UNIT, parquet_profile);
    variant->variant_direct_leaf_residual_merged_rows = add_persistent_counter(
            profile, "VariantDirectLeafResidualMergedRows", TUnit::UNIT, parquet_profile);
    variant->variant_residual_seek_rows = add_persistent_counter(profile, "VariantResidualSeekRows",
                                                                 TUnit::UNIT, parquet_profile);
    variant->variant_direct_leaf_unsupported_fallbacks = add_persistent_counter(
            profile, "VariantDirectLeafUnsupportedFallbacks", TUnit::UNIT, parquet_profile);
    variant_counters = std::move(variant);
    hybrid_selection_batches = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "HybridSelectionBatches",
                                                            TUnit::UNIT, parquet_profile, 1);
    hybrid_selection_ranges = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "HybridSelectionRanges",
                                                           TUnit::UNIT, parquet_profile, 1);
    hybrid_selection_null_fallback_batches = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "HybridSelectionNullFallbackBatches", TUnit::UNIT, parquet_profile, 1);
    native_read_calls = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "NativeReadCalls", TUnit::UNIT,
                                                     parquet_profile, 1);
    native_page_fragments = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "NativePageFragments",
                                                         TUnit::UNIT, parquet_profile, 1);
    page_crossing_batches = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "PageCrossingBatches",
                                                         TUnit::UNIT, parquet_profile, 1);
    nested_batches =
            ADD_CHILD_COUNTER_WITH_LEVEL(profile, "NestedBatches", TUnit::UNIT, parquet_profile, 1);
    lazy_read_filtered_rows = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "FilteredRowsByLazyRead",
                                                           TUnit::UNIT, parquet_profile, 1);
    // Format-specific counters stay below ParquetReader so subtree consumers cannot silently
    // attribute them to a different file format initialized on the same RuntimeProfile.
    filtered_bytes = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "FilteredBytes", TUnit::BYTES,
                                                  parquet_profile, 1);
    raw_rows_read =
            ADD_CHILD_COUNTER_WITH_LEVEL(profile, "RawRowsRead", TUnit::UNIT, parquet_profile, 1);
    column_read_time = ADD_CHILD_TIMER_WITH_LEVEL(profile, "ColumnReadTime", parquet_profile, 1);
    parse_meta_time = ADD_CHILD_TIMER_WITH_LEVEL(profile, "ParseMetaTime", parquet_profile, 1);
    parse_footer_time = ADD_CHILD_TIMER_WITH_LEVEL(profile, "ParseFooterTime", parquet_profile, 1);
    file_reader_create_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "FileReaderCreateTime", parquet_profile, 1);
    open_file_num =
            ADD_CHILD_COUNTER_WITH_LEVEL(profile, "FileNum", TUnit::UNIT, parquet_profile, 1);
    page_index_read_calls = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "PageIndexReadCalls", TUnit::UNIT,
                                                         parquet_profile, 1);
    page_index_filter_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "PageIndexFilterTime", parquet_profile, 1);
    read_page_index_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "PageIndexReadTime", parquet_profile, 1);
    parse_page_index_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "PageIndexParseTime", parquet_profile, 1);
    expr_zonemap_unusable = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "ExprZoneMapUnusableEvals",
                                                         TUnit::UNIT, parquet_profile, 1);
    in_zonemap_point_check = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "InZoneMapPointCheckCount",
                                                          TUnit::UNIT, parquet_profile, 1);
    in_zonemap_range_only = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "InZoneMapRangeOnlyCount",
                                                         TUnit::UNIT, parquet_profile, 1);
    row_group_filter_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "RowGroupFilterTime", parquet_profile, 1);
    file_footer_read_calls = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "FileFooterReadCalls",
                                                          TUnit::UNIT, parquet_profile, 1);
    file_footer_hit_cache = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "FileFooterHitCache", TUnit::UNIT,
                                                         parquet_profile, 1);
    decompress_time = ADD_CHILD_TIMER_WITH_LEVEL(profile, "DecompressTime", parquet_profile, 1);
    decompress_cnt = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DecompressCount", TUnit::UNIT,
                                                  parquet_profile, 1);
    page_read_counter =
            ADD_CHILD_COUNTER_WITH_LEVEL(profile, "PageReadCount", TUnit::UNIT, parquet_profile, 1);
    page_cache_write_counter = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "PageCacheWriteCount",
                                                            TUnit::UNIT, parquet_profile, 1);
    page_cache_compressed_write_counter = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "PageCacheCompressedWriteCount", TUnit::UNIT, parquet_profile, 1);
    page_cache_decompressed_write_counter = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "PageCacheDecompressedWriteCount", TUnit::UNIT, parquet_profile, 1);
    page_cache_hit_counter = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "PageCacheHitCount", TUnit::UNIT,
                                                          parquet_profile, 1);
    page_cache_missing_counter = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "PageCacheMissingCount",
                                                              TUnit::UNIT, parquet_profile, 1);
    page_cache_compressed_hit_counter = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "PageCacheCompressedHitCount", TUnit::UNIT, parquet_profile, 1);
    page_cache_decompressed_hit_counter = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "PageCacheDecompressedHitCount", TUnit::UNIT, parquet_profile, 1);
    decode_header_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "PageHeaderDecodeTime", parquet_profile, 1);
    read_page_header_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "PageHeaderReadTime", parquet_profile, 1);
    decode_value_time = ADD_CHILD_TIMER_WITH_LEVEL(profile, "DecodeValueTime", parquet_profile, 1);
    decode_dict_time = ADD_CHILD_TIMER_WITH_LEVEL(profile, "DecodeDictTime", parquet_profile, 1);
    decode_level_time = ADD_CHILD_TIMER_WITH_LEVEL(profile, "DecodeLevelTime", parquet_profile, 1);
    decode_null_map_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "DecodeNullMapTime", parquet_profile, 1);
    skip_page_header_num = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "SkipPageHeaderNum", TUnit::UNIT,
                                                        parquet_profile, 1);
    parse_page_header_num = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "ParsePageHeaderNum", TUnit::UNIT,
                                                         parquet_profile, 1);
    predicate_filter_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "PredicateFilterTime", parquet_profile, 1);
    predicate_compaction_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "PredicateCompactionTime", parquet_profile, 1);
    predicate_compaction_bytes = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "PredicateCompactionBytes",
                                                              TUnit::BYTES, parquet_profile, 1);
    predicate_compaction_count = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "PredicateCompactionCount",
                                                              TUnit::UNIT, parquet_profile, 1);
    predicate_alignment_columns = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "PredicateAlignmentColumns",
                                                               TUnit::UNIT, parquet_profile, 1);
    fixed_width_predicate_direct_batches = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "FixedWidthPredicateDirectBatches", TUnit::UNIT, parquet_profile, 1);
    fixed_width_predicate_direct_rows = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "FixedWidthPredicateDirectRows", TUnit::UNIT, parquet_profile, 1);
    raw_value_predicate_direct_batches = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "RawValuePredicateDirectBatches", TUnit::UNIT, parquet_profile, 1);
    raw_value_predicate_direct_rows = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "RawValuePredicateDirectRows", TUnit::UNIT, parquet_profile, 1);
    typed_runtime_filter_direct_batches = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "TypedRuntimeFilterDirectBatches", TUnit::UNIT, parquet_profile, 1);
    typed_runtime_filter_direct_rows = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "TypedRuntimeFilterDirectRows", TUnit::UNIT, parquet_profile, 1);
    dictionary_predicate_direct_batches = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "DictionaryPredicateDirectBatches", TUnit::UNIT, parquet_profile, 1);
    dictionary_predicate_direct_rows = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "DictionaryPredicateDirectRows", TUnit::UNIT, parquet_profile, 1);
    dictionary_predicate_projected_rows = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "DictionaryPredicateProjectedRows", TUnit::UNIT, parquet_profile, 1);
    dictionary_predicate_fused_projected_rows = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "DictionaryPredicateFusedProjectedRows", TUnit::UNIT, parquet_profile, 1);
    dict_filter_rewrite_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "DictFilterRewriteTime", parquet_profile, 1);
    dict_filter_expr_rewrite_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "DictFilterExprRewriteTime", parquet_profile, 1);
    dict_filter_read_dict_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "DictFilterReadDictTime", parquet_profile, 1);
    dict_filter_build_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "DictFilterBuildTime", parquet_profile, 1);
    dict_filter_candidate_columns = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "DictFilterCandidateColumns", TUnit::UNIT, parquet_profile, 1);
    dict_filter_columns = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DictFilterColumns", TUnit::UNIT,
                                                       parquet_profile, 1);
    dict_filter_typed_compare_columns = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "DictFilterTypedCompareColumns", TUnit::UNIT, parquet_profile, 1);
    dict_filter_string_compare_columns = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "DictFilterStringCompareColumns", TUnit::UNIT, parquet_profile, 1);
    dict_filter_vectorized_runtime_filter_columns = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "DictFilterVectorizedRuntimeFilterColumns", TUnit::UNIT, parquet_profile, 1);
    dict_filter_unsupported_columns = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "DictFilterUnsupportedColumns", TUnit::UNIT, parquet_profile, 1);
    dict_filter_read_failures = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "DictFilterReadFailures",
                                                             TUnit::UNIT, parquet_profile, 1);
    rows_filtered_by_dict_filter = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "RowsFilteredByDictFilter",
                                                                TUnit::UNIT, parquet_profile, 1);
    bloom_filter_probe_attempts = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "BloomFilterProbeAttempts",
                                                               TUnit::UNIT, parquet_profile, 1);
    bloom_filter_probe_successes = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "BloomFilterProbeSuccesses", TUnit::UNIT, parquet_profile, 1);
    bloom_filter_conservative_fallbacks = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "BloomFilterConservativeFallbacks", TUnit::UNIT, parquet_profile, 1);
    bloom_filter_corrupt_rejections = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "BloomFilterCorruptRejections", TUnit::UNIT, parquet_profile, 1);
    bloom_filter_read_time =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, "BloomFilterReadTime", parquet_profile, 1);
}

void ParquetProfile::update_pruning_stats(const ParquetPruningStats& pruning_stats) const {
    COUNTER_UPDATE(filtered_row_groups,
                   pruning_stats.total_row_groups - pruning_stats.selected_row_groups);
    COUNTER_UPDATE(filtered_row_groups_by_min_max, pruning_stats.filtered_row_groups_by_statistics);
    COUNTER_UPDATE(filtered_row_groups_by_dictionary,
                   pruning_stats.filtered_row_groups_by_dictionary);
    COUNTER_UPDATE(filtered_row_groups_by_bloom_filter,
                   pruning_stats.filtered_row_groups_by_bloom_filter);
    COUNTER_UPDATE(filtered_row_groups_by_page_index,
                   pruning_stats.filtered_row_groups_by_page_index);
    COUNTER_UPDATE(to_read_row_groups, pruning_stats.selected_row_groups);
    COUNTER_UPDATE(total_row_groups, pruning_stats.total_row_groups);
    COUNTER_UPDATE(selected_row_ranges, pruning_stats.selected_row_ranges);
    COUNTER_UPDATE(filtered_group_rows, pruning_stats.filtered_group_rows);
    COUNTER_UPDATE(filtered_bytes, pruning_stats.filtered_bytes);
    COUNTER_UPDATE(filtered_page_rows, pruning_stats.filtered_page_rows);
    COUNTER_UPDATE(page_index_read_calls, pruning_stats.page_index_read_calls);
    COUNTER_UPDATE(bloom_filter_probe_attempts, pruning_stats.bloom_filter_probe_attempts);
    COUNTER_UPDATE(bloom_filter_probe_successes, pruning_stats.bloom_filter_probe_successes);
    COUNTER_UPDATE(bloom_filter_conservative_fallbacks,
                   pruning_stats.bloom_filter_conservative_fallbacks);
    COUNTER_UPDATE(bloom_filter_corrupt_rejections, pruning_stats.bloom_filter_corrupt_rejections);
    COUNTER_UPDATE(bloom_filter_read_time, pruning_stats.bloom_filter_read_time);
    COUNTER_UPDATE(row_group_filter_time, pruning_stats.row_group_filter_time);
    COUNTER_UPDATE(page_index_filter_time, pruning_stats.page_index_filter_time);
    COUNTER_UPDATE(read_page_index_time, pruning_stats.read_page_index_time);
    COUNTER_UPDATE(parse_page_index_time, pruning_stats.parse_page_index_time);
    COUNTER_UPDATE(expr_zonemap_unusable, pruning_stats.expr_zonemap_unusable_evals);
    COUNTER_UPDATE(in_zonemap_point_check, pruning_stats.in_zonemap_point_check_count);
    COUNTER_UPDATE(in_zonemap_range_only, pruning_stats.in_zonemap_range_only_count);
}

void ParquetProfile::update_deferred_pruning_stats(const ParquetPruningStats& pruning_stats,
                                                   bool selected) const {
    const int64_t filtered = selected ? 0 : 1;
    COUNTER_UPDATE(filtered_row_groups, filtered);
    COUNTER_UPDATE(filtered_row_groups_by_min_max, pruning_stats.filtered_row_groups_by_statistics);
    COUNTER_UPDATE(filtered_row_groups_by_dictionary,
                   pruning_stats.filtered_row_groups_by_dictionary);
    COUNTER_UPDATE(filtered_row_groups_by_bloom_filter,
                   pruning_stats.filtered_row_groups_by_bloom_filter);
    COUNTER_UPDATE(filtered_row_groups_by_page_index,
                   pruning_stats.filtered_row_groups_by_page_index);
    // Initial footer planning counts every surviving candidate as readable. Lazy probes correct
    // that estimate only when a later dictionary, Bloom, or page-index check removes the group.
    COUNTER_UPDATE(to_read_row_groups, -filtered);
    COUNTER_UPDATE(selected_row_ranges, pruning_stats.selected_row_ranges);
    COUNTER_UPDATE(filtered_group_rows, pruning_stats.filtered_group_rows);
    COUNTER_UPDATE(filtered_bytes, pruning_stats.filtered_bytes);
    COUNTER_UPDATE(filtered_page_rows, pruning_stats.filtered_page_rows);
    COUNTER_UPDATE(page_index_read_calls, pruning_stats.page_index_read_calls);
    COUNTER_UPDATE(bloom_filter_probe_attempts, pruning_stats.bloom_filter_probe_attempts);
    COUNTER_UPDATE(bloom_filter_probe_successes, pruning_stats.bloom_filter_probe_successes);
    COUNTER_UPDATE(bloom_filter_conservative_fallbacks,
                   pruning_stats.bloom_filter_conservative_fallbacks);
    COUNTER_UPDATE(bloom_filter_corrupt_rejections, pruning_stats.bloom_filter_corrupt_rejections);
    COUNTER_UPDATE(bloom_filter_read_time, pruning_stats.bloom_filter_read_time);
    COUNTER_UPDATE(row_group_filter_time, pruning_stats.row_group_filter_time);
    COUNTER_UPDATE(page_index_filter_time, pruning_stats.page_index_filter_time);
    COUNTER_UPDATE(read_page_index_time, pruning_stats.read_page_index_time);
    COUNTER_UPDATE(parse_page_index_time, pruning_stats.parse_page_index_time);
    COUNTER_UPDATE(expr_zonemap_unusable, pruning_stats.expr_zonemap_unusable_evals);
    COUNTER_UPDATE(in_zonemap_point_check, pruning_stats.in_zonemap_point_check_count);
    COUNTER_UPDATE(in_zonemap_range_only, pruning_stats.in_zonemap_range_only_count);
}

ParquetPageSkipProfile ParquetProfile::page_skip_profile() const {
    return {
            .skipped_pages = pages_skipped_by_data_page_filter,
            .skipped_bytes = data_page_filter_skip_bytes,
    };
}

ParquetColumnReaderProfile ParquetProfile::column_reader_profile() const {
    return {
            .reader_read_rows = reader_read_rows,
            .reader_skip_rows = reader_skip_rows,
            .reader_select_rows = reader_select_rows,
            .level_only_read_time = level_only_read_time,
            .level_only_skip_time = level_only_skip_time,
            .materialization_time = materialization_time,
            .decoded_cache_requests = decoded_cache_requests,
            .decoded_cache_hits = decoded_cache_hits,
            .decoded_cache_misses = decoded_cache_misses,
            .decoded_cache_writes = decoded_cache_writes,
            .decoded_cache_read_bytes = decoded_cache_read_bytes,
            .decoded_cache_read_time = decoded_cache_read_time,
            .decoded_cache_fill_time = decoded_cache_fill_time,
            .decoded_cache_bypasses = decoded_cache_bypasses,

            .variant_counters = variant_counters,
            .hybrid_selection_batches = hybrid_selection_batches,
            .hybrid_selection_ranges = hybrid_selection_ranges,
            .hybrid_selection_null_fallback_batches = hybrid_selection_null_fallback_batches,
            .dictionary_predicate_fused_projected_rows = dictionary_predicate_fused_projected_rows,
            .decompress_time = decompress_time,
            .decompress_count = decompress_cnt,
            .decode_header_time = decode_header_time,
            .decode_value_time = decode_value_time,
            .decode_dictionary_time = decode_dict_time,
            .decode_level_time = decode_level_time,
            .decode_null_map_time = decode_null_map_time,
            .page_index_read_calls = page_index_read_calls,
            .skip_page_header_count = skip_page_header_num,
            .parse_page_header_count = parse_page_header_num,
            .read_page_header_time = read_page_header_time,
            .page_read_count = page_read_counter,
            .page_cache_write_count = page_cache_write_counter,
            .page_cache_compressed_write_count = page_cache_compressed_write_counter,
            .page_cache_decompressed_write_count = page_cache_decompressed_write_counter,
            .page_cache_hit_count = page_cache_hit_counter,
            .page_cache_miss_count = page_cache_missing_counter,
            .page_cache_compressed_hit_count = page_cache_compressed_hit_counter,
            .page_cache_decompressed_hit_count = page_cache_decompressed_hit_counter,
            .native_read_calls = native_read_calls,
            .native_page_fragments = native_page_fragments,
            .page_crossing_batches = page_crossing_batches,
            .nested_batches = nested_batches,
    };
}

ParquetScanProfile ParquetProfile::scan_profile() const {
    return {
            .raw_rows_read = raw_rows_read,
            .selected_rows = selected_rows,
            .rows_filtered_by_conjunct = rows_filtered_by_conjunct,
            .lazy_read_filtered_rows = lazy_read_filtered_rows,
            .total_batches = total_batches,
            .dense_batches = dense_batches,
            .selected_batches = selected_batches,
            .empty_selection_batches = empty_selection_batches,
            .range_gap_skipped_rows = range_gap_skipped_rows,
            .column_read_time = column_read_time,
            .predicate_filter_time = predicate_filter_time,
            .predicate_compaction_time = predicate_compaction_time,
            .predicate_compaction_bytes = predicate_compaction_bytes,
            .predicate_compaction_count = predicate_compaction_count,
            .predicate_alignment_columns = predicate_alignment_columns,
            .fixed_width_predicate_direct_batches = fixed_width_predicate_direct_batches,
            .fixed_width_predicate_direct_rows = fixed_width_predicate_direct_rows,
            .raw_value_predicate_direct_batches = raw_value_predicate_direct_batches,
            .raw_value_predicate_direct_rows = raw_value_predicate_direct_rows,
            .typed_runtime_filter_direct_batches = typed_runtime_filter_direct_batches,
            .typed_runtime_filter_direct_rows = typed_runtime_filter_direct_rows,
            .dictionary_predicate_direct_batches = dictionary_predicate_direct_batches,
            .dictionary_predicate_direct_rows = dictionary_predicate_direct_rows,
            .dictionary_predicate_projected_rows = dictionary_predicate_projected_rows,
            .dict_filter_rewrite_time = dict_filter_rewrite_time,
            .dict_filter_expr_rewrite_time = dict_filter_expr_rewrite_time,
            .dict_filter_read_dict_time = dict_filter_read_dict_time,
            .dict_filter_build_time = dict_filter_build_time,
            .dict_filter_candidate_columns = dict_filter_candidate_columns,
            .dict_filter_columns = dict_filter_columns,
            .dict_filter_typed_compare_columns = dict_filter_typed_compare_columns,
            .dict_filter_string_compare_columns = dict_filter_string_compare_columns,
            .dict_filter_vectorized_runtime_filter_columns =
                    dict_filter_vectorized_runtime_filter_columns,
            .dict_filter_unsupported_columns = dict_filter_unsupported_columns,
            .dict_filter_read_failures = dict_filter_read_failures,
            .rows_filtered_by_dict_filter = rows_filtered_by_dict_filter,
            .column_reader_profile = column_reader_profile(),
    };
}

} // namespace doris::format::parquet
