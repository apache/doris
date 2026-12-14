# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Keep test-specific implementations and preprocessor state in their own TUs.
set(BE_UT_UNITY_SKIP
    # These tests include product .cpp files to access internal helpers.
    core/data_type_serde/data_type_serde_arrow_test.cpp
    core/jsonb/convert_field_to_type_test.cpp
    exprs/function/function_json_object_flatten_test.cpp
    exprs/function/function_uuid_test.cpp

    # These files rewrite access specifiers while including headers. A sibling
    # can otherwise include the same header first or see the rewritten class.
    storage/index/inverted/snii/snii_index_reader_count_fallback_test.cpp
    storage/segment/segment_iterator_candidate_pushdown_test.cpp
    storage/segment/segment_iterator_conjunct_short_circuit_test.cpp
    storage/segment/segment_iterator_count_emit_shortcut_test.cpp
    storage/segment/segment_iterator_read_ahead_test.cpp

    # FINALLY conflicts with a CLucene macro introduced by another test.
    storage/index/inverted/clucene/compaction/index_compaction_write_index_test.cpp

    # These files collide with their batch neighbors' file-local helpers,
    # constants or mocks. For example, the two packed file tests define
    # different MockFileWriterForMerge classes.
    ai/aggregate_function_ai_agg_test.cpp
    cloud/cloud_cumulative_compaction_policy_test.cpp
    core/data_type/data_type_datetime_v1_test.cpp
    core/data_type/data_type_datetime_v2_test.cpp
    core/data_type/data_type_string_test.cpp
    core/data_type_serde/data_type_serde_datetime_v1_test.cpp
    core/data_type_serde/data_type_serde_datetime_v2_test.cpp
    core/data_type_serde/data_type_variant_v2_serde_output_test.cpp
    exec/operator/agg_operator_group_by_limit_opt_test.cpp
    exec/operator/partitioned_aggregation_source_operator_test.cpp
    exec/operator/partitioned_hash_join_probe_operator_test.cpp
    exec/operator/spill_sort_source_operator_test.cpp
    exec/pipeline/pipeline_task_test.cpp
    exec/sink/get_result_batch_test.cpp
    exprs/aggregate/agg_percentile_reservoir_test.cpp
    exprs/function/cast/cast_variant_v2_from_test.cpp
    exprs/function/search/search_lowering_test.cpp
    format_v2/parquet/parquet_reader_test.cpp
    format_v2/table/hudi_reader_test.cpp
    io/cache/range_cache_writeback_test.cpp
    io/fs/packed_file_system_test.cpp
    load/delta_writer/delta_writer_cluster_key_test.cpp
    olap/rowset/cloud_group_rowset_builder_writer_test.cpp
    storage/compaction/ordered_data_compaction_test.cpp
    storage/index/inverted/analysis/golden/analysis_write_golden_test.cpp
    storage/index/inverted/analysis/gram/gram_density_corpus_test.cpp
    storage/index/inverted/analysis/token_filter/lower_case_filter_factory_test.cpp
    storage/index/inverted/analysis/tokenizer/jieba_tokenizer_test.cpp
    storage/index/inverted/analysis/tokenizer/utf8_validator_test.cpp
    storage/index/inverted/clucene/compaction/index_compaction_performance_test.cpp
    storage/index/inverted/query/engine/multi_phrase_query_test.cpp
    storage/index/inverted/query/engine/phrase_prefix_query_test.cpp
    storage/index/inverted/query/engine/prefix_query_test.cpp
    storage/index/inverted/query/engine/regexp_wildcard_lowercase_test.cpp
    storage/index/inverted/snii/bench/search_tree_bench_test.cpp
    storage/index/inverted/snii/bkd/bkd_builder_test.cpp
    storage/index/inverted/snii/bkd/bkd_corruption_test.cpp
    storage/index/inverted/snii/bkd/bkd_property_test.cpp
    storage/index/inverted/snii/bkd/leaf_codec_test.cpp
    storage/index/inverted/snii/bkd/point_merger_test.cpp
    storage/index/inverted/snii/bkd/point_sorter_test.cpp
    storage/index/inverted/snii/compaction/snii_compaction_eligibility_test.cpp
    storage/index/inverted/snii/compaction/snii_posting_cursor_test.cpp
    storage/index/inverted/snii/format/dict_entry_test.cpp
    storage/index/inverted/snii/query/byte_skip_test.cpp
    storage/index/inverted/snii/query/phrase_skip_test.cpp
    storage/index/inverted/snii/query/posting_grouping_test.cpp
    storage/index/inverted/snii/reader/snii_rewrite_snapshot_test.cpp
    storage/index/inverted/snii/reader/snii_segment_reader_blob_test.cpp
    storage/index/inverted/snii/reader/snii_segment_reader_open_test.cpp
    storage/index/inverted/snii/snii_bkd_adapter_types_test.cpp
    storage/index/inverted/snii/snii_blob_directory_test.cpp
    storage/index/inverted/snii/snii_index_reader_analyzed_query_test.cpp
    storage/index/inverted/snii/snii_index_reader_candidate_test.cpp
    storage/index/inverted/snii/writer/snii_compound_writer_blob_test.cpp
    storage/index/inverted/snii/writer/snii_prx_tier_writer_test.cpp
    storage/index/inverted/snii/writer/spimi_run_cap_test.cpp
    storage/index/inverted/snii/writer/spimi_spill_writer_test.cpp
    storage/iterator/block_reader_changelog_vcollect_merge_test.cpp
    storage/rowset/rowset_meta_test.cpp
    storage/segment/index_reader_helper_test.cpp
    storage/segment/segment_iterator_virtual_column_test.cpp
    storage/segment/segment_writer_mow_check_test.cpp
    storage/variant/index_storage_variant_dynamic_path_pruning_test.cpp
    storage/variant/index_storage_variant_expr_pushdown_test.cpp
    storage/variant/index_storage_variant_io_context_test.cpp
    storage/variant/variant_doc_mode_compaction_test.cpp
    util/variant/variant_field_test.cpp
    util/variant/variant_golden_vector_test.cpp
    util/variant/variant_string_parse_test.cpp
)
list(TRANSFORM BE_UT_UNITY_SKIP PREPEND "${CMAKE_CURRENT_SOURCE_DIR}/")
# Fail configure on stale exclusions, including with the option disabled.
doris_skip_unity_inclusion(${BE_UT_UNITY_SKIP})

# Group before removing platform-specific files or appending external tests.
# This keeps a platform-specific file from shifting its neighbors into new
# batches. CMake leaves sources with per-file compiler flags standalone.
function(doris_group_be_ut_sources sources)
    foreach(source IN LISTS sources)
        file(RELATIVE_PATH relative_source "${CMAKE_CURRENT_SOURCE_DIR}" "${source}")
        get_filename_component(directory "${relative_source}" DIRECTORY)
        string(REPLACE "/" "." directory_key "${directory}")
        set(directory_index "index_${directory_key}")
        if (NOT DEFINED ${directory_index})
            set(${directory_index} 0)
        endif()
        # Bound edit fan-out: touching one test recompiles at most four files.
        math(EXPR batch "${${directory_index}} / 4")
        set_property(SOURCE "${source}" PROPERTY UNITY_GROUP "${directory_key}_${batch}")
        math(EXPR ${directory_index} "${${directory_index}} + 1")
    endforeach()
endfunction()

if (ENABLE_BE_UT_UNITY)
    doris_group_be_ut_sources("${UT_FILES}")
endif()
