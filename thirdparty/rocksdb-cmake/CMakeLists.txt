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

# RocksDB 5.14.2.
# Hand-written instead of add_subdirectory because upstream CMakeLists.txt
# mutates global CMAKE_CXX_FLAGS (-Werror, -fsanitize=*, -march=native), lacks
# BZip2/LZ4/Zstd target wiring, and differs from the Makefile `static_lib`
# build used by build_rocksdb in build-thirdparty.sh.
#
# Target: rocksdb (librocksdb.a; alias: RocksDB::rocksdb).
# Headers: <rocksdb/...>

tp_require_source(ROCKSDB)
find_package(Threads REQUIRED)

set(_rocksdb_dir "${TP_ROCKSDB_DIR}")
set(_rocksdb_gen_dir "${CMAKE_CURRENT_BINARY_DIR}/rocksdb")
set(_rocksdb_build_version_cc "${_rocksdb_gen_dir}/util/build_version.cc")

file(MAKE_DIRECTORY "${_rocksdb_gen_dir}/util")
file(CONFIGURE OUTPUT "${_rocksdb_build_version_cc}" CONTENT [=[
#include "util/build_version.h"
const char* rocksdb_build_git_sha = "rocksdb_build_git_sha:v5.14.2";
const char* rocksdb_build_git_date = "rocksdb_build_git_date:2018-07-17";
const char* rocksdb_build_compile_date = "2018-07-17";
]=])

# Exact LIB_SOURCES + TOOL_LIB_SOURCES list from rocksdb-5.14.2/src.mk for
# `make static_lib` (215 translation units).
set(_rocksdb_srcs
    "${_rocksdb_dir}/cache/clock_cache.cc"
    "${_rocksdb_dir}/cache/lru_cache.cc"
    "${_rocksdb_dir}/cache/sharded_cache.cc"
    "${_rocksdb_dir}/db/builder.cc"
    "${_rocksdb_dir}/db/c.cc"
    "${_rocksdb_dir}/db/column_family.cc"
    "${_rocksdb_dir}/db/compacted_db_impl.cc"
    "${_rocksdb_dir}/db/compaction.cc"
    "${_rocksdb_dir}/db/compaction_iterator.cc"
    "${_rocksdb_dir}/db/compaction_job.cc"
    "${_rocksdb_dir}/db/compaction_picker.cc"
    "${_rocksdb_dir}/db/compaction_picker_universal.cc"
    "${_rocksdb_dir}/db/convenience.cc"
    "${_rocksdb_dir}/db/db_filesnapshot.cc"
    "${_rocksdb_dir}/db/db_impl.cc"
    "${_rocksdb_dir}/db/db_impl_compaction_flush.cc"
    "${_rocksdb_dir}/db/db_impl_debug.cc"
    "${_rocksdb_dir}/db/db_impl_experimental.cc"
    "${_rocksdb_dir}/db/db_impl_files.cc"
    "${_rocksdb_dir}/db/db_impl_open.cc"
    "${_rocksdb_dir}/db/db_impl_readonly.cc"
    "${_rocksdb_dir}/db/db_impl_write.cc"
    "${_rocksdb_dir}/db/db_info_dumper.cc"
    "${_rocksdb_dir}/db/db_iter.cc"
    "${_rocksdb_dir}/db/dbformat.cc"
    "${_rocksdb_dir}/db/event_helpers.cc"
    "${_rocksdb_dir}/db/experimental.cc"
    "${_rocksdb_dir}/db/external_sst_file_ingestion_job.cc"
    "${_rocksdb_dir}/db/file_indexer.cc"
    "${_rocksdb_dir}/db/flush_job.cc"
    "${_rocksdb_dir}/db/flush_scheduler.cc"
    "${_rocksdb_dir}/db/forward_iterator.cc"
    "${_rocksdb_dir}/db/internal_stats.cc"
    "${_rocksdb_dir}/db/logs_with_prep_tracker.cc"
    "${_rocksdb_dir}/db/log_reader.cc"
    "${_rocksdb_dir}/db/log_writer.cc"
    "${_rocksdb_dir}/db/malloc_stats.cc"
    "${_rocksdb_dir}/db/managed_iterator.cc"
    "${_rocksdb_dir}/db/memtable.cc"
    "${_rocksdb_dir}/db/memtable_list.cc"
    "${_rocksdb_dir}/db/merge_helper.cc"
    "${_rocksdb_dir}/db/merge_operator.cc"
    "${_rocksdb_dir}/db/range_del_aggregator.cc"
    "${_rocksdb_dir}/db/repair.cc"
    "${_rocksdb_dir}/db/snapshot_impl.cc"
    "${_rocksdb_dir}/db/table_cache.cc"
    "${_rocksdb_dir}/db/table_properties_collector.cc"
    "${_rocksdb_dir}/db/transaction_log_impl.cc"
    "${_rocksdb_dir}/db/version_builder.cc"
    "${_rocksdb_dir}/db/version_edit.cc"
    "${_rocksdb_dir}/db/version_set.cc"
    "${_rocksdb_dir}/db/wal_manager.cc"
    "${_rocksdb_dir}/db/write_batch.cc"
    "${_rocksdb_dir}/db/write_batch_base.cc"
    "${_rocksdb_dir}/db/write_controller.cc"
    "${_rocksdb_dir}/db/write_thread.cc"
    "${_rocksdb_dir}/env/env.cc"
    "${_rocksdb_dir}/env/env_chroot.cc"
    "${_rocksdb_dir}/env/env_encryption.cc"
    "${_rocksdb_dir}/env/env_hdfs.cc"
    "${_rocksdb_dir}/env/env_posix.cc"
    "${_rocksdb_dir}/env/io_posix.cc"
    "${_rocksdb_dir}/env/mock_env.cc"
    "${_rocksdb_dir}/memtable/alloc_tracker.cc"
    "${_rocksdb_dir}/memtable/hash_cuckoo_rep.cc"
    "${_rocksdb_dir}/memtable/hash_linklist_rep.cc"
    "${_rocksdb_dir}/memtable/hash_skiplist_rep.cc"
    "${_rocksdb_dir}/memtable/skiplistrep.cc"
    "${_rocksdb_dir}/memtable/vectorrep.cc"
    "${_rocksdb_dir}/memtable/write_buffer_manager.cc"
    "${_rocksdb_dir}/monitoring/histogram.cc"
    "${_rocksdb_dir}/monitoring/histogram_windowing.cc"
    "${_rocksdb_dir}/monitoring/instrumented_mutex.cc"
    "${_rocksdb_dir}/monitoring/iostats_context.cc"
    "${_rocksdb_dir}/monitoring/perf_context.cc"
    "${_rocksdb_dir}/monitoring/perf_level.cc"
    "${_rocksdb_dir}/monitoring/statistics.cc"
    "${_rocksdb_dir}/monitoring/thread_status_impl.cc"
    "${_rocksdb_dir}/monitoring/thread_status_updater.cc"
    "${_rocksdb_dir}/monitoring/thread_status_updater_debug.cc"
    "${_rocksdb_dir}/monitoring/thread_status_util.cc"
    "${_rocksdb_dir}/monitoring/thread_status_util_debug.cc"
    "${_rocksdb_dir}/options/cf_options.cc"
    "${_rocksdb_dir}/options/db_options.cc"
    "${_rocksdb_dir}/options/options.cc"
    "${_rocksdb_dir}/options/options_helper.cc"
    "${_rocksdb_dir}/options/options_parser.cc"
    "${_rocksdb_dir}/options/options_sanity_check.cc"
    "${_rocksdb_dir}/port/port_posix.cc"
    "${_rocksdb_dir}/port/stack_trace.cc"
    "${_rocksdb_dir}/table/adaptive_table_factory.cc"
    "${_rocksdb_dir}/table/block.cc"
    "${_rocksdb_dir}/table/block_based_filter_block.cc"
    "${_rocksdb_dir}/table/block_based_table_builder.cc"
    "${_rocksdb_dir}/table/block_based_table_factory.cc"
    "${_rocksdb_dir}/table/block_based_table_reader.cc"
    "${_rocksdb_dir}/table/block_builder.cc"
    "${_rocksdb_dir}/table/block_fetcher.cc"
    "${_rocksdb_dir}/table/block_prefix_index.cc"
    "${_rocksdb_dir}/table/bloom_block.cc"
    "${_rocksdb_dir}/table/cuckoo_table_builder.cc"
    "${_rocksdb_dir}/table/cuckoo_table_factory.cc"
    "${_rocksdb_dir}/table/cuckoo_table_reader.cc"
    "${_rocksdb_dir}/table/flush_block_policy.cc"
    "${_rocksdb_dir}/table/format.cc"
    "${_rocksdb_dir}/table/full_filter_block.cc"
    "${_rocksdb_dir}/table/get_context.cc"
    "${_rocksdb_dir}/table/index_builder.cc"
    "${_rocksdb_dir}/table/iterator.cc"
    "${_rocksdb_dir}/table/merging_iterator.cc"
    "${_rocksdb_dir}/table/meta_blocks.cc"
    "${_rocksdb_dir}/table/partitioned_filter_block.cc"
    "${_rocksdb_dir}/table/persistent_cache_helper.cc"
    "${_rocksdb_dir}/table/plain_table_builder.cc"
    "${_rocksdb_dir}/table/plain_table_factory.cc"
    "${_rocksdb_dir}/table/plain_table_index.cc"
    "${_rocksdb_dir}/table/plain_table_key_coding.cc"
    "${_rocksdb_dir}/table/plain_table_reader.cc"
    "${_rocksdb_dir}/table/sst_file_writer.cc"
    "${_rocksdb_dir}/table/table_properties.cc"
    "${_rocksdb_dir}/table/two_level_iterator.cc"
    "${_rocksdb_dir}/tools/dump/db_dump_tool.cc"
    "${_rocksdb_dir}/tools/ldb_cmd.cc"
    "${_rocksdb_dir}/tools/ldb_tool.cc"
    "${_rocksdb_dir}/tools/sst_dump_tool.cc"
    "${_rocksdb_dir}/util/arena.cc"
    "${_rocksdb_dir}/util/auto_roll_logger.cc"
    "${_rocksdb_dir}/util/bloom.cc"
    "${_rocksdb_build_version_cc}"
    "${_rocksdb_dir}/util/coding.cc"
    "${_rocksdb_dir}/util/compaction_job_stats_impl.cc"
    "${_rocksdb_dir}/util/comparator.cc"
    "${_rocksdb_dir}/util/concurrent_arena.cc"
    "${_rocksdb_dir}/util/crc32c.cc"
    "${_rocksdb_dir}/util/delete_scheduler.cc"
    "${_rocksdb_dir}/util/dynamic_bloom.cc"
    "${_rocksdb_dir}/util/event_logger.cc"
    "${_rocksdb_dir}/util/file_reader_writer.cc"
    "${_rocksdb_dir}/util/file_util.cc"
    "${_rocksdb_dir}/util/filename.cc"
    "${_rocksdb_dir}/util/filter_policy.cc"
    "${_rocksdb_dir}/util/hash.cc"
    "${_rocksdb_dir}/util/log_buffer.cc"
    "${_rocksdb_dir}/util/murmurhash.cc"
    "${_rocksdb_dir}/util/random.cc"
    "${_rocksdb_dir}/util/rate_limiter.cc"
    "${_rocksdb_dir}/util/slice.cc"
    "${_rocksdb_dir}/util/sst_file_manager_impl.cc"
    "${_rocksdb_dir}/util/status.cc"
    "${_rocksdb_dir}/util/status_message.cc"
    "${_rocksdb_dir}/util/string_util.cc"
    "${_rocksdb_dir}/util/sync_point.cc"
    "${_rocksdb_dir}/util/sync_point_impl.cc"
    "${_rocksdb_dir}/util/thread_local.cc"
    "${_rocksdb_dir}/util/threadpool_imp.cc"
    "${_rocksdb_dir}/util/transaction_test_util.cc"
    "${_rocksdb_dir}/util/xxhash.cc"
    "${_rocksdb_dir}/utilities/backupable/backupable_db.cc"
    "${_rocksdb_dir}/utilities/blob_db/blob_compaction_filter.cc"
    "${_rocksdb_dir}/utilities/blob_db/blob_db.cc"
    "${_rocksdb_dir}/utilities/blob_db/blob_db_impl.cc"
    "${_rocksdb_dir}/utilities/blob_db/blob_dump_tool.cc"
    "${_rocksdb_dir}/utilities/blob_db/blob_file.cc"
    "${_rocksdb_dir}/utilities/blob_db/blob_log_format.cc"
    "${_rocksdb_dir}/utilities/blob_db/blob_log_reader.cc"
    "${_rocksdb_dir}/utilities/blob_db/blob_log_writer.cc"
    "${_rocksdb_dir}/utilities/blob_db/ttl_extractor.cc"
    "${_rocksdb_dir}/utilities/cassandra/cassandra_compaction_filter.cc"
    "${_rocksdb_dir}/utilities/cassandra/format.cc"
    "${_rocksdb_dir}/utilities/cassandra/merge_operator.cc"
    "${_rocksdb_dir}/utilities/checkpoint/checkpoint_impl.cc"
    "${_rocksdb_dir}/utilities/compaction_filters/remove_emptyvalue_compactionfilter.cc"
    "${_rocksdb_dir}/utilities/convenience/info_log_finder.cc"
    "${_rocksdb_dir}/utilities/date_tiered/date_tiered_db_impl.cc"
    "${_rocksdb_dir}/utilities/debug.cc"
    "${_rocksdb_dir}/utilities/document/document_db.cc"
    "${_rocksdb_dir}/utilities/document/json_document.cc"
    "${_rocksdb_dir}/utilities/document/json_document_builder.cc"
    "${_rocksdb_dir}/utilities/env_mirror.cc"
    "${_rocksdb_dir}/utilities/env_timed.cc"
    "${_rocksdb_dir}/utilities/geodb/geodb_impl.cc"
    "${_rocksdb_dir}/utilities/leveldb_options/leveldb_options.cc"
    "${_rocksdb_dir}/utilities/lua/rocks_lua_compaction_filter.cc"
    "${_rocksdb_dir}/utilities/memory/memory_util.cc"
    "${_rocksdb_dir}/utilities/merge_operators/bytesxor.cc"
    "${_rocksdb_dir}/utilities/merge_operators/max.cc"
    "${_rocksdb_dir}/utilities/merge_operators/put.cc"
    "${_rocksdb_dir}/utilities/merge_operators/string_append/stringappend.cc"
    "${_rocksdb_dir}/utilities/merge_operators/string_append/stringappend2.cc"
    "${_rocksdb_dir}/utilities/merge_operators/uint64add.cc"
    "${_rocksdb_dir}/utilities/option_change_migration/option_change_migration.cc"
    "${_rocksdb_dir}/utilities/options/options_util.cc"
    "${_rocksdb_dir}/utilities/persistent_cache/block_cache_tier.cc"
    "${_rocksdb_dir}/utilities/persistent_cache/block_cache_tier_file.cc"
    "${_rocksdb_dir}/utilities/persistent_cache/block_cache_tier_metadata.cc"
    "${_rocksdb_dir}/utilities/persistent_cache/persistent_cache_tier.cc"
    "${_rocksdb_dir}/utilities/persistent_cache/volatile_tier_impl.cc"
    "${_rocksdb_dir}/utilities/redis/redis_lists.cc"
    "${_rocksdb_dir}/utilities/simulator_cache/sim_cache.cc"
    "${_rocksdb_dir}/utilities/spatialdb/spatial_db.cc"
    "${_rocksdb_dir}/utilities/table_properties_collectors/compact_on_deletion_collector.cc"
    "${_rocksdb_dir}/utilities/transactions/optimistic_transaction.cc"
    "${_rocksdb_dir}/utilities/transactions/optimistic_transaction_db_impl.cc"
    "${_rocksdb_dir}/utilities/transactions/pessimistic_transaction.cc"
    "${_rocksdb_dir}/utilities/transactions/pessimistic_transaction_db.cc"
    "${_rocksdb_dir}/utilities/transactions/snapshot_checker.cc"
    "${_rocksdb_dir}/utilities/transactions/transaction_base.cc"
    "${_rocksdb_dir}/utilities/transactions/transaction_db_mutex_impl.cc"
    "${_rocksdb_dir}/utilities/transactions/transaction_lock_mgr.cc"
    "${_rocksdb_dir}/utilities/transactions/transaction_util.cc"
    "${_rocksdb_dir}/utilities/transactions/write_prepared_txn.cc"
    "${_rocksdb_dir}/utilities/transactions/write_prepared_txn_db.cc"
    "${_rocksdb_dir}/utilities/ttl/db_ttl_impl.cc"
    "${_rocksdb_dir}/utilities/write_batch_with_index/write_batch_with_index.cc"
    "${_rocksdb_dir}/utilities/write_batch_with_index/write_batch_with_index_internal.cc")

add_library(rocksdb STATIC ${_rocksdb_srcs})
set_target_properties(rocksdb PROPERTIES OUTPUT_NAME rocksdb)

target_include_directories(rocksdb BEFORE PRIVATE
    "${_rocksdb_dir}"
    "${_rocksdb_dir}/include"
    "${_rocksdb_dir}/util")
# utilities/cassandra/format.h includes util/testharness.h (<gtest/gtest.h>) for
# FRIEND_TEST; append bundled fused-src after TP_INCLUDE_DIR just like Makefile.
target_include_directories(rocksdb SYSTEM PRIVATE
    "${_rocksdb_dir}/third-party/gtest-1.7.0/fused-src")
target_include_directories(rocksdb SYSTEM PUBLIC "${TP_INCLUDE_DIR}")

# USE_RTTI=1 and -include cstdint match build_rocksdb in build-thirdparty.sh
# (several 5.14.2 headers omit <cstdint> for uint64_t/uint32_t under C++20).
target_compile_options(rocksdb PRIVATE
    "$<$<COMPILE_LANGUAGE:CXX>:-frtti>"
    "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-include cstdint>")
if (OS_LINUX AND COMPILER_GCC)
    target_compile_options(rocksdb PRIVATE -fno-builtin-memcmp)
endif()

set(_rocksdb_defs
    ROCKSDB_PLATFORM_POSIX
    ROCKSDB_LIB_IO_POSIX
    ROCKSDB_SUPPORT_THREAD_LOCAL
    ROCKSDB_BACKTRACE
    ZLIB
    BZIP2
    LZ4
    SNAPPY
    ZSTD
    GFLAGS=1)

if (OS_LINUX)
    list(APPEND _rocksdb_defs
        OS_LINUX
        ROCKSDB_FALLOCATE_PRESENT
        ROCKSDB_MALLOC_USABLE_SIZE
        ROCKSDB_PTHREAD_ADAPTIVE_MUTEX
        ROCKSDB_RANGESYNC_PRESENT
        ROCKSDB_SCHED_GETCPU_PRESENT)
elseif (OS_MACOSX)
    list(APPEND _rocksdb_defs OS_MACOSX)
endif()

if (ARCH_AMD64)
    # Match PORTABLE=1: enable SSE4.2 + PCLMUL CRC32C (runtime-dispatched via
    # CPUID inside util/crc32c.cc) without emitting PCLMUL in other TUs.
    list(APPEND _rocksdb_defs HAVE_SSE42 HAVE_PCLMUL)
    set_source_files_properties("${_rocksdb_dir}/util/crc32c.cc"
        PROPERTIES COMPILE_OPTIONS "-msse4.2;-mpclmul")
endif()
# Note: rocksdb-5.14.2 predates ARMv8 hardware CRC32C (util/crc32c_arm64.cc was
# added in 5.16); ARCH_AARCH64 uses the portable slice-by-8 implementation under
# DORIS_ARCH_FLAGS.

target_compile_definitions(rocksdb PRIVATE ${_rocksdb_defs})

target_link_libraries(rocksdb PUBLIC
    libz
    libbz2
    lz4
    snappy
    zstd
    gflags
    Threads::Threads
    $<$<BOOL:${OS_LINUX}>:rt>)

tp_stage_dir("${_rocksdb_dir}/include/rocksdb" rocksdb)
tp_alias(RocksDB::rocksdb rocksdb)
