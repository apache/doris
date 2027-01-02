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

# LevelDB 1.23.
# Hand-written instead of add_subdirectory because upstream mutates
# CMAKE_CXX_FLAGS (-fno-exceptions -fno-rtti) and exports PUBLIC -Werror
# -Wthread-safety onto consumers.
# Matches build_leveldb in build-thirdparty.sh: HAVE_SNAPPY=0, HAVE_CRC32C=0
# (note doris_cloud links leveldb via brpc without linking snappy).

tp_require_source(LEVELDB)
set(_leveldb_dir "${TP_LEVELDB_DIR}")
set(_leveldb_priv_dir "${CMAKE_CURRENT_BINARY_DIR}/leveldb/include")

function(_leveldb_configure src_dir priv_dir)
    if (OS_LINUX)
        set(HAVE_FDATASYNC 1)
        set(HAVE_FULLFSYNC 0)
    elseif (OS_MACOSX)
        set(HAVE_FDATASYNC 0)
        set(HAVE_FULLFSYNC 1)
    endif()
    set(HAVE_O_CLOEXEC 1)
    set(HAVE_CRC32C 0)
    set(HAVE_SNAPPY 0)

    file(MAKE_DIRECTORY "${priv_dir}/port")
    configure_file("${src_dir}/port/port_config.h.in" "${priv_dir}/port/port_config.h")
endfunction()

_leveldb_configure("${_leveldb_dir}" "${_leveldb_priv_dir}")

tp_stage_dir("${_leveldb_dir}/include/leveldb" leveldb)

add_library(leveldb STATIC
    "${_leveldb_dir}/db/builder.cc"
    "${_leveldb_dir}/db/c.cc"
    "${_leveldb_dir}/db/db_impl.cc"
    "${_leveldb_dir}/db/db_iter.cc"
    "${_leveldb_dir}/db/dbformat.cc"
    "${_leveldb_dir}/db/dumpfile.cc"
    "${_leveldb_dir}/db/filename.cc"
    "${_leveldb_dir}/db/log_reader.cc"
    "${_leveldb_dir}/db/log_writer.cc"
    "${_leveldb_dir}/db/memtable.cc"
    "${_leveldb_dir}/db/repair.cc"
    "${_leveldb_dir}/db/table_cache.cc"
    "${_leveldb_dir}/db/version_edit.cc"
    "${_leveldb_dir}/db/version_set.cc"
    "${_leveldb_dir}/db/write_batch.cc"
    "${_leveldb_dir}/table/block.cc"
    "${_leveldb_dir}/table/block_builder.cc"
    "${_leveldb_dir}/table/filter_block.cc"
    "${_leveldb_dir}/table/format.cc"
    "${_leveldb_dir}/table/iterator.cc"
    "${_leveldb_dir}/table/merger.cc"
    "${_leveldb_dir}/table/table.cc"
    "${_leveldb_dir}/table/table_builder.cc"
    "${_leveldb_dir}/table/two_level_iterator.cc"
    "${_leveldb_dir}/util/arena.cc"
    "${_leveldb_dir}/util/bloom.cc"
    "${_leveldb_dir}/util/cache.cc"
    "${_leveldb_dir}/util/coding.cc"
    "${_leveldb_dir}/util/comparator.cc"
    "${_leveldb_dir}/util/crc32c.cc"
    "${_leveldb_dir}/util/env.cc"
    "${_leveldb_dir}/util/env_posix.cc"
    "${_leveldb_dir}/util/filter_policy.cc"
    "${_leveldb_dir}/util/hash.cc"
    "${_leveldb_dir}/util/logging.cc"
    "${_leveldb_dir}/util/options.cc"
    "${_leveldb_dir}/util/status.cc"
    "${_leveldb_dir}/helpers/memenv/memenv.cc")
target_include_directories(leveldb BEFORE PRIVATE
    "${_leveldb_priv_dir}"
    "${_leveldb_dir}"
    "${_leveldb_dir}/include")
target_include_directories(leveldb SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(leveldb PRIVATE LEVELDB_PLATFORM_POSIX=1 LEVELDB_COMPILE_LIBRARY)

find_package(Threads REQUIRED)
target_link_libraries(leveldb PUBLIC Threads::Threads)

tp_alias(leveldb::leveldb leveldb)

set(_leveldb_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/leveldb")
file(CONFIGURE OUTPUT "${_leveldb_cmake_dir}/leveldbConfig.cmake" CONTENT [[
set(leveldb_FOUND TRUE)
]] @ONLY)
file(CONFIGURE OUTPUT "${_leveldb_cmake_dir}/leveldbConfigVersion.cmake" CONTENT [[
set(PACKAGE_VERSION "1.23.0")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(leveldb_DIR "${_leveldb_cmake_dir}" CACHE PATH "" FORCE)
