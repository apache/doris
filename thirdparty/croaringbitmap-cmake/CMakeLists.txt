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

# CRoaring (2.1.2) - written directly because upstream CMakeLists.txt writes
# tests/config.h into the source tree and modifies CMAKE_C_FLAGS/CMAKE_CXX_FLAGS.
# Targets: roaring, roaring::roaring.
# Headers: <roaring/roaring.h> <roaring/roaring.hh> <roaring/roaring64map.hh> ...
tp_require_source(CROARINGBITMAP)
set(_croaring_dir "${TP_CROARINGBITMAP_DIR}")

add_library(roaring STATIC
    "${_croaring_dir}/src/isadetection.c"
    "${_croaring_dir}/src/array_util.c"
    "${_croaring_dir}/src/bitset_util.c"
    "${_croaring_dir}/src/bitset.c"
    "${_croaring_dir}/src/containers/array.c"
    "${_croaring_dir}/src/containers/bitset.c"
    "${_croaring_dir}/src/containers/containers.c"
    "${_croaring_dir}/src/containers/convert.c"
    "${_croaring_dir}/src/containers/mixed_intersection.c"
    "${_croaring_dir}/src/containers/mixed_union.c"
    "${_croaring_dir}/src/containers/mixed_equal.c"
    "${_croaring_dir}/src/containers/mixed_subset.c"
    "${_croaring_dir}/src/containers/mixed_negation.c"
    "${_croaring_dir}/src/containers/mixed_xor.c"
    "${_croaring_dir}/src/containers/mixed_andnot.c"
    "${_croaring_dir}/src/containers/run.c"
    "${_croaring_dir}/src/memory.c"
    "${_croaring_dir}/src/roaring.c"
    "${_croaring_dir}/src/roaring_priority_queue.c"
    "${_croaring_dir}/src/roaring_array.c")

target_include_directories(roaring BEFORE PRIVATE
    "${_croaring_dir}/include"
    "${_croaring_dir}/include/roaring"
    "${_croaring_dir}/cpp")

if (ARCH_AMD64 AND NOT USE_AVX2)
    target_compile_definitions(roaring PUBLIC ROARING_DISABLE_AVX=1)
endif()

# Stage both include/roaring/** and cpp/*.hh into include/roaring/ without
# touching TP_SOURCE_DIR.
tp_stage_tree("${_croaring_dir}/include/roaring" roaring)
tp_stage_files(roaring
    "${_croaring_dir}/cpp/roaring.hh"
    "${_croaring_dir}/cpp/roaring64map.hh")

tp_alias(roaring::roaring roaring)

# contrib/clucene includes its own cmake/FindRoaring.cmake directly instead of
# going through CMAKE_MODULE_PATH; pre-populating these cache entries points its
# find_path/find_library calls at our staged headers and in-graph target.
set(Roaring_INCLUDE_DIR "${TP_INCLUDE_DIR}" CACHE PATH "" FORCE)
set(Roaring_LIBRARY roaring CACHE STRING "" FORCE)
