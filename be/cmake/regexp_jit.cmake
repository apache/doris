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

function(doris_add_regexp_jit_dependencies)
    if (NOT OS_LINUX)
        return()
    endif()

    if (ARCH_AMD64)
        set(llvm_target X86)
    elseif (ARCH_AARCH64 AND CMAKE_CXX_BYTE_ORDER STREQUAL "LITTLE_ENDIAN")
        set(llvm_target AArch64)
    else()
        return()
    endif()

    set(llvm_source "${BASE_DIR}/../contrib/llvm-project/llvm")
    set(llvm_build "${PROJECT_BINARY_DIR}/llvm")
    if (NOT EXISTS "${llvm_source}/CMakeLists.txt" OR
        NOT EXISTS "${DORIS_RE2_AST_SOURCE}/re2/regexp.h")
        message(FATAL_ERROR "Missing regexp JIT sources. Run build.sh or run-be-ut.sh to stage them.")
    endif()

    # Keep the host compiler libraries optimized in the BE sanitizer builds too.
    set(CMAKE_BUILD_TYPE Release)
    # The BE sanitizer build checks virtual types in LLVM API callers.
    set(LLVM_ENABLE_RTTI ON CACHE BOOL "RTTI required by BE LLVM API callers" FORCE)
    if (COMPILER_CLANG AND USE_LIBCPP)
        set(llvm_use_libcpp ON)
    else()
        set(llvm_use_libcpp OFF)
    endif()
    set(LLVM_ENABLE_LIBCXX "${llvm_use_libcpp}" CACHE BOOL "Match the BE C++ standard library" FORCE)
    set(LLVM_TARGETS_TO_BUILD "${llvm_target}" CACHE STRING "LLVM native target" FORCE)
    set(LLVM_INCLUDE_TESTS OFF)
    set(LLVM_INCLUDE_EXAMPLES OFF)
    set(LLVM_INCLUDE_BENCHMARKS OFF)
    set(LLVM_INCLUDE_TOOLS OFF)
    set(LLVM_INCLUDE_UTILS OFF)
    set(LLVM_ENABLE_ZLIB OFF CACHE STRING "LLVM optional dependency" FORCE)
    set(LLVM_ENABLE_ZSTD OFF CACHE STRING "LLVM optional dependency" FORCE)
    set(LLVM_ENABLE_LIBEDIT OFF CACHE BOOL "LLVM line-editing support" FORCE)
    set(LLVM_ENABLE_LIBXML2 OFF CACHE STRING "LLVM optional dependency" FORCE)
    set(BUILD_SHARED_LIBS OFF)
    add_subdirectory("${llvm_source}" "${llvm_build}" EXCLUDE_FROM_ALL)

    add_library(doris_regexp_jit_deps INTERFACE)
    target_include_directories(doris_regexp_jit_deps SYSTEM INTERFACE
        "${llvm_source}/include" "${llvm_build}/include" "${DORIS_RE2_AST_SOURCE}")
    target_link_libraries(doris_regexp_jit_deps INTERFACE LLVMCore LLVMOrcJIT "LLVM${llvm_target}CodeGen")
endfunction()
