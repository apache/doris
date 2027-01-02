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

# In-graph LLVM OpenMP runtime (libomp + Archer OMPT-TSan tool) built from
# thirdparty/src/llvm-project-*.src/openmp when DORIS_IN_TREE_OPENMP is ON
# on Linux (MSAN and TSAN):
#   - MSAN: compiles libomp with -fsanitize=memory and replaces hand-written
#     assembly __kmp_invoke_microtask with a pure-C++ dispatcher so microtask
#     argument and stack shadow state propagates across OpenMP worker threads.
#   - TSAN: compiles libomp with OMPT_SUPPORT=1 (-fno-sanitize=thread so
#     internal spin-wait barrier flags do not emit false reports) paired with
#     LLVM Archer (doris_omp_archer, ompt-tsan.cpp), supplying exact OpenMP
#     fork/join/barrier/lock/reduction/task happens-before edges to TSan.
# Non-MSAN/TSAN modes (RELEASE, DEBUG, ASAN, LSAN, UBSAN) skip this wrapper and
# use the toolchain's OpenMP runtime via FindOpenMP.cmake, preserving GLIBC 2.17.

if (NOT DORIS_IN_TREE_OPENMP OR NOT OS_LINUX)
    # Forget in-tree OpenMP cache hints if this build directory was previously
    # configured in TSAN or MSAN mode so CMake's built-in FindOpenMP probes the
    # toolchain's OpenMP runtime cleanly.
    if (DEFINED CACHE{OpenMP_doris_omp_LIBRARY})
        foreach (_omp_lang IN ITEMS C CXX)
            unset(OpenMP_${_omp_lang}_FLAGS CACHE)
            unset(OpenMP_${_omp_lang}_LIB_NAMES CACHE)
            unset(OpenMP_${_omp_lang}_INCLUDE_DIR CACHE)
            unset(OpenMP_${_omp_lang}_SPEC_DATE CACHE)
        endforeach()
        unset(OpenMP_doris_omp_LIBRARY CACHE)
    endif()
    return()
endif()

tp_require_source(LLVM_PROJECT)
set(_omp_root_dir "${TP_LLVM_PROJECT_DIR}/openmp")
set(_omp_rt_dir "${_omp_root_dir}/runtime")
set(_omp_src_dir "${_omp_rt_dir}/src")
set(_omp_inc_dir "${_omp_src_dir}/include")
set(_omp_tools_dir "${_omp_rt_dir}/tools")

if (NOT IS_DIRECTORY "${_omp_src_dir}")
    message(FATAL_ERROR
        "Required LLVM OpenMP directory ${_omp_src_dir} is missing.\n"
        "Re-unpack LLVM_PROJECT with: bash thirdparty/download-thirdparty.sh LLVM_PROJECT")
endif()

set(_omp_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/openmp")
file(MAKE_DIRECTORY "${_omp_bin_dir}")

set(LIBOMP_VERSION_MAJOR 5)
set(LIBOMP_VERSION_MINOR 0)
set(LIBOMP_VERSION_BUILD 20140926)
set(LIBOMP_BUILD_DATE "No_Timestamp")
set(LIBOMP_OMP_YEAR_MONTH 201611)
set(LIBOMP_LIB_FILE "libomp.a")

if (ARCH_AMD64)
    set(LIBOMP_LEGAL_ARCH "Intel(R) 64")
    set(LIBOMP_HAVE_X86INTRIN_H 1)
    set(LIBOMP_HAVE___RDTSC 1)
    set(LIBOMP_HAVE_IMMINTRIN_H 1)
    set(LIBOMP_HAVE_XMMINTRIN_H 1)
    set(LIBOMP_HAVE__MM_MALLOC 1)
elseif (ARCH_AARCH64)
    set(LIBOMP_LEGAL_ARCH "AARCH64")
    set(LIBOMP_HAVE_X86INTRIN_H 0)
    set(LIBOMP_HAVE___RDTSC 0)
    set(LIBOMP_HAVE_IMMINTRIN_H 0)
    set(LIBOMP_HAVE_XMMINTRIN_H 0)
    set(LIBOMP_HAVE__MM_MALLOC 0)
else()
    set(LIBOMP_LEGAL_ARCH "${CMAKE_SYSTEM_PROCESSOR}")
    set(LIBOMP_HAVE_X86INTRIN_H 0)
    set(LIBOMP_HAVE___RDTSC 0)
    set(LIBOMP_HAVE_IMMINTRIN_H 0)
    set(LIBOMP_HAVE_XMMINTRIN_H 0)
    set(LIBOMP_HAVE__MM_MALLOC 0)
endif()

set(DEBUG_BUILD 0)
set(RELWITHDEBINFO_BUILD 0)
set(LIBOMP_USE_ITT_NOTIFY 0)
set(LIBOMP_USE_VERSION_SYMBOLS 0)
set(LIBOMP_HAVE_WEAK_ATTRIBUTE 1)
set(LIBOMP_HAVE_PSAPI 0)
set(LIBOMP_STATS 0)
set(LIBOMP_HAVE___BUILTIN_READCYCLECOUNTER 1)
set(LIBOMP_USE_DEBUGGER 0)
set(LIBOMP_OMPT_DEBUG 0)
if (CMAKE_BUILD_TYPE STREQUAL "TSAN")
    set(LIBOMP_OMPT_SUPPORT 1)
    set(LIBOMP_OMPT_OPTIONAL 1)
else()
    set(LIBOMP_OMPT_SUPPORT 0)
    set(LIBOMP_OMPT_OPTIONAL 0)
endif()
set(LIBOMP_OMPD_SUPPORT 0)
set(LIBOMP_OMPX_TASKGRAPH 0)
set(LIBOMP_PROFILING_SUPPORT 0)
set(LIBOMP_USE_ADAPTIVE_LOCKS 0)
set(LIBOMP_USE_INTERNODE_ALIGNMENT 0)
set(LIBOMP_ENABLE_ASSERTIONS 0)
set(LIBOMP_USE_HIER_SCHED 0)
set(STUBS_LIBRARY 0)
set(LIBOMP_USE_HWLOC 0)
set(LIBOMP_ENABLE_SHARED 0)
set(MSVC 0)
set(LIBOMP_HAVE_WAITPKG_INTRINSICS 0)
set(LIBOMP_HAVE_RTM_INTRINSICS 0)
set(LIBOMP_HAVE_INTRIN_H 0)
set(LIBOMP_HAVE_ATTRIBUTE_WAITPKG 0)
set(LIBOMP_HAVE_ATTRIBUTE_RTM 0)
set(LIBOMP_ARCH_AARCH64_A64FX 0)
set(LIBOMP_HAVE_ALIGNED_ALLOC 1)
set(LIBOMP_HAVE_POSIX_MEMALIGN 1)
set(LIBOMP_HAVE__ALIGNED_MALLOC 0)
set(OPENMP_ENABLE_LIBOMPTARGET 0)

configure_file("${_omp_inc_dir}/omp.h.var" "${TP_INCLUDE_DIR}/omp.h" @ONLY)
configure_file("${_omp_inc_dir}/ompx.h.var" "${TP_INCLUDE_DIR}/ompx.h" @ONLY)
configure_file("${_omp_src_dir}/kmp_config.h.cmake" "${_omp_bin_dir}/kmp_config.h" @ONLY)
if (LIBOMP_OMPT_SUPPORT)
    configure_file("${_omp_inc_dir}/omp-tools.h.var" "${TP_INCLUDE_DIR}/omp-tools.h" @ONLY)
endif()

find_package(Python3 COMPONENTS Interpreter REQUIRED)
set(_omp_i18n_id "${_omp_bin_dir}/kmp_i18n_id.inc")
set(_omp_i18n_def "${_omp_bin_dir}/kmp_i18n_default.inc")

add_custom_command(
    OUTPUT "${_omp_i18n_id}"
    COMMAND "${Python3_EXECUTABLE}" "${_omp_tools_dir}/message-converter.py"
            "--enum=${_omp_i18n_id}" "${_omp_src_dir}/i18n/en_US.txt"
    DEPENDS "${_omp_src_dir}/i18n/en_US.txt" "${_omp_tools_dir}/message-converter.py"
    VERBATIM)
add_custom_command(
    OUTPUT "${_omp_i18n_def}"
    COMMAND "${Python3_EXECUTABLE}" "${_omp_tools_dir}/message-converter.py"
            "--default=${_omp_i18n_def}" "${_omp_src_dir}/i18n/en_US.txt"
    DEPENDS "${_omp_src_dir}/i18n/en_US.txt" "${_omp_tools_dir}/message-converter.py"
    VERBATIM)

set(_omp_srcs
    "${_omp_src_dir}/kmp_alloc.cpp"
    "${_omp_src_dir}/kmp_atomic.cpp"
    "${_omp_src_dir}/kmp_csupport.cpp"
    "${_omp_src_dir}/kmp_debug.cpp"
    "${_omp_src_dir}/kmp_itt.cpp"
    "${_omp_src_dir}/kmp_environment.cpp"
    "${_omp_src_dir}/kmp_error.cpp"
    "${_omp_src_dir}/kmp_global.cpp"
    "${_omp_src_dir}/kmp_i18n.cpp"
    "${_omp_src_dir}/kmp_io.cpp"
    "${_omp_src_dir}/kmp_runtime.cpp"
    "${_omp_src_dir}/kmp_settings.cpp"
    "${_omp_src_dir}/kmp_str.cpp"
    "${_omp_src_dir}/kmp_tasking.cpp"
    "${_omp_src_dir}/kmp_threadprivate.cpp"
    "${_omp_src_dir}/kmp_utility.cpp"
    "${_omp_src_dir}/kmp_barrier.cpp"
    "${_omp_src_dir}/kmp_wait_release.cpp"
    "${_omp_src_dir}/kmp_affinity.cpp"
    "${_omp_src_dir}/kmp_dispatch.cpp"
    "${_omp_src_dir}/kmp_lock.cpp"
    "${_omp_src_dir}/kmp_sched.cpp"
    "${_omp_src_dir}/kmp_collapse.cpp"
    "${_omp_src_dir}/z_Linux_util.cpp"
    "${_omp_src_dir}/kmp_gsupport.cpp"
    "${_omp_src_dir}/kmp_taskdeps.cpp"
    "${_omp_src_dir}/kmp_cancel.cpp"
    "${_omp_src_dir}/kmp_ftn_cdecl.cpp"
    "${_omp_src_dir}/kmp_ftn_extra.cpp"
    "${_omp_src_dir}/kmp_version.cpp"
    "${_omp_src_dir}/z_Linux_asm.S"
    "${_omp_i18n_id}"
    "${_omp_i18n_def}"
)

if (LIBOMP_OMPT_SUPPORT)
    list(APPEND _omp_srcs "${_omp_src_dir}/ompt-general.cpp")
endif()

if (CMAKE_BUILD_TYPE STREQUAL "MSAN")
    # Rename z_Linux_asm.S's assembly __kmp_invoke_microtask (preserving
    # ___kmp_unnamed_critical_addr and any arch asm helpers) and supply a pure
    # C++ __kmp_invoke_microtask so MSan instruments __msan_param_tls and the
    # stack-allocated (&gtid, &tid) pointers passed into .omp_outlined. bodies.
    set_source_files_properties("${_omp_src_dir}/z_Linux_asm.S"
        PROPERTIES COMPILE_DEFINITIONS "__kmp_invoke_microtask=__kmp_invoke_microtask_unused_asm")
    set(_omp_msan_microtask "${_omp_bin_dir}/kmp_msan_microtask.cpp")
    # One case for each number of captured variables; Faiss has parallel regions with more than 15.
    set(_omp_microtask_cases "")
    set(_omp_microtask_types "int*, int*")
    set(_omp_microtask_args "&gtid, &tid")
    foreach (_omp_argc RANGE 0 64)
        string(APPEND _omp_microtask_cases
            "    case ${_omp_argc}:\n"
            "        reinterpret_cast<void (*)(${_omp_microtask_types})>(pkfn)(${_omp_microtask_args});\n"
            "        break;\n")
        string(APPEND _omp_microtask_types ", void*")
        string(APPEND _omp_microtask_args ", p_argv[${_omp_argc}]")
    endforeach()
    file(CONFIGURE OUTPUT "${_omp_msan_microtask}" CONTENT [=[
#include "kmp.h"

extern "C" int __kmp_invoke_microtask(microtask_t pkfn, int gtid, int tid, int argc, void* p_argv[]) {
    switch (argc) {
@_omp_microtask_cases@    default:
        KMP_FATAL(OutOfHeapMemory);
    }
    return 1;
}
]=])
    list(APPEND _omp_srcs "${_omp_msan_microtask}")
endif()

add_library(doris_omp STATIC ${_omp_srcs})
set_target_properties(doris_omp PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF)
target_include_directories(doris_omp BEFORE PRIVATE
    "${_omp_bin_dir}"
    "${_omp_src_dir}"
    "${_omp_src_dir}/i18n"
    "${_omp_inc_dir}"
    "${_omp_src_dir}/thirdparty/ittnotify"
    "${TP_INCLUDE_DIR}")
target_compile_definitions(doris_omp PRIVATE _GNU_SOURCE _REENTRANT)
target_compile_options(doris_omp PRIVATE
    $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions -fno-rtti>)
target_link_libraries(doris_omp PUBLIC pthread dl m)

if (CMAKE_BUILD_TYPE STREQUAL "TSAN")
    # libomp's internal hierarchical spin-barriers use custom non-atomic flag
    # polling by design; Archer (doris_omp_archer) supplies the exact OpenMP
    # synchronization semantics to TSan via OMPT callbacks (ompt_start_tool).
    target_compile_options(doris_omp PRIVATE -fno-sanitize=thread)

    add_library(doris_omp_archer STATIC "${_omp_root_dir}/tools/archer/ompt-tsan.cpp")
    set_target_properties(doris_omp_archer PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF)
    # Like upstream LLVM openmp/tools/archer, Archer itself is an OMPT-to-TSan
    # annotation bridge and must not be instrumented by TSan.
    target_compile_options(doris_omp_archer PRIVATE -fno-sanitize=thread)
    target_include_directories(doris_omp_archer BEFORE PRIVATE "${TP_INCLUDE_DIR}")
    target_link_libraries(doris_omp_archer PUBLIC doris_libcxx dl pthread)
    # Force-pull strong ompt_start_tool from libdoris_omp_archer.a whenever a
    # target links doris_omp (via OpenMP::OpenMP_<LANG> or OpenMP_<LANG>_LIBRARIES)
    # so libomp's weak ompt_start_tool resolves to Archer in-process.
    target_link_libraries(doris_omp PUBLIC doris_omp_archer)
    target_link_options(doris_omp INTERFACE "LINKER:-u,ompt_start_tool")
endif()

# Pre-seed CMake's built-in FindOpenMP.cmake cache variables so downstream
# find_package(OpenMP) callers (be/, contrib/openblas, contrib/faiss) resolve
# directly to doris_omp without try_compile probes or a custom FindOpenMP shim.
foreach (_omp_lang IN ITEMS C CXX)
    set(OpenMP_${_omp_lang}_FLAGS "-fopenmp" CACHE STRING "" FORCE)
    set(OpenMP_${_omp_lang}_LIB_NAMES "doris_omp" CACHE STRING "" FORCE)
    set(OpenMP_${_omp_lang}_INCLUDE_DIR "${TP_INCLUDE_DIR}" CACHE PATH "" FORCE)
    set(OpenMP_${_omp_lang}_SPEC_DATE "201611" CACHE INTERNAL "" FORCE)
endforeach()
set(OpenMP_doris_omp_LIBRARY "doris_omp" CACHE STRING "" FORCE)
