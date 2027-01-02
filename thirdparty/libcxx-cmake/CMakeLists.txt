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

# In-graph LLVM libc++ (and libc++abi on Linux) built from
# thirdparty/src/llvm-project-*.src across all Clang build modes and platforms
# when DORIS_IN_TREE_LIBCXX is ON.
#
# Targets: doris_libcxx (alias: cxx_instrumented), and on Linux doris_libcxxabi
#          (alias: cxxabi_instrumented). On macOS, doris_libcxx links against
#          Darwin's system /usr/lib/libc++abi.dylib (-lc++abi) so Objective-C++
#          system frameworks, dynamic libraries, and dynamic ASan interposers
#          share one ABI/exception runtime while 100% of std::__1::* comes from
#          the in-tree LLVM libc++.
# Exports: DORIS_LIBCXX_CXX_FLAGS, DORIS_LIBCXX_LINK_LIBS.

set(DORIS_LIBCXX_CXX_FLAGS "")
set(DORIS_LIBCXX_LINK_LIBS "")
if (NOT DORIS_IN_TREE_LIBCXX)
    return()
endif()

tp_require_source(LLVM_PROJECT)
set(_libcxx_llvm_dir "${TP_LLVM_PROJECT_DIR}")
set(_libcxx_dir "${_libcxx_llvm_dir}/libcxx")
set(_libcxx_abi_dir "${_libcxx_llvm_dir}/libcxxabi")
set(_libcxx_libc_dir "${_libcxx_llvm_dir}/libc")

foreach (_libcxx_req IN ITEMS "${_libcxx_dir}" "${_libcxx_abi_dir}" "${_libcxx_libc_dir}")
    if (NOT IS_DIRECTORY "${_libcxx_req}")
        message(FATAL_ERROR
            "Required LLVM subproject directory ${_libcxx_req} is missing.\n"
            "Re-unpack LLVM_PROJECT with: bash thirdparty/download-thirdparty.sh LLVM_PROJECT")
    endif()
endforeach()

set(_libcxx_gen_inc_dir "${CMAKE_CURRENT_BINARY_DIR}/libcxx/include/c++/v1")
file(MAKE_DIRECTORY "${_libcxx_gen_inc_dir}")

configure_file(
    "${_libcxx_dir}/vendor/llvm/default_assertion_handler.in"
    "${_libcxx_gen_inc_dir}/__assertion_handler"
    COPYONLY)

# Matches libcxx/include/__config_site.in for ABI v1 (__1), pthreads, monotonic
# clock, filesystem, localization, unicode, wide chars, random_device,
# std_thread PSTL backend, hardening mode NONE (2 = 1 << 1), and no vendor
# availability annotations or IANA time zone database.
file(CONFIGURE OUTPUT "${_libcxx_gen_inc_dir}/__config_site" CONTENT [=[
#ifndef _LIBCPP___CONFIG_SITE
#define _LIBCPP___CONFIG_SITE

#define _LIBCPP_ABI_VERSION 1
#define _LIBCPP_ABI_NAMESPACE __1
#define _LIBCPP_ABI_FORCE_ITANIUM 0
#define _LIBCPP_ABI_FORCE_MICROSOFT 0
#define _LIBCPP_HAS_THREADS 1
#define _LIBCPP_HAS_MONOTONIC_CLOCK 1
#define _LIBCPP_HAS_TERMINAL 1
#define _LIBCPP_HAS_MUSL_LIBC 0
#define _LIBCPP_HAS_THREAD_API_PTHREAD 1
#define _LIBCPP_HAS_THREAD_API_EXTERNAL 0
#define _LIBCPP_HAS_THREAD_API_WIN32 0
#define _LIBCPP_HAS_THREAD_API_C11 0
/* #undef _LIBCPP_DISABLE_VISIBILITY_ANNOTATIONS */
#define _LIBCPP_HAS_VENDOR_AVAILABILITY_ANNOTATIONS 0
/* #undef _LIBCPP_NO_VCRUNTIME */
/* #undef _LIBCPP_TYPEINFO_COMPARISON_IMPLEMENTATION */
#define _LIBCPP_HAS_FILESYSTEM 1
#define _LIBCPP_HAS_RANDOM_DEVICE 1
#define _LIBCPP_HAS_LOCALIZATION 1
#define _LIBCPP_HAS_UNICODE 1
#define _LIBCPP_HAS_WIDE_CHARACTERS 1
/* #undef _LIBCPP_HAS_NO_STD_MODULES */
#define _LIBCPP_HAS_TIME_ZONE_DATABASE 0
#define _LIBCPP_INSTRUMENTED_WITH_ASAN 0

#define _LIBCPP_PSTL_BACKEND_STD_THREAD 1
#define _LIBCPP_HARDENING_MODE_DEFAULT 2

#endif // _LIBCPP___CONFIG_SITE
]=])

# Single exception to the no-global-flag rule: this wrapper runs first in
# TP_LIBS so every C++ target in thirdparty compiles against the instrumented
# libc++ headers; C/ASM flags stay untouched.
set(DORIS_LIBCXX_CXX_FLAGS
    "-nostdinc++ -isystem ${_libcxx_gen_inc_dir} -isystem ${_libcxx_dir}/include -isystem ${_libcxx_abi_dir}/include")
string(APPEND CMAKE_CXX_FLAGS " ${DORIS_LIBCXX_CXX_FLAGS}")

# --- libc++abi (Linux static ABI library; macOS uses system /usr/lib/libc++abi.dylib) --
# Excluded from libcxxabi/src:
#   - cxa_noexception.cpp: exceptions are enabled
#   - vendor/apple/shims.cpp: Apple system-dylib internal shim, unused upstream
if (OS_LINUX)
    set(_libcxx_abi_srcs
        "${_libcxx_abi_dir}/src/abort_message.cpp"
        "${_libcxx_abi_dir}/src/cxa_aux_runtime.cpp"
        "${_libcxx_abi_dir}/src/cxa_default_handlers.cpp"
        "${_libcxx_abi_dir}/src/cxa_demangle.cpp"
        "${_libcxx_abi_dir}/src/cxa_exception.cpp"
        "${_libcxx_abi_dir}/src/cxa_exception_storage.cpp"
        "${_libcxx_abi_dir}/src/cxa_guard.cpp"
        "${_libcxx_abi_dir}/src/cxa_handlers.cpp"
        "${_libcxx_abi_dir}/src/cxa_personality.cpp"
        "${_libcxx_abi_dir}/src/cxa_thread_atexit.cpp"
        "${_libcxx_abi_dir}/src/cxa_vector.cpp"
        "${_libcxx_abi_dir}/src/cxa_virtual.cpp"
        "${_libcxx_abi_dir}/src/fallback_malloc.cpp"
        "${_libcxx_abi_dir}/src/private_typeinfo.cpp"
        "${_libcxx_abi_dir}/src/stdlib_exception.cpp"
        "${_libcxx_abi_dir}/src/stdlib_new_delete.cpp"
        "${_libcxx_abi_dir}/src/stdlib_stdexcept.cpp"
        "${_libcxx_abi_dir}/src/stdlib_typeinfo.cpp"
    )
    # HAVE___CXA_THREAD_ATEXIT_IMPL is intentionally left undefined so
    # __cxa_thread_atexit_impl remains weak with a pthread TLS fallback for
    # glibc <= 2.17.
    add_library(doris_libcxxabi STATIC ${_libcxx_abi_srcs})
    add_library(cxxabi_instrumented ALIAS doris_libcxxabi)
    # Clear directory-level TP_INCLUDE_DIR so third-party headers (e.g. nongnu
    # libunwind's unwind.h) cannot shadow the compiler's unwind.h.
    set_target_properties(doris_libcxxabi PROPERTIES
        CXX_STANDARD 23
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        INCLUDE_DIRECTORIES "")
    target_include_directories(doris_libcxxabi BEFORE PRIVATE
        "${_libcxx_abi_dir}/src"
        "${_libcxx_dir}/src")
    target_compile_definitions(doris_libcxxabi PRIVATE
        _LIBCXXABI_BUILDING_LIBRARY
        _LIBCPP_BUILDING_LIBRARY)
    target_compile_options(doris_libcxxabi PRIVATE
        -fstrict-aliasing
        -funwind-tables
        -faligned-allocation
        -fsized-deallocation
        -fvisibility-inlines-hidden)
endif()

# --- libc++ ------------------------------------------------------------------
# Excluded from libcxx/src:
#   - new.cpp: operator new/delete live in libc++abi's stdlib_new_delete.cpp
#   - experimental/*: c++experimental / TZDB (_LIBCPP_HAS_TIME_ZONE_DATABASE=0)
#   - pstl/libdispatch.cpp: we use the std_thread PSTL backend
#   - support/win32/*, support/ibm/*: Windows and z/OS platform support
set(_libcxx_srcs
    "${_libcxx_dir}/src/algorithm.cpp"
    "${_libcxx_dir}/src/any.cpp"
    "${_libcxx_dir}/src/atomic.cpp"
    "${_libcxx_dir}/src/barrier.cpp"
    "${_libcxx_dir}/src/bind.cpp"
    "${_libcxx_dir}/src/call_once.cpp"
    "${_libcxx_dir}/src/charconv.cpp"
    "${_libcxx_dir}/src/chrono.cpp"
    "${_libcxx_dir}/src/condition_variable.cpp"
    "${_libcxx_dir}/src/condition_variable_destructor.cpp"
    "${_libcxx_dir}/src/error_category.cpp"
    "${_libcxx_dir}/src/exception.cpp"
    "${_libcxx_dir}/src/expected.cpp"
    "${_libcxx_dir}/src/filesystem/directory_entry.cpp"
    "${_libcxx_dir}/src/filesystem/directory_iterator.cpp"
    "${_libcxx_dir}/src/filesystem/filesystem_clock.cpp"
    "${_libcxx_dir}/src/filesystem/filesystem_error.cpp"
    "${_libcxx_dir}/src/filesystem/operations.cpp"
    "${_libcxx_dir}/src/filesystem/path.cpp"
    "${_libcxx_dir}/src/fstream.cpp"
    "${_libcxx_dir}/src/functional.cpp"
    "${_libcxx_dir}/src/future.cpp"
    "${_libcxx_dir}/src/hash.cpp"
    "${_libcxx_dir}/src/ios.cpp"
    "${_libcxx_dir}/src/ios.instantiations.cpp"
    "${_libcxx_dir}/src/iostream.cpp"
    "${_libcxx_dir}/src/locale.cpp"
    "${_libcxx_dir}/src/memory.cpp"
    "${_libcxx_dir}/src/memory_resource.cpp"
    "${_libcxx_dir}/src/mutex.cpp"
    "${_libcxx_dir}/src/mutex_destructor.cpp"
    "${_libcxx_dir}/src/new_handler.cpp"
    "${_libcxx_dir}/src/new_helpers.cpp"
    "${_libcxx_dir}/src/optional.cpp"
    "${_libcxx_dir}/src/ostream.cpp"
    "${_libcxx_dir}/src/print.cpp"
    "${_libcxx_dir}/src/random.cpp"
    "${_libcxx_dir}/src/random_shuffle.cpp"
    "${_libcxx_dir}/src/regex.cpp"
    "${_libcxx_dir}/src/ryu/d2fixed.cpp"
    "${_libcxx_dir}/src/ryu/d2s.cpp"
    "${_libcxx_dir}/src/ryu/f2s.cpp"
    "${_libcxx_dir}/src/shared_mutex.cpp"
    "${_libcxx_dir}/src/stdexcept.cpp"
    "${_libcxx_dir}/src/string.cpp"
    "${_libcxx_dir}/src/strstream.cpp"
    "${_libcxx_dir}/src/system_error.cpp"
    "${_libcxx_dir}/src/thread.cpp"
    "${_libcxx_dir}/src/typeinfo.cpp"
    "${_libcxx_dir}/src/valarray.cpp"
    "${_libcxx_dir}/src/variant.cpp"
    "${_libcxx_dir}/src/vector.cpp"
    "${_libcxx_dir}/src/verbose_abort.cpp"
)
if (OS_LINUX)
    # libgcc lacks __muloti4 needed by <filesystem>'s 128-bit arithmetic under
    # sanitizers; Darwin's compiler-rt builtins already provide it.
    list(APPEND _libcxx_srcs "${_libcxx_dir}/src/filesystem/int128_builtins.cpp")

    # ldb_toolchain's sysroot headers report glibc 2.27, which makes
    # operations.cpp call copy_file_range() (GLIBC_2.27, absent from
    # glibc-compatibility and unintercepted by MSan). Clamp _LIBCPP_GLIBC_PREREQ
    # for operations.cpp to 2.17 so it uses sendfile() + fstream instead.
    set(_libcxx_no_cfr_hdr "${CMAKE_CURRENT_BINARY_DIR}/libcxx/glibc217_operations.h")
    file(CONFIGURE OUTPUT "${_libcxx_no_cfr_hdr}" CONTENT [=[
#include <__config>
#undef _LIBCPP_GLIBC_PREREQ
#define _LIBCPP_GLIBC_PREREQ(a, b) (((2 << 16) + 17) >= (((a) << 16) + (b)))
]=])
    set_source_files_properties("${_libcxx_dir}/src/filesystem/operations.cpp"
        PROPERTIES COMPILE_OPTIONS "-include;${_libcxx_no_cfr_hdr}")
endif()

add_library(doris_libcxx STATIC ${_libcxx_srcs})
add_library(cxx_instrumented ALIAS doris_libcxx)
set_target_properties(doris_libcxx PROPERTIES
    CXX_STANDARD 23
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    INCLUDE_DIRECTORIES "")
# LLVM 20's floating-point from_chars includes shared/* and src/__support/*
# from the sibling llvm-project/libc directory.
target_include_directories(doris_libcxx BEFORE PRIVATE
    "${_libcxx_dir}/src"
    "${_libcxx_libc_dir}")
target_compile_definitions(doris_libcxx PRIVATE
    _LIBCPP_BUILDING_LIBRARY
    _LIBCPP_REMOVE_TRANSITIVE_INCLUDES
    LIBCXX_BUILDING_LIBCXXABI
    LIBC_NAMESPACE=__llvm_libc_common_utils)
target_compile_options(doris_libcxx PRIVATE
    -faligned-allocation
    -fsized-deallocation
    -fvisibility=hidden
    -fvisibility-inlines-hidden)

if (OS_LINUX)
    target_link_libraries(doris_libcxxabi PUBLIC pthread dl)
    target_link_libraries(doris_libcxx PUBLIC doris_libcxxabi pthread dl rt)
    if (DORIS_SANITIZER_DYNAMIC_GLIBC)
        # Under MSAN/TSAN (GLIBC_COMPATIBILITY=OFF), place libc.so.6/libm.so.6
        # in LINK_FLAGS so glibc symbols such as getauxval (called by TSan's
        # ReExec() before REAL(open) is initialized) and MSan-intercepted
        # functions bind to dynamic glibc rather than ldb_toolchain's
        # uninstrumented static libglibc-compatibility.a inside libc.so/libm.so.
        target_link_libraries(doris_libcxx PUBLIC m)
        target_link_options(doris_libcxx INTERFACE
            -nostdlib++
            "LINKER:--no-as-needed,-l:libc.so.6,-l:libm.so.6")
        set(DORIS_LIBCXX_LINK_LIBS
            -nostdlib++
            doris_libcxx
            doris_libcxxabi
            -lpthread
            -ldl
            -lm
            -lrt
            -lgcc_s)
    else()
        # Keep -lm/-lc out of DORIS_LIBCXX_LINK_LIBS so Doris BE's
        # glibc-compatibility archive (placed later on the link line) continues
        # to interpose GLIBC_2.25/2.27 symbols cleanly, and link libgcc
        # statically so doris_be/doris_cloud carry no libgcc_s.so.1 dependency.
        target_link_options(doris_libcxx INTERFACE -nostdlib++)
        set(DORIS_LIBCXX_LINK_LIBS
            -nostdlib++
            doris_libcxx
            doris_libcxxabi
            -static-libgcc)
    endif()
elseif (OS_MACOSX)
    target_link_options(doris_libcxx INTERFACE -nostdlib++)
    target_link_libraries(doris_libcxx INTERFACE -lc++abi)
    set(DORIS_LIBCXX_LINK_LIBS
        -nostdlib++
        doris_libcxx
        -lc++abi)
endif()

set(DORIS_LIBCXX_CXX_FLAGS "${DORIS_LIBCXX_CXX_FLAGS}" PARENT_SCOPE)
set(DORIS_LIBCXX_LINK_LIBS "${DORIS_LIBCXX_LINK_LIBS}" PARENT_SCOPE)
