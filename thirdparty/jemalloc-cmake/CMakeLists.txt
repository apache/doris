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

# jemalloc 5.4.0 (Doris allocator build: prefix "je", libjemalloc_doris.a,
# with upstream per-CPU arena fixes #2996 and #3006).
# Target : jemalloc
# Header : <jemalloc/jemalloc.h>

tp_require_source(JEMALLOC_DORIS)
set(_jemalloc_dir "${TP_JEMALLOC_DORIS_DIR}")

file(READ "${_jemalloc_dir}/VERSION" _jemalloc_ver_raw)
string(STRIP "${_jemalloc_ver_raw}" _jemalloc_version)
if (NOT _jemalloc_version MATCHES "^([0-9]+)\\.([0-9]+)\\.([0-9]+)-([0-9]+)-g([0-9a-f]+)$")
    message(FATAL_ERROR "Unexpected jemalloc VERSION format: ${_jemalloc_version}")
endif()
set(_jemalloc_ver_major "${CMAKE_MATCH_1}")
set(_jemalloc_ver_minor "${CMAKE_MATCH_2}")
set(_jemalloc_ver_bugfix "${CMAKE_MATCH_3}")
set(_jemalloc_ver_nrev "${CMAKE_MATCH_4}")
set(_jemalloc_ver_gid "${CMAKE_MATCH_5}")

if (OS_LINUX)
    set(_jemalloc_defs_platform
"#define JEMALLOC_OVERRIDE_MEMALIGN
#define JEMALLOC_OVERRIDE_VALLOC
#define JEMALLOC_OVERRIDE_PVALLOC
#define JEMALLOC_USABLE_SIZE_CONST
#define JEMALLOC_USE_CXX_THROW")
    set(_jemalloc_rename_platform
"#  define je_memalign jememalign
#  define je_valloc jevalloc
#  define je_pvalloc jepvalloc")
elseif (OS_MACOSX)
    set(_jemalloc_defs_platform
"#define JEMALLOC_OVERRIDE_VALLOC
#define JEMALLOC_USABLE_SIZE_CONST const")
    set(_jemalloc_rename_platform
"#  define je_valloc jevalloc
#  define je_malloc_size jemalloc_size")
else()
    message(FATAL_ERROR "jemalloc wrapper does not support OS: ${CMAKE_SYSTEM_NAME}")
endif()

set(_jemalloc_defs_h
"#define JEMALLOC_HAVE_ATTR
#define JEMALLOC_HAVE_ATTR_ALLOC_SIZE
#define JEMALLOC_HAVE_ATTR_FORMAT_ARG
#define JEMALLOC_HAVE_ATTR_FORMAT_PRINTF
#define JEMALLOC_HAVE_ATTR_FALLTHROUGH
#define JEMALLOC_HAVE_ATTR_COLD
#define JEMALLOC_HAVE_ATTR_DEPRECATED
${_jemalloc_defs_platform}
#define JEMALLOC_CONFIG_ENV
#define JEMALLOC_CONFIG_FILE
#ifndef JEMALLOC_INFALLIBLE_NEW
#  define JEMALLOC_INFALLIBLE_NEW 0
#endif
#define LG_SIZEOF_PTR 3
")

set(_jemalloc_rename_h
"#ifndef JEMALLOC_NO_RENAME
#  define je_aligned_alloc jealigned_alloc
#  define je_calloc jecalloc
#  define je_dallocx jedallocx
#  define je_free jefree
#  define je_free_sized jefree_sized
#  define je_free_aligned_sized jefree_aligned_sized
#  define je_mallctl jemallctl
#  define je_mallctlbymib jemallctlbymib
#  define je_mallctlnametomib jemallctlnametomib
#  define je_malloc jemalloc
#  define je_malloc_conf jemalloc_conf
#  define je_malloc_conf_2_conf_harder jemalloc_conf_2_conf_harder
#  define je_malloc_message jemalloc_message
#  define je_malloc_stats_print jemalloc_stats_print
#  define je_malloc_usable_size jemalloc_usable_size
#  define je_mallocx jemallocx
#  define je_smallocx_${_jemalloc_ver_gid} jesmallocx_${_jemalloc_ver_gid}
#  define je_nallocx jenallocx
#  define je_posix_memalign jeposix_memalign
#  define je_rallocx jerallocx
#  define je_realloc jerealloc
#  define je_sallocx jesallocx
#  define je_sdallocx jesdallocx
#  define je_xallocx jexallocx
${_jemalloc_rename_platform}
#endif
")

file(READ "${_jemalloc_dir}/include/jemalloc/jemalloc_macros.h.in" _jemalloc_macros_h)
string(REPLACE "@jemalloc_version@" "${_jemalloc_version}" _jemalloc_macros_h "${_jemalloc_macros_h}")
string(REPLACE "@jemalloc_version_major@" "${_jemalloc_ver_major}" _jemalloc_macros_h "${_jemalloc_macros_h}")
string(REPLACE "@jemalloc_version_minor@" "${_jemalloc_ver_minor}" _jemalloc_macros_h "${_jemalloc_macros_h}")
string(REPLACE "@jemalloc_version_bugfix@" "${_jemalloc_ver_bugfix}" _jemalloc_macros_h "${_jemalloc_macros_h}")
string(REPLACE "@jemalloc_version_nrev@" "${_jemalloc_ver_nrev}" _jemalloc_macros_h "${_jemalloc_macros_h}")
string(REPLACE "@jemalloc_version_gid@" "${_jemalloc_ver_gid}" _jemalloc_macros_h "${_jemalloc_macros_h}")

file(READ "${_jemalloc_dir}/include/jemalloc/jemalloc_protos.h.in" _jemalloc_protos_h)
string(REPLACE "@je_@" "je_" _jemalloc_protos_h "${_jemalloc_protos_h}")
string(REPLACE "@install_suffix@" "" _jemalloc_protos_h "${_jemalloc_protos_h}")

file(READ "${_jemalloc_dir}/include/jemalloc/jemalloc_typedefs.h.in" _jemalloc_typedefs_h)

# Omit jemalloc_mangle.h to match thirdparty/patches/jemalloc_hook.patch so
# be/src/runtime/memory/jemalloc_hook.cpp can define malloc/free aliases that
# forward to jemalloc/jefree without macro recursion.
set(_jemalloc_public_h
"#ifndef JEMALLOC_H_
#define JEMALLOC_H_
#ifdef __cplusplus
extern \"C\" {
#endif

${_jemalloc_defs_h}
${_jemalloc_rename_h}
${_jemalloc_macros_h}
${_jemalloc_protos_h}
${_jemalloc_typedefs_h}
#ifdef __cplusplus
}
#endif
#endif /* JEMALLOC_H_ */
")

# Stage <jemalloc/jemalloc.h> into ${TP_INCLUDE_DIR} for USE_JEMALLOC consumers.
tp_write_header(jemalloc/jemalloc.h "${_jemalloc_public_h}")

# MSAN and TSAN runtimes interpose their own allocator and turn USE_UNWIND OFF.
if (CMAKE_BUILD_TYPE STREQUAL "MSAN" OR CMAKE_BUILD_TYPE STREQUAL "TSAN")
    add_library(jemalloc INTERFACE)
    return()
endif()

if (ARCH_AMD64)
    set(_jemalloc_cpu_spinwait "__asm__ volatile(\"pause\")")
    # 57 bits supports both 4-level (48-bit) and 5-level (LA57) x86_64 paging
    # while leaving 7 upper bits for rtree slab/szind metadata packing.
    set(_jemalloc_lg_vaddr 57)
    set(_jemalloc_lg_page 12)
    set(_jemalloc_arch_internal_defs "#define JEMALLOC_HAVE_RDTSCP")
elseif (ARCH_AARCH64)
    set(_jemalloc_cpu_spinwait "__asm__ volatile(\"isb\")")
    set(_jemalloc_lg_vaddr 48)
    # Match build-thirdparty.sh --with-lg-page=16 so a single arm64 build runs
    # on 4K, 16K and 64K kernel page sizes.
    set(_jemalloc_lg_page 16)
    set(_jemalloc_arch_internal_defs "/* #undef JEMALLOC_HAVE_RDTSCP */")
else()
    message(FATAL_ERROR "jemalloc wrapper does not support architecture: ${CMAKE_SYSTEM_PROCESSOR}")
endif()

if (OS_LINUX)
    # Heap profiling on Linux must unwind through Doris's PHDR-cache-patched
    # GNU libunwind (JEMALLOC_PROF_LIBUNWIND) and never libgcc's _Unwind_Backtrace,
    # which can deadlock on glibc's loader lock inside sampled allocation hooks.
    # Leave JEMALLOC_HAVE_GETTID and JEMALLOC_HAVE_PROCESS_MADVISE undefined to
    # preserve Doris's GLIBC_2.17 runtime ABI baseline regardless of build host.
    set(_jemalloc_os_internal_defs
"#define JEMALLOC_USE_SYSCALL
#define JEMALLOC_HAVE_SECURE_GETENV
#define JEMALLOC_HAVE_PTHREAD_SETNAME_NP
#define JEMALLOC_HAVE_PTHREAD_COND_TIMEDWAIT_MONOTONIC
#define JEMALLOC_HAVE_CLOCK_MONOTONIC_COARSE
#define JEMALLOC_HAVE_CLOCK_MONOTONIC
#define JEMALLOC_HAVE_CLOCK_REALTIME
#define JEMALLOC_THREADED_INIT
#define JEMALLOC_TLS_MODEL __attribute__((tls_model(\"initial-exec\")))
#define JEMALLOC_PROF
#define JEMALLOC_PROF_LIBUNWIND
/* #undef JEMALLOC_PROF_LIBGCC */
/* #undef JEMALLOC_PROF_GCC */
#define JEMALLOC_HAVE_PRCTL
#define JEMALLOC_DSS
#define JEMALLOC_RETAIN
#define JEMALLOC_TLS
#define JEMALLOC_HAVE_MADVISE_HUGE
#define JEMALLOC_PURGE_MADVISE_DONTNEED_ZEROS
#define JEMALLOC_MADVISE_DONTDUMP
#define JEMALLOC_HAS_ALLOCA_H
#define JEMALLOC_HAVE_PTHREAD_MUTEX_ADAPTIVE_NP
#define JEMALLOC_HAVE_SCHED_GETCPU
#define JEMALLOC_HAVE_SCHED_SETAFFINITY
#define JEMALLOC_HAVE_PTHREAD_SETAFFINITY_NP
#define JEMALLOC_BACKGROUND_THREAD
#define JEMALLOC_STRERROR_R_RETURNS_CHAR_WITH_GNU_SOURCE
#define JEMALLOC_ZERO_REALLOC_DEFAULT_FREE")
elseif (OS_MACOSX)
    set(_jemalloc_os_internal_defs
"#define JEMALLOC_OS_UNFAIR_LOCK
#define JEMALLOC_HAVE_ISSETUGID
#define JEMALLOC_HAVE_MACH_ABSOLUTE_TIME
#define JEMALLOC_HAVE_CLOCK_MONOTONIC
#define JEMALLOC_HAVE_CLOCK_REALTIME
#define JEMALLOC_TLS_MODEL
#define JEMALLOC_PROF
#define JEMALLOC_PROF_GCC
#define JEMALLOC_ZONE
#define JEMALLOC_HAVE_MALLOC_SIZE
#define JEMALLOC_HAVE_VM_MAKE_TAG")
endif()

set(_jemalloc_gen_dir "${CMAKE_CURRENT_BINARY_DIR}/jemalloc/include")
file(MAKE_DIRECTORY "${_jemalloc_gen_dir}/jemalloc/internal")

# jemalloc_preamble.h includes "../jemalloc.h" relative to its own directory.
file(CONFIGURE OUTPUT "${_jemalloc_gen_dir}/jemalloc/jemalloc.h"
    CONTENT "${_jemalloc_public_h}" @ONLY)

file(CONFIGURE OUTPUT "${_jemalloc_gen_dir}/jemalloc/internal/jemalloc_internal_defs.h" CONTENT
"#ifndef JEMALLOC_INTERNAL_DEFS_H_
#define JEMALLOC_INTERNAL_DEFS_H_

#define JEMALLOC_PREFIX \"je\"
#define JEMALLOC_CPREFIX \"JE\"
#define JEMALLOC_PRIVATE_NAMESPACE je_

#define CPU_SPINWAIT ${_jemalloc_cpu_spinwait}
#define HAVE_CPU_SPINWAIT 1
#define LG_VADDR ${_jemalloc_lg_vaddr}

#define JEMALLOC_C11_ATOMICS
#define JEMALLOC_GCC_ATOMIC_ATOMICS
#define JEMALLOC_GCC_U8_ATOMIC_ATOMICS
#define JEMALLOC_GCC_SYNC_ATOMICS
#define JEMALLOC_GCC_U8_SYNC_ATOMICS
#define JEMALLOC_HAVE_BUILTIN_CLZ
#define JEMALLOC_HAVE_PTHREAD_ATFORK
#define JEMALLOC_HAVE_PTHREAD_GETNAME_NP

#define JEMALLOC_STATS
#define JEMALLOC_FILL

#define LG_PAGE ${_jemalloc_lg_page}
#define LG_HUGEPAGE 21

#define JEMALLOC_MAPS_COALESCE
#define JEMALLOC_INTERNAL_UNREACHABLE __builtin_unreachable
#define JEMALLOC_INTERNAL_FFSLL __builtin_ffsll
#define JEMALLOC_INTERNAL_FFSL __builtin_ffsl
#define JEMALLOC_INTERNAL_FFS __builtin_ffs
#define JEMALLOC_INTERNAL_POPCOUNTL __builtin_popcountl
#define JEMALLOC_INTERNAL_POPCOUNT __builtin_popcount
#define JEMALLOC_CACHE_OBLIVIOUS

#define JEMALLOC_HAVE_MADVISE
#define JEMALLOC_PURGE_MADVISE_FREE
#define JEMALLOC_PURGE_MADVISE_DONTNEED
#define JEMALLOC_HAVE_MPROTECT
#define JEMALLOC_HAS_RESTRICT

#define LG_SIZEOF_INT 2
#define LG_SIZEOF_LONG 3
#define LG_SIZEOF_LONG_LONG 3
#define LG_SIZEOF_INTMAX_T 3

#define JEMALLOC_HAVE_PTHREAD
#define JEMALLOC_CONFIG_MALLOC_CONF \"\"
#define JEMALLOC_HAVE_ASM_VOLATILE
#define JEMALLOC_HAVE_INT128

${_jemalloc_arch_internal_defs}
${_jemalloc_os_internal_defs}

#include \"jemalloc/internal/jemalloc_internal_overrides.h\"

#endif /* JEMALLOC_INTERNAL_DEFS_H_ */
" @ONLY)

file(READ "${_jemalloc_dir}/include/jemalloc/internal/jemalloc_preamble.h.in" _jemalloc_preamble_h)
string(REPLACE "@private_namespace@" "je_" _jemalloc_preamble_h "${_jemalloc_preamble_h}")
string(REPLACE "@install_suffix@" "" _jemalloc_preamble_h "${_jemalloc_preamble_h}")
file(CONFIGURE OUTPUT "${_jemalloc_gen_dir}/jemalloc/internal/jemalloc_preamble.h"
    CONTENT "${_jemalloc_preamble_h}" @ONLY)

configure_file(
    "${CMAKE_CURRENT_LIST_DIR}/private_namespace.h"
    "${_jemalloc_gen_dir}/jemalloc/internal/private_namespace.h"
    COPYONLY)

set(_jemalloc_srcs
    "${_jemalloc_dir}/src/jemalloc.c"
    "${_jemalloc_dir}/src/jemalloc_fork.c"
    "${_jemalloc_dir}/src/jemalloc_init.c"
    "${_jemalloc_dir}/src/arena.c"
    "${_jemalloc_dir}/src/arenas_management.c"
    "${_jemalloc_dir}/src/background_thread.c"
    "${_jemalloc_dir}/src/base.c"
    "${_jemalloc_dir}/src/bin.c"
    "${_jemalloc_dir}/src/bin_info.c"
    "${_jemalloc_dir}/src/bitmap.c"
    "${_jemalloc_dir}/src/buf_writer.c"
    "${_jemalloc_dir}/src/cache_bin.c"
    "${_jemalloc_dir}/src/ckh.c"
    "${_jemalloc_dir}/src/conf.c"
    "${_jemalloc_dir}/src/counter.c"
    "${_jemalloc_dir}/src/ctl.c"
    "${_jemalloc_dir}/src/decay.c"
    "${_jemalloc_dir}/src/div.c"
    "${_jemalloc_dir}/src/ecache.c"
    "${_jemalloc_dir}/src/edata.c"
    "${_jemalloc_dir}/src/edata_cache.c"
    "${_jemalloc_dir}/src/ehooks.c"
    "${_jemalloc_dir}/src/emap.c"
    "${_jemalloc_dir}/src/eset.c"
    "${_jemalloc_dir}/src/exp_grow.c"
    "${_jemalloc_dir}/src/extent.c"
    "${_jemalloc_dir}/src/extent_dss.c"
    "${_jemalloc_dir}/src/extent_mmap.c"
    "${_jemalloc_dir}/src/fxp.c"
    "${_jemalloc_dir}/src/san.c"
    "${_jemalloc_dir}/src/san_bump.c"
    "${_jemalloc_dir}/src/hpa.c"
    "${_jemalloc_dir}/src/hpa_central.c"
    "${_jemalloc_dir}/src/hpa_hooks.c"
    "${_jemalloc_dir}/src/hpa_utils.c"
    "${_jemalloc_dir}/src/hpdata.c"
    "${_jemalloc_dir}/src/inspect.c"
    "${_jemalloc_dir}/src/large.c"
    "${_jemalloc_dir}/src/log.c"
    "${_jemalloc_dir}/src/malloc_dispatch.c"
    "${_jemalloc_dir}/src/malloc_io.c"
    "${_jemalloc_dir}/src/mutex.c"
    "${_jemalloc_dir}/src/nstime.c"
    "${_jemalloc_dir}/src/pa.c"
    "${_jemalloc_dir}/src/pa_extra.c"
    "${_jemalloc_dir}/src/pac.c"
    "${_jemalloc_dir}/src/pages.c"
    "${_jemalloc_dir}/src/peak_event.c"
    "${_jemalloc_dir}/src/percpu_arena.c"
    "${_jemalloc_dir}/src/prof.c"
    "${_jemalloc_dir}/src/prof_data.c"
    "${_jemalloc_dir}/src/prof_log.c"
    "${_jemalloc_dir}/src/prof_recent.c"
    "${_jemalloc_dir}/src/prof_stats.c"
    "${_jemalloc_dir}/src/prof_sys.c"
    "${_jemalloc_dir}/src/psset.c"
    "${_jemalloc_dir}/src/rtree.c"
    "${_jemalloc_dir}/src/safety_check.c"
    "${_jemalloc_dir}/src/sc.c"
    "${_jemalloc_dir}/src/sec.c"
    "${_jemalloc_dir}/src/stats.c"
    "${_jemalloc_dir}/src/sz.c"
    "${_jemalloc_dir}/src/tcache.c"
    "${_jemalloc_dir}/src/test_hooks.c"
    "${_jemalloc_dir}/src/thread_event.c"
    "${_jemalloc_dir}/src/thread_event_registry.c"
    "${_jemalloc_dir}/src/ticker.c"
    "${_jemalloc_dir}/src/tsd.c"
    "${_jemalloc_dir}/src/util.c"
    "${_jemalloc_dir}/src/witness.c")

if (OS_MACOSX)
    list(APPEND _jemalloc_srcs "${_jemalloc_dir}/src/zone.c")
endif()

add_library(jemalloc STATIC ${_jemalloc_srcs})
set_target_properties(jemalloc PROPERTIES OUTPUT_NAME jemalloc_doris)

target_include_directories(jemalloc BEFORE PRIVATE
    "${_jemalloc_gen_dir}"
    "${_jemalloc_dir}/include")

target_compile_definitions(jemalloc PRIVATE _REENTRANT)
if (TP_JEMALLOC_NO_PRIVATE_NAMESPACE)
    target_compile_definitions(jemalloc PRIVATE JEMALLOC_NO_PRIVATE_NAMESPACE)
endif()
if (OS_LINUX)
    target_compile_definitions(jemalloc PRIVATE _GNU_SOURCE)
endif()

target_compile_options(jemalloc PRIVATE
    -fvisibility=hidden
    -funroll-loops)

if (OS_LINUX)
    target_link_libraries(jemalloc PUBLIC libunwind pthread ${CMAKE_DL_LIBS} m)
else()
    target_link_libraries(jemalloc PUBLIC pthread m)
endif()
