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

# gperftools 2.18.1 (tcmalloc + CPU profiler).
# Targets: tcmalloc (libtcmalloc.a), pprof (libprofiler.a), profiler (alias).
# Headers: ${THIRDPARTY_DIR}/gperftools/include/gperftools/*.h
#          (kept under GPERFTOOLS_HOME rather than TP_INCLUDE_DIR so other
#          third-party libraries do not auto-detect gperftools headers).

tp_require_source(GPERFTOOLS)
set(_gperftools_dir "${TP_GPERFTOOLS_DIR}")

set(_gperftools_inc_root "${THIRDPARTY_DIR}/gperftools/include")
file(MAKE_DIRECTORY "${_gperftools_inc_root}/gperftools")

foreach (_gperftools_hdr
    heap-checker.h
    heap-profiler.h
    malloc_extension.h
    malloc_extension_c.h
    malloc_hook.h
    malloc_hook_c.h
    nallocx.h
    profiler.h
    stacktrace.h
    tcmalloc.h)
    configure_file(
        "${_gperftools_dir}/src/gperftools/${_gperftools_hdr}"
        "${_gperftools_inc_root}/gperftools/${_gperftools_hdr}"
        COPYONLY)
endforeach()

if (OS_LINUX)
    set(_gperftools_os_config
"#define HAVE_ASM_PTRACE_H 1
/* #undef HAVE_DECL_BACKTRACE */
#define HAVE_DECL_MEMALIGN 1
#define HAVE_DECL_PVALLOC 1
#define HAVE_FEATURES_H 1
#define HAVE_LINUX_SIGEV_THREAD_ID 1
#define HAVE_MALLOC_H 1
#define HAVE_PROGRAM_INVOCATION_NAME 1
#define HAVE_SBRK 1
#define HAVE_UNWIND_BACKTRACE 1")
elseif (OS_MACOSX)
    # macOS _Unwind_Backtrace recurses into malloc; upstream selects execinfo
    # backtrace() and frame-pointer unwinding instead.
    set(_gperftools_os_config
"/* #undef HAVE_ASM_PTRACE_H */
#define HAVE_DECL_BACKTRACE 1
#define HAVE_DECL_MEMALIGN 0
#define HAVE_DECL_PVALLOC 0
/* #undef HAVE_FEATURES_H */
/* #undef HAVE_LINUX_SIGEV_THREAD_ID */
/* #undef HAVE_MALLOC_H */
/* #undef HAVE_PROGRAM_INVOCATION_NAME */
/* #undef HAVE_SBRK */
/* #undef HAVE_UNWIND_BACKTRACE */")
else()
    message(FATAL_ERROR "gperftools wrapper does not support OS: ${CMAKE_SYSTEM_NAME}")
endif()

set(_gperftools_gen_dir "${CMAKE_CURRENT_BINARY_DIR}/gperftools")
file(MAKE_DIRECTORY "${_gperftools_gen_dir}")

# Match build-thirdparty.sh: --disable-libunwind --enable-frame-pointers.
file(CONFIGURE OUTPUT "${_gperftools_gen_dir}/config.h" CONTENT
"#ifndef GPERFTOOLS_CONFIG_H_
#define GPERFTOOLS_CONFIG_H_

#define HAVE_CXA_DEMANGLE 1
#define HAVE_CXX17 1
#define HAVE_DECL_BACKTRACE_SYMBOLS 1
#define HAVE_DECL_POSIX_MEMALIGN 1
#define HAVE_DECL_VALLOC 1
#define HAVE_DLFCN_H 1
#define HAVE_EXECINFO_H 1
#define HAVE_FCNTL_H 1
#define HAVE_GETEUID 1
#define HAVE_GLOB_H 1
#define HAVE_INTTYPES_H 1
/* #undef HAVE_LIBUNWIND_H */
#define HAVE_MMAP 1
#define HAVE_PTHREAD 1
#define HAVE_PTHREAD_PRIO_INHERIT 1
#define HAVE_SCHED_H 1
#define HAVE_STDINT_H 1
#define HAVE_STDIO_H 1
#define HAVE_STDLIB_H 1
#define HAVE_STRINGS_H 1
#define HAVE_STRING_H 1
#define HAVE_SYS_CDEFS_H 1
#define HAVE_SYS_STAT_H 1
#define HAVE_SYS_SYSCALL_H 1
#define HAVE_SYS_TYPES_H 1
#define HAVE_SYS_UCONTEXT_H 1
#define HAVE_UCONTEXT_H 1
#define HAVE_UNISTD_H 1
#define HAVE___ATTRIBUTE__ 1
#define HAVE___ATTRIBUTE__ALIGNED_FN 1

${_gperftools_os_config}

#define LT_OBJDIR \".libs/\"
#define PACKAGE \"gperftools\"
#define PACKAGE_BUGREPORT \"gperftools@googlegroups.com\"
#define PACKAGE_NAME \"gperftools\"
#define PACKAGE_STRING \"gperftools 2.18.1\"
#define PACKAGE_TARNAME \"gperftools\"
#define PACKAGE_URL \"\"
#define PACKAGE_VERSION \"2.18.1\"
#define PERFTOOLS_DLL_DECL /**/
/* #undef PREFER_LIBGCC_UNWINDER */
#define STDC_HEADERS 1
/* #undef USE_LIBUNWIND */
#define VERSION \"2.18.1\"

#ifndef __STDC_FORMAT_MACROS
#define __STDC_FORMAT_MACROS 1
#endif

#endif /* GPERFTOOLS_CONFIG_H_ */
" @ONLY)

set(_gperftools_common_defs
    HAVE_CONFIG_H
    FORCED_FRAME_POINTERS)
if (OS_LINUX AND ARCH_AARCH64)
    # --enable-frame-pointers only selects the FP unwinder on x86 in 2.18.1;
    # force the FP unwinder on Linux aarch64 so SIGPROF stays out of libgcc and
    # glibc's loader lock.
    list(APPEND _gperftools_common_defs TCMALLOC_DONT_PREFER_LIBUNWIND=1)
endif()

# Shared libcommon + libstacktrace objects included in both libtcmalloc.a and
# libprofiler.a, compiled once.
add_library(gperftools_common_obj OBJECT
    "${_gperftools_dir}/src/base/logging.cc"
    "${_gperftools_dir}/src/base/generic_writer.cc"
    "${_gperftools_dir}/src/base/sysinfo.cc"
    "${_gperftools_dir}/src/base/proc_maps_iterator.cc"
    "${_gperftools_dir}/src/base/dynamic_annotations.cc"
    "${_gperftools_dir}/src/base/spinlock.cc"
    "${_gperftools_dir}/src/base/spinlock_internal.cc"
    "${_gperftools_dir}/src/stacktrace.cc"
    "${_gperftools_dir}/src/base/elf_mem_image.cc"
    "${_gperftools_dir}/src/base/vdso_support.cc")

target_include_directories(gperftools_common_obj BEFORE PRIVATE
    "${_gperftools_gen_dir}"
    "${_gperftools_dir}/src")
target_compile_definitions(gperftools_common_obj PRIVATE ${_gperftools_common_defs})
target_compile_options(gperftools_common_obj PRIVATE -fsized-deallocation)

add_library(tcmalloc STATIC
    $<TARGET_OBJECTS:gperftools_common_obj>
    "${_gperftools_dir}/src/base/low_level_alloc.cc"
    "${_gperftools_dir}/src/tcmalloc.cc"
    "${_gperftools_dir}/src/common.cc"
    "${_gperftools_dir}/src/internal_logging.cc"
    "${_gperftools_dir}/src/system-alloc.cc"
    "${_gperftools_dir}/src/memfs_malloc.cc"
    "${_gperftools_dir}/src/safe_strerror.cc"
    "${_gperftools_dir}/src/central_freelist.cc"
    "${_gperftools_dir}/src/page_heap.cc"
    "${_gperftools_dir}/src/sampler.cc"
    "${_gperftools_dir}/src/span.cc"
    "${_gperftools_dir}/src/stack_trace_table.cc"
    "${_gperftools_dir}/src/static_vars.cc"
    "${_gperftools_dir}/src/thread_cache.cc"
    "${_gperftools_dir}/src/thread_cache_ptr.cc"
    "${_gperftools_dir}/src/malloc_hook.cc"
    "${_gperftools_dir}/src/malloc_extension.cc"
    "${_gperftools_dir}/src/heap-profile-table.cc"
    "${_gperftools_dir}/src/heap-profiler.cc"
    "${_gperftools_dir}/src/emergency_malloc.cc"
    "${_gperftools_dir}/src/malloc_backtrace.cc"
    "${_gperftools_dir}/src/heap-checker-stub.cc")
set_target_properties(tcmalloc PROPERTIES OUTPUT_NAME tcmalloc)
target_include_directories(tcmalloc BEFORE PRIVATE
    "${_gperftools_gen_dir}"
    "${_gperftools_dir}/src")
target_include_directories(tcmalloc SYSTEM INTERFACE "${_gperftools_inc_root}")
target_compile_definitions(tcmalloc PRIVATE
    ${_gperftools_common_defs}
    ENABLE_EMERGENCY_MALLOC)
target_compile_options(tcmalloc PRIVATE
    -fsized-deallocation
    -fno-builtin-malloc
    -fno-builtin-free
    -fno-builtin-realloc
    -fno-builtin-calloc
    -fno-builtin-cfree
    -fno-builtin-memalign
    -fno-builtin-posix_memalign
    -fno-builtin-valloc
    -fno-builtin-pvalloc)
target_link_libraries(tcmalloc PUBLIC pthread)

add_library(pprof STATIC
    $<TARGET_OBJECTS:gperftools_common_obj>
    "${_gperftools_dir}/src/profiler.cc"
    "${_gperftools_dir}/src/profile-handler.cc"
    "${_gperftools_dir}/src/profiledata.cc")
set_target_properties(pprof PROPERTIES OUTPUT_NAME profiler)
target_include_directories(pprof BEFORE PRIVATE
    "${_gperftools_gen_dir}"
    "${_gperftools_dir}/src")
target_include_directories(pprof SYSTEM INTERFACE "${_gperftools_inc_root}")
target_compile_definitions(pprof PRIVATE ${_gperftools_common_defs})
target_compile_options(pprof PRIVATE -fsized-deallocation)
target_link_libraries(pprof PUBLIC pthread)

tp_alias(profiler pprof)
