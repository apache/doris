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

# glog 0.6.0 (with Doris glog-0.6.0.patch + source-build 01..03 patches).
# Matches build_glog in build-thirdparty.sh: WITH_GFLAGS=ON, WITH_CUSTOM_PREFIX=ON,
# WITH_UNWIND=OFF (uses C++ runtime _Unwind_Backtrace instead of GNU libunwind,
# which also keeps MSAN/TSAN free of uninstrumented libunwind), WITH_TLS=OFF
# (avoids TLS destructor use-after-free, google/glog#978).

tp_require_source(GLOG)
set(_glog_dir "${TP_GLOG_DIR}")
set(_glog_priv_dir "${CMAKE_CURRENT_BINARY_DIR}/glog")

function(_glog_configure src_dir priv_dir inc_dir)
    set(ac_cv_cxx11_chrono 1)
    set(ac_cv_cxx11_atomic 1)
    set(ac_cv_have_unistd_h 1)
    set(ac_cv_have_stdint_h 1)
    set(ac_cv_have_systypes_h 1)
    set(ac_cv_have_inttypes_h 1)
    set(ac_cv_have_libgflags 1)
    set(ac_cv_have_uint16_t 1)
    set(ac_cv_have_u_int16_t 1)
    set(ac_cv_have___uint16 0)
    set(ac_cv_have___builtin_expect 1)
    set(ac_cv_have_glog_export 1)
    set(ac_cv_cxx11_nullptr_t 1)
    set(ac_cv_cxx11_constexpr 1)
    set(ac_cv___attribute___noreturn "__attribute__((noreturn))")
    set(ac_cv___attribute___noinline "__attribute__((noinline))")
    set(ac_cv___attribute___printf_4_5 "__attribute__((__format__(__printf__, 4, 5)))")
    set(ac_cv_cxx_using_operator 1)
    set(ac_google_start_namespace "namespace google {")
    set(ac_google_end_namespace "}")
    set(ac_google_namespace "google")

    file(MAKE_DIRECTORY "${inc_dir}" "${priv_dir}")
    configure_file("${src_dir}/src/glog/logging.h.in" "${inc_dir}/logging.h" @ONLY)
    configure_file("${src_dir}/src/glog/raw_logging.h.in" "${inc_dir}/raw_logging.h" @ONLY)
    configure_file("${src_dir}/src/glog/stl_logging.h.in" "${inc_dir}/stl_logging.h" @ONLY)
    configure_file("${src_dir}/src/glog/vlog_is_on.h.in" "${inc_dir}/vlog_is_on.h" @ONLY)

    set(GOOGLE_NAMESPACE "google")
    set(_START_GOOGLE_NAMESPACE_ "namespace google {")
    set(_END_GOOGLE_NAMESPACE_ "}")
    set(STL_NAMESPACE "std")
    set(SIZEOF_VOID_P 8)

    set(HAVE_DLADDR 1)
    set(HAVE_SNPRINTF 1)
    set(HAVE_DLFCN_H 1)
    set(HAVE_EXECINFO_H 1)
    set(HAVE_FCNTL 1)
    set(HAVE_GLOB_H 1)
    set(HAVE_INTTYPES_H 1)
    set(HAVE_LIB_GFLAGS 1)
    set(HAVE_MEMORY_H 1)
    set(HAVE_NAMESPACES 1)
    set(HAVE_PREAD 1)
    set(HAVE_PTHREAD 1)
    set(HAVE_PWD_H 1)
    set(HAVE_PWRITE 1)
    set(HAVE_RWLOCK 1)
    set(HAVE_SIGACTION 1)
    set(HAVE_SIGALTSTACK 1)
    set(HAVE_STDINT_H 1)
    set(HAVE_STRINGS_H 1)
    set(HAVE_SYSLOG_H 1)
    set(HAVE_SYS_STAT_H 1)
    set(HAVE_SYS_SYSCALL_H 1)
    set(HAVE_SYS_TIME_H 1)
    set(HAVE_SYS_TYPES_H 1)
    set(HAVE_SYS_UCONTEXT_H 1)
    set(HAVE_SYS_UTSNAME_H 1)
    set(HAVE_SYS_WAIT_H 1)
    set(HAVE_UNISTD_H 1)
    set(HAVE_UNWIND_H 1)
    set(HAVE__UNWIND_BACKTRACE 1)
    set(HAVE_USING_OPERATOR 1)
    set(HAVE___ATTRIBUTE__ 1)
    set(HAVE___BUILTIN_EXPECT 1)
    set(HAVE___SYNC_VAL_COMPARE_AND_SWAP 1)
    set(HAVE_SYMBOLIZE 1)
    set(HAVE_LOCALTIME_R 1)
    set(HAVE_GMTIME_R 1)
    set(HAVE_ALIGNED_STORAGE 1)
    set(HAVE_CXX11_ATOMIC 1)
    set(HAVE_CXX11_CHRONO 1)
    set(HAVE_CXX11_NULLPTR_T 1)

    if (OS_LINUX)
        set(HAVE_SYSCALL_H 1)
        set(HAVE_UCONTEXT_H 1)
    elseif (OS_MACOSX)
        # macOS deprecates syscall(SYS_gettid) and has no <syscall.h>.
        set(HAVE_PTHREAD_THREADID_NP 1)
    endif()

    configure_file("${src_dir}/src/config.h.cmake.in" "${priv_dir}/config.h")
endfunction()

_glog_configure("${_glog_dir}" "${_glog_priv_dir}" "${TP_INCLUDE_DIR}/glog")

tp_stage_files(glog
    "${_glog_dir}/src/glog/log_severity.h"
    "${_glog_dir}/src/glog/platform.h")

tp_write_header(glog/export.h [[

#ifndef GLOG_EXPORT_H
#define GLOG_EXPORT_H

#ifdef GLOG_STATIC_DEFINE
#  define GLOG_EXPORT
#  define GLOG_NO_EXPORT
#else
#  ifndef GLOG_EXPORT
#    ifdef GOOGLE_GLOG_IS_A_DLL
        /* We are building this library */
#      define GLOG_EXPORT 
#    else
        /* We are using this library */
#      define GLOG_EXPORT 
#    endif
#  endif

#  ifndef GLOG_NO_EXPORT
#    define GLOG_NO_EXPORT 
#  endif
#endif

#ifndef GLOG_DEPRECATED
#  define GLOG_DEPRECATED __attribute__ ((__deprecated__))
#endif

#ifndef GLOG_DEPRECATED_EXPORT
#  define GLOG_DEPRECATED_EXPORT GLOG_EXPORT GLOG_DEPRECATED
#endif

#ifndef GLOG_DEPRECATED_NO_EXPORT
#  define GLOG_DEPRECATED_NO_EXPORT GLOG_NO_EXPORT GLOG_DEPRECATED
#endif

#if 0 /* DEFINE_NO_DEPRECATED */
#  ifndef GLOG_NO_DEPRECATED
#    define GLOG_NO_DEPRECATED
#  endif
#endif

#endif /* GLOG_EXPORT_H */
]])

add_library(glog STATIC
    "${_glog_dir}/src/demangle.cc"
    "${_glog_dir}/src/logging.cc"
    "${_glog_dir}/src/raw_logging.cc"
    "${_glog_dir}/src/symbolize.cc"
    "${_glog_dir}/src/utilities.cc"
    "${_glog_dir}/src/vlog_is_on.cc"
    "${_glog_dir}/src/signalhandler.cc")
target_include_directories(glog BEFORE PRIVATE
    "${_glog_priv_dir}"
    "${_glog_dir}/src")
target_include_directories(glog SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(glog
    PUBLIC GLOG_CUSTOM_PREFIX_SUPPORT
    PRIVATE GLOG_NO_SYMBOLIZE_DETECTION)
if (CMAKE_BUILD_TYPE MATCHES "^(TSAN|MSAN)$")
    # glibc's tzset() is not instrumented and gives false reports. Other builds keep localtime_r(),
    # because CCTZ does not know POSIX rules such as TZ=EST5EDT,M3.2.0,M11.1.0 and falls back to UTC.
    target_compile_definitions(glog PRIVATE GLOG_USE_CCTZ)
endif()

find_package(Threads REQUIRED)
target_link_libraries(glog PUBLIC gflags Threads::Threads PRIVATE cctz)

tp_alias(glog::glog glog)

set(_glog_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/glog")
file(CONFIGURE OUTPUT "${_glog_cmake_dir}/glog-config.cmake" CONTENT [[
set(glog_FOUND TRUE)
set(GLOG_FOUND TRUE)
set(GLOG_INCLUDE_DIR "@TP_INCLUDE_DIR@")
set(GLOG_INCLUDE_DIRS "@TP_INCLUDE_DIR@")
set(GLOG_LIBRARIES glog::glog)
]] @ONLY)
file(CONFIGURE OUTPUT "${_glog_cmake_dir}/glog-config-version.cmake" CONTENT [[
set(PACKAGE_VERSION "0.6.0")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(glog_DIR "${_glog_cmake_dir}" CACHE PATH "" FORCE)
