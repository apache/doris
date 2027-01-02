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

# Boost 1.81.0 built directly in CMake without bootstrap.sh or b2.
#
# Targets:
#   boost_headers (Boost::headers, Boost::boost)
#   boost_<comp> and Boost::<comp> for:
#     system, date_time, container, exception, atomic, chrono, thread,
#     filesystem, random, regex, program_options, iostreams, locale, timer,
#     serialization, wserialization, context,
#     stacktrace_noop, stacktrace_basic, stacktrace_addr2line,
#     stacktrace_backtrace (when libbacktrace is enabled).
# Headers: <boost/...> staged via symlink into ${TP_INCLUDE_DIR}/boost.

tp_require_source(BOOST)
find_package(Threads REQUIRED)

set(_boost_dir "${TP_BOOST_DIR}")
tp_stage_dir("${_boost_dir}/boost" boost)

add_library(boost_headers INTERFACE)
target_include_directories(boost_headers SYSTEM INTERFACE "${TP_INCLUDE_DIR}")

# Upstream BoostConfig.cmake exposes Boost::<comp> as IMPORTED targets rather
# than ALIASes, and Arrow's ThirdpartyToolchain.cmake mutates them via
# target_link_libraries(Boost::<comp> INTERFACE Boost::disable_autolinking),
# which CMake forbids on ALIAS targets. Using INTERFACE IMPORTED GLOBAL targets
# satisfies both direct target_link_libraries(... Boost::<comp>) consumers
# (Doris BE, Avro) and Arrow's target mutation.
function(_boost_expose_namespace _ns_target _real_target)
    if (NOT TARGET ${_ns_target})
        add_library(${_ns_target} INTERFACE IMPORTED GLOBAL)
        target_link_libraries(${_ns_target} INTERFACE ${_real_target})
    endif()
endfunction()

_boost_expose_namespace(Boost::headers boost_headers)
_boost_expose_namespace(Boost::boost boost_headers)

if (NOT TARGET Boost::disable_autolinking)
    add_library(Boost::disable_autolinking INTERFACE IMPORTED GLOBAL)
    target_compile_definitions(Boost::disable_autolinking INTERFACE BOOST_ALL_NO_LIB)
endif()
if (NOT TARGET Boost::dynamic_linking)
    add_library(Boost::dynamic_linking INTERFACE IMPORTED GLOBAL)
endif()
if (NOT TARGET Boost::diagnostic_definitions)
    add_library(Boost::diagnostic_definitions INTERFACE IMPORTED GLOBAL)
endif()

function(_boost_add_component _comp)
    cmake_parse_arguments(_a "" "" "SOURCES;PUB_DEFS;PRIV_DEFS;PUB_LIBS;PRIV_LIBS;PRIV_INCS" ${ARGN})
    add_library(boost_${_comp} STATIC ${_a_SOURCES})
    set_target_properties(boost_${_comp} PROPERTIES OUTPUT_NAME boost_${_comp})
    target_include_directories(boost_${_comp} BEFORE PRIVATE "${_boost_dir}" ${_a_PRIV_INCS})
    target_include_directories(boost_${_comp} SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
    target_compile_definitions(boost_${_comp}
        PUBLIC BOOST_ALL_NO_LIB ${_a_PUB_DEFS}
        PRIVATE ${_a_PRIV_DEFS})
    if (_a_PUB_LIBS)
        target_link_libraries(boost_${_comp} PUBLIC ${_a_PUB_LIBS})
    endif()
    if (_a_PRIV_LIBS)
        target_link_libraries(boost_${_comp} PRIVATE ${_a_PRIV_LIBS})
    endif()
    _boost_expose_namespace(Boost::${_comp} boost_${_comp})
endfunction()

# --- core Doris BE / Avro components -----------------------------------------
_boost_add_component(system
    SOURCES
        "${_boost_dir}/libs/system/src/error_code.cpp"
    PUB_DEFS
        BOOST_SYSTEM_NO_LIB
        BOOST_SYSTEM_STATIC_LINK
    PRIV_DEFS
        BOOST_SYSTEM_SOURCE)

_boost_add_component(date_time
    SOURCES
        "${_boost_dir}/libs/date_time/src/gregorian/greg_month.cpp"
    PUB_DEFS
        BOOST_DATE_TIME_NO_LIB
        BOOST_DATE_TIME_STATIC_LINK
    PRIV_DEFS
        BOOST_DATE_TIME_SOURCE)

_boost_add_component(container
    SOURCES
        "${_boost_dir}/libs/container/src/alloc_lib.c"
        "${_boost_dir}/libs/container/src/dlmalloc.cpp"
        "${_boost_dir}/libs/container/src/global_resource.cpp"
        "${_boost_dir}/libs/container/src/monotonic_buffer_resource.cpp"
        "${_boost_dir}/libs/container/src/pool_resource.cpp"
        "${_boost_dir}/libs/container/src/synchronized_pool_resource.cpp"
        "${_boost_dir}/libs/container/src/unsynchronized_pool_resource.cpp"
    PUB_DEFS
        BOOST_CONTAINER_NO_LIB
        BOOST_CONTAINER_STATIC_LINK)

_boost_add_component(exception
    SOURCES
        "${_boost_dir}/libs/exception/src/clone_current_exception_non_intrusive.cpp")

# --- concurrency & timing (thread, atomic, chrono, timer) --------------------
set(_boost_atomic_srcs "${_boost_dir}/libs/atomic/src/lock_pool.cpp")
set(_boost_atomic_priv_defs BOOST_ATOMIC_SOURCE)
if (ARCH_AMD64)
    list(APPEND _boost_atomic_srcs
        "${_boost_dir}/libs/atomic/src/find_address_sse2.cpp"
        "${_boost_dir}/libs/atomic/src/find_address_sse41.cpp")
    list(APPEND _boost_atomic_priv_defs
        BOOST_ATOMIC_USE_SSE2
        BOOST_ATOMIC_USE_SSE41)
endif()
_boost_add_component(atomic
    SOURCES ${_boost_atomic_srcs}
    PRIV_INCS "${_boost_dir}/libs/atomic/src"
    PUB_DEFS BOOST_ATOMIC_NO_LIB BOOST_ATOMIC_STATIC_LINK
    PRIV_DEFS ${_boost_atomic_priv_defs}
    PUB_LIBS Threads::Threads)

_boost_add_component(chrono
    SOURCES
        "${_boost_dir}/libs/chrono/src/chrono.cpp"
        "${_boost_dir}/libs/chrono/src/process_cpu_clocks.cpp"
        "${_boost_dir}/libs/chrono/src/thread_clock.cpp"
    PUB_DEFS
        BOOST_CHRONO_NO_LIB
        BOOST_CHRONO_STATIC_LINK
    PUB_LIBS
        boost_system)

_boost_add_component(thread
    SOURCES
        "${_boost_dir}/libs/thread/src/pthread/thread.cpp"
        "${_boost_dir}/libs/thread/src/pthread/once.cpp"
        "${_boost_dir}/libs/thread/src/future.cpp"
    PUB_DEFS
        BOOST_THREAD_NO_LIB
        BOOST_THREAD_STATIC_LINK
        BOOST_THREAD_POSIX
        BOOST_THREAD_USE_LIB
    PRIV_DEFS
        BOOST_THREAD_SOURCE
        BOOST_THREAD_BUILD_LIB
    PUB_LIBS
        boost_atomic
        boost_chrono
        boost_container
        boost_date_time
        boost_exception
        boost_system
        Threads::Threads)

_boost_add_component(timer
    SOURCES
        "${_boost_dir}/libs/timer/src/auto_timers_construction.cpp"
        "${_boost_dir}/libs/timer/src/cpu_timer.cpp"
    PUB_DEFS
        BOOST_TIMER_NO_LIB
        BOOST_TIMER_STATIC_LINK
    PUB_LIBS
        boost_chrono
        boost_system)

# --- filesystem (glibc 2.17 safe: no statx/getrandom/copy_file_range) --------
set(_boost_fs_priv_defs
    BOOST_FILESYSTEM_SOURCE
    BOOST_FILESYSTEM_HAS_POSIX_AT_APIS
    BOOST_FILESYSTEM_HAS_STAT_ST_BLKSIZE)
if (OS_LINUX)
    list(APPEND _boost_fs_priv_defs
        BOOST_FILESYSTEM_HAS_STAT_ST_MTIM
        BOOST_FILESYSTEM_DISABLE_STATX
        BOOST_FILESYSTEM_DISABLE_GETRANDOM
        BOOST_FILESYSTEM_DISABLE_COPY_FILE_RANGE
        BOOST_FILESYSTEM_DISABLE_ARC4RANDOM)
elseif (OS_MACOSX)
    list(APPEND _boost_fs_priv_defs
        BOOST_FILESYSTEM_HAS_STAT_ST_MTIMESPEC
        BOOST_FILESYSTEM_HAS_STAT_ST_BIRTHTIMESPEC)
endif()
_boost_add_component(filesystem
    SOURCES
        "${_boost_dir}/libs/filesystem/src/codecvt_error_category.cpp"
        "${_boost_dir}/libs/filesystem/src/directory.cpp"
        "${_boost_dir}/libs/filesystem/src/exception.cpp"
        "${_boost_dir}/libs/filesystem/src/operations.cpp"
        "${_boost_dir}/libs/filesystem/src/path.cpp"
        "${_boost_dir}/libs/filesystem/src/path_traits.cpp"
        "${_boost_dir}/libs/filesystem/src/portability.cpp"
        "${_boost_dir}/libs/filesystem/src/unique_path.cpp"
        "${_boost_dir}/libs/filesystem/src/utf8_codecvt_facet.cpp"
    PRIV_INCS
        "${_boost_dir}/libs/filesystem/src"
    PUB_DEFS
        BOOST_FILESYSTEM_NO_LIB
        BOOST_FILESYSTEM_STATIC_LINK=1
    PRIV_DEFS
        ${_boost_fs_priv_defs}
    PUB_LIBS
        boost_atomic
        boost_system)

# --- random, regex, program_options, iostreams, locale -----------------------
_boost_add_component(random
    SOURCES
        "${_boost_dir}/libs/random/src/random_device.cpp"
    PUB_DEFS
        BOOST_RANDOM_NO_LIB
        BOOST_RANDOM_STATIC_LINK
    PUB_LIBS
        boost_system)

_boost_add_component(regex
    SOURCES
        "${_boost_dir}/libs/regex/src/posix_api.cpp"
        "${_boost_dir}/libs/regex/src/regex.cpp"
        "${_boost_dir}/libs/regex/src/regex_debug.cpp"
        "${_boost_dir}/libs/regex/src/static_mutex.cpp"
        "${_boost_dir}/libs/regex/src/wide_posix_api.cpp"
    PUB_DEFS
        BOOST_REGEX_NO_LIB
        BOOST_REGEX_STATIC_LINK
    PRIV_DEFS
        BOOST_REGEX_SOURCE)

_boost_add_component(program_options
    SOURCES
        "${_boost_dir}/libs/program_options/src/cmdline.cpp"
        "${_boost_dir}/libs/program_options/src/config_file.cpp"
        "${_boost_dir}/libs/program_options/src/convert.cpp"
        "${_boost_dir}/libs/program_options/src/options_description.cpp"
        "${_boost_dir}/libs/program_options/src/parsers.cpp"
        "${_boost_dir}/libs/program_options/src/positional_options.cpp"
        "${_boost_dir}/libs/program_options/src/split.cpp"
        "${_boost_dir}/libs/program_options/src/utf8_codecvt_facet.cpp"
        "${_boost_dir}/libs/program_options/src/value_semantic.cpp"
        "${_boost_dir}/libs/program_options/src/variables_map.cpp"
        "${_boost_dir}/libs/program_options/src/winmain.cpp"
    PUB_DEFS
        BOOST_PROGRAM_OPTIONS_NO_LIB
        BOOST_PROGRAM_OPTIONS_STATIC_LINK)

set(_boost_iostreams_srcs
    "${_boost_dir}/libs/iostreams/src/file_descriptor.cpp"
    "${_boost_dir}/libs/iostreams/src/mapped_file.cpp")
set(_boost_iostreams_libs "")
if (TARGET libz)
    list(APPEND _boost_iostreams_srcs
        "${_boost_dir}/libs/iostreams/src/gzip.cpp"
        "${_boost_dir}/libs/iostreams/src/zlib.cpp")
    list(APPEND _boost_iostreams_libs libz)
endif()
if (TARGET libbz2)
    list(APPEND _boost_iostreams_srcs "${_boost_dir}/libs/iostreams/src/bzip2.cpp")
    list(APPEND _boost_iostreams_libs libbz2)
endif()
if (TARGET zstd)
    list(APPEND _boost_iostreams_srcs "${_boost_dir}/libs/iostreams/src/zstd.cpp")
    list(APPEND _boost_iostreams_libs zstd)
endif()
_boost_add_component(iostreams
    SOURCES ${_boost_iostreams_srcs}
    PUB_DEFS BOOST_IOSTREAMS_NO_LIB BOOST_IOSTREAMS_STATIC_LINK
    PUB_LIBS boost_random boost_regex ${_boost_iostreams_libs})

_boost_add_component(locale
    SOURCES
        "${_boost_dir}/libs/locale/src/boost/locale/encoding/codepage.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/posix/codecvt.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/posix/collate.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/posix/converter.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/posix/numeric.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/posix/posix_backend.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/shared/date_time.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/shared/format.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/shared/formatting.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/shared/generator.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/shared/ids.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/shared/localization_backend.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/shared/message.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/shared/mo_lambda.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/std/codecvt.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/std/collate.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/std/converter.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/std/numeric.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/std/std_backend.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/util/codecvt_converter.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/util/default_locale.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/util/gregorian.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/util/info.cpp"
        "${_boost_dir}/libs/locale/src/boost/locale/util/locale_data.cpp"
    PRIV_INCS
        "${_boost_dir}/libs/locale/src"
    PUB_DEFS
        BOOST_LOCALE_NO_LIB
        BOOST_LOCALE_STATIC_LINK
    PRIV_DEFS
        BOOST_LOCALE_SOURCE
        BOOST_LOCALE_WITH_ICONV=1
        BOOST_LOCALE_NO_WINAPI_BACKEND=1
    PUB_LIBS
        boost_thread
        $<$<BOOL:${OS_MACOSX}>:iconv>)

# --- serialization, context, stacktrace --------------------------------------
_boost_add_component(serialization
    SOURCES
        "${_boost_dir}/libs/serialization/src/archive_exception.cpp"
        "${_boost_dir}/libs/serialization/src/basic_archive.cpp"
        "${_boost_dir}/libs/serialization/src/basic_iarchive.cpp"
        "${_boost_dir}/libs/serialization/src/basic_iserializer.cpp"
        "${_boost_dir}/libs/serialization/src/basic_oarchive.cpp"
        "${_boost_dir}/libs/serialization/src/basic_oserializer.cpp"
        "${_boost_dir}/libs/serialization/src/basic_pointer_iserializer.cpp"
        "${_boost_dir}/libs/serialization/src/basic_pointer_oserializer.cpp"
        "${_boost_dir}/libs/serialization/src/basic_serializer_map.cpp"
        "${_boost_dir}/libs/serialization/src/basic_text_iprimitive.cpp"
        "${_boost_dir}/libs/serialization/src/basic_text_oprimitive.cpp"
        "${_boost_dir}/libs/serialization/src/basic_xml_archive.cpp"
        "${_boost_dir}/libs/serialization/src/binary_iarchive.cpp"
        "${_boost_dir}/libs/serialization/src/binary_oarchive.cpp"
        "${_boost_dir}/libs/serialization/src/codecvt_null.cpp"
        "${_boost_dir}/libs/serialization/src/extended_type_info.cpp"
        "${_boost_dir}/libs/serialization/src/extended_type_info_no_rtti.cpp"
        "${_boost_dir}/libs/serialization/src/extended_type_info_typeid.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_binary_iarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_binary_oarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_iarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_oarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_text_iarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_text_oarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_xml_iarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_xml_oarchive.cpp"
        "${_boost_dir}/libs/serialization/src/stl_port.cpp"
        "${_boost_dir}/libs/serialization/src/text_iarchive.cpp"
        "${_boost_dir}/libs/serialization/src/text_oarchive.cpp"
        "${_boost_dir}/libs/serialization/src/utf8_codecvt_facet.cpp"
        "${_boost_dir}/libs/serialization/src/void_cast.cpp"
        "${_boost_dir}/libs/serialization/src/xml_archive_exception.cpp"
        "${_boost_dir}/libs/serialization/src/xml_grammar.cpp"
        "${_boost_dir}/libs/serialization/src/xml_iarchive.cpp"
        "${_boost_dir}/libs/serialization/src/xml_oarchive.cpp"
    PUB_DEFS
        BOOST_SERIALIZATION_NO_LIB
        BOOST_SERIALIZATION_STATIC_LINK)

_boost_add_component(wserialization
    SOURCES
        "${_boost_dir}/libs/serialization/src/basic_text_wiprimitive.cpp"
        "${_boost_dir}/libs/serialization/src/basic_text_woprimitive.cpp"
        "${_boost_dir}/libs/serialization/src/binary_wiarchive.cpp"
        "${_boost_dir}/libs/serialization/src/binary_woarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_text_wiarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_text_woarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_xml_wiarchive.cpp"
        "${_boost_dir}/libs/serialization/src/polymorphic_xml_woarchive.cpp"
        "${_boost_dir}/libs/serialization/src/text_wiarchive.cpp"
        "${_boost_dir}/libs/serialization/src/text_woarchive.cpp"
        "${_boost_dir}/libs/serialization/src/xml_wgrammar.cpp"
        "${_boost_dir}/libs/serialization/src/xml_wiarchive.cpp"
        "${_boost_dir}/libs/serialization/src/xml_woarchive.cpp"
    PUB_DEFS
        BOOST_SERIALIZATION_NO_LIB
        BOOST_SERIALIZATION_STATIC_LINK
    PUB_LIBS
        boost_serialization)

if (ARCH_AMD64)
    if (OS_MACOSX)
        set(_boost_ctx_asm_tag "x86_64_sysv_macho_gas.S")
    else()
        set(_boost_ctx_asm_tag "x86_64_sysv_elf_gas.S")
    endif()
elseif (ARCH_AARCH64)
    if (OS_MACOSX)
        set(_boost_ctx_asm_tag "arm64_aapcs_macho_gas.S")
    else()
        set(_boost_ctx_asm_tag "arm64_aapcs_elf_gas.S")
    endif()
endif()
if (DEFINED _boost_ctx_asm_tag)
    _boost_add_component(context
        SOURCES
            "${_boost_dir}/libs/context/src/asm/make_${_boost_ctx_asm_tag}"
            "${_boost_dir}/libs/context/src/asm/jump_${_boost_ctx_asm_tag}"
            "${_boost_dir}/libs/context/src/asm/ontop_${_boost_ctx_asm_tag}"
            "${_boost_dir}/libs/context/src/posix/stack_traits.cpp"
        PUB_DEFS
            BOOST_CONTEXT_NO_LIB
            BOOST_CONTEXT_STATIC_LINK
            "BOOST_CONTEXT_EXPORT="
        PRIV_DEFS
            BOOST_CONTEXT_SOURCE)
endif()

_boost_add_component(stacktrace_noop
    SOURCES "${_boost_dir}/libs/stacktrace/src/noop.cpp"
    PUB_DEFS BOOST_STACKTRACE_NO_LIB BOOST_STACKTRACE_STATIC_LINK
    PRIV_DEFS BOOST_STACKTRACE_SOURCE)

_boost_add_component(stacktrace_basic
    SOURCES "${_boost_dir}/libs/stacktrace/src/basic.cpp"
    PUB_DEFS BOOST_STACKTRACE_NO_LIB BOOST_STACKTRACE_STATIC_LINK
    PRIV_DEFS BOOST_STACKTRACE_SOURCE
    PUB_LIBS ${CMAKE_DL_LIBS})

_boost_add_component(stacktrace_addr2line
    SOURCES "${_boost_dir}/libs/stacktrace/src/addr2line.cpp"
    PUB_DEFS BOOST_STACKTRACE_NO_LIB BOOST_STACKTRACE_STATIC_LINK
    PRIV_DEFS BOOST_STACKTRACE_SOURCE
    PUB_LIBS ${CMAKE_DL_LIBS})

if (TARGET backtrace)
    _boost_add_component(stacktrace_backtrace
        SOURCES "${_boost_dir}/libs/stacktrace/src/backtrace.cpp"
        PUB_DEFS BOOST_STACKTRACE_NO_LIB BOOST_STACKTRACE_STATIC_LINK
        PRIV_DEFS BOOST_STACKTRACE_SOURCE
        PUB_LIBS backtrace ${CMAKE_DL_LIBS})
endif()

# Also stage a lightweight BoostConfig.cmake under ${THIRDPARTY_DIR}/lib/cmake
# so callers outside thirdparty/ (e.g. be/CMakeLists.txt using Boost_ROOT with
# Boost_NO_BOOST_CMAKE=OFF) resolve directly to our in-graph Boost::* targets.
set(_boost_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/Boost-1.81.0")
file(MAKE_DIRECTORY "${_boost_cmake_dir}")
file(CONFIGURE OUTPUT "${_boost_cmake_dir}/BoostConfigVersion.cmake" CONTENT [=[
set(PACKAGE_VERSION "1.81.0")
if (PACKAGE_FIND_VERSION VERSION_GREATER PACKAGE_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]=] @ONLY)

file(CONFIGURE OUTPUT "${_boost_cmake_dir}/BoostConfig.cmake" CONTENT [=[
set(Boost_FOUND TRUE)
set(BOOST_FOUND TRUE)
set(Boost_VERSION "1.81.0")
set(Boost_VERSION_STRING "1.81.0")
set(Boost_VERSION_MACRO 108100)
set(Boost_MAJOR_VERSION 1)
set(Boost_MINOR_VERSION 81)
set(Boost_SUBMINOR_VERSION 0)
set(Boost_INCLUDE_DIR "@TP_INCLUDE_DIR@")
set(Boost_INCLUDE_DIRS "@TP_INCLUDE_DIR@")
set(Boost_LIBRARIES "")
foreach (_c IN LISTS Boost_FIND_COMPONENTS)
    if (TARGET Boost::${_c})
        set(Boost_${_c}_FOUND TRUE)
        string(TOUPPER "${_c}" _c_uc)
        set(Boost_${_c_uc}_FOUND TRUE)
        set(Boost_${_c_uc}_LIBRARY Boost::${_c})
        list(APPEND Boost_LIBRARIES Boost::${_c})
    elseif (Boost_FIND_REQUIRED_${_c})
        set(Boost_FOUND FALSE)
        message(FATAL_ERROR "Requested Boost component '${_c}' is not defined by boost.cmake")
    endif()
endforeach()
]=] @ONLY)
