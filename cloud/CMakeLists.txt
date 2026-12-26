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

cmake_minimum_required(VERSION 3.25)

project(doris_cloud CXX C ASM)

# Write compile_commands.json
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
include(cppcheck)

# set platforms
if (CMAKE_SYSTEM_PROCESSOR MATCHES "amd64|x86_64")
    set (ARCH_AMD64 1)
endif ()
if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64.*|AARCH64.*|arm64.*)")
    set (ARCH_AARCH64 1)
endif ()
if (ARCH_AARCH64 OR CMAKE_SYSTEM_PROCESSOR MATCHES "arm")
    set (ARCH_ARM 1)
endif ()
if (CMAKE_LIBRARY_ARCHITECTURE MATCHES "i386")
    set (ARCH_I386 1)
endif ()
if ((ARCH_ARM AND NOT ARCH_AARCH64) OR ARCH_I386)
    message (FATAL_ERROR "32bit platforms are not supported")
endif ()

if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(ppc64le.*|PPC64LE.*)")
    set (ARCH_PPC64LE 1)
endif ()

if (CMAKE_SYSTEM_NAME MATCHES "Linux")
    set (OS_LINUX 1)
    add_definitions(-DOS_LINUX)
elseif (CMAKE_SYSTEM_NAME MATCHES "Darwin")
    set (OS_MACOSX 1)
    add_definitions(-DOS_MACOSX -D_DARWIN_C_SOURCE -DBOOST_PROCESS_POSIX_NO_SIGTIMEDWAIT)
    add_compile_options(-UBOOST_POSIX_HAS_SIGTIMEDWAIT
                        "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-include float.h>")
endif ()

if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    set (COMPILER_GCC 1)
elseif (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    set (COMPILER_CLANG 1)
endif ()

# set CMAKE_BUILD_TYPE
if (NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE RELEASE)
endif()

string(TOUPPER ${CMAKE_BUILD_TYPE} CMAKE_BUILD_TYPE)
message(STATUS "Build type is ${CMAKE_BUILD_TYPE}")

# set CMAKE_BUILD_TARGET_ARCH
# use `lscpu | grep 'Architecture' | awk '{print $2}'` only support system which language is en_US.UTF-8
if (CMAKE_CROSSCOMPILING AND CMAKE_SYSTEM_PROCESSOR)
    set(CMAKE_BUILD_TARGET_ARCH "${CMAKE_SYSTEM_PROCESSOR}")
else()
    execute_process(COMMAND bash "-c" "uname -m"
                    OUTPUT_VARIABLE
                    CMAKE_BUILD_TARGET_ARCH
                    OUTPUT_STRIP_TRAILING_WHITESPACE)
endif()
message(STATUS "Build target arch is ${CMAKE_BUILD_TARGET_ARCH}")

# Set dirs
set(BASE_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
get_filename_component(DORIS_REPO_DIR "${BASE_DIR}/.." ABSOLUTE)
if (NOT DEFINED ENV{DORIS_HOME} OR "$ENV{DORIS_HOME}" STREQUAL "")
    set(ENV{DORIS_HOME} "${DORIS_REPO_DIR}")
endif()
set(BUILD_DIR "${CMAKE_CURRENT_BINARY_DIR}")
if (NOT DEFINED GENSRC_DIR)
    set(GENSRC_DIR "${CMAKE_CURRENT_BINARY_DIR}/gensrc")
endif()
set(COMMON_SRC_DIR "${BASE_DIR}/../common")
set(SRC_DIR "${BASE_DIR}/src/")
set(TEST_DIR "${BASE_DIR}/test/")
set(OUTPUT_DIR "${BASE_DIR}/output")
if (NOT DEFINED ENV{DORIS_THIRDPARTY})
    set(ENV{DORIS_THIRDPARTY} "${DORIS_REPO_DIR}/thirdparty")
endif()
set(THIRDPARTY_SRC "$ENV{DORIS_THIRDPARTY}/src")
if (NOT DEFINED UBSAN_IGNORELIST AND EXISTS "${DORIS_REPO_DIR}/conf/ubsan_ignorelist.txt")
    set(UBSAN_IGNORELIST "${DORIS_REPO_DIR}/conf/ubsan_ignorelist.txt")
endif()

option(MAKE_TEST "ON for make unit test or OFF for not" OFF)
message(STATUS "make test: ${MAKE_TEST}")

if (COMPILER_CLANG)
    option(USE_LIBCPP "Use libc++" ON)
else()
    option(USE_LIBCPP "Use libc++" OFF)
endif()
if (OS_MACOSX)
    set(USE_UNWIND OFF)
    set(USE_LIBCPP ON)
else()
    set(USE_UNWIND ON)
endif()
option(USE_JEMALLOC "Use jemalloc" ON)
option(BUILD_AZURE "ON for building azure support for Cloud or OFF for not" OFF)
message(STATUS "build azure: ${BUILD_AZURE}")
if(BUILD_AZURE STREQUAL "ON")
    add_definitions(-DUSE_AZURE)
endif()

if (NOT TARGET tp_headers)
    set(BUILD_RUST_READERS OFF)
endif()
if (NOT DEFINED DORIS_ASAN_ENABLE_UBSAN)
    set(DORIS_ASAN_ENABLE_UBSAN OFF)
endif()
include("${DORIS_REPO_DIR}/cmake/build_mode.cmake")
include("${DORIS_REPO_DIR}/cmake/reproducible_build.cmake")
include("${DORIS_REPO_DIR}/cmake/linker_and_debug.cmake")
message(STATUS "USE_UNWIND is ${USE_UNWIND}")

if (NOT DEFINED THIRDPARTY_DIR)
    set(THIRDPARTY_DIR "${CMAKE_CURRENT_BINARY_DIR}/thirdparty/installed")
endif()

option(ENABLE_TLS "Enable TLS feature module" OFF)
set(TLS_MODULE_DIR "" CACHE STRING "TLS feature module directory under cloud/src")
if (DEFINED CLOUD_ENABLE_TLS)
    set(ENABLE_TLS "${CLOUD_ENABLE_TLS}")
endif()
if (DEFINED CLOUD_TLS_MODULE_DIR)
    set(TLS_MODULE_DIR "${CLOUD_TLS_MODULE_DIR}")
endif()
if (ENABLE_TLS AND "${TLS_MODULE_DIR}" STREQUAL "")
    message(FATAL_ERROR "ENABLE_TLS requires TLS_MODULE_DIR")
endif()

option(ENABLE_SNAPSHOT "Enable Snapshot feature module" OFF)
set(SNAPSHOT_MODULE_DIR "" CACHE STRING "Snapshot feature module directory under cloud/src")
if (DEFINED CLOUD_ENABLE_SNAPSHOT)
    set(ENABLE_SNAPSHOT "${CLOUD_ENABLE_SNAPSHOT}")
endif()
if (DEFINED CLOUD_SNAPSHOT_MODULE_DIR)
    set(SNAPSHOT_MODULE_DIR "${CLOUD_SNAPSHOT_MODULE_DIR}")
endif()
if (ENABLE_SNAPSHOT AND "${SNAPSHOT_MODULE_DIR}" STREQUAL "")
    message(FATAL_ERROR "ENABLE_SNAPSHOT requires SNAPSHOT_MODULE_DIR")
endif()

# Check gcc
if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    if (CMAKE_CXX_COMPILER_VERSION VERSION_LESS "11.0")
        message(FATAL_ERROR "Need GCC version at least 11.0")
    endif()
endif()

if (APPLE)
    # The macOS FDB client uses @rpath/libfdb_c.dylib as its install name.
    set(CMAKE_SKIP_RPATH FALSE)
    set(CMAKE_BUILD_RPATH "${THIRDPARTY_DIR}/lib;@loader_path")
    set(CMAKE_INSTALL_RPATH "@loader_path")
else()
    set(CMAKE_SKIP_RPATH TRUE)
endif()

set(GPERFTOOLS_HOME "${THIRDPARTY_DIR}/gperftools")

list(PREPEND CMAKE_MODULE_PATH "${DORIS_REPO_DIR}/thirdparty/cmake/shims")
set(_cloud_symlink_boundary "${DORIS_REPO_DIR}")
if ("${CMAKE_SOURCE_DIR}" STREQUAL "${BASE_DIR}")
    set(_cloud_symlink_boundary "${BASE_DIR}")
endif()
if (NOT TARGET tp_headers)
    add_subdirectory("${DORIS_REPO_DIR}/thirdparty" "${CMAKE_CURRENT_BINARY_DIR}/thirdparty" EXCLUDE_FROM_ALL)
    set(TP_SUPPRESS_INSTALL OFF)
    doris_relativize_staged_symlinks("${THIRDPARTY_DIR}" "${_cloud_symlink_boundary}")
endif()
if (NOT TARGET doris_gensrc)
    add_subdirectory("${DORIS_REPO_DIR}/gensrc" "${GENSRC_DIR}")
endif()

if (DORIS_IN_TREE_LIBCXX)
    add_compile_options("$<$<COMPILE_LANGUAGE:CXX>:SHELL:${DORIS_LIBCXX_CXX_FLAGS}>")
    if (DORIS_SANITIZER_DYNAMIC_GLIBC)
        add_link_options("LINKER:--no-as-needed,-l:libc.so.6,-l:libm.so.6")
    endif()
endif()

# Set all libraries
include(thirdparty)

set(absl_DIR ${THIRDPARTY_DIR}/lib/cmake/absl)
find_package(absl CONFIG REQUIRED PATHS ${absl_DIR} NO_DEFAULT_PATH)

set(THRIFT_COMPILER "${TP_THRIFT_EXECUTABLE}")

# Check if functions are supported in this platform. All flags will generated
# in gensrc/build/common/env_config.h.
# You can check funcion here which depends on platform. Don't forget add this
# to be/src/common/env_config.h.in
include(CheckFunctionExists)
check_function_exists(sched_getcpu HAVE_SCHED_GETCPU)

# compiler flags that are common across debug/release builds
#  -Wall: Enable all warnings.
#  -Wno-sign-compare: suppress warnings for comparison between signed and unsigned
#    integers
#  -pthread: enable multithreaded malloc
#  -DBOOST_DATE_TIME_POSIX_TIME_STD_CONFIG: enable nanosecond precision for boost
#  -fno-omit-frame-pointers: Keep frame pointer for functions in register
set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -Wall -Wno-sign-compare -pthread -Werror")
set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -fstrict-aliasing -fno-omit-frame-pointer")
set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -std=gnu++20 -D__STDC_FORMAT_MACROS")
set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -DBOOST_DATE_TIME_POSIX_TIME_STD_CONFIG")
set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -DBOOST_SYSTEM_NO_DEPRECATED")
# Enable the cpu and heap profile of brpc
set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -DBRPC_ENABLE_CPU_PROFILER")

add_compile_options(${DORIS_PATH_REMAP_FLAGS})
if (OS_LINUX AND COMPILER_CLANG)
    add_compile_options(-gdwarf-aranges)
endif()
if (DORIS_SPLIT_DWARF_COMPILE_FLAGS)
    add_compile_options("$<$<COMPILE_LANGUAGE:C,CXX>:${DORIS_SPLIT_DWARF_COMPILE_FLAGS}>")
endif()

if (USE_LIBCPP AND COMPILER_CLANG)
    if (NOT DORIS_IN_TREE_LIBCXX)
        set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -stdlib=libc++")
    endif()
    add_definitions(-DUSE_LIBCPP)
endif()

if (COMPILER_GCC)
    # Avoid GCC 11 false alarm
    # https://stackoverflow.com/questions/67584073/gcc-11-false-array-subscript-is-partly-outside-array-bounds-warning
    # https://stackoverflow.com/questions/69426070/gcc-11-order-of-arguments-triggers-false-positive-wstringop-overflow-is-this-bu
    set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -Wno-array-bounds -Wno-stringop-overread")
    add_compile_options(-Wno-stringop-overflow -fdiagnostics-color=always)
endif ()

if (COMPILER_CLANG)
    add_compile_options (-fcolor-diagnostics)
    if (CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL "19.0")
        add_compile_options(-Wno-c2y-extensions)
    endif()
    if (NOT MAKE_TEST)
        add_compile_options(-Qunused-arguments)
    endif()
endif ()

# Compile with jemalloc.
# Adding the option `USE_JEMALLOC=ON sh build.sh` when compiling can turn on building with jemalloc 
if (USE_JEMALLOC)
    set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -DUSE_JEMALLOC")
endif()

if (CMAKE_CXX_COMPILER_VERSION VERSION_GREATER 7.0)
    set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -faligned-new")
endif()

if(BUILD_CHECK_META STREQUAL "ON")
    set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -DBUILD_CHECK_META")
endif()

# For any gcc/clang builds:
set(CXX_GCC_FLAGS "${CXX_GCC_FLAGS} -ggdb -Wno-unused-local-typedefs -gdwarf-5")

set(CMAKE_CXX_FLAGS "${CXX_GCC_FLAGS} ${DORIS_MODE_OPT_FLAGS} ${DORIS_MODE_SANITIZE_FLAGS} ${DORIS_MODE_DEFINES}")
if (DORIS_MODE_SANITIZE_FLAGS MATCHES "-fsanitize=undefined")
    # Cloud does not link Thrift *_types.cpp into CloudGen, while shared
    # common/cpp headers reference Thrift struct declarations whose key-function
    # typeinfo lives in BE's DorisGen; disable only the vptr RTTI check here.
    string(APPEND CMAKE_CXX_FLAGS " -fno-sanitize=vptr")
endif()
if ("${CMAKE_BUILD_TYPE}" STREQUAL "TSAN")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wno-missing-declarations")
endif()

# Add flags that are common across build types
SET(CMAKE_CXX_FLAGS "${CXX_COMMON_FLAGS} ${CMAKE_CXX_FLAGS} ${EXTRA_CXX_FLAGS}")

message(STATUS "Compiler Flags: ${CMAKE_CXX_FLAGS}")

# Thrift requires these two definitions for some types that we use
add_definitions(-DHAVE_INTTYPES_H -DHAVE_NETINET_IN_H)

# Set include dirs
include_directories(
    ${SRC_DIR}/
    ${TEST_DIR}/
)

include_directories(
    SYSTEM
    ${GENSRC_DIR}/
    ${COMMON_SRC_DIR}
    ${THIRDPARTY_DIR}/include
    ${GPERFTOOLS_HOME}/include
)

option(ENABLE_HDFS_STORAGE_VAULT "Enable HDFS storage support" ON)
if (ENABLE_HDFS_STORAGE_VAULT)
    add_compile_definitions(ENABLE_HDFS_STORAGE_VAULT)
    if ("${DORIS_JAVA_HOME}" STREQUAL "")
        set(DORIS_JAVA_HOME "$ENV{JAVA_HOME}")
    endif()

    include_directories(${DORIS_JAVA_HOME}/include)
    if (NOT OS_MACOSX)
        include_directories(${DORIS_JAVA_HOME}/include/linux)
    else()
        include_directories(${DORIS_JAVA_HOME}/include/darwin)
    endif()
endif()

if (NOT OS_MACOSX)
    set(WL_START_GROUP "-Wl,--start-group")
    set(WL_END_GROUP "-Wl,--end-group")
endif()

# Set Doris libraries
if (ENABLE_HDFS_STORAGE_VAULT)
    set(COMMON_THIRDPARTY
        ${COMMON_THIRDPARTY}
        hadoop_hdfs
    )
endif()
add_definitions(-DUSE_HADOOP_HDFS)

# google-cloud-cpp is linked as static archives in thirdparty.cmake, so its
# public Abseil dependencies must be present in the final link group as well.
set(COMMON_THIRDPARTY
    ${COMMON_THIRDPARTY}
    absl::base
    absl::memory
    absl::optional
    absl::span
    absl::str_format
    absl::time
    absl::variant
)

set(DORIS_DEPENDENCIES
    ${DORIS_DEPENDENCIES}
    ${WL_START_GROUP}
    ${COMMON_THIRDPARTY}
    ${WL_END_GROUP}
)

message(STATUS "DORIS_DEPENDENCIES is ${DORIS_DEPENDENCIES}")

# Add all external dependencies. They should come after the project's libs.
set(DORIS_LINK_LIBS
    CloudCommonCPP
    ${DORIS_DEPENDENCIES}
    -lresolv
)

if (DORIS_IN_TREE_LIBCXX)
    list(APPEND DORIS_LINK_LIBS ${DORIS_LIBCXX_LINK_LIBS})
elseif (NOT OS_MACOSX)
    list(APPEND DORIS_LINK_LIBS -static-libstdc++ -static-libgcc)
    if (NOT (USE_LIBCPP AND COMPILER_CLANG))
        list(APPEND DORIS_LINK_LIBS -lstdc++fs)
    endif()
endif()

if (ENABLE_HDFS_STORAGE_VAULT)
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS}
        -L${DORIS_JAVA_HOME}/lib/server
        -ljvm)
    if (OS_MACOSX)
        list(APPEND CMAKE_BUILD_RPATH "${DORIS_JAVA_HOME}/lib/server")
        list(APPEND CMAKE_INSTALL_RPATH "${DORIS_JAVA_HOME}/lib/server")
    endif()
endif()

if (USE_JEMALLOC)
    set(MALLOCLIB jemalloc)
else ()
    set(MALLOCLIB tcmalloc)
endif()

if ("${CMAKE_CXX_COMPILER_ID}" STREQUAL "GNU")
    set(ASAN_LIBS -static-libasan)
    set(LSAN_LIBS -static-liblsan)
    set(UBSAN_LIBS -static-libubsan ${MALLOCLIB})
    set(TSAN_LIBS -static-libtsan)
else ()
    if (OS_LINUX)
        set(UBSAN_LIBS -rtlib=compiler-rt --unwindlib=libgcc ${MALLOCLIB})
    else()
        set(UBSAN_LIBS -rtlib=compiler-rt ${MALLOCLIB})
    endif()
endif ()

# Add sanitize static link flags or tcmalloc
if ("${CMAKE_BUILD_TYPE}" STREQUAL "DEBUG" OR "${CMAKE_BUILD_TYPE}" STREQUAL "RELEASE")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${MALLOCLIB})
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "ASAN" OR "${CMAKE_BUILD_TYPE}" STREQUAL "ASAN_UT")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${ASAN_LIBS})
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "LSAN")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${LSAN_LIBS})
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "UBSAN")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${UBSAN_LIBS})
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "TSAN")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${TSAN_LIBS})
    add_definitions("-DTHREAD_SANITIZER")
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "MSAN")
    add_definitions("-DMEMORY_SANITIZER")
else()
    message(FATAL_ERROR "Unknown build type: ${CMAKE_BUILD_TYPE}")
endif()

if (NOT OS_MACOSX)
    set(_cloud_bfd_probe_flags "")
    if (CMAKE_CXX_COMPILER_TARGET)
        list(APPEND _cloud_bfd_probe_flags "--target=${CMAKE_CXX_COMPILER_TARGET}")
    endif()
    if (CMAKE_SYSROOT)
        list(APPEND _cloud_bfd_probe_flags "--sysroot=${CMAKE_SYSROOT}")
    endif()
    if (NOT _CLOUD_BFD_LIB)
        execute_process(
            COMMAND ${CMAKE_CXX_COMPILER} ${_cloud_bfd_probe_flags} -print-file-name=libbfd.a
            OUTPUT_VARIABLE _cloud_tc_bfd OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
        if (_cloud_tc_bfd AND IS_ABSOLUTE "${_cloud_tc_bfd}" AND EXISTS "${_cloud_tc_bfd}")
            set(_CLOUD_BFD_LIB "${_cloud_tc_bfd}")
        else()
            find_library(_CLOUD_BFD_LIB NAMES libbfd.a bfd)
        endif()
    endif()
    if (NOT _CLOUD_IBERTY_LIB)
        execute_process(
            COMMAND ${CMAKE_CXX_COMPILER} ${_cloud_bfd_probe_flags} -print-file-name=libiberty.a
            OUTPUT_VARIABLE _cloud_tc_iberty OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
        if (_cloud_tc_iberty AND IS_ABSOLUTE "${_cloud_tc_iberty}" AND EXISTS "${_cloud_tc_iberty}")
            set(_CLOUD_IBERTY_LIB "${_cloud_tc_iberty}")
        else()
            find_library(_CLOUD_IBERTY_LIB NAMES libiberty.a iberty)
        endif()
    endif()
    unset(_cloud_bfd_probe_flags)
    if (_CLOUD_BFD_LIB AND _CLOUD_IBERTY_LIB)
        list(APPEND DORIS_LINK_LIBS ${_CLOUD_BFD_LIB} ${_CLOUD_IBERTY_LIB} libz)
    endif()
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS}
        -lrt -lc -lm -ldl -pthread
    )
else()
    list(APPEND DORIS_LINK_LIBS
        -liconv
        "-framework CoreFoundation"
        "-framework Foundation"
        "-framework CoreGraphics"
        "-framework CoreText"
        "-framework SystemConfiguration"
        "-framework Security"
    )
    # brpc probes this optional tcmalloc entry point in builds using other allocators.
    if (USE_JEMALLOC OR (NOT CMAKE_BUILD_TYPE STREQUAL "DEBUG" AND NOT CMAKE_BUILD_TYPE STREQUAL "RELEASE"))
        list(APPEND DORIS_LINK_LIBS "-Wl,-U,_MallocExtension_ReleaseFreeMemory")
    endif()
endif()

if(BUILD_CHECK_META STREQUAL "ON")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} mysqlclient)
endif ()

# Only build static libs
set(BUILD_SHARED_LIBS OFF)

option(ENABLE_CLANG_COVERAGE "coverage option" OFF)
if (ENABLE_CLANG_COVERAGE AND ENABLE_CLANG_COVERAGE STREQUAL ON AND COMPILER_CLANG)
    SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fprofile-instr-generate -fcoverage-mapping")
endif ()

if (MAKE_TEST)
    SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -DUNIT_TEST -fno-access-control -DGTEST_USE_OWN_TR1_TUPLE=0")
    if (COMPILER_GCC)
        SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fprofile-arcs -ftest-coverage")
        SET(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fprofile-arcs -ftest-coverage")
        if (NOT OS_MACOSX)
            SET(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -lgcov")
        endif()
    endif()
    add_definitions(-DBE_TEST)
endif ()

if (ENABLE_INJECTION_POINT)
    add_definitions(-DENABLE_INJECTION_POINT)
endif()

# enable glog custom prefix
add_definitions(-DGLOG_CUSTOM_PREFIX_SUPPORT)

set(FDB_VERSIONS "7.1.57" "7.3.69")
set(FDB_DEFAULT_VERSION "7.1.57")
include(install_fdb)
doris_relativize_staged_symlinks("${THIRDPARTY_DIR}" "${_cloud_symlink_boundary}")
set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -lfdb_c -L${THIRDPARTY_DIR}/lib")

set(DORIS_CLOUD_LIBS
    CloudGen
    CloudCommon
    MetaService
    MetaStore
    ResourceManager
    Recycler
    RateLimiter
    Snapshot
)

if (ENABLE_SNAPSHOT)
    add_subdirectory(${SRC_DIR}/${SNAPSHOT_MODULE_DIR})
endif()
if (DORIS_ADDITIONAL_DEFINITIONS)
    add_definitions(${DORIS_ADDITIONAL_DEFINITIONS})
endif()

add_subdirectory(${SRC_DIR}/common)
add_subdirectory(${SRC_DIR}/gen-cpp)
add_subdirectory(${SRC_DIR}/meta-service)
add_subdirectory(${SRC_DIR}/meta-store)
add_subdirectory(${SRC_DIR}/recycler)
add_subdirectory(${SRC_DIR}/rate-limiter)
add_subdirectory(${SRC_DIR}/resource-manager)
add_subdirectory(${SRC_DIR}/snapshot)

# Set libraries for doris_cloud
set(DORIS_LINK_LIBS
    ${WL_START_GROUP}
    ${DORIS_CLOUD_LIBS}
    ${WL_END_GROUP}
    ${DORIS_LINK_LIBS})

# Set libraries for test
set (TEST_LINK_LIBS ${DORIS_LINK_LIBS}
    ${WL_START_GROUP}
    gmock
    gtest
    gtest_main
    ${WL_END_GROUP}
    ${DORIS_LIBCXX_LINK_LIBS}
)

if (MAKE_TEST)
    add_subdirectory(${TEST_DIR})
endif ()

set(DORIS_COMMON_CPP_TARGET CloudCommonCPP)
add_subdirectory(${COMMON_SRC_DIR}/cpp ${BUILD_DIR}/src/common_cpp)

if (NOT MAKE_TEST)
    add_executable(doris_cloud src/main.cpp)

    # This permits libraries loaded by dlopen to link to the symbols in the program.
    set_target_properties(doris_cloud PROPERTIES ENABLE_EXPORTS 1)
    target_link_libraries(doris_cloud ${DORIS_LINK_LIBS})

    if (OS_LINUX AND GLIBC_COMPATIBILITY AND DORIS_IN_TREE_LIBCXX)
        # The same check as for BE. A libstdc++ build does not pass it: std::random_device of the
        # toolchain's libstdc++ needs getentropy() from glibc 2.25.
        set(GLIBC_COMPATIBILITY_CHECK
            "${BASE_DIR}/../be/cmake/check_glibc_compatibility.cmake")
        set_property(TARGET doris_cloud APPEND PROPERTY LINK_DEPENDS
            "${GLIBC_COMPATIBILITY_CHECK}")
        add_custom_command(TARGET doris_cloud POST_BUILD
            COMMAND "${CMAKE_COMMAND}"
                "-DARTIFACT=$<TARGET_FILE:doris_cloud>"
                "-DOBJDUMP=${CMAKE_OBJDUMP}"
                "-DBASELINE=2.17"
                -P "${GLIBC_COMPATIBILITY_CHECK}"
            COMMENT "Checking that doris_cloud requires no glibc symbols newer than GLIBC_2.17"
            VERBATIM)
    endif()

    install(DIRECTORY DESTINATION ${OUTPUT_DIR}/lib)
    install(TARGETS doris_cloud DESTINATION ${OUTPUT_DIR}/lib)

    if ("${STRIP_DEBUG_INFO}" STREQUAL "ON")
        add_custom_command(TARGET doris_cloud POST_BUILD
            COMMAND ${CMAKE_OBJCOPY} --only-keep-debug $<TARGET_FILE:doris_cloud> $<TARGET_FILE:doris_cloud>.dbg
            COMMAND ${CMAKE_STRIP} --strip-debug --strip-unneeded $<TARGET_FILE:doris_cloud>
            COMMAND ${CMAKE_OBJCOPY} --add-gnu-debuglink=$<TARGET_FILE:doris_cloud>.dbg $<TARGET_FILE:doris_cloud>
            )

        install(DIRECTORY DESTINATION ${OUTPUT_DIR}/lib/debug_info/)
        install(FILES $<TARGET_FILE:doris_cloud>.dbg DESTINATION ${OUTPUT_DIR}/lib/debug_info/)
    endif()
endif()


message("install files at ${OUTPUT_DIR}")
install(DIRECTORY DESTINATION ${OUTPUT_DIR})
install(DIRECTORY DESTINATION ${OUTPUT_DIR}/bin)
install(DIRECTORY DESTINATION ${OUTPUT_DIR}/conf)
install(DIRECTORY DESTINATION ${OUTPUT_DIR}/lib)

install(FILES
    ${BASE_DIR}/script/start.sh
    ${BASE_DIR}/script/stop.sh
    PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE
    GROUP_READ GROUP_WRITE GROUP_EXECUTE
    WORLD_READ WORLD_EXECUTE
    DESTINATION ${OUTPUT_DIR}/bin)

install(FILES
    ${BASE_DIR}/conf/doris_cloud.conf
    ${BASE_DIR}/conf/asan_suppr.conf
    ${BASE_DIR}/conf/lsan_suppr.conf
    ${BASE_DIR}/conf/tsan_suppr.conf
    ${BASE_DIR}/conf/ubsan_suppr.conf
    DESTINATION ${OUTPUT_DIR}/conf)

install(FILES
    ${THIRDPARTY_DIR}/lib/${FDB_LIBRARY_NAME}
    PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE
    GROUP_READ GROUP_WRITE GROUP_EXECUTE
    WORLD_READ WORLD_EXECUTE
    DESTINATION ${OUTPUT_DIR}/lib)

foreach(version ${FDB_VERSIONS})
    if (version STREQUAL ${FDB_DEFAULT_VERSION})
        continue()
    endif()

    string(REPLACE "." "_" version_underscored ${version})
    install(FILES
        ${FDB_LIB_SO_${version_underscored}}
        PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE
        GROUP_READ GROUP_WRITE GROUP_EXECUTE
        WORLD_READ WORLD_EXECUTE
        DESTINATION ${OUTPUT_DIR}/lib/fdb/${version})
endforeach()

function(_doris_cloud_add_header_deps_recursive _dir)
    if ("${_dir}" MATCHES "/(thirdparty|gensrc)(/|$)")
        return()
    endif()
    get_property(_tgts DIRECTORY "${_dir}" PROPERTY BUILDSYSTEM_TARGETS)
    foreach (_tgt IN LISTS _tgts)
        get_target_property(_tgt_type "${_tgt}" TYPE)
        if (_tgt_type MATCHES "^(STATIC_LIBRARY|SHARED_LIBRARY|MODULE_LIBRARY|OBJECT_LIBRARY|EXECUTABLE)$")
            foreach (_hdr_dep IN ITEMS tp_headers doris_gensrc)
                if (TARGET ${_hdr_dep} AND NOT "${_tgt}" STREQUAL "${_hdr_dep}")
                    add_dependencies("${_tgt}" "${_hdr_dep}")
                endif()
            endforeach()
        endif()
    endforeach()
    get_property(_subdirs DIRECTORY "${_dir}" PROPERTY SUBDIRECTORIES)
    foreach (_subdir IN LISTS _subdirs)
        _doris_cloud_add_header_deps_recursive("${_subdir}")
    endforeach()
endfunction()
_doris_cloud_add_header_deps_recursive("${CMAKE_CURRENT_SOURCE_DIR}")
foreach (_hdr_dep IN ITEMS tp_headers doris_gensrc)
    if (TARGET CloudCommonCPP AND TARGET ${_hdr_dep})
        add_dependencies(CloudCommonCPP ${_hdr_dep})
    endif()
endforeach()
