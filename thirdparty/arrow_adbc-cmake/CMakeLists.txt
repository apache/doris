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

# Apache Arrow ADBC 24 (1.12.0).
#
# Targets:
#   adbc_driver_manager (STATIC, libadbc_driver_manager.a, linked into doris_be)
#   adbc_driver_sqlite  (SHARED, ${THIRDPARTY_DIR}/lib64/libadbc_driver_sqlite.{so,dylib},
#                        statically embeds vendored sqlite3/nanoarrow/fmt for BE UTs)
#   adbc_driver_jni     (SHARED, ${THIRDPARTY_DIR}/lib64/libadbc_driver_jni.{so,dylib},
#                        always uninstrumented for dlopen inside FE's Java JVM)
# Optional configure-time companion:
#   ${THIRDPARTY_DIR}/lib64/libadbc_driver_flightsql.so (when TP_ARROW_ADBC_FLIGHTSQL_DIR exists)

tp_require_source(ARROW_ADBC)
find_package(Threads REQUIRED)

set(_arrow_adbc_dir "${TP_ARROW_ADBC_DIR}")
set(_arrow_adbc_lib64_dir "${THIRDPARTY_DIR}/lib64")
file(MAKE_DIRECTORY "${_arrow_adbc_lib64_dir}")

# --- Stage public headers matching golden thirdparty/installed/include --------
tp_stage_files(.
    "${_arrow_adbc_dir}/c/include/adbc.h"
    "${_arrow_adbc_dir}/c/include/adbc_driver_manager.h")
tp_stage_files(arrow-adbc
    "${_arrow_adbc_dir}/c/include/arrow-adbc/adbc.h"
    "${_arrow_adbc_dir}/c/include/arrow-adbc/adbc_driver_manager.h")
tp_stage_files(arrow-adbc/driver
    "${_arrow_adbc_dir}/c/include/arrow-adbc/driver/sqlite.h")

# --- (a) adbc_driver_manager (STATIC) -----------------------------------------
set(_arrow_adbc_mgr_srcs
    "${_arrow_adbc_dir}/c/driver_manager/adbc_driver_manager.cc"
    "${_arrow_adbc_dir}/c/driver_manager/adbc_driver_manager_api.cc"
    "${_arrow_adbc_dir}/c/driver_manager/adbc_driver_manager_driver_loading.cc"
    "${_arrow_adbc_dir}/c/driver_manager/adbc_driver_manager_profiles.cc")

add_library(adbc_driver_manager STATIC ${_arrow_adbc_mgr_srcs})
target_include_directories(adbc_driver_manager BEFORE PRIVATE
    "${_arrow_adbc_dir}/c"
    "${_arrow_adbc_dir}/c/include"
    "${_arrow_adbc_dir}/c/vendor"
    "${_arrow_adbc_dir}/c/driver")
target_include_directories(adbc_driver_manager SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(adbc_driver_manager PRIVATE
    ADBC_EXPORTING
    ADBC_CONDA_BUILD=0)
target_link_libraries(adbc_driver_manager PUBLIC ${CMAKE_DL_LIBS})

tp_alias(adbc_driver_manager_static adbc_driver_manager)
tp_alias(AdbcDriverManager::adbc_driver_manager_static adbc_driver_manager)

# --- (b) adbc_driver_sqlite (SHARED, vendored sqlite3 + nanoarrow + fmt) ------
# Put vendored fmt/include and sqlite3 BEFORE TP_INCLUDE_DIR so ADBC's C++
# driver framework compiles against its vendored fmt (v10+) rather than Doris's
# staged fmt 7.1.3, and uses its vendored sqlite3 amalgamation with zero host
# sqlite3 dependency.
add_library(adbc_driver_sqlite SHARED
    "${_arrow_adbc_dir}/c/vendor/sqlite3/sqlite3.c"
    "${_arrow_adbc_dir}/c/vendor/nanoarrow/nanoarrow.c"
    "${_arrow_adbc_dir}/c/vendor/fmt/src/format.cc"
    "${_arrow_adbc_dir}/c/vendor/fmt/src/os.cc"
    "${_arrow_adbc_dir}/c/driver/common/utils.c"
    "${_arrow_adbc_dir}/c/driver/framework/objects.cc"
    "${_arrow_adbc_dir}/c/driver/framework/utility.cc"
    "${_arrow_adbc_dir}/c/driver/sqlite/sqlite.cc"
    "${_arrow_adbc_dir}/c/driver/sqlite/statement_reader.c")
# Upstream c/CMakeLists.txt builds with CXX_STANDARD 17; vendored fmt 11's
# consteval FMT_STRING triggers a Clang 20 + old libstdc++ consteval error under C++20.
set_target_properties(adbc_driver_sqlite PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    OUTPUT_NAME adbc_driver_sqlite
    LIBRARY_OUTPUT_DIRECTORY "${_arrow_adbc_lib64_dir}")
target_include_directories(adbc_driver_sqlite BEFORE PRIVATE
    "${_arrow_adbc_dir}/c/vendor/fmt/include"
    "${_arrow_adbc_dir}/c/vendor/sqlite3"
    "${_arrow_adbc_dir}/c/vendor"
    "${_arrow_adbc_dir}/c"
    "${_arrow_adbc_dir}/c/include"
    "${_arrow_adbc_dir}/c/driver")
target_compile_definitions(adbc_driver_sqlite PRIVATE
    ADBC_EXPORTING
    SQLITE_ENABLE_COLUMN_METADATA=1
    SIZEOF_TIME_T=${CMAKE_SIZEOF_VOID_P})
if (DORIS_IN_TREE_LIBCXX)
    target_link_libraries(adbc_driver_sqlite PRIVATE doris_libcxx)
endif()
target_link_libraries(adbc_driver_sqlite PRIVATE
    Threads::Threads
    ${CMAKE_DL_LIBS})
if (OS_LINUX)
    target_link_libraries(adbc_driver_sqlite PRIVATE m)
    # Localize internal sqlite3/fmt/nanoarrow/libc++ symbols to avoid collisions
    # when dlopened into doris_be_test.
    target_link_options(adbc_driver_sqlite PRIVATE
        "-Wl,--version-script=${_arrow_adbc_dir}/c/symbols.map")
endif()

# Ensure builds that link adbc_driver_manager (doris_be_test) also materialize
# the runtime-dlopened SQLite driver under ${THIRDPARTY_DIR}/lib64.
add_dependencies(adbc_driver_manager adbc_driver_sqlite)

# --- (c) adbc_driver_jni (SHARED, uninstrumented for FE Java JVM) -------------
set(_arrow_adbc_java_home "")
foreach (_arrow_adbc_jdk_candidate
        "${DORIS_JAVA_HOME}"
        "$ENV{DORIS_JAVA_HOME}"
        "${JAVA_HOME}"
        "$ENV{JAVA_HOME}")
    if (_arrow_adbc_jdk_candidate AND EXISTS "${_arrow_adbc_jdk_candidate}/include/jni.h")
        set(_arrow_adbc_java_home "${_arrow_adbc_jdk_candidate}")
        break()
    endif()
endforeach()

if (NOT _arrow_adbc_java_home)
    find_package(JNI QUIET)
    if (JAVA_INCLUDE_PATH AND EXISTS "${JAVA_INCLUDE_PATH}/jni.h")
        get_filename_component(_arrow_adbc_java_home "${JAVA_INCLUDE_PATH}" DIRECTORY)
    endif()
endif()

if (_arrow_adbc_java_home)
    # Built in a dedicated subdirectory scope so we can strip sanitizer flags and
    # DORIS_LIBCXX_CXX_FLAGS (-nostdinc++) from CMAKE_CXX_FLAGS without mutating
    # the shared thirdparty directory scope.
    tp_add_subdirectory("${CMAKE_CURRENT_LIST_DIR}/jni" arrow_adbc_jni)
    add_dependencies(adbc_driver_manager adbc_driver_jni)
else()
    message(STATUS "[thirdparty] arrow_adbc: jni.h not found (set DORIS_JAVA_HOME or JAVA_HOME); skipping adbc_driver_jni")
endif()

# --- (d) Prebuilt Flight SQL test driver companion (Linux x86_64) -------------
if (TP_ARROW_ADBC_FLIGHTSQL_DIR
        AND EXISTS "${TP_ARROW_ADBC_FLIGHTSQL_DIR}/libadbc_driver_flightsql.so")
    configure_file(
        "${TP_ARROW_ADBC_FLIGHTSQL_DIR}/libadbc_driver_flightsql.so"
        "${_arrow_adbc_lib64_dir}/libadbc_driver_flightsql.so"
        COPYONLY)
endif()

unset(_arrow_adbc_dir)
unset(_arrow_adbc_lib64_dir)
unset(_arrow_adbc_mgr_srcs)
unset(_arrow_adbc_java_home)
unset(_arrow_adbc_jdk_candidate)
