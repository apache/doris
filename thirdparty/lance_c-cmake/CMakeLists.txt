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

# Lance C/C++ FFI static library built via Cargo.
# Matches build_lance_c in thirdparty/build-thirdparty.sh.
#
# Under modes where BUILD_RUST_READERS is OFF (MSAN/TSAN, where uninstrumented
# Rust code would trigger false sanitizer reports), headers are still staged and
# lance_c is exposed as an empty INTERFACE target.
#
# Target : lance_c (liblance_c.a when BUILD_RUST_READERS=ON; INTERFACE otherwise)
# Headers: <lance/lance.h>, <lance/lance.hpp>

tp_require_source(LANCE_C)

tp_stage_dir("${TP_LANCE_C_DIR}/include/lance" lance)

if (NOT BUILD_RUST_READERS)
    find_package(Python3 COMPONENTS Interpreter REQUIRED)
    set(_lance_c_stub "${CMAKE_CURRENT_BINARY_DIR}/lance_c/lance_c_stub.c")
    execute_process(
        COMMAND "${Python3_EXECUTABLE}" "${TP_CMAKE_DIR}/gen_c_ffi_stub.py"
            --header "${TP_INCLUDE_DIR}/lance/lance.h"
            --include "lance/lance.h"
            --prefix lance
            --output "${_lance_c_stub}"
        RESULT_VARIABLE _lance_stub_rc)
    if (NOT _lance_stub_rc EQUAL 0)
        message(FATAL_ERROR "Failed to generate lance_c sanitizer stub from ${TP_INCLUDE_DIR}/lance/lance.h")
    endif()
    add_library(lance_c STATIC "${_lance_c_stub}")
    target_include_directories(lance_c SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
    return()
endif()

find_package(Threads REQUIRED)
tp_require_source(PROTOBUF)

# Resolve cargo honoring LANCE_C_CARGO -> CARGO -> PATH, matching build_lance_c.
set(_lance_c_cargo_hint "${LANCE_C_CARGO}")
if (NOT _lance_c_cargo_hint AND DEFINED ENV{LANCE_C_CARGO} AND NOT "$ENV{LANCE_C_CARGO}" STREQUAL "")
    set(_lance_c_cargo_hint "$ENV{LANCE_C_CARGO}")
endif()
if (NOT _lance_c_cargo_hint)
    set(_lance_c_cargo_hint "${CARGO}")
endif()
if (NOT _lance_c_cargo_hint AND DEFINED ENV{CARGO} AND NOT "$ENV{CARGO}" STREQUAL "")
    set(_lance_c_cargo_hint "$ENV{CARGO}")
endif()

if (_lance_c_cargo_hint)
    find_program(_lance_c_cargo_bin NAMES "${_lance_c_cargo_hint}" NO_CACHE)
else()
    find_program(_lance_c_cargo_bin NAMES cargo NO_CACHE)
endif()
if (NOT _lance_c_cargo_bin)
    message(FATAL_ERROR
        "cargo is required to build lance_c. Install Rust >= 1.95.0 or set LANCE_C_CARGO.")
endif()

set(_lance_c_offline "${LANCE_C_CARGO_OFFLINE}")
if (NOT _lance_c_offline AND DEFINED ENV{LANCE_C_CARGO_OFFLINE})
    set(_lance_c_offline "$ENV{LANCE_C_CARGO_OFFLINE}")
endif()
string(TOUPPER "${_lance_c_offline}" _lance_c_offline)

set(_lance_c_required_rust "1.95.0")
set(_lance_c_rustup_env "")
set(_lance_c_explicit_toolchain "${RUSTUP_TOOLCHAIN}")
if (NOT _lance_c_explicit_toolchain AND DEFINED ENV{RUSTUP_TOOLCHAIN})
    set(_lance_c_explicit_toolchain "$ENV{RUSTUP_TOOLCHAIN}")
endif()

if (_lance_c_explicit_toolchain)
    list(APPEND _lance_c_rustup_env "RUSTUP_TOOLCHAIN=${_lance_c_explicit_toolchain}")
else()
    # Mirror build_lance_c in thirdparty/build-thirdparty.sh: select 1.95.0 via
    # rustup (installing it on demand when missing, such as in CentOS 7 CI images
    # whose preinstalled default is 1.91.0) so lance_c and paimon_c share one std ABI.
    find_program(_lance_c_rustup_bin NAMES rustup NO_CACHE)
    if (_lance_c_rustup_bin)
        execute_process(
            COMMAND "${_lance_c_rustup_bin}" toolchain list
            OUTPUT_VARIABLE _lance_c_toolchains
            ERROR_QUIET)
        if (NOT _lance_c_toolchains MATCHES "(^|\n)1\\.95\\.0([ \t-]|$|\n)"
                AND NOT _lance_c_offline STREQUAL "ON")
            message(STATUS "[lance_c] Installing Rust toolchain ${_lance_c_required_rust} via rustup ...")
            execute_process(
                COMMAND "${_lance_c_rustup_bin}" toolchain install "${_lance_c_required_rust}" --profile minimal
                RESULT_VARIABLE _lance_c_rustup_install_rc)
            if (_lance_c_rustup_install_rc EQUAL 0)
                execute_process(
                    COMMAND "${_lance_c_rustup_bin}" toolchain list
                    OUTPUT_VARIABLE _lance_c_toolchains
                    ERROR_QUIET)
            endif()
        endif()
        if (_lance_c_toolchains MATCHES "(^|\n)1\\.95\\.0([ \t-]|$|\n)")
            list(APPEND _lance_c_rustup_env "RUSTUP_TOOLCHAIN=${_lance_c_required_rust}")
        endif()
    endif()
    unset(_lance_c_rustup_bin)
endif()

execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env ${_lance_c_rustup_env} "${_lance_c_cargo_bin}" --version
    OUTPUT_VARIABLE _lance_c_cargo_ver_out
    RESULT_VARIABLE _lance_c_cargo_ver_rc
    OUTPUT_STRIP_TRAILING_WHITESPACE)
if (NOT _lance_c_cargo_ver_rc EQUAL 0 OR NOT _lance_c_cargo_ver_out MATCHES "cargo ([0-9]+\\.[0-9]+\\.[0-9]+)")
    message(FATAL_ERROR
        "Failed to query cargo version from ${_lance_c_cargo_bin} (output: '${_lance_c_cargo_ver_out}').")
endif()
set(_lance_c_cargo_ver "${CMAKE_MATCH_1}")
if (_lance_c_cargo_ver VERSION_LESS _lance_c_required_rust)
    message(FATAL_ERROR
        "lance_c requires Rust/Cargo ${_lance_c_required_rust} or newer, found ${_lance_c_cargo_ver}.")
endif()

set(_lance_c_target_dir "${CMAKE_CURRENT_BINARY_DIR}/lance_c")
set(_lance_c_rust_target "")
if (CMAKE_CROSSCOMPILING)
    if (OS_MACOSX AND ARCH_AARCH64)
        set(_lance_c_rust_target "aarch64-apple-darwin")
    elseif (OS_MACOSX AND ARCH_AMD64)
        set(_lance_c_rust_target "x86_64-apple-darwin")
    elseif (OS_LINUX AND ARCH_AARCH64)
        set(_lance_c_rust_target "aarch64-unknown-linux-gnu")
    elseif (OS_LINUX AND ARCH_AMD64)
        set(_lance_c_rust_target "x86_64-unknown-linux-gnu")
    else()
        message(FATAL_ERROR "Unsupported Rust cross-compilation target for lance_c: ${CMAKE_SYSTEM_NAME}/${CMAKE_SYSTEM_PROCESSOR}")
    endif()
    set(_lance_c_archive "${_lance_c_target_dir}/${_lance_c_rust_target}/release/liblance_c.a")
else()
    set(_lance_c_archive "${_lance_c_target_dir}/release/liblance_c.a")
endif()

# Clang 20 defaults C to gnu23, breaking older C build-script crates unless
# -std=gnu17 is passed on Linux. Sanitizer flags are intentionally omitted so
# uninstrumented Rust and its bundled -sys C crates compile with clean ABI flags.
tp_cargo_host_linker_env(_lance_c_host_linker_env "${_lance_c_cargo_bin}" ${_lance_c_rustup_env})
set(_lance_c_env
    ${_lance_c_rustup_env}
    ${_lance_c_host_linker_env}
    "CARGO=${_lance_c_cargo_bin}"
    "CARGO_TARGET_DIR=${_lance_c_target_dir}"
    "PROTOC=$<TARGET_FILE:tp_protoc>"
    "PROTOC_INCLUDE=${TP_PROTOBUF_DIR}/src")
if (_lance_c_rust_target)
    string(REPLACE "-" "_" _lance_c_target_under "${_lance_c_rust_target}")
    string(TOUPPER "${_lance_c_target_under}" _lance_c_target_upper)
    set(_lance_c_target_cflags "-fPIC -O3")
    set(_lance_c_target_cxxflags "-fPIC -O3")
    set(_lance_c_rustflags "")
    if (OS_LINUX)
        string(APPEND _lance_c_target_cflags " -std=gnu17")
    endif()
    if (CMAKE_C_COMPILER_TARGET)
        string(APPEND _lance_c_target_cflags " --target=${CMAKE_C_COMPILER_TARGET}")
        string(APPEND _lance_c_target_cxxflags " --target=${CMAKE_CXX_COMPILER_TARGET}")
        string(APPEND _lance_c_rustflags " -C link-arg=--target=${CMAKE_C_COMPILER_TARGET}")
    endif()
    if (CMAKE_SYSROOT)
        string(APPEND _lance_c_target_cflags " --sysroot=${CMAKE_SYSROOT}")
        string(APPEND _lance_c_target_cxxflags " --sysroot=${CMAKE_SYSROOT}")
        string(APPEND _lance_c_rustflags " -C link-arg=--sysroot=${CMAKE_SYSROOT}")
    endif()
    if (OS_MACOSX AND CMAKE_OSX_SYSROOT)
        list(APPEND _lance_c_env "SDKROOT=${CMAKE_OSX_SYSROOT}")
    endif()
    if (CMAKE_OSX_DEPLOYMENT_TARGET AND OS_MACOSX)
        string(APPEND _lance_c_target_cflags " -mmacosx-version-min=${CMAKE_OSX_DEPLOYMENT_TARGET}")
        string(APPEND _lance_c_target_cxxflags " -mmacosx-version-min=${CMAKE_OSX_DEPLOYMENT_TARGET}")
        list(APPEND _lance_c_env "MACOSX_DEPLOYMENT_TARGET=${CMAKE_OSX_DEPLOYMENT_TARGET}")
    endif()
    if (DORIS_CROSS_DRIVER_FLAGS)
        foreach (_drv_flag IN LISTS DORIS_CROSS_DRIVER_FLAGS)
            string(APPEND _lance_c_target_cflags " ${_drv_flag}")
            string(APPEND _lance_c_target_cxxflags " ${_drv_flag}")
            string(APPEND _lance_c_rustflags " -C link-arg=${_drv_flag}")
        endforeach()
    elseif (_doris_darwin_b_flag)
        string(APPEND _lance_c_target_cflags " ${_doris_darwin_b_flag}")
        string(APPEND _lance_c_target_cxxflags " ${_doris_darwin_b_flag}")
        string(APPEND _lance_c_rustflags " -C link-arg=${_doris_darwin_b_flag}")
    endif()
    string(APPEND _lance_c_rustflags " -C link-arg=-fuse-ld=lld")
    if (DORIS_REPRODUCIBLE_BUILD)
        string(APPEND _lance_c_target_cflags " ${DORIS_PATH_REMAP_FLAGS_STR}")
        string(APPEND _lance_c_target_cxxflags " ${DORIS_PATH_REMAP_FLAGS_STR}")
        string(APPEND _lance_c_rustflags " --remap-path-prefix=${DORIS_REPO_DIR}=. --remap-path-prefix=${TP_SOURCE_DIR}=thirdparty/src")
    endif()
    string(STRIP "${_lance_c_rustflags}" _lance_c_rustflags)
    list(APPEND _lance_c_env
        "CC_${_lance_c_target_under}=${CMAKE_C_COMPILER}"
        "CXX_${_lance_c_target_under}=${CMAKE_CXX_COMPILER}"
        "CFLAGS_${_lance_c_target_under}=${_lance_c_target_cflags}"
        "CXXFLAGS_${_lance_c_target_under}=${_lance_c_target_cxxflags}"
        "CARGO_TARGET_${_lance_c_target_upper}_LINKER=${CMAKE_C_COMPILER}"
        "CARGO_TARGET_${_lance_c_target_upper}_RUSTFLAGS=${_lance_c_rustflags}")
    if (CMAKE_AR)
        list(APPEND _lance_c_env "AR_${_lance_c_target_under}=${CMAKE_AR}")
    endif()
else()
    set(_lance_c_host_cflags "-fPIC -O3")
    set(_lance_c_host_cxxflags "-fPIC -O3")
    if (NOT OS_MACOSX)
        string(APPEND _lance_c_host_cflags " -std=gnu17")
    endif()
    if (DORIS_REPRODUCIBLE_BUILD)
        string(APPEND _lance_c_host_cflags " ${DORIS_PATH_REMAP_FLAGS_STR}")
        string(APPEND _lance_c_host_cxxflags " ${DORIS_PATH_REMAP_FLAGS_STR}")
        list(APPEND _lance_c_env
            "RUSTFLAGS=--remap-path-prefix=${DORIS_REPO_DIR}=. --remap-path-prefix=${TP_SOURCE_DIR}=thirdparty/src")
    endif()
    list(APPEND _lance_c_env
        "CC=${CMAKE_C_COMPILER}"
        "CXX=${CMAKE_CXX_COMPILER}"
        "CFLAGS=${_lance_c_host_cflags}"
        "CXXFLAGS=${_lance_c_host_cxxflags}")
    unset(_lance_c_host_cflags)
    unset(_lance_c_host_cxxflags)
endif()
if (ENABLE_CCACHE AND (NOT DEFINED ENV{RUSTC_WRAPPER} OR "$ENV{RUSTC_WRAPPER}" STREQUAL ""))
    find_program(_lance_c_sccache_bin sccache)
    if (_lance_c_sccache_bin)
        list(APPEND _lance_c_env "RUSTC_WRAPPER=${_lance_c_sccache_bin}")
    endif()
endif()

set(_lance_c_args
    build
    --manifest-path "${TP_LANCE_C_DIR}/Cargo.toml"
    --release
    --locked)
if (_lance_c_rust_target)
    list(APPEND _lance_c_args --target "${_lance_c_rust_target}")
endif()
if (_lance_c_offline STREQUAL "ON")
    list(APPEND _lance_c_args --offline)
    list(APPEND _lance_c_env "CARGO_NET_OFFLINE=true")
endif()

file(GLOB_RECURSE _lance_c_inputs CONFIGURE_DEPENDS
    "${TP_LANCE_C_DIR}/Cargo.toml"
    "${TP_LANCE_C_DIR}/Cargo.lock"
    "${TP_LANCE_C_DIR}/*.rs"
    "${TP_LANCE_C_DIR}/*.proto")

set(_lance_c_pool_args "")
if (CMAKE_GENERATOR MATCHES "Ninja")
    set(_lance_c_pool_args JOB_POOL doris_cargo_pool)
endif()

add_custom_command(
    OUTPUT "${_lance_c_archive}"
    COMMAND "${CMAKE_COMMAND}" -E make_directory "${_lance_c_target_dir}"
    COMMAND "${CMAKE_COMMAND}" -E env ${_lance_c_env} "${_lance_c_cargo_bin}" ${_lance_c_args}
    WORKING_DIRECTORY "${TP_LANCE_C_DIR}"
    DEPENDS ${_lance_c_inputs} tp_protoc
    ${_lance_c_pool_args}
    COMMENT "[cargo] Building lance_c (liblance_c.a)"
    VERBATIM)

add_custom_target(lance_c_build DEPENDS "${_lance_c_archive}")

add_library(lance_c STATIC IMPORTED GLOBAL)
set_target_properties(lance_c PROPERTIES
    IMPORTED_LOCATION "${_lance_c_archive}")
add_dependencies(lance_c lance_c_build)

target_link_libraries(lance_c INTERFACE Threads::Threads ${CMAKE_DL_LIBS})
if (OS_LINUX)
    target_link_libraries(lance_c INTERFACE m)
elseif (OS_MACOSX)
    target_link_libraries(lance_c INTERFACE
        "-framework IOKit"
        "-framework CoreFoundation"
        "-framework Security"
        "-framework SystemConfiguration")
endif()
