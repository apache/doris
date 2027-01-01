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

# Apache Paimon Rust C FFI static library (paimon_c -> libpaimon_c.a) and
# cbindgen-generated header (<paimon_rust/paimon.h>).
# Matches build_paimon_rust in thirdparty/build-thirdparty.sh.
#
# paimon.h is generated at configure time (into the binary directory and staged
# via tp_stage_files, never writing into TP_PAIMON_RUST_DIR or TP_SOURCE_DIR) so
# Doris TUs that include <paimon_rust/paimon.h> see it immediately in every
# build mode without explicit header-generation target dependencies.
#
# Target : paimon_c (libpaimon_c.a when BUILD_RUST_READERS=ON; INTERFACE otherwise)
# Header : <paimon_rust/paimon.h>

tp_require_source(PAIMON_RUST)

set(_paimon_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/paimon_rust")
file(MAKE_DIRECTORY "${_paimon_bin_dir}")

if (NOT BUILD_RUST_READERS)
    set(_paimon_stub_hdr "${_paimon_bin_dir}/paimon.h")
    set(_paimon_stub_cb "")
    foreach (_cb_cand
            "${PAIMON_RUST_CBINDGEN}"
            "$ENV{PAIMON_RUST_CBINDGEN}"
            "${DORIS_HOST_TOOLS_DIR}/cbindgen${CMAKE_EXECUTABLE_SUFFIX}"
            "${TP_SOURCE_DIR}/.doris-cbindgen-0.29.4/bin/cbindgen${CMAKE_EXECUTABLE_SUFFIX}")
        if (_cb_cand AND EXISTS "${_cb_cand}")
            set(_paimon_stub_cb "${_cb_cand}")
            break()
        endif()
    endforeach()
    find_program(_paimon_stub_cargo NAMES cargo NO_CACHE)
    if (_paimon_stub_cb AND _paimon_stub_cargo AND NOT EXISTS "${_paimon_stub_hdr}")
        set(_paimon_cbindgen_toml "${_paimon_bin_dir}/cbindgen.toml")
        file(CONFIGURE OUTPUT "${_paimon_cbindgen_toml}" CONTENT [=[
language = "C"
include_guard = "PAIMON_C_H"
pragma_once = true
cpp_compat = true
]=] @ONLY)
        execute_process(
            COMMAND "${CMAKE_COMMAND}" -E env "CARGO=${_paimon_stub_cargo}" "CARGO_NET_OFFLINE=true"
                "${_paimon_stub_cb}" bindings/c
                --config "${_paimon_cbindgen_toml}"
                --output "${_paimon_stub_hdr}"
            WORKING_DIRECTORY "${TP_PAIMON_RUST_DIR}"
            RESULT_VARIABLE _paimon_stub_cb_rc
            OUTPUT_QUIET ERROR_QUIET)
        if (NOT _paimon_stub_cb_rc EQUAL 0)
            file(REMOVE "${_paimon_stub_hdr}")
        endif()
    endif()
    if (NOT EXISTS "${_paimon_stub_hdr}")
        configure_file(
            "${CMAKE_CURRENT_LIST_DIR}/paimon_fallback.h"
            "${_paimon_stub_hdr}"
            COPYONLY)
    endif()
    tp_stage_files(paimon_rust "${_paimon_stub_hdr}")
    find_package(Python3 COMPONENTS Interpreter REQUIRED)
    set(_paimon_c_stub "${_paimon_bin_dir}/paimon_c_stub.c")
    execute_process(
        COMMAND "${Python3_EXECUTABLE}" "${TP_CMAKE_DIR}/gen_c_ffi_stub.py"
            --header "${TP_INCLUDE_DIR}/paimon_rust/paimon.h"
            --include "paimon_rust/paimon.h"
            --prefix paimon
            --output "${_paimon_c_stub}"
        RESULT_VARIABLE _paimon_stub_rc)
    if (NOT _paimon_stub_rc EQUAL 0)
        message(FATAL_ERROR "Failed to generate paimon_c sanitizer stub from ${TP_INCLUDE_DIR}/paimon_rust/paimon.h")
    endif()
    add_library(paimon_c STATIC "${_paimon_c_stub}")
    target_include_directories(paimon_c SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
    return()
endif()

# Resolve cargo honoring PAIMON_RUST_CARGO -> CARGO -> PATH.
set(_paimon_cargo_hint "${PAIMON_RUST_CARGO}")
if (NOT _paimon_cargo_hint AND DEFINED ENV{PAIMON_RUST_CARGO} AND NOT "$ENV{PAIMON_RUST_CARGO}" STREQUAL "")
    set(_paimon_cargo_hint "$ENV{PAIMON_RUST_CARGO}")
endif()
if (NOT _paimon_cargo_hint)
    set(_paimon_cargo_hint "${CARGO}")
endif()
if (NOT _paimon_cargo_hint AND DEFINED ENV{CARGO} AND NOT "$ENV{CARGO}" STREQUAL "")
    set(_paimon_cargo_hint "$ENV{CARGO}")
endif()

if (_paimon_cargo_hint)
    find_program(_paimon_cargo_bin NAMES "${_paimon_cargo_hint}" NO_CACHE)
else()
    find_program(_paimon_cargo_bin NAMES cargo NO_CACHE)
endif()
if (NOT _paimon_cargo_bin)
    message(FATAL_ERROR
        "cargo is required for paimon_rust (cbindgen / paimon-c). Install Rust >= 1.95.0, set PAIMON_RUST_CARGO, or pass -DBUILD_RUST_READERS=OFF.")
endif()

set(_paimon_offline "${PAIMON_RUST_CARGO_OFFLINE}")
if (NOT _paimon_offline AND DEFINED ENV{PAIMON_RUST_CARGO_OFFLINE})
    set(_paimon_offline "$ENV{PAIMON_RUST_CARGO_OFFLINE}")
endif()
string(TOUPPER "${_paimon_offline}" _paimon_offline)

set(_paimon_required_rust "1.95.0")
set(_paimon_rustup_env "")
set(_paimon_explicit_toolchain "${RUSTUP_TOOLCHAIN}")
if (NOT _paimon_explicit_toolchain AND DEFINED ENV{RUSTUP_TOOLCHAIN})
    set(_paimon_explicit_toolchain "$ENV{RUSTUP_TOOLCHAIN}")
endif()

# Must select the exact same Rust toolchain as lance_c so both staticlibs share
# one std symbol hash (avoiding duplicate `rust_eh_personality` at link time).
if (_paimon_explicit_toolchain)
    list(APPEND _paimon_rustup_env "RUSTUP_TOOLCHAIN=${_paimon_explicit_toolchain}")
else()
    find_program(_paimon_rustup_bin NAMES rustup NO_CACHE)
    if (_paimon_rustup_bin)
        execute_process(
            COMMAND "${_paimon_rustup_bin}" toolchain list
            OUTPUT_VARIABLE _paimon_toolchains
            ERROR_QUIET)
        if (NOT _paimon_toolchains MATCHES "(^|\n)1\\.95\\.0([ \t-]|$|\n)"
                AND NOT _paimon_offline STREQUAL "ON")
            message(STATUS "[paimon_rust] Installing Rust toolchain ${_paimon_required_rust} via rustup ...")
            execute_process(
                COMMAND "${_paimon_rustup_bin}" toolchain install "${_paimon_required_rust}" --profile minimal
                RESULT_VARIABLE _paimon_rustup_install_rc)
            if (_paimon_rustup_install_rc EQUAL 0)
                execute_process(
                    COMMAND "${_paimon_rustup_bin}" toolchain list
                    OUTPUT_VARIABLE _paimon_toolchains
                    ERROR_QUIET)
            endif()
        endif()
        if (_paimon_toolchains MATCHES "(^|\n)1\\.95\\.0([ \t-]|$|\n)")
            list(APPEND _paimon_rustup_env "RUSTUP_TOOLCHAIN=${_paimon_required_rust}")
        endif()
    endif()
    unset(_paimon_rustup_bin)
endif()

execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env ${_paimon_rustup_env} "${_paimon_cargo_bin}" --version
    OUTPUT_VARIABLE _paimon_cargo_ver_out
    RESULT_VARIABLE _paimon_cargo_ver_rc
    OUTPUT_STRIP_TRAILING_WHITESPACE)
if (NOT _paimon_cargo_ver_rc EQUAL 0 OR NOT _paimon_cargo_ver_out MATCHES "cargo ([0-9]+\\.[0-9]+\\.[0-9]+)")
    message(FATAL_ERROR
        "Failed to query cargo version from ${_paimon_cargo_bin} (output: '${_paimon_cargo_ver_out}').")
endif()
set(_paimon_cargo_ver "${CMAKE_MATCH_1}")
if (_paimon_cargo_ver VERSION_LESS _paimon_required_rust)
    message(FATAL_ERROR
        "paimon_rust requires Rust/Cargo ${_paimon_required_rust} or newer, found ${_paimon_cargo_ver}.")
endif()

# Resolve pinned cbindgen 0.29.4 without ever writing into TP_SOURCE_DIR.
# Check explicit PAIMON_RUST_CBINDGEN, DORIS_HOST_TOOLS_DIR, an existing
# read-only cache in TP_SOURCE_DIR/.doris-cbindgen-0.29.4, or our build tree.
set(_paimon_cbindgen_ver "0.29.4")
set(_paimon_cbindgen_bin "${PAIMON_RUST_CBINDGEN}")
if (NOT _paimon_cbindgen_bin AND DEFINED ENV{PAIMON_RUST_CBINDGEN} AND NOT "$ENV{PAIMON_RUST_CBINDGEN}" STREQUAL "")
    set(_paimon_cbindgen_bin "$ENV{PAIMON_RUST_CBINDGEN}")
endif()
if (_paimon_cbindgen_bin)
    if (NOT EXISTS "${_paimon_cbindgen_bin}")
        message(FATAL_ERROR "PAIMON_RUST_CBINDGEN=${_paimon_cbindgen_bin} does not exist.")
    endif()
else()
    foreach (_paimon_cb_candidate
            "${DORIS_HOST_TOOLS_DIR}/cbindgen${CMAKE_EXECUTABLE_SUFFIX}"
            "${TP_SOURCE_DIR}/.doris-cbindgen-${_paimon_cbindgen_ver}/bin/cbindgen${CMAKE_EXECUTABLE_SUFFIX}"
            "${_paimon_bin_dir}/cbindgen-${_paimon_cbindgen_ver}/bin/cbindgen${CMAKE_EXECUTABLE_SUFFIX}")
        if (EXISTS "${_paimon_cb_candidate}")
            set(_paimon_cbindgen_bin "${_paimon_cb_candidate}")
            break()
        endif()
    endforeach()
endif()

tp_cargo_host_linker_env(_paimon_host_linker_env "${_paimon_cargo_bin}" ${_paimon_rustup_env})

if (NOT _paimon_cbindgen_bin)
    set(_paimon_cb_root "${_paimon_bin_dir}/cbindgen-${_paimon_cbindgen_ver}")
    set(_paimon_cb_target "${_paimon_bin_dir}/cbindgen-target")
    message(STATUS "[paimon_rust] Building pinned cbindgen ${_paimon_cbindgen_ver} in ${_paimon_cb_root}")
    set(_paimon_cb_env
        ${_paimon_rustup_env}
        ${_paimon_host_linker_env}
        "CARGO=${_paimon_cargo_bin}"
        "CARGO_TARGET_DIR=${_paimon_cb_target}"
        "CC=${CMAKE_C_COMPILER}"
        "CXX=${CMAKE_CXX_COMPILER}")
    # Prefer --offline first when the crate is already present in CARGO_HOME.
    execute_process(
        COMMAND "${CMAKE_COMMAND}" -E env ${_paimon_cb_env}
            "${_paimon_cargo_bin}" install cbindgen
            --version "${_paimon_cbindgen_ver}" --locked --offline
            --root "${_paimon_cb_root}"
        RESULT_VARIABLE _paimon_cb_rc
        OUTPUT_QUIET ERROR_QUIET)
    if (NOT _paimon_cb_rc EQUAL 0)
        if (_paimon_offline STREQUAL "ON")
            message(FATAL_ERROR
                "Failed to build cbindgen ${_paimon_cbindgen_ver} offline (PAIMON_RUST_CARGO_OFFLINE=ON).")
        endif()
        execute_process(
            COMMAND "${CMAKE_COMMAND}" -E env ${_paimon_cb_env}
                "${_paimon_cargo_bin}" install cbindgen
                --version "${_paimon_cbindgen_ver}" --locked
                --root "${_paimon_cb_root}"
            RESULT_VARIABLE _paimon_cb_rc)
        if (NOT _paimon_cb_rc EQUAL 0)
            message(FATAL_ERROR "Failed to build cbindgen ${_paimon_cbindgen_ver} via cargo install.")
        endif()
    endif()
    set(_paimon_cbindgen_bin "${_paimon_cb_root}/bin/cbindgen${CMAKE_EXECUTABLE_SUFFIX}")
    if (DORIS_HOST_TOOLS_DIR AND IS_DIRECTORY "${DORIS_HOST_TOOLS_DIR}")
        file(COPY "${_paimon_cbindgen_bin}" DESTINATION "${DORIS_HOST_TOOLS_DIR}")
        set(_paimon_cbindgen_bin "${DORIS_HOST_TOOLS_DIR}/cbindgen${CMAKE_EXECUTABLE_SUFFIX}")
    endif()
endif()

set(_paimon_cbindgen_toml "${_paimon_bin_dir}/cbindgen.toml")
file(CONFIGURE OUTPUT "${_paimon_cbindgen_toml}" CONTENT [=[
language = "C"
include_guard = "PAIMON_C_H"
pragma_once = true
cpp_compat = true
]=] @ONLY)

set(_paimon_gen_hdr "${_paimon_bin_dir}/paimon.h")
if (NOT EXISTS "${_paimon_gen_hdr}")
    set(_paimon_hdr_env ${_paimon_rustup_env} "CARGO=${_paimon_cargo_bin}")
    # Try offline cargo metadata first (paimon-rust ships Cargo.lock).
    execute_process(
        COMMAND "${CMAKE_COMMAND}" -E env ${_paimon_hdr_env} "CARGO_NET_OFFLINE=true"
            "${_paimon_cbindgen_bin}" bindings/c
            --config "${_paimon_cbindgen_toml}"
            --output "${_paimon_gen_hdr}"
        WORKING_DIRECTORY "${TP_PAIMON_RUST_DIR}"
        RESULT_VARIABLE _paimon_hdr_rc
        ERROR_VARIABLE _paimon_hdr_err)
    if (NOT _paimon_hdr_rc EQUAL 0)
        if (_paimon_offline STREQUAL "ON")
            message(FATAL_ERROR "cbindgen failed offline for paimon_rust:\n${_paimon_hdr_err}")
        endif()
        execute_process(
            COMMAND "${CMAKE_COMMAND}" -E env ${_paimon_hdr_env}
                "${_paimon_cbindgen_bin}" bindings/c
                --config "${_paimon_cbindgen_toml}"
                --output "${_paimon_gen_hdr}"
            WORKING_DIRECTORY "${TP_PAIMON_RUST_DIR}"
            RESULT_VARIABLE _paimon_hdr_rc
            ERROR_VARIABLE _paimon_hdr_err)
        if (NOT _paimon_hdr_rc EQUAL 0)
            message(FATAL_ERROR "cbindgen failed for paimon_rust:\n${_paimon_hdr_err}")
        endif()
    endif()
endif()
tp_stage_files(paimon_rust "${_paimon_gen_hdr}")

find_package(Threads REQUIRED)

set(_paimon_target_dir "${_paimon_bin_dir}/target")
set(_paimon_rust_target "")
if (CMAKE_CROSSCOMPILING)
    if (OS_MACOSX AND ARCH_AARCH64)
        set(_paimon_rust_target "aarch64-apple-darwin")
    elseif (OS_MACOSX AND ARCH_AMD64)
        set(_paimon_rust_target "x86_64-apple-darwin")
    elseif (OS_LINUX AND ARCH_AARCH64)
        set(_paimon_rust_target "aarch64-unknown-linux-gnu")
    elseif (OS_LINUX AND ARCH_AMD64)
        set(_paimon_rust_target "x86_64-unknown-linux-gnu")
    else()
        message(FATAL_ERROR "Unsupported Rust cross-compilation target for paimon_rust: ${CMAKE_SYSTEM_NAME}/${CMAKE_SYSTEM_PROCESSOR}")
    endif()
    set(_paimon_archive "${_paimon_target_dir}/${_paimon_rust_target}/release/libpaimon_c.a")
else()
    set(_paimon_archive "${_paimon_target_dir}/release/libpaimon_c.a")
endif()

set(_paimon_env
    ${_paimon_rustup_env}
    ${_paimon_host_linker_env}
    "CARGO=${_paimon_cargo_bin}"
    "CARGO_TARGET_DIR=${_paimon_target_dir}"
    "OPENSSL_INCLUDE_DIR=${TP_INCLUDE_DIR}"
    "OPENSSL_LIB_DIR=$<TARGET_FILE_DIR:crypto>"
    "OPENSSL_STATIC=1")
if (_paimon_rust_target)
    string(REPLACE "-" "_" _paimon_target_under "${_paimon_rust_target}")
    string(TOUPPER "${_paimon_target_under}" _paimon_target_upper)
    set(_paimon_target_cflags "-fPIC -O3")
    set(_paimon_target_cxxflags "-fPIC -O3")
    set(_paimon_rustflags "")
    if (OS_LINUX)
        string(APPEND _paimon_target_cflags " -std=gnu17")
    endif()
    if (CMAKE_C_COMPILER_TARGET)
        string(APPEND _paimon_target_cflags " --target=${CMAKE_C_COMPILER_TARGET}")
        string(APPEND _paimon_target_cxxflags " --target=${CMAKE_CXX_COMPILER_TARGET}")
        string(APPEND _paimon_rustflags " -C link-arg=--target=${CMAKE_C_COMPILER_TARGET}")
    endif()
    if (CMAKE_SYSROOT)
        string(APPEND _paimon_target_cflags " --sysroot=${CMAKE_SYSROOT}")
        string(APPEND _paimon_target_cxxflags " --sysroot=${CMAKE_SYSROOT}")
        string(APPEND _paimon_rustflags " -C link-arg=--sysroot=${CMAKE_SYSROOT}")
    endif()
    if (OS_MACOSX AND CMAKE_OSX_SYSROOT)
        list(APPEND _paimon_env "SDKROOT=${CMAKE_OSX_SYSROOT}")
    endif()
    if (CMAKE_OSX_DEPLOYMENT_TARGET AND OS_MACOSX)
        string(APPEND _paimon_target_cflags " -mmacosx-version-min=${CMAKE_OSX_DEPLOYMENT_TARGET}")
        string(APPEND _paimon_target_cxxflags " -mmacosx-version-min=${CMAKE_OSX_DEPLOYMENT_TARGET}")
        list(APPEND _paimon_env "MACOSX_DEPLOYMENT_TARGET=${CMAKE_OSX_DEPLOYMENT_TARGET}")
    endif()
    if (DORIS_CROSS_DRIVER_FLAGS)
        foreach (_drv_flag IN LISTS DORIS_CROSS_DRIVER_FLAGS)
            string(APPEND _paimon_target_cflags " ${_drv_flag}")
            string(APPEND _paimon_target_cxxflags " ${_drv_flag}")
            string(APPEND _paimon_rustflags " -C link-arg=${_drv_flag}")
        endforeach()
    elseif (_doris_darwin_b_flag)
        string(APPEND _paimon_target_cflags " ${_doris_darwin_b_flag}")
        string(APPEND _paimon_target_cxxflags " ${_doris_darwin_b_flag}")
        string(APPEND _paimon_rustflags " -C link-arg=${_doris_darwin_b_flag}")
    endif()
    string(APPEND _paimon_rustflags " -C link-arg=-fuse-ld=lld")
    if (DORIS_REPRODUCIBLE_BUILD)
        string(APPEND _paimon_target_cflags " ${DORIS_PATH_REMAP_FLAGS_STR}")
        string(APPEND _paimon_target_cxxflags " ${DORIS_PATH_REMAP_FLAGS_STR}")
        string(APPEND _paimon_rustflags " --remap-path-prefix=${DORIS_REPO_DIR}=. --remap-path-prefix=${TP_SOURCE_DIR}=thirdparty/src")
    endif()
    string(STRIP "${_paimon_rustflags}" _paimon_rustflags)
    list(APPEND _paimon_env
        "CC_${_paimon_target_under}=${CMAKE_C_COMPILER}"
        "CXX_${_paimon_target_under}=${CMAKE_CXX_COMPILER}"
        "CFLAGS_${_paimon_target_under}=${_paimon_target_cflags}"
        "CXXFLAGS_${_paimon_target_under}=${_paimon_target_cxxflags}"
        "CARGO_TARGET_${_paimon_target_upper}_LINKER=${CMAKE_C_COMPILER}"
        "CARGO_TARGET_${_paimon_target_upper}_RUSTFLAGS=${_paimon_rustflags}")
    if (CMAKE_AR)
        list(APPEND _paimon_env "AR_${_paimon_target_under}=${CMAKE_AR}")
    endif()
else()
    set(_paimon_host_cflags "-fPIC -O3")
    set(_paimon_host_cxxflags "-fPIC -O3")
    if (NOT OS_MACOSX)
        string(APPEND _paimon_host_cflags " -std=gnu17")
    endif()
    if (DORIS_REPRODUCIBLE_BUILD)
        string(APPEND _paimon_host_cflags " ${DORIS_PATH_REMAP_FLAGS_STR}")
        string(APPEND _paimon_host_cxxflags " ${DORIS_PATH_REMAP_FLAGS_STR}")
        list(APPEND _paimon_env
            "RUSTFLAGS=--remap-path-prefix=${DORIS_REPO_DIR}=. --remap-path-prefix=${TP_SOURCE_DIR}=thirdparty/src")
    endif()
    list(APPEND _paimon_env
        "CC=${CMAKE_C_COMPILER}"
        "CXX=${CMAKE_CXX_COMPILER}"
        "CFLAGS=${_paimon_host_cflags}"
        "CXXFLAGS=${_paimon_host_cxxflags}")
    unset(_paimon_host_cflags)
    unset(_paimon_host_cxxflags)
endif()
if (ENABLE_CCACHE AND (NOT DEFINED ENV{RUSTC_WRAPPER} OR "$ENV{RUSTC_WRAPPER}" STREQUAL ""))
    find_program(_paimon_sccache_bin sccache)
    if (_paimon_sccache_bin)
        list(APPEND _paimon_env "RUSTC_WRAPPER=${_paimon_sccache_bin}")
    endif()
endif()

set(_paimon_args
    build
    --manifest-path "${TP_PAIMON_RUST_DIR}/Cargo.toml"
    --release
    --locked
    -p paimon-c
    --features paimon/storage-hdfs)
if (_paimon_rust_target)
    list(APPEND _paimon_args --target "${_paimon_rust_target}")
endif()
if (_paimon_offline STREQUAL "ON")
    list(APPEND _paimon_args --offline)
    list(APPEND _paimon_env "CARGO_NET_OFFLINE=true")
endif()

file(GLOB_RECURSE _paimon_inputs CONFIGURE_DEPENDS
    "${TP_PAIMON_RUST_DIR}/Cargo.toml"
    "${TP_PAIMON_RUST_DIR}/Cargo.lock"
    "${TP_PAIMON_RUST_DIR}/crates/*.toml"
    "${TP_PAIMON_RUST_DIR}/crates/*.rs"
    "${TP_PAIMON_RUST_DIR}/bindings/c/*.toml"
    "${TP_PAIMON_RUST_DIR}/bindings/c/*.rs")

set(_paimon_pool_args "")
if (CMAKE_GENERATOR MATCHES "Ninja")
    set(_paimon_pool_args JOB_POOL doris_cargo_pool)
endif()

add_custom_command(
    OUTPUT "${_paimon_archive}"
    BYPRODUCTS "${TP_INCLUDE_DIR}/paimon_rust/paimon.h"
    COMMAND "${CMAKE_COMMAND}" -E make_directory "${_paimon_target_dir}"
    COMMAND "${CMAKE_COMMAND}" -E env ${_paimon_env} "${_paimon_cargo_bin}" ${_paimon_args}
    COMMAND "${CMAKE_COMMAND}" -E env ${_paimon_env} "${_paimon_cbindgen_bin}" bindings/c
            --config "${_paimon_cbindgen_toml}"
            --output "${_paimon_gen_hdr}"
    COMMAND "${CMAKE_COMMAND}" -E copy_if_different "${_paimon_gen_hdr}" "${TP_INCLUDE_DIR}/paimon_rust/paimon.h"
    WORKING_DIRECTORY "${TP_PAIMON_RUST_DIR}"
    DEPENDS ${_paimon_inputs} openssl crypto
    ${_paimon_pool_args}
    COMMENT "[cargo] Building paimon_c (libpaimon_c.a)"
    VERBATIM)

add_custom_target(paimon_c_build DEPENDS "${_paimon_archive}")

add_library(paimon_c STATIC IMPORTED GLOBAL)
set_target_properties(paimon_c PROPERTIES
    IMPORTED_LOCATION "${_paimon_archive}")
add_dependencies(paimon_c paimon_c_build)

target_link_libraries(paimon_c INTERFACE
    openssl
    crypto
    Threads::Threads
    ${CMAKE_DL_LIBS})
if (OS_LINUX)
    target_link_libraries(paimon_c INTERFACE m)
elseif (OS_MACOSX)
    target_link_libraries(paimon_c INTERFACE
        "-framework CoreFoundation"
        "-framework Security"
        "-framework SystemConfiguration")
endif()
