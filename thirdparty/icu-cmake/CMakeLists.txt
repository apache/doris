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

# ICU 69.1 (icu4c/source) static build without running autoconf configure/make.
# Matches build-thirdparty.sh build_icu (--enable-static --disable-shared).
#
# Targets: icudata (libicudata.a; alias: ICU::data)
#          icuuc   (libicuuc.a;   alias: ICU::uc;   links icudata)
#          icui18n (libicui18n.a; alias: ICU::i18n; links icuuc)
#          icuio   (libicuio.a;   alias: ICU::io;   links icui18n icuuc)
# Headers: <unicode/*.h>

tp_require_source(ICU)
find_package(Threads REQUIRED)

set(_icu_root "${TP_ICU_DIR}")
set(_icu_src "${_icu_root}/icu4c/source")
set(_icu_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/icu")
file(MAKE_DIRECTORY "${_icu_bin_dir}")

# --- Public headers (<unicode/*.h>) ------------------------------------------
file(GLOB _icu_common_hdrs "${_icu_src}/common/unicode/*.h")
file(GLOB _icu_i18n_hdrs "${_icu_src}/i18n/unicode/*.h")
file(GLOB _icu_io_hdrs "${_icu_src}/io/unicode/*.h")
tp_stage_files(unicode ${_icu_common_hdrs} ${_icu_i18n_hdrs} ${_icu_io_hdrs})

# --- Common flags matching icudefs.mk on Linux and Darwin --------------------
set(_icu_common_defs
    U_STATIC_IMPLEMENTATION
    "U_ATTRIBUTE_DEPRECATED="
    _REENTRANT
    U_HAVE_STRTOD_L=1)
if (OS_LINUX)
    list(APPEND _icu_common_defs U_HAVE_ELF_H=1 U_HAVE_XLOCALE_H=0)
elseif (OS_MACOSX)
    list(APPEND _icu_common_defs U_HAVE_XLOCALE_H=1)
endif()

set(_icu_common_opts -ffunction-sections -fdata-sections)
if (OS_MACOSX)
    list(APPEND _icu_common_opts -fno-common)
endif()

# --- Compile common/ and i18n/ once as OBJECT libraries ----------------------
file(GLOB _icu_uc_srcs "${_icu_src}/common/*.cpp" "${_icu_src}/common/*.c")
list(SORT _icu_uc_srcs)
add_library(icu_uc_objs OBJECT ${_icu_uc_srcs})
target_include_directories(icu_uc_objs BEFORE PRIVATE "${_icu_src}/common")
target_compile_definitions(icu_uc_objs PRIVATE ${_icu_common_defs} U_COMMON_IMPLEMENTATION)
target_compile_options(icu_uc_objs PRIVATE ${_icu_common_opts})

file(GLOB _icu_i18n_srcs "${_icu_src}/i18n/*.cpp" "${_icu_src}/i18n/*.c")
list(SORT _icu_i18n_srcs)
add_library(icu_i18n_objs OBJECT ${_icu_i18n_srcs})
target_include_directories(icu_i18n_objs BEFORE PRIVATE "${_icu_src}/i18n" "${_icu_src}/common")
target_compile_definitions(icu_i18n_objs PRIVATE ${_icu_common_defs} U_I18N_IMPLEMENTATION)
target_compile_options(icu_i18n_objs PRIVATE ${_icu_common_opts})

# --- icudata (embedded icudt69l.dat via .incbin) -----------------------------
if (EXISTS "${_icu_src}/data/in/icudt69l.dat")
    set(_icu_dat_file "${_icu_src}/data/in/icudt69l.dat")
    set(_icu_has_prebuilt_dat ON)
else()
    # vars.sh unpacks the GitHub release-69-1 tag archive, which carries the
    # pre-compiled big-endian resources in icu4j/main/shared/data/*.jar rather
    # than icu4c/source/data/in/icudt69l.dat. Swap and pack them into
    # icudt69l.dat at build time using ICU's udata_swap().
    set(_icu_has_prebuilt_dat OFF)
    set(_icu_dat_file "${_icu_bin_dir}/icudt69l.dat")
    set(_icu_data_jar "${_icu_root}/icu4j/main/shared/data/icudata.jar")
    set(_icu_tzdata_jar "${_icu_root}/icu4j/main/shared/data/icutzdata.jar")
    set(_icu_jar_unpack "${_icu_bin_dir}/jar_unpack")

    set(_icu_host_make_dat "${DORIS_HOST_ICU_MAKE_DAT}")
    if (NOT _icu_host_make_dat AND DORIS_HOST_TOOLS_DIR
            AND EXISTS "${DORIS_HOST_TOOLS_DIR}/icu_make_dat")
        set(_icu_host_make_dat "${DORIS_HOST_TOOLS_DIR}/icu_make_dat")
    endif()

    if (_icu_host_make_dat)
        set(_icu_make_dat_cmd "${_icu_host_make_dat}")
        set(_icu_make_dat_dep "${_icu_host_make_dat}")
    elseif (CMAKE_CROSSCOMPILING)
        message(FATAL_ERROR
            "Cross-compiling ICU requires host icu_make_dat in DORIS_HOST_TOOLS_DIR "
            "(${DORIS_HOST_TOOLS_DIR}) or -DDORIS_HOST_ICU_MAKE_DAT=/path/to/icu_make_dat.\n"
            "Run: bash thirdparty/build-host-tools.sh")
    else()
        add_executable(icu_make_dat
            "${CMAKE_CURRENT_LIST_DIR}/make_dat.cpp"
            "${_icu_src}/tools/toolutil/swapimpl.cpp"
            "${_icu_src}/stubdata/stubdata.cpp"
            $<TARGET_OBJECTS:icu_i18n_objs>
            $<TARGET_OBJECTS:icu_uc_objs>)
        target_include_directories(icu_make_dat BEFORE PRIVATE
            "${_icu_src}/common"
            "${_icu_src}/i18n"
            "${_icu_src}/tools/toolutil")
        target_compile_definitions(icu_make_dat PRIVATE ${_icu_common_defs} U_TOOLUTIL_IMPLEMENTATION)
        target_link_libraries(icu_make_dat PRIVATE
            ${DORIS_LIBCXX_LINK_LIBS}
            Threads::Threads
            ${CMAKE_DL_LIBS}
            $<$<BOOL:${OS_LINUX}>:m>)
        set(_icu_make_dat_cmd "$<TARGET_FILE:icu_make_dat>")
        set(_icu_make_dat_dep icu_make_dat)
    endif()

    add_custom_command(
        OUTPUT "${_icu_dat_file}"
        COMMAND "${CMAKE_COMMAND}" -E rm -rf "${_icu_jar_unpack}"
        COMMAND "${CMAKE_COMMAND}" -E make_directory "${_icu_jar_unpack}"
        COMMAND "${CMAKE_COMMAND}" -E chdir "${_icu_jar_unpack}"
                "${CMAKE_COMMAND}" -E tar xf "${_icu_data_jar}"
        COMMAND "${CMAKE_COMMAND}" -E chdir "${_icu_jar_unpack}"
                "${CMAKE_COMMAND}" -E tar xf "${_icu_tzdata_jar}"
        COMMAND "${CMAKE_COMMAND}" -E env
                "ASAN_OPTIONS=detect_leaks=0"
                "LSAN_OPTIONS=detect_leaks=0"
                "${_icu_make_dat_cmd}"
                "${_icu_jar_unpack}/com/ibm/icu/impl/data/icudt69b"
                "icudt69l"
                "${_icu_dat_file}"
        COMMAND "${CMAKE_COMMAND}" -E rm -rf "${_icu_jar_unpack}"
        DEPENDS ${_icu_make_dat_dep} "${_icu_data_jar}" "${_icu_tzdata_jar}"
        VERBATIM)
    add_custom_target(icu_dat_gen DEPENDS "${_icu_dat_file}")
endif()

set(_icu_asm_file "${_icu_bin_dir}/icudt69l_dat.S")
file(CONFIGURE OUTPUT "${_icu_asm_file}" CONTENT [=[
#if defined(__APPLE__)
    .const_data
    .globl _icudt69_dat
    .balign 16
_icudt69_dat:
    .incbin "@_icu_dat_file@"
#else
    .section .rodata
    .globl icudt69_dat
    .type icudt69_dat, %object
    .balign 16
icudt69_dat:
    .incbin "@_icu_dat_file@"
    .size icudt69_dat, . - icudt69_dat
    .section .note.GNU-stack,"",%progbits
#endif
]=] @ONLY)
set_source_files_properties("${_icu_asm_file}" PROPERTIES OBJECT_DEPENDS "${_icu_dat_file}")

add_library(icudata STATIC "${_icu_asm_file}")
set_target_properties(icudata PROPERTIES OUTPUT_NAME icudata)
if (NOT _icu_has_prebuilt_dat)
    add_dependencies(icudata icu_dat_gen)
endif()
target_include_directories(icudata PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(icudata PUBLIC U_STATIC_IMPLEMENTATION)
tp_alias(ICU::data icudata)

# --- icuuc, icui18n, icuio ---------------------------------------------------
add_library(icuuc STATIC $<TARGET_OBJECTS:icu_uc_objs>)
set_target_properties(icuuc PROPERTIES OUTPUT_NAME icuuc)
target_include_directories(icuuc PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(icuuc PUBLIC U_STATIC_IMPLEMENTATION)
target_link_libraries(icuuc PUBLIC
    icudata
    Threads::Threads
    ${CMAKE_DL_LIBS}
    $<$<BOOL:${OS_LINUX}>:m>)
tp_alias(ICU::uc icuuc)

add_library(icui18n STATIC $<TARGET_OBJECTS:icu_i18n_objs>)
set_target_properties(icui18n PROPERTIES OUTPUT_NAME icui18n)
target_include_directories(icui18n PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(icui18n PUBLIC U_STATIC_IMPLEMENTATION)
target_link_libraries(icui18n PUBLIC icuuc)
tp_alias(ICU::i18n icui18n)

file(GLOB _icu_io_srcs "${_icu_src}/io/*.cpp" "${_icu_src}/io/*.c")
list(SORT _icu_io_srcs)
add_library(icuio STATIC ${_icu_io_srcs})
set_target_properties(icuio PROPERTIES OUTPUT_NAME icuio)
target_include_directories(icuio BEFORE PRIVATE
    "${_icu_src}/io"
    "${_icu_src}/i18n"
    "${_icu_src}/common")
target_include_directories(icuio PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(icuio PRIVATE ${_icu_common_defs} U_IO_IMPLEMENTATION)
target_compile_definitions(icuio PUBLIC U_STATIC_IMPLEMENTATION)
target_compile_options(icuio PRIVATE ${_icu_common_opts})
target_link_libraries(icuio PUBLIC icui18n icuuc)
tp_alias(ICU::io icuio)
