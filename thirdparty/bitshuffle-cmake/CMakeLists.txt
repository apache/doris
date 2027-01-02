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

# bitshuffle (0.5.1).
# Doris dispatches at startup (be/src/storage/segment/bitshuffle_wrapper.cpp)
# between unsuffixed symbols and ISA-suffixed symbols (_avx2/_avx512 on Linux
# x86_64, _neon on Linux aarch64; macOS uses unsuffixed symbols directly).
# Replicates build_bitshuffle in build-thirdparty.sh by compiling each ISA
# variant into a relocatable object and suffixing its extern symbols.
# Targets: bitshuffle.
# Headers: <bitshuffle/bitshuffle.h> <bitshuffle/bitshuffle_core.h>
tp_require_source(BITSHUFFLE)
set(_bitshuffle_dir "${TP_BITSHUFFLE_DIR}")
set(_bitshuffle_srcs
    "${_bitshuffle_dir}/src/bitshuffle_core.c"
    "${_bitshuffle_dir}/src/bitshuffle.c"
    "${_bitshuffle_dir}/src/iochain.c")
set(_bitshuffle_incs
    "${_bitshuffle_dir}/src"
    "${TP_INCLUDE_DIR}/lz4")

if (OS_LINUX AND (ARCH_AMD64 OR ARCH_AARCH64))
    set(_bitshuffle_bin "${CMAKE_CURRENT_BINARY_DIR}/bitshuffle")
    file(MAKE_DIRECTORY "${_bitshuffle_bin}")

    get_filename_component(_bitshuffle_cc_dir "${CMAKE_C_COMPILER}" DIRECTORY)
    find_program(_bitshuffle_ld NAMES ld.lld ld
        HINTS "${_bitshuffle_cc_dir}" REQUIRED)
    find_program(_bitshuffle_nm NAMES llvm-nm nm
        HINTS "${_bitshuffle_cc_dir}" REQUIRED)
    find_program(_bitshuffle_objcopy NAMES llvm-objcopy objcopy
        HINTS "${_bitshuffle_cc_dir}" REQUIRED)

    add_library(_bitshuffle_default_obj OBJECT ${_bitshuffle_srcs})
    target_include_directories(_bitshuffle_default_obj BEFORE PRIVATE ${_bitshuffle_incs})
    set_target_properties(_bitshuffle_default_obj PROPERTIES C_STANDARD 99)
    if (ARCH_AMD64)
        # Keep the fallback variant free of AVX/AVX2 even when USE_AVX2=ON puts
        # -mavx2 in CMAKE_C_FLAGS.
        target_compile_options(_bitshuffle_default_obj PRIVATE -mno-avx -mno-avx2)
    endif()
    if (TARGET lz4)
        add_dependencies(_bitshuffle_default_obj lz4)
    endif()

    set(_bitshuffle_default_merged "${_bitshuffle_bin}/bitshuffle_default.o")
    add_custom_command(
        OUTPUT "${_bitshuffle_default_merged}"
        COMMAND "${_bitshuffle_ld}" -r -o "${_bitshuffle_default_merged}"
                $<TARGET_OBJECTS:_bitshuffle_default_obj>
        DEPENDS _bitshuffle_default_obj $<TARGET_OBJECTS:_bitshuffle_default_obj>
        COMMAND_EXPAND_LISTS
        VERBATIM)
    set_source_files_properties("${_bitshuffle_default_merged}" PROPERTIES
        EXTERNAL_OBJECT TRUE GENERATED TRUE)
    set(_bitshuffle_all_objs "${_bitshuffle_default_merged}")

    if (ARCH_AMD64)
        set(_bitshuffle_variants avx2 avx512)
        set(_bitshuffle_flags_avx2 -mavx2)
        set(_bitshuffle_flags_avx512 -mavx2 -mavx512bw -mavx512f)
    else()
        set(_bitshuffle_variants neon)
        set(_bitshuffle_flags_neon -march=armv8-a+crc)
    endif()

    foreach (_bitshuffle_arch IN LISTS _bitshuffle_variants)
        set(_bitshuffle_obj_tgt "_bitshuffle_${_bitshuffle_arch}_obj")
        add_library(${_bitshuffle_obj_tgt} OBJECT ${_bitshuffle_srcs})
        target_include_directories(${_bitshuffle_obj_tgt} BEFORE PRIVATE ${_bitshuffle_incs})
        set_target_properties(${_bitshuffle_obj_tgt} PROPERTIES C_STANDARD 99)
        target_compile_options(${_bitshuffle_obj_tgt} PRIVATE ${_bitshuffle_flags_${_bitshuffle_arch}})
        if (TARGET lz4)
            add_dependencies(${_bitshuffle_obj_tgt} lz4)
        endif()

        set(_bitshuffle_tmp "${_bitshuffle_bin}/bitshuffle_${_bitshuffle_arch}_tmp.o")
        set(_bitshuffle_dst "${_bitshuffle_bin}/bitshuffle_${_bitshuffle_arch}.o")
        set(_bitshuffle_map "${_bitshuffle_bin}/renames_${_bitshuffle_arch}.txt")
        set(_bitshuffle_script "${_bitshuffle_bin}/rename_${_bitshuffle_arch}.cmake")

        # Exclude compiler/sanitizer symbols (__asan_*, __msan_*, __tsan_*, ...)
        # when suffixing bitshuffle's own global definitions.
        file(CONFIGURE OUTPUT "${_bitshuffle_script}" CONTENT "
execute_process(
    COMMAND \"${_bitshuffle_nm}\" -P --defined-only --extern-only \"${_bitshuffle_tmp}\"
    OUTPUT_VARIABLE _nm_out
    RESULT_VARIABLE _nm_rc)
if (NOT _nm_rc EQUAL 0)
    message(FATAL_ERROR \"nm failed on ${_bitshuffle_tmp}\")
endif()
string(REPLACE \"\\n\" \";\" _lines \"\${_nm_out}\")
set(_map \"\")
foreach (_l IN LISTS _lines)
    if (_l MATCHES \"^([A-Za-z_][A-Za-z0-9_]*) \")
        set(_sym \"\${CMAKE_MATCH_1}\")
        if (NOT _sym MATCHES \"^__\")
            string(APPEND _map \"\${_sym} \${_sym}_${_bitshuffle_arch}\\n\")
        endif()
    endif()
endforeach()
file(WRITE \"${_bitshuffle_map}\" \"\${_map}\")
execute_process(
    COMMAND \"${_bitshuffle_objcopy}\" \"--redefine-syms=${_bitshuffle_map}\"
            \"${_bitshuffle_tmp}\" \"${_bitshuffle_dst}\"
    RESULT_VARIABLE _oc_rc)
if (NOT _oc_rc EQUAL 0)
    message(FATAL_ERROR \"objcopy failed on ${_bitshuffle_tmp}\")
endif()
" @ONLY)

        add_custom_command(
            OUTPUT "${_bitshuffle_dst}"
            COMMAND "${_bitshuffle_ld}" -r -o "${_bitshuffle_tmp}"
                    $<TARGET_OBJECTS:${_bitshuffle_obj_tgt}>
            COMMAND "${CMAKE_COMMAND}" -P "${_bitshuffle_script}"
            BYPRODUCTS "${_bitshuffle_tmp}" "${_bitshuffle_map}"
            DEPENDS ${_bitshuffle_obj_tgt} $<TARGET_OBJECTS:${_bitshuffle_obj_tgt}> "${_bitshuffle_script}"
            COMMAND_EXPAND_LISTS
            VERBATIM)
        set_source_files_properties("${_bitshuffle_dst}" PROPERTIES
            EXTERNAL_OBJECT TRUE GENERATED TRUE)
        list(APPEND _bitshuffle_all_objs "${_bitshuffle_dst}")
    endforeach()

    add_library(bitshuffle STATIC ${_bitshuffle_all_objs})
    set_target_properties(bitshuffle PROPERTIES LINKER_LANGUAGE C)
else()
    add_library(bitshuffle STATIC ${_bitshuffle_srcs})
    target_include_directories(bitshuffle BEFORE PRIVATE ${_bitshuffle_incs})
    set_target_properties(bitshuffle PROPERTIES C_STANDARD 99)
endif()

if (TARGET lz4)
    target_link_libraries(bitshuffle PRIVATE lz4)
endif()

tp_stage_files(bitshuffle
    "${_bitshuffle_dir}/src/bitshuffle.h"
    "${_bitshuffle_dir}/src/bitshuffle_core.h")
