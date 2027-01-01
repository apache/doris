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

# Hyperscan 5.4.2 (x86_64) / Vectorscan 5.4.11 (AArch64 / macOS), both unpacked
# at TP_HYPERSCAN_DIR per vars.sh.
#
# Written directly rather than via tp_add_subdirectory: upstream CMakeLists.txt
# mutates global CMAKE_C_FLAGS/CMAKE_CXX_FLAGS (-march=native, -Werror on
# non-Release build types), requires PythonInterp, and adds unit/ and
# tools/hsbench (which previously forced build_hyperscan to rm -rf tools/hsbench).
#
# Targets: hyperscan (libhs.a), aliases: hs, hs_runtime.
# Headers: <hs/hs.h> <hs/hs_common.h> <hs/hs_compile.h> <hs/hs_runtime.h>
#          (plus <hs/hs_version.h> on Vectorscan, whose hs.h includes it).

tp_require_source(HYPERSCAN)

if (NOT TP_RAGEL_EXECUTABLE OR NOT TARGET tp_ragel)
    message(FATAL_ERROR
        "hyperscan requires the uninstrumented host ragel in DORIS_HOST_TOOLS_DIR (${DORIS_HOST_TOOLS_DIR}).\n"
        "Run: bash thirdparty/build-host-tools.sh")
endif()

set(_hs_dir "${TP_HYPERSCAN_DIR}")
set(_hs_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/hyperscan")
file(MAKE_DIRECTORY "${_hs_bin_dir}/src/parser")

if (EXISTS "${_hs_dir}/src/nfa/vermicellicompile.cpp")
    set(_hs_is_vectorscan ON)
else()
    set(_hs_is_vectorscan OFF)
endif()

# Preserve x86_64 Linux fat-runtime multi-ISA CPU dispatch (core2, corei7, avx2)
# matching golden doris-master/thirdparty/installed/lib64/libhs.a. Vectorscan
# defaults FAT_RUNTIME to OFF in build_hyperscan, and Darwin lacks ELF ifunc.
if (OS_LINUX AND ARCH_AMD64 AND NOT _hs_is_vectorscan)
    set(_hs_fat_runtime ON)
else()
    set(_hs_fat_runtime OFF)
endif()

# Generate config.h and hs_version.h inside a function scope so upstream
# cmakedefine names (ARCH_64_BIT, RELEASE_BUILD, FAT_RUNTIME, ...) never leak
# into thirdparty/CMakeLists.txt's shared directory scope.
function(_hs_generate_config src_dir bin_dir is_vectorscan fat_runtime)
    file(READ "${src_dir}/CMakeLists.txt" _cmakelists)
    string(REGEX MATCH "set *\\(HS_MAJOR_VERSION +([0-9]+)\\)" _ "${_cmakelists}")
    set(HS_MAJOR_VERSION "${CMAKE_MATCH_1}")
    string(REGEX MATCH "set *\\(HS_MINOR_VERSION +([0-9]+)\\)" _ "${_cmakelists}")
    set(HS_MINOR_VERSION "${CMAKE_MATCH_1}")
    string(REGEX MATCH "set *\\(HS_PATCH_VERSION +([0-9]+)\\)" _ "${_cmakelists}")
    set(HS_PATCH_VERSION "${CMAKE_MATCH_1}")
    set(HS_VERSION "${HS_MAJOR_VERSION}.${HS_MINOR_VERSION}.${HS_PATCH_VERSION}")
    # Fixed build date keeps hs_version.h deterministic across configures for ccache.
    set(BUILD_DATE "2023-04-19")

    set(ARCH_64_BIT 1)
    if (ARCH_AMD64)
        set(ARCH_X86_64 1)
        set(HAVE_C_X86INTRIN_H 1)
        set(HAVE_CXX_X86INTRIN_H 1)
        if (is_vectorscan AND USE_AVX2)
            set(BUILD_AVX2 1)
        endif()
    elseif (ARCH_AARCH64)
        set(ARCH_AARCH64 1)
        set(HAVE_C_ARM_NEON_H 1)
    endif()

    if (fat_runtime)
        set(FAT_RUNTIME 1)
    endif()

    set(HAVE_BACKTRACE 1)
    set(HAVE_CC_BUILTIN_ASSUME_ALIGNED 1)
    set(HAVE_CXX_BUILTIN_ASSUME_ALIGNED 1)
    # Matches upstream vectorscan cmake/cflags-generic.cmake: Clang checks ARM NEON
    # immediate constant arguments in Sema before folding `if (__builtin_constant_p(x))`.
    if (NOT COMPILER_CLANG)
        set(HAVE__BUILTIN_CONSTANT_P 1)
    endif()
    set(HAVE_MEMMEM 1)
    set(HAVE_MMAP 1)
    set(HAVE_POSIX_MEMALIGN 1)
    set(HAVE_SETRLIMIT 1)
    set(HAVE_SHMGET 1)
    set(HAVE_SIGACTION 1)
    set(HAVE_SIGALTSTACK 1)
    set(HAVE_UNISTD_H 1)
    set(HS_OPTIMIZE 1)
    set(RELEASE_BUILD 1)

    configure_file("${src_dir}/cmake/config.h.in" "${bin_dir}/config.h")
    configure_file("${src_dir}/src/hs_version.h.in" "${bin_dir}/hs_version.h")
endfunction()

_hs_generate_config("${_hs_dir}" "${_hs_bin_dir}" "${_hs_is_vectorscan}" "${_hs_fat_runtime}")

# Compile Ragel state machines into the build tree (never into TP_HYPERSCAN_DIR).
set(_hs_ragel_srcs "")
foreach (_hs_rl IN ITEMS Parser control_verbs)
    set(_hs_rl_in "${_hs_dir}/src/parser/${_hs_rl}.rl")
    set(_hs_rl_out "${_hs_bin_dir}/src/parser/${_hs_rl}.cpp")
    add_custom_command(
        OUTPUT "${_hs_rl_out}"
        COMMAND "${CMAKE_COMMAND}" -E make_directory "${_hs_bin_dir}/src/parser"
        COMMAND "$<TARGET_FILE:tp_ragel>" "${_hs_rl_in}" -o "${_hs_rl_out}"
        DEPENDS "${_hs_rl_in}" tp_ragel
        COMMENT "[ragel] hyperscan ${_hs_rl}.rl"
        VERBATIM)
    set_source_files_properties("${_hs_rl_out}" PROPERTIES
        GENERATED TRUE
        COMPILE_OPTIONS "-Wno-unused")
    list(APPEND _hs_ragel_srcs "${_hs_rl_out}")
endforeach()

set(_hs_exec_common_srcs
    "${_hs_dir}/src/alloc.c"
    "${_hs_dir}/src/scratch.c"
    "${_hs_dir}/src/util/multibit.c")

if (_hs_is_vectorscan)
    if (ARCH_AMD64)
        list(APPEND _hs_exec_common_srcs "${_hs_dir}/src/util/arch/x86/cpuid_flags.c")
    elseif (ARCH_AARCH64)
        list(APPEND _hs_exec_common_srcs "${_hs_dir}/src/util/arch/arm/cpuid_flags.c")
    endif()
else()
    list(APPEND _hs_exec_common_srcs "${_hs_dir}/src/util/cpuid_flags.c")
endif()

set(_hs_exec_srcs
    "${_hs_dir}/src/crc32.c"
    "${_hs_dir}/src/database.c"
    "${_hs_dir}/src/runtime.c"
    "${_hs_dir}/src/stream_compress.c"
    "${_hs_dir}/src/fdr/fdr.c"
    "${_hs_dir}/src/fdr/teddy.c"
    "${_hs_dir}/src/hwlm/hwlm.c"
    "${_hs_dir}/src/nfa/accel.c"
    "${_hs_dir}/src/nfa/castle.c"
    "${_hs_dir}/src/nfa/gough.c"
    "${_hs_dir}/src/nfa/lbr.c"
    "${_hs_dir}/src/nfa/limex_accel.c"
    "${_hs_dir}/src/nfa/limex_native.c"
    "${_hs_dir}/src/nfa/limex_64.c"
    "${_hs_dir}/src/nfa/limex_simd128.c"
    "${_hs_dir}/src/nfa/limex_simd256.c"
    "${_hs_dir}/src/nfa/limex_simd384.c"
    "${_hs_dir}/src/nfa/limex_simd512.c"
    "${_hs_dir}/src/nfa/mcclellan.c"
    "${_hs_dir}/src/nfa/mcsheng.c"
    "${_hs_dir}/src/nfa/mcsheng_data.c"
    "${_hs_dir}/src/nfa/mpv.c"
    "${_hs_dir}/src/nfa/nfa_api_dispatch.c"
    "${_hs_dir}/src/nfa/repeat.c"
    "${_hs_dir}/src/nfa/sheng.c"
    "${_hs_dir}/src/nfa/tamarama.c"
    "${_hs_dir}/src/rose/block.c"
    "${_hs_dir}/src/rose/catchup.c"
    "${_hs_dir}/src/rose/init.c"
    "${_hs_dir}/src/rose/match.c"
    "${_hs_dir}/src/rose/program_runtime.c"
    "${_hs_dir}/src/rose/stream.c"
    "${_hs_dir}/src/som/som_runtime.c"
    "${_hs_dir}/src/som/som_stream.c"
    "${_hs_dir}/src/util/multibit.c"
    "${_hs_dir}/src/util/state_compress.c")

if (_hs_is_vectorscan)
    list(APPEND _hs_exec_srcs
        "${_hs_dir}/src/hwlm/noodle_engine.cpp"
        "${_hs_dir}/src/nfa/shufti.cpp"
        "${_hs_dir}/src/nfa/truffle.cpp"
        "${_hs_dir}/src/nfa/vermicelli_simd.cpp")
    if (ARCH_AMD64)
        list(APPEND _hs_exec_srcs "${_hs_dir}/src/util/supervector/arch/x86/impl.cpp")
        set(_hs_exec_avx2_srcs
            "${_hs_dir}/src/fdr/teddy_avx2.c"
            "${_hs_dir}/src/util/arch/x86/masked_move.c")
    elseif (ARCH_AARCH64)
        list(APPEND _hs_exec_srcs "${_hs_dir}/src/util/supervector/arch/arm/impl.cpp")
        set(_hs_exec_avx2_srcs "")
    endif()
else()
    list(APPEND _hs_exec_srcs
        "${_hs_dir}/src/hwlm/noodle_engine.c"
        "${_hs_dir}/src/nfa/shufti.c"
        "${_hs_dir}/src/nfa/truffle.c"
        "${_hs_dir}/src/util/simd_utils.c")
    set(_hs_exec_avx2_srcs
        "${_hs_dir}/src/fdr/teddy_avx2.c"
        "${_hs_dir}/src/util/masked_move.c")
endif()

set(_hs_compile_srcs
    "${_hs_dir}/src/grey.cpp"
    "${_hs_dir}/src/hs.cpp"
    "${_hs_dir}/src/compiler/asserts.cpp"
    "${_hs_dir}/src/compiler/compiler.cpp"
    "${_hs_dir}/src/compiler/error.cpp"
    "${_hs_dir}/src/fdr/engine_description.cpp"
    "${_hs_dir}/src/fdr/fdr_compile.cpp"
    "${_hs_dir}/src/fdr/fdr_compile_util.cpp"
    "${_hs_dir}/src/fdr/fdr_confirm_compile.cpp"
    "${_hs_dir}/src/fdr/fdr_engine_description.cpp"
    "${_hs_dir}/src/fdr/flood_compile.cpp"
    "${_hs_dir}/src/fdr/teddy_compile.cpp"
    "${_hs_dir}/src/fdr/teddy_engine_description.cpp"
    "${_hs_dir}/src/hwlm/hwlm_build.cpp"
    "${_hs_dir}/src/hwlm/hwlm_literal.cpp"
    "${_hs_dir}/src/hwlm/noodle_build.cpp"
    "${_hs_dir}/src/nfa/accel_dfa_build_strat.cpp"
    "${_hs_dir}/src/nfa/accelcompile.cpp"
    "${_hs_dir}/src/nfa/castlecompile.cpp"
    "${_hs_dir}/src/nfa/dfa_build_strat.cpp"
    "${_hs_dir}/src/nfa/dfa_min.cpp"
    "${_hs_dir}/src/nfa/goughcompile.cpp"
    "${_hs_dir}/src/nfa/goughcompile_accel.cpp"
    "${_hs_dir}/src/nfa/goughcompile_reg.cpp"
    "${_hs_dir}/src/nfa/limex_compile.cpp"
    "${_hs_dir}/src/nfa/mcclellancompile.cpp"
    "${_hs_dir}/src/nfa/mcclellancompile_util.cpp"
    "${_hs_dir}/src/nfa/mcsheng_compile.cpp"
    "${_hs_dir}/src/nfa/mpvcompile.cpp"
    "${_hs_dir}/src/nfa/nfa_build_util.cpp"
    "${_hs_dir}/src/nfa/rdfa.cpp"
    "${_hs_dir}/src/nfa/rdfa_graph.cpp"
    "${_hs_dir}/src/nfa/rdfa_merge.cpp"
    "${_hs_dir}/src/nfa/repeatcompile.cpp"
    "${_hs_dir}/src/nfa/shengcompile.cpp"
    "${_hs_dir}/src/nfa/shufticompile.cpp"
    "${_hs_dir}/src/nfa/tamaramacompile.cpp"
    "${_hs_dir}/src/nfa/trufflecompile.cpp"
    "${_hs_dir}/src/nfagraph/ng.cpp"
    "${_hs_dir}/src/nfagraph/ng_anchored_acyclic.cpp"
    "${_hs_dir}/src/nfagraph/ng_anchored_dots.cpp"
    "${_hs_dir}/src/nfagraph/ng_asserts.cpp"
    "${_hs_dir}/src/nfagraph/ng_builder.cpp"
    "${_hs_dir}/src/nfagraph/ng_calc_components.cpp"
    "${_hs_dir}/src/nfagraph/ng_cyclic_redundancy.cpp"
    "${_hs_dir}/src/nfagraph/ng_depth.cpp"
    "${_hs_dir}/src/nfagraph/ng_dominators.cpp"
    "${_hs_dir}/src/nfagraph/ng_edge_redundancy.cpp"
    "${_hs_dir}/src/nfagraph/ng_equivalence.cpp"
    "${_hs_dir}/src/nfagraph/ng_execute.cpp"
    "${_hs_dir}/src/nfagraph/ng_expr_info.cpp"
    "${_hs_dir}/src/nfagraph/ng_extparam.cpp"
    "${_hs_dir}/src/nfagraph/ng_fixed_width.cpp"
    "${_hs_dir}/src/nfagraph/ng_fuzzy.cpp"
    "${_hs_dir}/src/nfagraph/ng_haig.cpp"
    "${_hs_dir}/src/nfagraph/ng_holder.cpp"
    "${_hs_dir}/src/nfagraph/ng_is_equal.cpp"
    "${_hs_dir}/src/nfagraph/ng_lbr.cpp"
    "${_hs_dir}/src/nfagraph/ng_limex.cpp"
    "${_hs_dir}/src/nfagraph/ng_limex_accel.cpp"
    "${_hs_dir}/src/nfagraph/ng_literal_analysis.cpp"
    "${_hs_dir}/src/nfagraph/ng_literal_component.cpp"
    "${_hs_dir}/src/nfagraph/ng_literal_decorated.cpp"
    "${_hs_dir}/src/nfagraph/ng_mcclellan.cpp"
    "${_hs_dir}/src/nfagraph/ng_misc_opt.cpp"
    "${_hs_dir}/src/nfagraph/ng_netflow.cpp"
    "${_hs_dir}/src/nfagraph/ng_prefilter.cpp"
    "${_hs_dir}/src/nfagraph/ng_prune.cpp"
    "${_hs_dir}/src/nfagraph/ng_puff.cpp"
    "${_hs_dir}/src/nfagraph/ng_redundancy.cpp"
    "${_hs_dir}/src/nfagraph/ng_region.cpp"
    "${_hs_dir}/src/nfagraph/ng_region_redundancy.cpp"
    "${_hs_dir}/src/nfagraph/ng_repeat.cpp"
    "${_hs_dir}/src/nfagraph/ng_reports.cpp"
    "${_hs_dir}/src/nfagraph/ng_restructuring.cpp"
    "${_hs_dir}/src/nfagraph/ng_revacc.cpp"
    "${_hs_dir}/src/nfagraph/ng_sep.cpp"
    "${_hs_dir}/src/nfagraph/ng_small_literal_set.cpp"
    "${_hs_dir}/src/nfagraph/ng_som.cpp"
    "${_hs_dir}/src/nfagraph/ng_som_add_redundancy.cpp"
    "${_hs_dir}/src/nfagraph/ng_som_util.cpp"
    "${_hs_dir}/src/nfagraph/ng_split.cpp"
    "${_hs_dir}/src/nfagraph/ng_squash.cpp"
    "${_hs_dir}/src/nfagraph/ng_stop.cpp"
    "${_hs_dir}/src/nfagraph/ng_uncalc_components.cpp"
    "${_hs_dir}/src/nfagraph/ng_utf8.cpp"
    "${_hs_dir}/src/nfagraph/ng_util.cpp"
    "${_hs_dir}/src/nfagraph/ng_vacuous.cpp"
    "${_hs_dir}/src/nfagraph/ng_violet.cpp"
    "${_hs_dir}/src/nfagraph/ng_width.cpp"
    "${_hs_dir}/src/parser/AsciiComponentClass.cpp"
    "${_hs_dir}/src/parser/Component.cpp"
    "${_hs_dir}/src/parser/ComponentAlternation.cpp"
    "${_hs_dir}/src/parser/ComponentAssertion.cpp"
    "${_hs_dir}/src/parser/ComponentAtomicGroup.cpp"
    "${_hs_dir}/src/parser/ComponentBackReference.cpp"
    "${_hs_dir}/src/parser/ComponentBoundary.cpp"
    "${_hs_dir}/src/parser/ComponentByte.cpp"
    "${_hs_dir}/src/parser/ComponentClass.cpp"
    "${_hs_dir}/src/parser/ComponentCondReference.cpp"
    "${_hs_dir}/src/parser/ComponentEUS.cpp"
    "${_hs_dir}/src/parser/ComponentEmpty.cpp"
    "${_hs_dir}/src/parser/ComponentRepeat.cpp"
    "${_hs_dir}/src/parser/ComponentSequence.cpp"
    "${_hs_dir}/src/parser/ComponentVisitor.cpp"
    "${_hs_dir}/src/parser/ComponentWordBoundary.cpp"
    "${_hs_dir}/src/parser/ConstComponentVisitor.cpp"
    "${_hs_dir}/src/parser/Utf8ComponentClass.cpp"
    "${_hs_dir}/src/parser/buildstate.cpp"
    "${_hs_dir}/src/parser/check_refs.cpp"
    "${_hs_dir}/src/parser/logical_combination.cpp"
    "${_hs_dir}/src/parser/parse_error.cpp"
    "${_hs_dir}/src/parser/parser_util.cpp"
    "${_hs_dir}/src/parser/prefilter.cpp"
    "${_hs_dir}/src/parser/shortcut_literal.cpp"
    "${_hs_dir}/src/parser/ucp_table.cpp"
    "${_hs_dir}/src/parser/unsupported.cpp"
    "${_hs_dir}/src/parser/utf8_validate.cpp"
    "${_hs_dir}/src/rose/rose_build_add.cpp"
    "${_hs_dir}/src/rose/rose_build_add_mask.cpp"
    "${_hs_dir}/src/rose/rose_build_anchored.cpp"
    "${_hs_dir}/src/rose/rose_build_bytecode.cpp"
    "${_hs_dir}/src/rose/rose_build_castle.cpp"
    "${_hs_dir}/src/rose/rose_build_compile.cpp"
    "${_hs_dir}/src/rose/rose_build_convert.cpp"
    "${_hs_dir}/src/rose/rose_build_dedupe.cpp"
    "${_hs_dir}/src/rose/rose_build_engine_blob.cpp"
    "${_hs_dir}/src/rose/rose_build_exclusive.cpp"
    "${_hs_dir}/src/rose/rose_build_groups.cpp"
    "${_hs_dir}/src/rose/rose_build_infix.cpp"
    "${_hs_dir}/src/rose/rose_build_instructions.cpp"
    "${_hs_dir}/src/rose/rose_build_lit_accel.cpp"
    "${_hs_dir}/src/rose/rose_build_long_lit.cpp"
    "${_hs_dir}/src/rose/rose_build_lookaround.cpp"
    "${_hs_dir}/src/rose/rose_build_matchers.cpp"
    "${_hs_dir}/src/rose/rose_build_merge.cpp"
    "${_hs_dir}/src/rose/rose_build_misc.cpp"
    "${_hs_dir}/src/rose/rose_build_program.cpp"
    "${_hs_dir}/src/rose/rose_build_role_aliasing.cpp"
    "${_hs_dir}/src/rose/rose_build_scatter.cpp"
    "${_hs_dir}/src/rose/rose_build_width.cpp"
    "${_hs_dir}/src/rose/rose_in_util.cpp"
    "${_hs_dir}/src/smallwrite/smallwrite_build.cpp"
    "${_hs_dir}/src/som/slot_manager.cpp"
    "${_hs_dir}/src/util/alloc.cpp"
    "${_hs_dir}/src/util/charreach.cpp"
    "${_hs_dir}/src/util/clique.cpp"
    "${_hs_dir}/src/util/compile_context.cpp"
    "${_hs_dir}/src/util/compile_error.cpp"
    "${_hs_dir}/src/util/depth.cpp"
    "${_hs_dir}/src/util/dump_mask.cpp"
    "${_hs_dir}/src/util/fatbit_build.cpp"
    "${_hs_dir}/src/util/multibit_build.cpp"
    "${_hs_dir}/src/util/report_manager.cpp"
    "${_hs_dir}/src/util/target_info.cpp"
    "${_hs_dir}/src/util/ue2string.cpp"
    ${_hs_ragel_srcs})

if (_hs_is_vectorscan)
    list(APPEND _hs_compile_srcs "${_hs_dir}/src/nfa/vermicellicompile.cpp")
endif()

# Apply common includes, C++ standard (C++11 for hyperscan 5.4.2 where
# boost::make_unique collides with C++14+ std::make_unique; C++17 for
# vectorscan 5.4.11), Boost auto_ptr compatibility defines, and strict-aliasing
# flags to each hyperscan object/library target.
function(_hs_configure_target tgt)
    if (_hs_is_vectorscan)
        set_target_properties(${tgt} PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF)
    else()
        set_target_properties(${tgt} PROPERTIES
            CXX_STANDARD 11
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF)
    endif()
    target_include_directories(${tgt} BEFORE PRIVATE
        "${_hs_bin_dir}"
        "${_hs_dir}/src"
        "${_hs_dir}")
    target_include_directories(${tgt} SYSTEM PRIVATE "${_hs_dir}/include")
    target_compile_definitions(${tgt} PRIVATE
        _HAS_AUTO_PTR_ETC=0
        BOOST_NO_AUTO_PTR
        _LIBCPP_ENABLE_CXX17_REMOVED_AUTO_PTR)
    target_compile_options(${tgt} PRIVATE -fno-strict-aliasing -fvisibility=hidden)
    if (COMPILER_CLANG AND TP_MODE_SANITIZE_FLAGS MATCHES "-fsanitize=address")
        # Fat-runtime compiles each execution TU three times (core2, corei7, avx2)
        # and prefixes symbols via objcopy; ASan's __odr_asan_gen_* indicators
        # match keep.syms.in's `^__` rule and would collide across ISA slices.
        target_compile_options(${tgt} PRIVATE -fno-sanitize-address-use-odr-indicator)
    endif()
    if (TARGET Boost::headers)
        target_link_libraries(${tgt} PRIVATE Boost::headers)
    endif()
endfunction()

add_library(hs_compile_obj OBJECT ${_hs_compile_srcs})
_hs_configure_target(hs_compile_obj)

if (_hs_fat_runtime)
    # Upstream cmake/build_wrapper.sh invokes `"$@" --print-file-name=libc.so.6`
    # on every compile (which breaks when CMAKE_C_COMPILER_LAUNCHER=ccache) and
    # passes `nm -f p` (which llvm-nm rejects). Precompute keep.syms once at
    # configure time and emit a ccache-safe symbol-renaming wrapper into the
    # binary directory.
    if (NOT CMAKE_NM)
        find_program(_hs_nm_bin NAMES llvm-nm nm REQUIRED)
    else()
        set(_hs_nm_bin "${CMAKE_NM}")
    endif()
    if (NOT CMAKE_OBJCOPY)
        find_program(_hs_objcopy_bin NAMES llvm-objcopy objcopy REQUIRED)
    else()
        set(_hs_objcopy_bin "${CMAKE_OBJCOPY}")
    endif()

    execute_process(
        COMMAND "${CMAKE_C_COMPILER}" --print-file-name=libc.so.6
        OUTPUT_VARIABLE _hs_libc_so
        OUTPUT_STRIP_TRAILING_WHITESPACE)
    file(READ "${_hs_dir}/cmake/keep.syms.in" _hs_keep_syms_content)
    string(REPLACE "\r" "" _hs_keep_syms_content "${_hs_keep_syms_content}")
    string(APPEND _hs_keep_syms_content
        "\n^asan\\.\n^msan\\.\n^tsan\\.\n^lsan\\.\n^ubsan\\.\n^sancov\\.\n")
    if (_hs_libc_so AND EXISTS "${_hs_libc_so}")
        execute_process(
            COMMAND "${_hs_nm_bin}" -f posix -g -D "${_hs_libc_so}"
            OUTPUT_VARIABLE _hs_libc_nm_out
            ERROR_QUIET)
        string(REGEX REPLACE "\r?\n" ";" _hs_libc_lines "${_hs_libc_nm_out}")
        foreach (_hs_line IN LISTS _hs_libc_lines)
            if (_hs_line MATCHES "^([^ @]+)")
                string(APPEND _hs_keep_syms_content "^${CMAKE_MATCH_1}$\n")
            endif()
        endforeach()
    endif()
    # Blank lines or '#' comments in a grep -f pattern file would match every
    # symbol (blank line) or nothing useful; strip both before writing keep.syms.
    string(REGEX REPLACE "(^|\n)#[^\n]*" "" _hs_keep_syms_content "${_hs_keep_syms_content}")
    string(REGEX REPLACE "\n+" "\n" _hs_keep_syms_content "${_hs_keep_syms_content}")
    string(REGEX REPLACE "^\n" "" _hs_keep_syms_content "${_hs_keep_syms_content}")
    set(_hs_keep_syms_file "${_hs_bin_dir}/keep.syms")
    file(CONFIGURE OUTPUT "${_hs_keep_syms_file}" CONTENT "@_hs_keep_syms_content@" @ONLY)

    set(_hs_fat_wrapper "${_hs_bin_dir}/fat_rename.sh")
    file(CONFIGURE OUTPUT "${_hs_fat_wrapper}" CONTENT [=[#!/usr/bin/env bash
set -euo pipefail
PREFIX="$1"
KEEPSYMS="$2"
shift 2

OUT=""
prev=""
for arg in "$@"; do
    if [[ "${prev}" == "-o" ]]; then
        OUT="${arg}"
        break
    fi
    prev="${arg}"
done
if [[ -z "${OUT}" ]]; then
    echo "fat_rename.sh: failed to locate -o <output> in command" >&2
    exit 1
fi

"$@"

SYMSFILE="$(mktemp "${OUT}.syms.XXXXXX")"
trap 'rm -f "${SYMSFILE}"' INT QUIT TERM EXIT

"@_hs_nm_bin@" -f posix -g "${OUT}" \
    | cut -f1 -d' ' \
    | { grep -v -f "${KEEPSYMS}" || true; } \
    | sed -e "s/\(.*\)/\1 ${PREFIX}_\1/" > "${SYMSFILE}"

if [[ -s "${SYMSFILE}" ]]; then
    "@_hs_objcopy_bin@" --redefine-syms="${SYMSFILE}" "${OUT}"
fi
]=] @ONLY)
    file(CHMOD "${_hs_fat_wrapper}"
        PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE GROUP_READ GROUP_EXECUTE WORLD_READ WORLD_EXECUTE)

    # Override DORIS_ARCH_FLAGS (-msse4.2 -mavx2) per ISA slice so core2 and
    # corei7 slices never emit AVX/AVX2 instructions. Use C_COMPILER_LAUNCHER
    # (chaining CMAKE_C_COMPILER_LAUNCHER such as ccache after fat_rename.sh)
    # because CMake's Ninja generator ignores RULE_LAUNCH_COMPILE when
    # C_COMPILER_LAUNCHER is populated from CMAKE_C_COMPILER_LAUNCHER.
    function(_hs_set_fat_launcher tgt prefix)
        set(_c_launcher "${_hs_fat_wrapper}" "${prefix}" "${_hs_keep_syms_file}")
        if (CMAKE_C_COMPILER_LAUNCHER)
            list(APPEND _c_launcher ${CMAKE_C_COMPILER_LAUNCHER})
        endif()
        set(_cxx_launcher "${_hs_fat_wrapper}" "${prefix}" "${_hs_keep_syms_file}")
        if (CMAKE_CXX_COMPILER_LAUNCHER)
            list(APPEND _cxx_launcher ${CMAKE_CXX_COMPILER_LAUNCHER})
        endif()
        set_target_properties(${tgt} PROPERTIES
            C_COMPILER_LAUNCHER "${_c_launcher}"
            CXX_COMPILER_LAUNCHER "${_cxx_launcher}")
    endfunction()

    add_library(hs_exec_core2_obj OBJECT ${_hs_exec_srcs})
    _hs_configure_target(hs_exec_core2_obj)
    target_compile_options(hs_exec_core2_obj PRIVATE
        -march=core2 -mno-sse4.1 -mno-sse4.2 -mno-popcnt -mno-avx -mno-avx2 -mno-bmi -mno-bmi2 -mno-fma)
    _hs_set_fat_launcher(hs_exec_core2_obj core2)

    add_library(hs_exec_corei7_obj OBJECT ${_hs_exec_srcs})
    _hs_configure_target(hs_exec_corei7_obj)
    target_compile_options(hs_exec_corei7_obj PRIVATE
        -march=corei7 -mno-avx -mno-avx2 -mno-bmi -mno-bmi2 -mno-fma)
    _hs_set_fat_launcher(hs_exec_corei7_obj corei7)

    add_library(hs_exec_avx2_obj OBJECT ${_hs_exec_srcs} ${_hs_exec_avx2_srcs})
    _hs_configure_target(hs_exec_avx2_obj)
    target_compile_options(hs_exec_avx2_obj PRIVATE -march=core-avx2)
    _hs_set_fat_launcher(hs_exec_avx2_obj avx2)

    # dispatcher.c only defines ELF GNU ifunc resolvers (CPUID -> function ptr)
    # executed by ld.so during early relocation before __asan_init/__msan_init/
    # __tsan_init set up sanitizer shadow memory and TLS; instrumenting an ifunc
    # resolver faults at process startup.
    set_source_files_properties("${_hs_dir}/src/dispatcher.c" PROPERTIES
        COMPILE_DEFINITIONS "DISABLE_AVX512_DISPATCH;DISABLE_AVX512VBMI_DISPATCH"
        COMPILE_OPTIONS "-fno-sanitize=all")

    add_library(hs_exec_common_obj OBJECT ${_hs_exec_common_srcs} "${_hs_dir}/src/dispatcher.c")
    _hs_configure_target(hs_exec_common_obj)

    add_library(hyperscan STATIC
        "${_hs_dir}/src/hs_version.c"
        "${_hs_dir}/src/hs_valid_platform.c"
        $<TARGET_OBJECTS:hs_compile_obj>
        $<TARGET_OBJECTS:hs_exec_common_obj>
        $<TARGET_OBJECTS:hs_exec_core2_obj>
        $<TARGET_OBJECTS:hs_exec_corei7_obj>
        $<TARGET_OBJECTS:hs_exec_avx2_obj>)
else()
    set(_hs_single_exec_srcs ${_hs_exec_srcs} ${_hs_exec_common_srcs})
    list(REMOVE_DUPLICATES _hs_single_exec_srcs)
    if (ARCH_AMD64 AND USE_AVX2)
        list(APPEND _hs_single_exec_srcs ${_hs_exec_avx2_srcs})
    endif()
    add_library(hs_exec_obj OBJECT ${_hs_single_exec_srcs})
    _hs_configure_target(hs_exec_obj)

    add_library(hyperscan STATIC
        "${_hs_dir}/src/hs_version.c"
        "${_hs_dir}/src/hs_valid_platform.c"
        $<TARGET_OBJECTS:hs_compile_obj>
        $<TARGET_OBJECTS:hs_exec_obj>)
endif()

_hs_configure_target(hyperscan)
set_target_properties(hyperscan PROPERTIES OUTPUT_NAME hs)

set(_hs_public_hdrs
    "${_hs_dir}/src/hs.h"
    "${_hs_dir}/src/hs_common.h"
    "${_hs_dir}/src/hs_compile.h"
    "${_hs_dir}/src/hs_runtime.h")
if (_hs_is_vectorscan)
    list(APPEND _hs_public_hdrs "${_hs_bin_dir}/hs_version.h")
endif()
tp_stage_files(hs ${_hs_public_hdrs})

tp_alias(hs hyperscan)
tp_alias(hs_runtime hyperscan)
