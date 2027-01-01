#!/usr/bin/env python3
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

"""Regenerate thirdparty/arrow-cmake/sources.cmake from unpacked Apache Arrow sources.

Evaluates upstream Arrow C++'s module CMakeLists.txt files directly through CMake
with Doris's enabled feature set so conditional sources and x86_64 runtime SIMD
dispatch files (AVX2 / BMI2 / AVX-512) stay in sync across Arrow upgrades.

When upgrading ARROW in thirdparty/vars.sh:
  1. bash thirdparty/download-thirdparty.sh ARROW
  2. python3 thirdparty/arrow-cmake/generate_sources.py
  3. Update ARROW_VERSION_* in thirdparty/arrow-cmake/CMakeLists.txt if major/minor changed
  4. Commit the updated thirdparty/arrow-cmake/sources.cmake
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

LICENSE_HEADER = """\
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
"""

EXTRACTOR_CMAKE = r"""
cmake_minimum_required(VERSION 3.20)
project(arrow_extract LANGUAGES NONE)

set(ARROW_SOURCE_DIR "${EXTRACT_ARROW_CPP_DIR}")
set(PROJECT_SOURCE_DIR "${EXTRACT_ARROW_CPP_DIR}")

# Platform-neutral baseline matching Doris's Linux/macOS Arrow build.
set(WIN32 FALSE)
set(MSVC FALSE)
set(APPLE FALSE)
set(UNIX TRUE)
set(CMAKE_SYSTEM_NAME "Linux")
set(CMAKE_SYSTEM_PROCESSOR "x86_64")
set(CMAKE_CXX_COMPILER_ID "Clang")
set(CMAKE_CXX_FLAGS " ")
set(CMAKE_CXX_FLAGS_RELEASE "")

# Doris Arrow feature flags (must match thirdparty/arrow-cmake/CMakeLists.txt).
set(ARROW_BUILD_STATIC ON)
set(ARROW_BUILD_SHARED OFF)
set(ARROW_BUILD_TESTS OFF)
set(ARROW_BUILD_BENCHMARKS OFF)
set(ARROW_BUILD_EXAMPLES OFF)
set(ARROW_BUILD_INTEGRATION OFF)
set(ARROW_TESTING OFF)
set(ARROW_FUZZING OFF)

set(ARROW_ACERO ON)
set(ARROW_COMPUTE ON)
set(ARROW_CSV OFF)
set(ARROW_CUDA OFF)
set(ARROW_DATASET ON)
set(ARROW_ENABLE_THREADING ON)
set(ARROW_FILESYSTEM ON)
set(ARROW_FLIGHT ON)
set(ARROW_FLIGHT_SQL ON)
set(ARROW_GCS OFF)
set(ARROW_HDFS OFF)
set(ARROW_IPC ON)
set(ARROW_JEMALLOC OFF)
set(ARROW_JSON ON)
set(ARROW_MIMALLOC OFF)
set(ARROW_ORC OFF)
set(ARROW_PARQUET ON)
set(ARROW_S3 OFF)
set(ARROW_AZURE OFF)
set(ARROW_SUBSTRAIT OFF)
set(ARROW_TENSORFLOW OFF)
set(ARROW_USE_BOOST ON)
set(ARROW_USE_GLOG ON)
set(ARROW_USE_OPENSSL ON)
set(ARROW_USE_XSIMD ON)
set(ARROW_WITH_BACKTRACE ON)
set(ARROW_WITH_BROTLI ON)
set(ARROW_WITH_BZ2 OFF)
set(ARROW_WITH_LZ4 ON)
set(ARROW_WITH_OPENTELEMETRY OFF)
set(ARROW_WITH_RAPIDJSON ON)
set(ARROW_WITH_RE2 ON)
set(ARROW_WITH_SNAPPY ON)
set(ARROW_WITH_UTF8PROC OFF)
set(ARROW_WITH_ZLIB ON)
set(ARROW_WITH_ZSTD ON)
set(PARQUET_REQUIRE_ENCRYPTION ON)

set(ARROW_GRPC_VERSION "1.54.3")
set(Protobuf_VERSION "3.21.11")
set(Thrift_VERSION_MAJOR "0")
set(Thrift_VERSION_MINOR "24")

set(ARROW_HAVE_RUNTIME_AVX2 ${EXTRACT_ENABLE_SIMD})
set(ARROW_HAVE_RUNTIME_BMI2 ${EXTRACT_ENABLE_SIMD})
set(ARROW_HAVE_RUNTIME_AVX512 ${EXTRACT_ENABLE_SIMD})
set(ARROW_AVX2_FLAGS "-march=haswell;-mavx2")
set(ARROW_BMI2_FLAG "-mbmi2")
set(ARROW_AVX512_FLAG "-march=skylake-avx512 -mavx512f -mavx512cd -mavx512vl -mavx512dq -mavx512bw")

# Stub out buildsystem/install side effects while capturing object & static libs.
macro(add_custom_target)
endmacro()
macro(add_custom_command)
endmacro()
macro(add_dependencies)
endmacro()
macro(target_link_libraries)
endmacro()
macro(target_compile_definitions)
endmacro()
macro(target_compile_features)
endmacro()
macro(target_include_directories)
endmacro()
macro(set_target_properties)
endmacro()
macro(configure_file)
endmacro()
macro(install)
endmacro()
macro(add_subdirectory)
endmacro()
macro(add_definitions)
endmacro()
macro(include_directories)
endmacro()
macro(link_libraries)
endmacro()
macro(find_package)
endmacro()
macro(find_path)
endmacro()
macro(find_library)
endmacro()
macro(arrow_install_all_headers)
endmacro()
macro(config_summary_cmake_setters)
endmacro()
macro(add_test_case)
endmacro()
macro(add_benchmark)
endmacro()
macro(add_arrow_compute_benchmark)
endmacro()
macro(add_fuzz_target)
endmacro()

set_property(GLOBAL PROPERTY _EXTRACT_OBJ_NAMES "")
set_property(GLOBAL PROPERTY _EXTRACT_LIB_NAMES "")
set_property(GLOBAL PROPERTY _EXTRACT_AVX2_ONLY "")
set_property(GLOBAL PROPERTY _EXTRACT_AVX2_BMI2 "")
set_property(GLOBAL PROPERTY _EXTRACT_AVX512 "")

function(_resolve_rel_src OUT_VAR RAW_SRC)
    if (IS_ABSOLUTE "${RAW_SRC}")
        file(RELATIVE_PATH _rel "${EXTRACT_ARROW_CPP_DIR}" "${RAW_SRC}")
    else()
        set(_rel "${_CUR_MODULE_REL}/${RAW_SRC}")
    endif()
    set(${OUT_VAR} "${_rel}" PARENT_SCOPE)
endfunction()

function(set_source_files_properties)
    set(_files "")
    set(_in_props FALSE)
    set(_after_props "")
    foreach (_tok IN LISTS ARGN)
        if (_tok STREQUAL "PROPERTIES")
            set(_in_props TRUE)
        elseif (NOT _in_props)
            list(APPEND _files "${_tok}")
        else()
            list(APPEND _after_props "${_tok}")
        endif()
    endforeach()
    cmake_parse_arguments(SSP "" "SKIP_UNITY_BUILD_INCLUSION;GENERATED"
                          "COMPILE_OPTIONS;COMPILE_DEFINITIONS" ${_after_props})
    string(JOIN ";" _compile_opts ${SSP_COMPILE_OPTIONS})

    if (_compile_opts MATCHES "mavx512")
        foreach (_f IN LISTS _files)
            _resolve_rel_src(_r "${_f}")
            set_property(GLOBAL APPEND PROPERTY _EXTRACT_AVX512 "${_r}")
        endforeach()
    elseif (_compile_opts MATCHES "mbmi2")
        foreach (_f IN LISTS _files)
            if (NOT _f MATCHES "_bmi2\\.cc$")
                _resolve_rel_src(_r "${_f}")
                set_property(GLOBAL APPEND PROPERTY _EXTRACT_AVX2_BMI2 "${_r}")
            endif()
        endforeach()
    elseif (_compile_opts MATCHES "mavx2")
        foreach (_f IN LISTS _files)
            _resolve_rel_src(_r "${_f}")
            set_property(GLOBAL APPEND PROPERTY _EXTRACT_AVX2_ONLY "${_r}")
        endforeach()
    endif()
endfunction()

function(add_library LIB_NAME LIB_TYPE)
    if (LIB_TYPE STREQUAL "OBJECT")
        set(_resolved "")
        foreach (_s IN LISTS ARGN)
            _resolve_rel_src(_r "${_s}")
            list(APPEND _resolved "${_r}")
        endforeach()
        set_property(GLOBAL PROPERTY "OBJ_SRCS_${LIB_NAME}" "${_resolved}")
        set_property(GLOBAL APPEND PROPERTY _EXTRACT_OBJ_NAMES "${LIB_NAME}")
    endif()
endfunction()

function(add_arrow_lib LIB_NAME)
    set(_multi SOURCES STATIC_LINK_LIBS SHARED_LINK_LIBS SHARED_PRIVATE_LINK_LIBS
               STATIC_INSTALL_INTERFACE_LIBS SHARED_INSTALL_INTERFACE_LIBS
               PRIVATE_INCLUDES DEPENDENCIES EXTRA_INCLUDES)
    set(_one CMAKE_PACKAGE_NAME PKG_CONFIG_NAME OUTPUTS SHARED_LINK_FLAGS)
    cmake_parse_arguments(ARG "" "${_one}" "${_multi}" ${ARGN})

    set(_final_srcs "")
    foreach (_s IN LISTS ARG_SOURCES)
        # Skip build-time generated Flight.pb.cc (added directly by arrow-cmake/CMakeLists.txt).
        if (_s MATCHES "Flight\\.pb\\.cc$")
            continue()
        endif()
        _resolve_rel_src(_r "${_s}")
        list(APPEND _final_srcs "${_r}")
    endforeach()

    get_property(_known_objs GLOBAL PROPERTY _EXTRACT_OBJ_NAMES)
    foreach (_dep IN LISTS ARG_STATIC_LINK_LIBS)
        if (_dep IN_LIST _known_objs)
            get_property(_obj_srcs GLOBAL PROPERTY "OBJ_SRCS_${_dep}")
            list(APPEND _final_srcs ${_obj_srcs})
        endif()
    endforeach()

    set_property(GLOBAL PROPERTY "LIB_SRCS_${LIB_NAME}" "${_final_srcs}")
    set_property(GLOBAL APPEND PROPERTY _EXTRACT_LIB_NAMES "${LIB_NAME}")
    if (ARG_OUTPUTS)
        set(${ARG_OUTPUTS} "${LIB_NAME}_static" PARENT_SCOPE)
    endif()
endfunction()

set(_MODULES
    "src/arrow"
    "src/arrow/acero"
    "src/arrow/dataset"
    "src/arrow/flight"
    "src/arrow/flight/sql"
    "src/parquet")

foreach (_mod IN LISTS _MODULES)
    set(_CUR_MODULE_REL "${_mod}")
    set(CMAKE_CURRENT_SOURCE_DIR "${EXTRACT_ARROW_CPP_DIR}/${_mod}")
    set(CMAKE_CURRENT_BINARY_DIR "${CMAKE_BINARY_DIR}/${_mod}")
    include("${EXTRACT_ARROW_CPP_DIR}/${_mod}/CMakeLists.txt")
endforeach()

set(_out_lines "")
get_property(_libs GLOBAL PROPERTY _EXTRACT_LIB_NAMES)
foreach (_lib IN LISTS _libs)
    get_property(_srcs GLOBAL PROPERTY "LIB_SRCS_${_lib}")
    string(JOIN "," _joined ${_srcs})
    list(APPEND _out_lines "LIB:${_lib}=${_joined}")
endforeach()
get_property(_avx2 GLOBAL PROPERTY _EXTRACT_AVX2_ONLY)
string(JOIN "," _avx2_j ${_avx2})
list(APPEND _out_lines "SIMD:AVX2_ONLY=${_avx2_j}")

get_property(_bmi2 GLOBAL PROPERTY _EXTRACT_AVX2_BMI2)
string(JOIN "," _bmi2_j ${_bmi2})
list(APPEND _out_lines "SIMD:AVX2_BMI2=${_bmi2_j}")

get_property(_avx512 GLOBAL PROPERTY _EXTRACT_AVX512)
string(JOIN "," _avx512_j ${_avx512})
list(APPEND _out_lines "SIMD:AVX512=${_avx512_j}")

string(JOIN "\n" _out_content ${_out_lines})
file(WRITE "${EXTRACT_OUT_FILE}" "${_out_content}\n")
"""


def detect_arrow_dir(repo_root: Path) -> Path:
    tp_dir = repo_root / "thirdparty"
    out = subprocess.check_output(
        ["bash", str(tp_dir / "cmake" / "print_vars.sh"), str(tp_dir)],
        text=True,
    )
    kv = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    arrow_source = kv.get("ARROW_SOURCE", "").strip()
    if not arrow_source:
        raise RuntimeError("Failed to read ARROW_SOURCE from thirdparty/vars.sh")
    tp_src_env = os.environ.get("DORIS_TP_SOURCE_DIR") or os.environ.get("TP_SOURCE_DIR")
    if tp_src_env:
        cand = Path(tp_src_env) / arrow_source
        if cand.is_dir():
            return cand.resolve()
    cand = tp_dir / "src" / arrow_source
    if cand.is_dir():
        return cand.resolve()
    raise FileNotFoundError(
        f"Unpacked Arrow directory '{arrow_source}' not found under {tp_dir / 'src'}. "
        "Run: bash thirdparty/download-thirdparty.sh ARROW"
    )


def parse_arrow_version(arrow_cpp_dir: Path) -> str:
    cm = (arrow_cpp_dir / "CMakeLists.txt").read_text()
    m = re.search(r'set\(ARROW_VERSION\s+"([^"]+)"\)', cm)
    return m.group(1) if m else arrow_cpp_dir.parent.name


def run_cmake_extract(arrow_cpp_dir: Path, enable_simd: bool) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    with tempfile.TemporaryDirectory(prefix="doris-arrow-gen-") as tmp:
        src_dir = Path(tmp) / "src"
        bld_dir = Path(tmp) / "bld"
        out_file = Path(tmp) / "extracted.txt"
        src_dir.mkdir()
        (src_dir / "CMakeLists.txt").write_text(EXTRACTOR_CMAKE)
        proc = subprocess.run(
            [
                "cmake",
                "-S",
                str(src_dir),
                "-B",
                str(bld_dir),
                f"-DEXTRACT_ARROW_CPP_DIR={arrow_cpp_dir.as_posix()}",
                f"-DEXTRACT_ENABLE_SIMD={'ON' if enable_simd else 'OFF'}",
                f"-DEXTRACT_OUT_FILE={out_file.as_posix()}",
            ],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"CMake extraction failed:\n{proc.stderr}")
        libs: dict[str, list[str]] = {}
        simd: dict[str, list[str]] = {}
        for line in out_file.read_text().splitlines():
            if line.startswith("LIB:"):
                k, v = line[4:].split("=", 1)
                libs[k] = [x for x in v.split(",") if x]
            elif line.startswith("SIMD:"):
                k, v = line[5:].split("=", 1)
                simd[k] = [x for x in v.split(",") if x]
        return libs, simd


def fmt_block(var_name: str, items: list[str], close_same_line: bool = False, indent: str = "") -> str:
    lines = [f"{indent}set({var_name}"]
    for idx, item in enumerate(items):
        val = item if item.startswith("${_") else f"${{_arrow_cpp_dir}}/{item}"
        if close_same_line and idx == len(items) - 1:
            lines.append(f'{indent}    "{val}")')
        else:
            lines.append(f'{indent}    "{val}"')
    if not close_same_line:
        lines.append(f"{indent})")
    return "\n".join(lines)


def fmt_append(var_name: str, items: list[str], indent: str = "    ") -> str:
    lines = [f"{indent}list(APPEND {var_name}"]
    for idx, item in enumerate(items):
        val = item if item.startswith("${_") else f"${{_arrow_cpp_dir}}/{item}"
        suffix = ")" if idx == len(items) - 1 else ""
        lines.append(f'{indent}    "{val}"{suffix}')
    return "\n".join(lines)


def generate_sources_cmake(arrow_dir: Path) -> str:
    arrow_cpp_dir = arrow_dir / "cpp"
    version = parse_arrow_version(arrow_cpp_dir)
    base_libs, _ = run_cmake_extract(arrow_cpp_dir, enable_simd=False)
    simd_libs, simd_groups = run_cmake_extract(arrow_cpp_dir, enable_simd=True)

    lib_map = [
        ("arrow", "_arrow_core_srcs"),
        ("arrow_compute", "_arrow_compute_srcs"),
        ("arrow_acero", "_arrow_acero_srcs"),
        ("arrow_dataset", "_arrow_dataset_srcs"),
        ("arrow_flight", "_arrow_flight_srcs"),
        ("arrow_flight_sql", "_arrow_flight_sql_srcs"),
        ("parquet", "_parquet_srcs"),
    ]

    # Per-library x86_64 SIMD delta (preserving upstream order).
    simd_deltas: dict[str, list[str]] = {}
    for up_name, _ in lib_map:
        base_set = set(base_libs[up_name])
        delta = [s for s in simd_libs[up_name] if s not in base_set]
        if delta:
            simd_deltas[up_name] = delta

    avx2_only = list(simd_groups["AVX2_ONLY"])
    avx2_bmi2 = list(simd_groups["AVX2_BMI2"])
    avx512 = list(simd_groups["AVX512"])
    parquet_bmi2: list[str] = []
    for s in simd_deltas.get("parquet", []):
        if s.endswith("_bmi2.cc"):
            parquet_bmi2.append(s)
        elif s.endswith("_avx2.cc") and s not in avx2_only:
            avx2_only.append(s)

    sections = [
        LICENSE_HEADER.rstrip(),
        f"# Auto-generated by thirdparty/arrow-cmake/generate_sources.py for Apache Arrow {version}\n"
        "# (${_arrow_cpp_dir} = ${TP_ARROW_DIR}/cpp).\n"
        "# Do not edit manually; re-run generate_sources.py after bumping ARROW in vars.sh.",
    ]
    for up_name, var_name in lib_map:
        sections.append(fmt_block(var_name, base_libs[up_name], close_same_line=False))

    amd64_parts = [
        "if (ARCH_AMD64)",
        fmt_block("_arrow_avx2_only_srcs", avx2_only, close_same_line=True, indent="    "),
        "",
        fmt_block("_arrow_avx2_bmi2_srcs", avx2_bmi2, close_same_line=True, indent="    "),
    ]
    if parquet_bmi2:
        amd64_parts.extend(
            [
                "",
                fmt_block("_parquet_bmi2_src", parquet_bmi2, close_same_line=True, indent="    "),
            ]
        )
    amd64_parts.extend(
        [
            "",
            fmt_block("_arrow_avx512_srcs", avx512, close_same_line=True, indent="    "),
        ]
    )

    for up_name, var_name in lib_map:
        delta = simd_deltas.get(up_name, [])
        if not delta:
            continue
        items = [("${_parquet_bmi2_src}" if s in parquet_bmi2 and len(parquet_bmi2) == 1 else s) for s in delta]
        amd64_parts.extend(["", fmt_append(var_name, items, indent="    ")])

    amd64_parts.append(
        """
    set_source_files_properties(${_arrow_avx2_only_srcs} PROPERTIES
        COMPILE_OPTIONS "-march=haswell;-mavx2")
    set_source_files_properties(${_arrow_avx2_bmi2_srcs} PROPERTIES
        COMPILE_OPTIONS "-march=haswell;-mavx2;-mbmi2")"""
    )
    if parquet_bmi2:
        amd64_parts.append(
            """    set_source_files_properties("${_parquet_bmi2_src}" PROPERTIES
        COMPILE_OPTIONS "-march=haswell;-mavx2;-mbmi2"
        COMPILE_DEFINITIONS "ARROW_HAVE_BMI2")"""
        )
    amd64_parts.append(
        """    set_source_files_properties(${_arrow_avx512_srcs} PROPERTIES
        COMPILE_OPTIONS "-march=skylake-avx512;-mavx512f;-mavx512cd;-mavx512vl;-mavx512dq;-mavx512bw")
endif()"""
    )
    sections.append("\n".join(amd64_parts))
    return "\n\n".join(sections) + "\n"


def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    default_out = Path(__file__).resolve().parent / "sources.cmake"

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arrow-dir", type=Path, help="Path to unpacked arrow source dir")
    parser.add_argument("--output", type=Path, default=default_out, help="Output sources.cmake path")
    parser.add_argument("--check", action="store_true", help="Verify output matches checked-in file")
    args = parser.parse_args()

    arrow_dir = args.arrow_dir.resolve() if args.arrow_dir else detect_arrow_dir(repo_root)
    content = generate_sources_cmake(arrow_dir)

    if args.check:
        if not args.output.is_file() or args.output.read_text() != content:
            sys.stderr.write(
                f"{args.output} is out of date for {arrow_dir.name}; "
                "run: python3 thirdparty/arrow-cmake/generate_sources.py\n"
            )
            return 1
        print(f"{args.output} is up to date for {arrow_dir.name}.")
        return 0

    args.output.write_text(content)
    print(f"Generated {args.output} from {arrow_dir.name}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
