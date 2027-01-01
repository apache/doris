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

"""Regenerate thirdparty/grpc-cmake/sources.cmake from unpacked gRPC CMakeLists.txt.

When upgrading GRPC in thirdparty/vars.sh:
  1. bash thirdparty/download-thirdparty.sh GRPC
  2. python3 thirdparty/grpc-cmake/generate_sources.py
  3. Commit the updated thirdparty/grpc-cmake/sources.cmake
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys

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

TARGETS = (
    "address_sorting",
    "gpr",
    "upb",
    "grpc",
    "grpc_unsecure",
    "grpc++",
    "grpc++_unsecure",
    "grpc++_reflection",
)


def detect_grpc_dir(repo_root: Path) -> Path:
    tp_dir = repo_root / "thirdparty"
    out = subprocess.check_output(
        ["bash", str(tp_dir / "cmake" / "print_vars.sh"), str(tp_dir)],
        text=True,
    )
    kv = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    grpc_source = kv.get("GRPC_SOURCE", "").strip()
    if not grpc_source:
        raise RuntimeError("Failed to read GRPC_SOURCE from thirdparty/vars.sh")
    tp_src_env = os.environ.get("DORIS_TP_SOURCE_DIR") or os.environ.get("TP_SOURCE_DIR")
    if tp_src_env:
        cand = Path(tp_src_env) / grpc_source
        if cand.is_dir():
            return cand.resolve()
    cand = tp_dir / "src" / grpc_source
    if cand.is_dir():
        return cand.resolve()
    raise FileNotFoundError(
        f"Unpacked gRPC directory '{grpc_source}' not found under {tp_dir / 'src'}. "
        "Run: bash thirdparty/download-thirdparty.sh GRPC"
    )


def format_cmake_list(var_name: str, items: list[str], prefix: str = "") -> str:
    if not items:
        return f"set({var_name})"
    lines = [f"set({var_name}"]
    for idx, item in enumerate(items):
        suffix = ")" if idx == len(items) - 1 else ""
        lines.append(f'    "{prefix}{item}"{suffix}')
    return "\n".join(lines)


def generate_sources_cmake(grpc_dir: Path) -> str:
    cm_path = grpc_dir / "CMakeLists.txt"
    cm_text = cm_path.read_text()

    libs: dict[str, list[str]] = {}
    for m in re.finditer(r"^add_library\(([^\s\)]+)([^\)]*)\)", cm_text, re.M):
        name = m.group(1)
        if name not in TARGETS:
            continue
        srcs: list[str] = []
        for raw in m.group(2).splitlines():
            s = raw.strip()
            if not s or s.startswith("#") or s in {"STATIC", "SHARED", "OBJECT"}:
                continue
            # Reflection proto .pb.cc/.grpc.pb.cc are generated at build time by tp_protobuf_generate.
            if s.startswith("${_gRPC_PROTO_GENS_DIR}/"):
                continue
            if s.startswith("$<TARGET_OBJECTS:"):
                continue
            srcs.append(s)
        libs[name] = srcs

    missing = [t for t in TARGETS if t not in libs]
    if missing:
        raise RuntimeError(f"Targets missing from {cm_path}: {missing}")

    grpc_unsec_set = set(libs["grpc_unsecure"])
    grpc_sec_set = set(libs["grpc"])
    core_common = [s for s in libs["grpc"] if s in grpc_unsec_set]
    secure_only = [s for s in libs["grpc"] if s not in grpc_unsec_set]
    unsecure_only = [s for s in libs["grpc_unsecure"] if s not in grpc_sec_set]

    cpp_unsec_set = set(libs["grpc++_unsecure"])
    cpp_sec_set = set(libs["grpc++"])
    cpp_common = [s for s in libs["grpc++"] if s in cpp_unsec_set]
    cpp_secure_only = [s for s in libs["grpc++"] if s not in cpp_unsec_set]
    cpp_unsecure_only = [s for s in libs["grpc++_unsecure"] if s not in cpp_sec_set]

    public_hdrs_set: set[str] = set()
    for m in re.finditer(r"foreach\(_hdr\s+(.*?)\)\s*string\(REPLACE", cm_text, re.S):
        for raw in m.group(1).splitlines():
            s = raw.strip()
            if not s.startswith("include/"):
                continue
            rel = s[len("include/") :]
            if "/test/" in rel:
                continue
            public_hdrs_set.add(rel)
    public_hdrs = sorted(public_hdrs_set)
    if not public_hdrs:
        raise RuntimeError(f"No public headers extracted from {cm_path}")

    sections = [
        LICENSE_HEADER.rstrip(),
        f"# Auto-generated by thirdparty/grpc-cmake/generate_sources.py from {grpc_dir.name}/CMakeLists.txt.\n"
        "# Shared core/C++ translation units are split into common lists so OBJECT\n"
        "# libraries compile them once for both secure and unsecure static archives.\n"
        "# Do not edit manually; re-run generate_sources.py after bumping GRPC in vars.sh.",
        format_cmake_list("_grpc_address_sorting_srcs", libs["address_sorting"], prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_gpr_srcs", libs["gpr"], prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_upb_srcs", libs["upb"], prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_core_common_srcs", core_common, prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_secure_only_srcs", secure_only, prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_unsecure_only_srcs", unsecure_only, prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_cpp_common_srcs", cpp_common, prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_cpp_secure_only_srcs", cpp_secure_only, prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_cpp_unsecure_only_srcs", cpp_unsecure_only, prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_cpp_reflection_srcs", libs["grpc++_reflection"], prefix="${_grpc_dir}/"),
        format_cmake_list("_grpc_public_hdrs", public_hdrs),
    ]
    return "\n\n".join(sections) + "\n"


def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    default_out = Path(__file__).resolve().parent / "sources.cmake"

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grpc-dir", type=Path, help="Path to unpacked grpc source dir")
    parser.add_argument("--output", type=Path, default=default_out, help="Output sources.cmake path")
    parser.add_argument("--check", action="store_true", help="Verify output matches checked-in file")
    args = parser.parse_args()

    grpc_dir = args.grpc_dir.resolve() if args.grpc_dir else detect_grpc_dir(repo_root)
    content = generate_sources_cmake(grpc_dir)

    if args.check:
        if not args.output.is_file() or args.output.read_text() != content:
            sys.stderr.write(
                f"{args.output} is out of date for {grpc_dir.name}; "
                "run: python3 thirdparty/grpc-cmake/generate_sources.py\n"
            )
            return 1
        print(f"{args.output} is up to date for {grpc_dir.name}.")
        return 0

    args.output.write_text(content)
    print(f"Generated {args.output} from {grpc_dir.name}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
