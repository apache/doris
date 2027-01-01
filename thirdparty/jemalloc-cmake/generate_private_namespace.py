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

"""Regenerate or verify thirdparty/jemalloc-cmake/private_namespace.h.

Compiles Doris's jemalloc target with -DJEMALLOC_NO_PRIVATE_NAMESPACE in an
isolated temporary build directory, inspects all defined global symbols via nm
(matching upstream jemalloc's private_symbols.sh), and emits JEMALLOC_N(...)
renames for every non-public internal symbol.

To keep one unified header valid across Linux and macOS when run on a single
host OS, existing symbols from private_namespace.h that still appear as C
identifiers in the unpacked jemalloc source tree (for example macOS's
zone_register or Linux's background-thread globals) are retained automatically,
while symbols removed upstream are pruned.

When upgrading JEMALLOC_DORIS in thirdparty/vars.sh:
  1. bash thirdparty/download-thirdparty.sh JEMALLOC_DORIS
  2. python3 thirdparty/jemalloc-cmake/generate_private_namespace.py
  3. Commit the updated thirdparty/jemalloc-cmake/private_namespace.h
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile

LICENSE_AND_COMMENT = """\
/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Auto-generated internal symbol namespace table for jemalloc (Doris build) by
 * thirdparty/jemalloc-cmake/generate_private_namespace.py. Prefixing every
 * internal global symbol via JEMALLOC_N(...) prevents static-archive symbol
 * collisions (such as log/stats_print) without upstream's two-pass .sym.o +
 * nm/awk pipeline, which breaks on module-init symbols injected by sanitizers.
 */
"""

# Public Doris jemalloc API symbols defined via _jemalloc_rename_h in CMakeLists.txt
# (prefix "je" without underscore, plus jesmallocx_<gid>).
PUBLIC_EXPORT_PREFIXES = (
    "jealigned_alloc",
    "jecalloc",
    "jedallocx",
    "jefree",
    "jemallctl",
    "jemalloc",
    "jememalign",
    "jenallocx",
    "jeposix_memalign",
    "jepvalloc",
    "jerallocx",
    "jerealloc",
    "jesallocx",
    "jesdallocx",
    "jesmallocx_",
    "jevalloc",
    "jexallocx",
)


def detect_jemalloc_dir(repo_root: Path) -> Path:
    tp_dir = repo_root / "thirdparty"
    out = subprocess.check_output(
        ["bash", str(tp_dir / "cmake" / "print_vars.sh"), str(tp_dir)],
        text=True,
    )
    kv = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    je_source = kv.get("JEMALLOC_DORIS_SOURCE", "").strip()
    if not je_source:
        raise RuntimeError("Failed to read JEMALLOC_DORIS_SOURCE from thirdparty/vars.sh")
    tp_src_env = os.environ.get("DORIS_TP_SOURCE_DIR") or os.environ.get("TP_SOURCE_DIR")
    if tp_src_env:
        cand = Path(tp_src_env) / je_source
        if cand.is_dir():
            return cand.resolve()
    cand = tp_dir / "src" / je_source
    if cand.is_dir():
        return cand.resolve()
    raise FileNotFoundError(
        f"Unpacked jemalloc directory '{je_source}' not found under {tp_dir / 'src'}. "
        "Run: bash thirdparty/download-thirdparty.sh JEMALLOC_DORIS"
    )


def is_public_or_compiler_symbol(sym: str) -> bool:
    if sym.startswith((".", "__")):
        return True
    if sym.startswith(PUBLIC_EXPORT_PREFIXES):
        return True
    return False


def collect_source_identifiers(jemalloc_dir: Path) -> set[str]:
    ident_re = re.compile(r"\b[A-Za-z_][A-Za-z0-9_]*\b")
    idents: set[str] = set()
    for sub in ("src", "include"):
        for path in (jemalloc_dir / sub).rglob("*"):
            if path.is_file() and path.suffix in {".c", ".h", ".in"}:
                idents.update(ident_re.findall(path.read_text(errors="ignore")))
    # Account for ph_gen / rb_gen macro token pasting (a_prefix##_any, etc.).
    pasted = {
        f"{p}_{s}"
        for p in idents
        for s in (
            "any",
            "empty",
            "first",
            "last",
            "next",
            "prev",
            "new",
            "insert",
            "remove",
            "remove_any",
            "remove_first",
            "enumerate_prepare",
            "enumerate_next",
        )
    }
    return idents | pasted


def parse_existing_symbols(header_path: Path) -> set[str]:
    if not header_path.is_file():
        return set()
    return set(re.findall(r"^#define\s+([A-Za-z_][A-Za-z0-9_]*)\s+JEMALLOC_N\(\1\)$", header_path.read_text(), re.M))


def extract_host_private_symbols(repo_root: Path, jobs: int) -> set[str]:
    is_darwin = platform.system() == "Darwin"
    tp_only = "jemalloc" if is_darwin else "libunwind;jemalloc"
    with tempfile.TemporaryDirectory(prefix="doris-jemalloc-ns-") as tmp:
        bld = Path(tmp) / "build"
        subprocess.run(
            [
                "cmake",
                "-S",
                str(repo_root / "thirdparty"),
                "-B",
                str(bld),
                "-G",
                "Ninja",
                "-DCMAKE_BUILD_TYPE=RELEASE",
                f"-DTP_ONLY={tp_only}",
                "-DTP_JEMALLOC_NO_PRIVATE_NAMESPACE=ON",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        subprocess.run(
            ["ninja", "-C", str(bld), "-j", str(jobs), "jemalloc"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        objs = sorted((bld / "jemalloc-cmake" / "CMakeFiles" / "jemalloc.dir").rglob("*.o"))
        if not objs:
            raise RuntimeError("No jemalloc object files produced during symbol extraction")

        nm_out = subprocess.check_output(["nm", "-a", *[str(o) for o in objs]], text=True)
        syms: set[str] = set()
        for line in nm_out.splitlines():
            parts = line.split()
            if len(parts) != 3:
                continue
            _, stype, raw_name = parts
            if stype not in set("ABCDGRSTVW"):
                continue
            name = raw_name[1:] if (is_darwin and raw_name.startswith("_")) else raw_name
            if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
                continue
            if is_public_or_compiler_symbol(name):
                continue
            syms.add(name)
        return syms


def render_header(symbols: set[str]) -> str:
    body = "\n".join(f"#define {s} JEMALLOC_N({s})" for s in sorted(symbols))
    return f"{LICENSE_AND_COMMENT}{body}\n"


def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    default_out = Path(__file__).resolve().parent / "private_namespace.h"

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jemalloc-dir", type=Path, help="Path to unpacked jemalloc-5.x source dir")
    parser.add_argument("--output", type=Path, default=default_out, help="Output private_namespace.h path")
    parser.add_argument("-j", "--jobs", type=int, default=4, help="Parallel compile jobs (default: 4)")
    parser.add_argument("--check", action="store_true", help="Verify all host internal symbols are covered")
    args = parser.parse_args()

    jemalloc_dir = args.jemalloc_dir.resolve() if args.jemalloc_dir else detect_jemalloc_dir(repo_root)
    host_syms = extract_host_private_symbols(repo_root, args.jobs)
    src_idents = collect_source_identifiers(jemalloc_dir)
    existing_syms = parse_existing_symbols(args.output)
    retained_other_os = existing_syms & src_idents
    merged_syms = host_syms | retained_other_os

    if args.check:
        missing = sorted(host_syms - existing_syms)
        stale = sorted(existing_syms - src_idents)
        if missing or stale:
            if missing:
                sys.stderr.write(f"Missing {len(missing)} internal symbols in {args.output}: {missing[:10]}\n")
            if stale:
                sys.stderr.write(f"Stale {len(stale)} symbols in {args.output}: {stale[:10]}\n")
            sys.stderr.write("Run: python3 thirdparty/jemalloc-cmake/generate_private_namespace.py\n")
            return 1
        print(
            f"{args.output} covers all {len(host_syms)} host internal symbols "
            f"({len(existing_syms)} total cross-OS symbols) for {jemalloc_dir.name}."
        )
        return 0

    args.output.write_text(render_header(merged_syms))
    print(f"Generated {args.output} ({len(merged_syms)} symbols) from {jemalloc_dir.name}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
