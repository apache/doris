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

"""Regenerate thirdparty/openssl-cmake/sources.cmake from unpacked OpenSSL 3.x sources.

When upgrading OPENSSL in thirdparty/vars.sh:
  1. bash thirdparty/download-thirdparty.sh OPENSSL
  2. python3 thirdparty/openssl-cmake/generate_sources.py
  3. Commit the updated thirdparty/openssl-cmake/sources.cmake
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

PLATFORMS: list[tuple[str, list[str]]] = [
    ("linux_x86_64", ["linux-x86_64"]),
    ("linux_aarch64", ["linux-aarch64"]),
    ("darwin_arm64", ["darwin64-arm64-cc"]),
    ("no_asm", ["linux-x86_64", "no-asm"]),
]

CONFIGURE_COMMON_ARGS: list[str] = [
    "--prefix=/usr/local",
    "--libdir=lib",
    "--with-rand-seed=devrandom",
    "no-shared",
    "no-module",
    "no-tests",
    "-fPIC",
]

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


def detect_openssl_dir(repo_root: Path) -> Path:
    tp_dir = repo_root / "thirdparty"
    out = subprocess.check_output(
        ["bash", str(tp_dir / "cmake" / "print_vars.sh"), str(tp_dir)],
        text=True,
    )
    kv = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    openssl_source = kv.get("OPENSSL_SOURCE", "").strip()
    if not openssl_source:
        raise RuntimeError("Failed to read OPENSSL_SOURCE from thirdparty/vars.sh")
    tp_src_env = os.environ.get("DORIS_TP_SOURCE_DIR") or os.environ.get("TP_SOURCE_DIR")
    if tp_src_env:
        cand = Path(tp_src_env) / openssl_source
        if cand.is_dir():
            return cand.resolve()
    cand = tp_dir / "src" / openssl_source
    if cand.is_dir():
        return cand.resolve()
    raise FileNotFoundError(
        f"Unpacked OpenSSL directory '{openssl_source}' not found under {tp_dir / 'src'}. "
        f"Run: bash thirdparty/download-thirdparty.sh OPENSSL"
    )


def parse_version_dat(openssl_dir: Path) -> str:
    vals: dict[str, str] = {}
    for line in (openssl_dir / "VERSION.dat").read_text().splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            vals[k.strip()] = v.strip().strip('"')
    ver = f"{vals['MAJOR']}.{vals['MINOR']}.{vals['PATCH']}"
    if vals.get("PRE_RELEASE_TAG"):
        ver += f"-{vals['PRE_RELEASE_TAG']}"
    return ver


def parse_makefile(mk_text: str, bdir: Path, real_src: Path) -> dict:
    joined = re.sub(r"\\\n\s*", " ", mk_text)
    lines = mk_text.splitlines()
    rules: dict[str, tuple[list[str], list[str]]] = {}
    i = 0
    while i < len(lines):
        m = re.match(r"^([^\s:#=]+):\s*(.*)$", lines[i])
        if m:
            tgt, deps = m.group(1), m.group(2)
            while deps.endswith("\\") and i + 1 < len(lines):
                i += 1
                deps = deps[:-1] + " " + lines[i].strip()
            cmds: list[str] = []
            while i + 1 < len(lines) and lines[i + 1].startswith("\t"):
                i += 1
                cmds.append(lines[i].strip())
            if cmds:
                rules[tgt] = (deps.split(), cmds)
        i += 1

    # Extract dofile.pl generated .h / .c template pairs (excluding bn_conf/dso_conf/buildinf/apps).
    dofile_pairs: list[str] = []
    for tgt, (deps, cmds) in sorted(rules.items()):
        if not tgt.endswith((".h", ".c")):
            continue
        if tgt.startswith(("apps/", "crypto/buildinf.h", "include/crypto/")):
            continue
        if "dofile.pl" not in cmds[0]:
            continue
        in_rels: list[str] = []
        for d in deps:
            if d.endswith(".in"):
                abs_d = (bdir / d).resolve()
                in_rels.append(abs_d.relative_to(real_src).as_posix())
        if len(in_rels) != 1:
            raise RuntimeError(f"Expected exactly 1 .in template for {tgt}, got {in_rels}")
        dofile_pairs.append(f"{tgt}:{in_rels[0]}")

    def resolve_archive(archive_name: str) -> tuple[set[str], set[str], list[str], set[str]]:
        objs: list[str] = []
        for ln in joined.splitlines():
            if ln.startswith(archive_name + ":"):
                objs = ln.split(":", 1)[1].split()
                break
        if not objs:
            raise RuntimeError(f"Archive {archive_name} not found in Makefile")

        c_srcs: set[str] = set()
        gen_c_srcs: set[str] = set()
        perlasm_pairs: list[str] = []
        defs: set[str] = set()
        seen_objs = len(objs)

        for o in objs:
            deps, cmds = rules[o]
            first_dep = os.path.normpath(os.path.join(bdir, deps[0]))
            real_dep = Path(first_dep).resolve() if os.path.exists(first_dep) else Path(first_dep)
            if str(real_dep).startswith(str(real_src) + os.sep):
                c_srcs.add(real_dep.relative_to(real_src).as_posix())
            else:
                rel_gen = Path(os.path.relpath(first_dep, bdir)).as_posix()
                if rel_gen.endswith((".s", ".S")):
                    _, acmds = rules[rel_gen]
                    pl_toks = [tok for tok in acmds[0].split() if tok.endswith(".pl")]
                    if len(pl_toks) != 1:
                        raise RuntimeError(f"Unexpected perlasm rule for {rel_gen}: {acmds[0]}")
                    pl_rel = (bdir / pl_toks[0]).resolve().relative_to(real_src).as_posix()
                    perlasm_pairs.append(f"{rel_gen}:{pl_rel}")
                else:
                    gen_c_srcs.add(rel_gen)

            for tok in cmds[0].split():
                if tok.startswith("-D"):
                    defs.add(tok[2:])

        if len(c_srcs) + len(gen_c_srcs) + len(perlasm_pairs) != seen_objs:
            raise RuntimeError(
                f"Duplicate source resolution in {archive_name}: "
                f"{len(c_srcs)} + {len(gen_c_srcs)} + {len(perlasm_pairs)} != {seen_objs}"
            )
        return c_srcs, gen_c_srcs, sorted(perlasm_pairs), defs

    return {
        "dofile_pairs": sorted(dofile_pairs),
        "crypto": resolve_archive("libcrypto.a"),
        "ssl": resolve_archive("libssl.a"),
    }


def format_cmake_list(var_name: str, items: list[str], prefix: str = "") -> str:
    lines = [f"set({var_name}"]
    for item in items:
        lines.append(f'    "{prefix}{item}"')
    lines.append(")")
    return "\n".join(lines)


def generate_sources_cmake(openssl_dir: Path) -> str:
    version = parse_version_dat(openssl_dir)
    parsed: dict[str, dict] = {}

    with tempfile.TemporaryDirectory(prefix="doris-openssl-gen-") as tmp:
        for name, target_args in PLATFORMS:
            bdir = Path(tmp) / name
            bdir.mkdir()
            subprocess.run(
                ["perl", str(openssl_dir / "Configure"), *CONFIGURE_COMMON_ARGS, *target_args],
                cwd=bdir,
                check=True,
                stdout=subprocess.DEVNULL,
            )
            parsed[name] = parse_makefile((bdir / "Makefile").read_text(), bdir, openssl_dir)

    dofile_pairs = parsed["linux_x86_64"]["dofile_pairs"]
    for name, data in parsed.items():
        if data["dofile_pairs"] != dofile_pairs:
            raise RuntimeError(f"dofile.pl template set differs on {name}")

    gen_c = sorted(parsed["linux_x86_64"]["crypto"][1])
    ssl_c = sorted(parsed["linux_x86_64"]["ssl"][0])
    for name, data in parsed.items():
        if sorted(data["crypto"][1]) != gen_c:
            raise RuntimeError(f"Generated crypto C sources differ on {name}")
        if sorted(data["ssl"][0]) != ssl_c or data["ssl"][1] or data["ssl"][2]:
            raise RuntimeError(f"libssl sources differ on {name}")

    c_x86 = parsed["linux_x86_64"]["crypto"][0]
    c_arm_linux = parsed["linux_aarch64"]["crypto"][0]
    c_arm_darwin = parsed["darwin_arm64"]["crypto"][0]
    c_no_asm = parsed["no_asm"]["crypto"][0]

    common_c = c_x86 & c_arm_linux & c_arm_darwin & c_no_asm
    # Linux-only C files present regardless of asm/arch (e.g. engines/e_afalg.c).
    linux_only_c = (c_x86 & c_arm_linux & c_no_asm) - c_arm_darwin

    x86_asm_c = sorted(c_x86 - common_c - linux_only_c)
    arm_linux_rem = c_arm_linux - common_c - linux_only_c
    arm_darwin_rem = c_arm_darwin - common_c
    arm_common_asm_c = sorted(arm_linux_rem & arm_darwin_rem)
    arm_linux_only_asm_c = sorted(arm_linux_rem - set(arm_common_asm_c))
    arm_darwin_only_asm_c = sorted(arm_darwin_rem - set(arm_common_asm_c))
    no_asm_c = sorted(c_no_asm - common_c - linux_only_c)

    # Verify exact reconstruction across all 4 platforms.
    assert common_c | linux_only_c | set(x86_asm_c) == c_x86
    assert common_c | linux_only_c | set(arm_common_asm_c) | set(arm_linux_only_asm_c) == c_arm_linux
    assert common_c | set(arm_common_asm_c) | set(arm_darwin_only_asm_c) == c_arm_darwin
    assert common_c | linux_only_c | set(no_asm_c) == c_no_asm

    if parsed["linux_aarch64"]["crypto"][2] != parsed["darwin_arm64"]["crypto"][2]:
        raise RuntimeError("arm64 perlasm lists differ between Linux and Darwin")
    if parsed["linux_aarch64"]["crypto"][3] != parsed["darwin_arm64"]["crypto"][3]:
        raise RuntimeError("arm64 asm defines differ between Linux and Darwin")

    x86_defs = sorted(parsed["linux_x86_64"]["crypto"][3] - {"STATIC_LEGACY"})
    arm_defs = sorted(parsed["linux_aarch64"]["crypto"][3] - {"STATIC_LEGACY"})
    ssl_x86_defs = sorted(parsed["linux_x86_64"]["ssl"][3])
    ssl_arm_defs = sorted(parsed["linux_aarch64"]["ssl"][3])

    sections = [
        LICENSE_HEADER.rstrip(),
        f"# Auto-generated by thirdparty/openssl-cmake/generate_sources.py for OpenSSL {version}.\n"
        f"# Configure flags: {' '.join(CONFIGURE_COMMON_ARGS)}\n"
        "# Do not edit manually; re-run generate_sources.py after bumping OPENSSL in vars.sh.",
        format_cmake_list("_openssl_dofile_templates", dofile_pairs),
        format_cmake_list("_openssl_gen_c_srcs", gen_c, prefix="${_openssl_gen_dir}/"),
        format_cmake_list("_openssl_ssl_srcs", ssl_c, prefix="${_openssl_dir}/"),
        format_cmake_list("_openssl_crypto_common_srcs", sorted(common_c), prefix="${_openssl_dir}/"),
        format_cmake_list("_openssl_crypto_linux_srcs", sorted(linux_only_c), prefix="${_openssl_dir}/"),
        format_cmake_list("_openssl_crypto_x86_64_asm_c_srcs", x86_asm_c, prefix="${_openssl_dir}/"),
        format_cmake_list("_openssl_crypto_arm64_asm_c_srcs", arm_common_asm_c, prefix="${_openssl_dir}/"),
        format_cmake_list("_openssl_crypto_arm64_linux_asm_c_srcs", arm_linux_only_asm_c, prefix="${_openssl_dir}/"),
        format_cmake_list("_openssl_crypto_arm64_darwin_asm_c_srcs", arm_darwin_only_asm_c, prefix="${_openssl_dir}/"),
        format_cmake_list("_openssl_crypto_no_asm_c_srcs", no_asm_c, prefix="${_openssl_dir}/"),
        format_cmake_list("_openssl_x86_64_perlasm", parsed["linux_x86_64"]["crypto"][2]),
        format_cmake_list("_openssl_arm64_perlasm", parsed["linux_aarch64"]["crypto"][2]),
        format_cmake_list("_openssl_x86_64_asm_defs", x86_defs),
        format_cmake_list("_openssl_arm64_asm_defs", arm_defs),
        format_cmake_list("_openssl_ssl_x86_64_asm_defs", ssl_x86_defs),
        format_cmake_list("_openssl_ssl_arm64_asm_defs", ssl_arm_defs),
    ]
    return "\n\n".join(sections) + "\n"


def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    default_out = Path(__file__).resolve().parent / "sources.cmake"

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--openssl-dir", type=Path, help="Path to unpacked openssl-3.x source dir")
    parser.add_argument("--output", type=Path, default=default_out, help="Output sources.cmake path")
    parser.add_argument("--check", action="store_true", help="Verify output matches checked-in file")
    args = parser.parse_args()

    openssl_dir = args.openssl_dir.resolve() if args.openssl_dir else detect_openssl_dir(repo_root)
    content = generate_sources_cmake(openssl_dir)

    if args.check:
        if not args.output.is_file() or args.output.read_text() != content:
            sys.stderr.write(
                f"{args.output} is out of date for {openssl_dir.name}; "
                "run: python3 thirdparty/openssl-cmake/generate_sources.py\n"
            )
            return 1
        print(f"{args.output} is up to date for {openssl_dir.name}.")
        return 0

    args.output.write_text(content)
    print(f"Generated {args.output} from {openssl_dir.name}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
