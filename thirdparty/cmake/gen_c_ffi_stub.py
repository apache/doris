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

"""Generate a C stub translation unit for a Rust C-FFI header (lance.h, paimon.h).

Used when BUILD_RUST_READERS=OFF (MSAN/TSAN): Cargo cannot emit MSan/TSan-
instrumented staticlibs compatible with Doris's instrumented libc++, so BE
advertises supports_paimon_rust_reader=false / supports_lance_approx_mode=false
to FE while still compiling and linking all Doris C++ translation units against
instrumented, type-checked C stubs that return clean error sentinels if called.
"""

import argparse
import pathlib
import re
import sys
from typing import List, Set, Tuple


def strip_comments_and_pp(src: str) -> str:
    src = re.sub(r"/\*.*?\*/", " ", src, flags=re.S)
    src = re.sub(r"//[^\n]*", " ", src)
    # Remove preprocessor lines (including backslash-continued lines).
    src = re.sub(r"\\\n", " ", src)
    src = re.sub(r"^\s*#[^\n]*", " ", src, flags=re.M)
    return src


def find_result_structs_with_error(clean_src: str) -> Set[str]:
    has_err = set()  # type: Set[str]
    for m in re.finditer(r"\bstruct\s+(\w+)\s*\{([^{}]*)\}", clean_src):
        name, body = m.group(1), m.group(2)
        if re.search(r"\*\s*error\s*;", body):
            has_err.add(name)
    return has_err


def extract_prototypes(clean_src: str, prefix: str) -> List[Tuple[str, str, str]]:
    # Strip extern "C" wrappers while keeping inner declarations.
    txt = re.sub(r'extern\s+"C"\s*\{', " ", clean_src)
    # Collapse brace blocks (struct/enum/inline bodies) iteratively.
    prev = None
    while prev != txt:
        prev = txt
        txt = re.sub(r"\{[^{}]*\}", "{}", txt)
    # Any leftover unmatched '}' from extern "C"
    txt = txt.replace("{}", "{ }")

    protos = []  # type: List[Tuple[str, str, str]]
    fn_re = re.compile(
        rf"^(?P<ret>.+?)\b(?P<name>{re.escape(prefix)}_[A-Za-z0-9_]+)\s*\((?P<args>.*)\)\s*$",
        re.S,
    )
    for stmt in txt.split(";"):
        stmt = stmt.replace("{ }", "").replace("}", "").strip()
        if not stmt or stmt.startswith("typedef") or "(" not in stmt:
            continue
        m = fn_re.match(stmt)
        if not m:
            continue
        ret = " ".join(m.group("ret").split())
        name = m.group("name").strip()
        args = " ".join(m.group("args").split())
        protos.append((ret, name, args))
    return protos


def split_top_level_commas(args: str) -> List[str]:
    parts = []  # type: List[str]
    depth = 0
    cur = []  # type: List[str]
    for ch in args:
        if ch == "(":
            depth += 1
            cur.append(ch)
        elif ch == ")":
            depth -= 1
            cur.append(ch)
        elif ch == "," and depth == 0:
            parts.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
    tail = "".join(cur).strip()
    if tail:
        parts.append(tail)
    return parts


_C_TYPE_WORDS = {
    "const", "volatile", "restrict", "struct", "enum", "union",
    "unsigned", "signed", "short", "long", "int", "char", "void",
    "float", "double", "bool", "_Bool",
    "int8_t", "int16_t", "int32_t", "int64_t",
    "uint8_t", "uint16_t", "uint32_t", "uint64_t",
    "size_t", "ssize_t", "uintptr_t", "intptr_t", "ptrdiff_t",
}


def normalize_params(args: str) -> Tuple[str, List[str]]:
    if not args or args == "void":
        return "void", []
    raw_params = split_top_level_commas(args)
    norm_params = []  # type: List[str]
    param_names = []  # type: List[str]
    for idx, p in enumerate(raw_params):
        if p == "...":
            norm_params.append(p)
            continue
        # Function pointer parameter: e.g. void (*cb)(void*)
        fp_m = re.search(r"\(\s*\*\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)", p)
        if fp_m:
            norm_params.append(p)
            param_names.append(fp_m.group(1))
            continue
        # Array suffix: e.g. const uint8_t uuid[16]
        arr_m = re.match(r"^(.*?\b([A-Za-z_][A-Za-z0-9_]*))\s*(\[[^\]]*\])\s*$", p)
        if arr_m and arr_m.group(2) not in _C_TYPE_WORDS:
            norm_params.append(p)
            param_names.append(arr_m.group(2))
            continue
        tokens = re.findall(r"[A-Za-z_][A-Za-z0-9_]*", p)
        # Check if last token is an identifier rather than a type name:
        # if p ends with '*', there is definitely no parameter name.
        if not p.rstrip().endswith("*") and len(tokens) >= 2 and tokens[-1] not in _C_TYPE_WORDS:
            # Make sure it's not `const SomeTypedef` without a param name.
            non_qual = [t for t in tokens if t not in {"const", "volatile", "struct", "enum", "union"}]
            if len(non_qual) >= 2:
                norm_params.append(p)
                param_names.append(tokens[-1])
                continue
        syn = f"_arg{idx}"
        norm_params.append(f"{p} {syn}")
        param_names.append(syn)
    return ", ".join(norm_params), param_names


def generate_stub(header_path: pathlib.Path, include_spec: str, prefix: str) -> str:
    raw = header_path.read_text(encoding="utf-8")
    clean = strip_comments_and_pp(raw)
    err_structs = find_result_structs_with_error(clean)
    protos = extract_prototypes(clean, prefix)
    if not protos:
        raise RuntimeError(f"No {prefix}_* prototypes found in {header_path}")

    lines = [
        "/* Auto-generated C FFI stub for sanitizer builds with BUILD_RUST_READERS=OFF. */",
        "#include <stddef.h>",
        "#include <stdint.h>",
        "#include <stdlib.h>",
        "#include <string.h>",
        f"#include <{include_spec}>",
        "",
    ]

    if prefix == "paimon":
        lines += [
            'static const char _paimon_stub_msg[] = "Paimon Rust FFI is disabled in this sanitizer build";',
            "static struct paimon_error* _paimon_make_stub_error(void) {",
            "    struct paimon_error* e = (struct paimon_error*)calloc(1, sizeof(struct paimon_error));",
            "    if (e != NULL) {",
            "        e->code = 7;",
            "        e->message.data = (uint8_t*)_paimon_stub_msg;",
            "        e->message.len = sizeof(_paimon_stub_msg) - 1;",
            "    }",
            "    return e;",
            "}",
            "",
        ]

    for ret, name, args in protos:
        norm_args, pnames = normalize_params(args)
        lines.append(f"{ret} {name}({norm_args}) {{")
        for pn in pnames:
            lines.append(f"    (void){pn};")

        ret_nospace = ret.replace(" ", "")
        if prefix == "lance" and name == "lance_last_error_code":
            lines.append("    return LANCE_ERR_NOT_SUPPORTED;")
        elif prefix == "lance" and name == "lance_last_error_message":
            lines.append('    return "Lance Rust FFI is disabled in this sanitizer build";')
        elif prefix == "paimon" and name == "paimon_error_free" and pnames:
            lines.append(f"    free({pnames[0]});")
        elif ret == "void":
            pass
        elif prefix == "paimon" and ret_nospace in ("structpaimon_error*", "paimon_error*"):
            lines.append("    return _paimon_make_stub_error();")
        elif ret.endswith("*"):
            lines.append("    return NULL;")
        elif prefix == "lance" and ret in ("int", "int32_t", "int64_t", "ssize_t"):
            lines.append("    return -1;")
        elif ret.startswith("struct ") or not ret_nospace.isidentifier() or ret.startswith("paimon_"):
            struct_name = (ret[len("struct "):] if ret.startswith("struct ") else ret).strip()
            lines.append(f"    {ret} _r;")
            lines.append("    memset(&_r, 0, sizeof(_r));")
            if prefix == "paimon" and struct_name in err_structs:
                lines.append("    _r.error = _paimon_make_stub_error();")
            lines.append("    return _r;")
        else:
            lines.append(f"    return ({ret})0;")
        lines.append("}")
        lines.append("")

    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--header", required=True, type=pathlib.Path)
    ap.add_argument("--include", required=True)
    ap.add_argument("--prefix", required=True, choices=["lance", "paimon"])
    ap.add_argument("--output", required=True, type=pathlib.Path)
    ns = ap.parse_args()

    content = generate_stub(ns.header, ns.include, ns.prefix)
    ns.output.parent.mkdir(parents=True, exist_ok=True)
    if not ns.output.exists() or ns.output.read_text(encoding="utf-8") != content:
        ns.output.write_text(content, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
