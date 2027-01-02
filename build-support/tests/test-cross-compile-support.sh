#!/usr/bin/env bash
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
#
# Self-tests for cross-compilation support:
#   1. cloud/cmake/extract_macos_pkg.py extracts valid XAR + gzipped CPIO .pkg
#      archives (files, symlinks, subpkg filtering) and rejects path traversal.
#   2. cmake/toolchains/{linux-aarch64,darwin-arm64}.cmake fail fast with clear
#      diagnostics when required sysroot paths are missing.
#   3. build.sh --target rejects unsupported target names cleanly.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

# 1. Test cloud/cmake/extract_macos_pkg.py (valid extraction + path traversal guard)
python3 - "${REPO_ROOT}/cloud/cmake/extract_macos_pkg.py" "${TMP_DIR}" <<'PYEOF'
import gzip
import importlib.util
import io
import os
import struct
import sys
import zlib

script_path, tmp_dir = sys.argv[1], sys.argv[2]
spec = importlib.util.spec_from_file_location("extract_macos_pkg", script_path)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def odc_entry(name: str, mode: int, content: bytes = b"") -> bytes:
    name_b = name.encode("utf-8") + b"\x00"
    hdr = (
        f"070707"
        f"{0:06o}{0:06o}{mode:06o}{0:06o}{0:06o}{1:06o}{0:06o}{0:011o}"
        f"{len(name_b):06o}{len(content):011o}"
    ).encode("ascii")
    assert len(hdr) == 76
    return hdr + name_b + content


def build_xar_pkg(pkg_file: str, entries: list[bytes]) -> None:
    cpio_raw = b"".join(entries) + odc_entry("TRAILER!!!", 0)
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        gz.write(cpio_raw)
    payload_gz = buf.getvalue()

    ignored_buf = io.BytesIO()
    with gzip.GzipFile(fileobj=ignored_buf, mode="wb") as gz:
        gz.write(odc_entry("usr/local/bin/fdbserver", 0o100755, b"SERVER") + odc_entry("TRAILER!!!", 0))
    server_gz = ignored_buf.getvalue()

    toc_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<xar>
  <toc>
    <file id="1">
      <name>FoundationDB-clients.pkg</name>
      <type>directory</type>
      <file id="2">
        <name>Payload</name>
        <type>file</type>
        <data>
          <offset>0</offset>
          <length>{len(payload_gz)}</length>
        </data>
      </file>
    </file>
    <file id="3">
      <name>FoundationDB-server.pkg</name>
      <type>directory</type>
      <file id="4">
        <name>Payload</name>
        <type>file</type>
        <data>
          <offset>{len(payload_gz)}</offset>
          <length>{len(server_gz)}</length>
        </data>
      </file>
    </file>
  </toc>
</xar>""".encode("utf-8")
    toc_comp = zlib.compress(toc_xml)
    hdr = struct.pack(">4sHHQQI", b"xar!", 28, 1, len(toc_comp), len(toc_xml), 0)
    with open(pkg_file, "wb") as fp:
        fp.write(hdr)
        fp.write(toc_comp)
        fp.write(payload_gz)
        fp.write(server_gz)


good_pkg = os.path.join(tmp_dir, "good.pkg")
build_xar_pkg(
    good_pkg,
    [
        odc_entry("usr/local/include/foundationdb", 0o040755),
        odc_entry("usr/local/include/foundationdb/fdb_c.h", 0o100644, b"#define FDB_OK 0\n"),
        odc_entry("usr/local/lib/libfdb_c.dylib", 0o100755, b"\xcf\xfa\xed\xfeMACH"),
        odc_entry("usr/local/lib/libfdb_c_link.dylib", 0o120777, b"libfdb_c.dylib"),
    ],
)
out_good = os.path.join(tmp_dir, "out_good")
mod.extract_pkg(good_pkg, out_good)

hdr_file = os.path.join(out_good, "FoundationDB-clients.pkg/Payload/usr/local/include/foundationdb/fdb_c.h")
lib_file = os.path.join(out_good, "FoundationDB-clients.pkg/Payload/usr/local/lib/libfdb_c.dylib")
sym_file = os.path.join(out_good, "FoundationDB-clients.pkg/Payload/usr/local/lib/libfdb_c_link.dylib")
srv_file = os.path.join(out_good, "FoundationDB-server.pkg/Payload/usr/local/bin/fdbserver")
assert open(hdr_file, "rb").read() == b"#define FDB_OK 0\n"
assert open(lib_file, "rb").read() == b"\xcf\xfa\xed\xfeMACH"
assert os.path.islink(sym_file) and os.readlink(sym_file) == "libfdb_c.dylib"
assert not os.path.exists(srv_file), "Filtered subpkg should not extract FoundationDB-server.pkg"

evil_pkg = os.path.join(tmp_dir, "evil.pkg")
build_xar_pkg(evil_pkg, [odc_entry("../../escaped_file", 0o100644, b"bad")])
out_evil = os.path.join(tmp_dir, "out_evil")
try:
    mod.extract_pkg(evil_pkg, out_evil)
except ValueError as exc:
    assert "outside destination" in str(exc)
else:
    raise AssertionError("Expected path traversal ValueError")
PYEOF

# 2. Test toolchain sysroot validation messages
for tc_pair in \
    "linux-aarch64.cmake:DORIS_LINUX_AARCH64_SYSROOT" \
    "darwin-arm64.cmake:DORIS_MACOS_SDK_PATH"; do
    tc_file="${tc_pair%%:*}"
    tc_var="${tc_pair##*:}"
    if err_out="$(env -u "${tc_var}" cmake -P "${REPO_ROOT}/cmake/toolchains/${tc_file}" 2>&1)"; then
        echo "FAIL: ${tc_file} succeeded without ${tc_var}" >&2
        exit 1
    fi
    if ! grep -q "${tc_var}" <<<"${err_out}"; then
        echo "FAIL: ${tc_file} error did not mention ${tc_var}: ${err_out}" >&2
        exit 1
    fi
done

# 3. Test build.sh --target rejects unknown targets cleanly
if bad_out="$(DO_NOT_CHECK_JAVA_ENV=1 bash "${REPO_ROOT}/build.sh" --be --target bogus-arch-999 2>&1)"; then
    echo "FAIL: build.sh accepted invalid --target bogus-arch-999" >&2
    exit 1
fi
if ! grep -q "Unsupported --target 'bogus-arch-999'" <<<"${bad_out}"; then
    echo "FAIL: build.sh did not report unsupported --target: ${bad_out}" >&2
    exit 1
fi

echo "PASS: XAR/CPIO .pkg extractor, path-traversal guard, toolchain sysroot gates, and build.sh --target validation"
