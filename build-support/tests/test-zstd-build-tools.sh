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

set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
fixture=$(mktemp -d)
trap 'rm -rf "${fixture}"' EXIT
real_python=$(command -v python3)
. "${ROOT}/build-support/python3.sh"
# Simulate an image with neither python3 nor a Python 3 `python` command.
(
    python3() { return 1; }
    python() { return 1; }
    function /usr/libexec/platform-python() { "${real_python}" "$@"; }
    doris_python3 -c 'import sys; assert sys.version_info >= (3, 6)'
    if DORIS_BUILD_PYTHON3=/missing/python doris_python3 -c pass 2>/dev/null; then
        echo "An invalid explicit Python selection must fail" >&2
        exit 1
    fi
    if doris_python3 -c 'raise SystemExit(7)'; then
        echo "Python command failures must propagate" >&2
        exit 1
    else
        test "$?" -eq 7
    fi
)
# Exercise the actual provenance writer, then replace an archive without its marker.
. "${ROOT}/thirdparty/zstd-provenance.sh"
mkdir -p "${fixture}/installed/lib64"
for archive in libzstd.a liblance_c.a libpaimon_c.a; do
    echo "new ${archive}" > "${fixture}/installed/lib64/${archive}"
    record_zstd_provenance "${fixture}/installed" "${archive}"
done
check_zstd_provenance "${fixture}/installed"
echo old > "${fixture}/installed/lib64/liblance_c.a"
if check_zstd_provenance "${fixture}/installed" 2>/dev/null; then
    echo "Replaced native archives must fail provenance checks" >&2
    exit 1
fi
# Drive a cold and warm Lance cache through the real builder; substitute only
# compilation/downloads. A warm cache must not reach the tool installer.
mkdir -p "${fixture}/bin" "${fixture}/source/java/lance-jni" "${fixture}/installed/lib64/pkgconfig"
tar czf "${fixture}/source.tar.gz" -C "${fixture}/source" .
cat > "${fixture}/installed/lib64/pkgconfig/libzstd.pc" <<'PC'
prefix=/old
Name: zstd
Description: fixture
Version: 1.6.0
Libs: -lzstd
PC
cat > "${fixture}/bin/cargo" <<'CARGO'
#!/bin/bash
set -e
while [[ "$1" != --target-dir ]]; do shift; done
mkdir -p "$2/x86_64-unknown-linux-gnu/release"
echo fixture > "$2/x86_64-unknown-linux-gnu/release/liblance_jni.so"
CARGO
chmod +x "${fixture}/bin/cargo"
export PATH="${fixture}/bin:${PATH}"
. "${ROOT}/docker/thirdparties/lance-jni-helpers.sh"
lance_native_download() { echo "${fixture}/source.tar.gz"; }
lance_jni_prepare_tools() { echo prepared >> "${fixture}/tools.log"; }
rustc() { echo 'rustc fixture'; }
patch() { cat >/dev/null; }
objdump() { echo GLIBC_2.17; }
cold=$(lance_jni_build_locked "${fixture}" Linux x86_64)
test -f "${cold}"
test "$(wc -l < "${fixture}/tools.log")" -eq 1
lance_jni_prepare_tools() { echo 'warm cache attempted tool setup' >&2; return 1; }
warm=$(lance_jni_build_locked "${fixture}" Linux x86_64)
test "${warm}" = "${cold}"
echo 'Python resolution, native provenance and Lance cache checks: PASS'
