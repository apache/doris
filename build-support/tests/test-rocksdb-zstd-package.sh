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
. "${ROOT}/docker/thirdparties/rocksdb-jni-helpers.sh"
# The public wrapper crosses a Python/Bash process boundary. A shell-only job
# limit must reach that child, which drives both Make commands.
(
    export -n PARALLEL
    PARALLEL=1
    function /usr/libexec/platform-python() { python3 "$@"; }
    wrapper="${fixture}/wrapper.sh"
    {
        declare -f rocksdb_jni_build
        declare -f rocksdb_jni_build_with_lock
        declare -f doris_python3
        # Expand the argument in the child, not when generating its script.
        # shellcheck disable=SC2016
        echo 'rocksdb_jni_build_locked() { test "$4" = 1; }'
    } >"${wrapper}"
    # shellcheck source=/dev/null
    . "${wrapper}"
    rocksdb_jni_build "${fixture}" Linux x86_64
)
# LDB embeds its installation path. The helper must install directly at the
# final path, and a completed tool cache must not run the installer again.
(
    mkdir -p "${fixture}/tools"
    mock_installer="${fixture}/installer.sh"
    cat >"${mock_installer}" <<'INSTALLER'
#!/bin/bash
set -e
test ! -e "$1"
mkdir -p "$1/bin"
printf '%s\n' "$1" >"$1/install-prefix"
touch "$1/bin/clang" "$1/bin/clang++"
INSTALLER
    lance_native_download() { echo "${mock_installer}"; }
    rocksdb_jni_prepare_linux_toolchain "${fixture}/tools" x86_64
    expected="${fixture}/tools/ldb-0.25-x86_64"
    test "${CXX}" = "${expected}/bin/clang++"
    test "$(cat "${expected}/install-prefix")" = "${expected}"
    test -f "${expected}/.complete"
    test "$(cat "${expected}/.complete")" = "${expected}"
    cp "${mock_installer}" "${mock_installer}.good"
    echo 'exit 1' >"${mock_installer}"
    rocksdb_jni_prepare_linux_toolchain "${fixture}/tools" x86_64
    ln -s "${fixture}/tools" "${fixture}/tools-link"
    rocksdb_jni_prepare_linux_toolchain "${fixture}/tools-link" x86_64
    test "${CXX}" = "${expected}/bin/clang++"
    cp "${mock_installer}.good" "${mock_installer}"
    cp -R "${fixture}/tools" "${fixture}/moved-tools"
    rm -rf "${fixture}/tools"
    rocksdb_jni_prepare_linux_toolchain "${fixture}/moved-tools" x86_64
    expected="${fixture}/moved-tools/ldb-0.25-x86_64"
    test "$(cat "${expected}/install-prefix")" = "${expected}"
    test "$(cat "${expected}/.complete")" = "${expected}"
    : >"${expected}/.complete"
    rocksdb_jni_prepare_linux_toolchain "${fixture}/moved-tools" x86_64
    test "$(cat "${expected}/.complete")" = "${expected}"
    : >"${expected}/.complete"
    echo 'exit 1' >"${mock_installer}"
    if rocksdb_jni_prepare_linux_toolchain "${fixture}/moved-tools" x86_64; then
        echo 'An installer failure must not pass' >&2
        exit 1
    fi
    test ! -e "${expected}/.complete"
)
# Exercise the real cache state machine. Substitute downloads, compilation and
# native loading; keep the archive fingerprint and completion checks real.
(
    native="${fixture}/native"
    mkdir -p "${native}/installed/lib64" "${native}/source/java/target" "${native}/cache"
    for compression in z bz2 snappy lz4 zstd; do
        echo fixture >"${native}/installed/lib64/lib${compression}.a"
    done
    tar czf "${native}/source.tar.gz" -C "${native}/source" .
    lance_native_download() { echo "${native}/source.tar.gz"; }
    patch() { cat >/dev/null; }
    rocksdb_jni_prepare_linux_toolchain() { echo "pinned ${2}" >>"${native}/toolchain.log"; }
    make() {
        echo build >>"${native}/build.log"
        echo native-fixture >java/target/librocksdbjni-linux64.so
    }
    objdump() { echo GLIBC_2.17; }
    doris_python3() { cat >/dev/null; }
    # The fixture selects its own JDK path; the sourced helper only changes its child shell.
    # shellcheck disable=SC2031
    export JAVA_HOME="${native}/jdk"
    cold=$(
        set -e
        rocksdb_jni_build_locked "${native}" Linux x86_64 8 "${native}/cache"
    )
    test -s "${cold}"
    test "$(wc -l <"${native}/build.log")" -eq 2
    warm=$(
        set -e
        rocksdb_jni_build_locked "${native}" Linux x86_64 8 "${native}/cache"
    )
    test "${warm}" = "${cold}"
    test "$(wc -l <"${native}/toolchain.log")" -eq 1
    test "$(wc -l <"${native}/build.log")" -eq 2

    marker="$(dirname "${cold}")/complete"
    builds=2
    for corrupt in empty truncated mismatch missing-library; do
        # The loop above defines all cases.
        # shellcheck disable=SC2249
        case "${corrupt}" in
        empty) : >"${marker}" ;;
        truncated) printf 'partial checksum' >"${marker}" ;;
        mismatch) echo corrupt >"${cold}" ;;
        missing-library) rm "${cold}" ;;
        esac
        recovered=$(
            set -e
            rocksdb_jni_build_locked "${native}" Linux x86_64 8 "${native}/cache"
        )
        test "${recovered}" = "${cold}"
        builds=$((builds + 2))
        test "$(wc -l <"${native}/build.log")" -eq "${builds}"
        (cd "$(dirname "${cold}")" && sha256sum --check --status complete)
    done

    # Interrupt completion hashing after it has written bytes. No ready marker
    # may be visible until the hash is complete; the next invocation must recover.
    rm "${marker}"
    sha256sum() {
        if [[ "$#" -eq 1 && "$1" == librocksdbjni-linux64.so ]]; then
            printf 'partial checksum'
            return 9
        fi
        command sha256sum "$@"
    }
    set +e
    (
        set -e
        rocksdb_jni_build_locked "${native}" Linux x86_64 8 "${native}/cache"
    ) >"${native}/interrupted.log" 2>&1
    status=$?
    set -e
    test "${status}" -ne 0
    test ! -e "${marker}"
    unset -f sha256sum
    recovered=$(
        set -e
        rocksdb_jni_build_locked "${native}" Linux x86_64 8 "${native}/cache"
    )
    test "${recovered}" = "${cold}"
    (cd "$(dirname "${cold}")" && sha256sum --check --status complete)
)
printf 'new RocksDB JNI with zstd 1.6.0' >"${fixture}/replacement"
rocksdb_jni_build() { echo "${fixture}/replacement"; }
make_jars() {
    python3 - "${fixture}" <<'PYTHON'
from pathlib import Path
import sys
import zipfile
for name in ('fluss-client.jar', 'fluss-server.jar'):
    with zipfile.ZipFile(Path(sys.argv[1]) / name, 'w') as jar:
        jar.writestr('org/rocksdb/RocksDB.class', b'unchanged')
        jar.writestr('librocksdbjni-linux64.so', b'old')
        jar.writestr('librocksdbjni-osx.jnilib', b'old')
PYTHON
}
for target in Linux/x86_64 Linux/aarch64 Darwin/x86_64 Darwin/arm64; do
    make_jars
    rocksdb_jni_replace "${fixture}" "${fixture}" "${target%/*}" "${target#*/}"
    entry=$(rocksdb_jni_entry "${target%/*}" "${target#*/}")
    python3 - "${fixture}" "${entry}" <<'PYTHON'
from pathlib import Path
import sys
import zipfile
for path in Path(sys.argv[1]).glob('*.jar'):
    with zipfile.ZipFile(path) as jar:
        assert jar.read('org/rocksdb/RocksDB.class') == b'unchanged'
        assert [n for n in jar.namelist() if n.startswith('librocksdbjni')] == [sys.argv[2]]
        assert jar.read(sys.argv[2]) == b'new RocksDB JNI with zstd 1.6.0'
PYTHON
done
make_jars
before=$(command sha256sum "${fixture}/fluss-client.jar" "${fixture}/fluss-server.jar")
zip() { return 1; }
if rocksdb_jni_replace "${fixture}" "${fixture}" Linux x86_64; then
    echo 'Failed RocksDB repacking must not pass' >&2
    exit 1
fi
test "${before}" = "$(command sha256sum "${fixture}/fluss-client.jar" "${fixture}/fluss-server.jar")"
echo 'RocksDB JNI replacement checks: PASS'
