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
# Exercise the real cache state machine. Substitute downloads, compilation and
# native loading; keep the archive fingerprint and completion checks real.
(
    native="${fixture}/native"
    mkdir -p "${native}/installed/lib64" "${native}/source/java/target"
    for compression in z bz2 snappy lz4 zstd; do
        echo fixture >"${native}/installed/lib64/lib${compression}.a"
    done
    tar czf "${native}/source.tar.gz" -C "${native}/source" .
    lance_native_download() { echo "${native}/source.tar.gz"; }
    patch() { cat >/dev/null; }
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
        rocksdb_jni_build_locked "${native}" Linux x86_64
    )
    test -s "${cold}"
    test "$(wc -l <"${native}/build.log")" -eq 2
    warm=$(
        set -e
        rocksdb_jni_build_locked "${native}" Linux x86_64
    )
    test "${warm}" = "${cold}"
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
            rocksdb_jni_build_locked "${native}" Linux x86_64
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
        rocksdb_jni_build_locked "${native}" Linux x86_64
    ) >"${native}/interrupted.log" 2>&1
    status=$?
    set -e
    test "${status}" -ne 0
    test ! -e "${marker}"
    unset -f sha256sum
    recovered=$(
        set -e
        rocksdb_jni_build_locked "${native}" Linux x86_64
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
