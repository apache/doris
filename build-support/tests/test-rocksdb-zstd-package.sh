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
printf 'new RocksDB JNI with zstd 1.6.0' > "${fixture}/replacement"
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
before=$(sha256sum "${fixture}/fluss-client.jar" "${fixture}/fluss-server.jar")
zip() { return 1; }
if rocksdb_jni_replace "${fixture}" "${fixture}" Linux x86_64; then
    echo 'Failed RocksDB repacking must not pass' >&2
    exit 1
fi
test "${before}" = "$(sha256sum "${fixture}/fluss-client.jar" "${fixture}/fluss-server.jar")"
echo 'RocksDB JNI replacement checks: PASS'
