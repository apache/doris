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
. "${ROOT}/docker/thirdparties/lance-jni-helpers.sh"
printf 'new JNI with zstd 1.6.0' > "${fixture}/replacement"
lance_jni_build() { printf '%s\n' "${fixture}/replacement"; }
lance_arrow_cdata_jni_replace() { :; }
make_jar() {
    python3 - "${fixture}/lance-core-12.0.0.jar" <<'PYTHON'
import sys, zipfile
with zipfile.ZipFile(sys.argv[1], "w") as jar:
    jar.writestr("org/lance/Marker.class", b"unchanged")
    for platform, extension in [("linux-x86-64", "so"), ("linux-aarch64", "so"),
                                ("darwin-aarch64", "dylib")]:
        jar.writestr(f"nativelib/{platform}/liblance_jni.{extension}", b"old JNI")
PYTHON
}
# Intel macOS has no entry in the upstream jar; packaging must add it.
for platform in Linux Darwin; do
    make_jar
    lance_jni_replace "${fixture}" "${fixture}" "${platform}" x86_64
    python3 - "${fixture}/lance-core-12.0.0.jar" "${platform}" <<'PYTHON'
import sys, zipfile
expected = ("nativelib/linux-x86-64/liblance_jni.so" if sys.argv[2] == "Linux"
            else "nativelib/darwin-x86-64/liblance_jni.dylib")
with zipfile.ZipFile(sys.argv[1]) as jar:
    assert jar.read(expected) == b"new JNI with zstd 1.6.0"
    assert jar.read("org/lance/Marker.class") == b"unchanged"
    assert [entry for entry in jar.namelist() if "/liblance_jni." in entry] == [expected]
PYTHON
done
make_jar
before=$(sha256sum "${fixture}/lance-core-12.0.0.jar")
zip() { return 1; }
if lance_jni_replace "${fixture}" "${fixture}" Linux x86_64; then
    echo "ERROR: accepted failed repacking" >&2
    exit 1
fi
test "${before}" = "$(sha256sum "${fixture}/lance-core-12.0.0.jar")"
echo "Lance JNI replacement checks: PASS"
