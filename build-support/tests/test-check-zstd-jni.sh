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
python3 - "${ROOT}/tools/check-zstd-jni.py" <<'PYTEST'
import contextlib
import importlib.util
import io
from pathlib import Path
import sys
import tempfile
import subprocess
import os
import zipfile

spec = importlib.util.spec_from_file_location("check_zstd_jni", sys.argv[1])
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)
with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    def write(name, entries):
        with zipfile.ZipFile(root / name, "w") as jar:
            for entry in entries:
                jar.writestr(entry, b"fixture")
    def failed(paths=None, allow_empty=False):
        with contextlib.redirect_stdout(io.StringIO()):
            return check.check(paths or [root], "1.6.0-1", allow_empty)
    assert failed(), "An empty FE scan must not pass"
    assert not failed(allow_empty=True), "A provider-free BE package must pass"
    assert failed([root / "missing"]), "Missing outputs must not pass"
    write("zstd-jni-1.6.0-1.jar", ["com/github/luben/zstd/Zstd.class",
                                "linux/amd64/libzstd-jni-1.6.0-1.so"])
    write("caller.jar", ["org/apache/fluss/shaded/netty4/io/netty/handler/codec/compression/Zstd.class"])
    assert not failed()
    write("embedded.jar", ["com/github/luben/zstd/Zstd.class"])
    assert failed(), "Embedded classes must be rejected even without natives"
    assert failed(allow_empty=True), "Allow-empty must still reject an old provider"
    (root / "embedded.jar").unlink()
    write("native-only.jar", ["linux/amd64/libzstd-jni-1.5.7-6.so"])
    assert failed(), "Embedded natives must be checked independently of Java classes"
    (root / "native-only.jar").unlink()
    write("zstd-jni-1.6.0-1.jar", ["linux/amd64/libzstd-jni-1.5.7-6.so"])
    assert failed(), "A renamed old jar must not pass"
# Execute the actual BE packaging audit, including its ownership and rebuild policy.
source_root = Path(sys.argv[1]).resolve().parents[1]
build = (source_root / "build.sh").read_text()
start = build.index('    . "${DORIS_HOME}/build-support/python3.sh"', build.index("fi # BUILD_BE_JAVA_EXTENSIONS"))
end = build.index("    # The layout the isolation rests on", start)
with tempfile.TemporaryDirectory() as directory:
    output = Path(directory)
    (output / "be/lib").mkdir(parents=True)
    operator = output / "be/plugins/trino_plugins/custom"
    operator.mkdir(parents=True)
    def old_jar(path):
        with zipfile.ZipFile(path, "w") as jar:
            jar.writestr("com/github/luben/zstd/Zstd.class", b"old")
    old_jar(operator / "zstd-jni-1.5.4-2.jar")
    env = dict(os.environ, DORIS_HOME=str(source_root), DORIS_OUTPUT=str(output),
               BUILD_BE_JAVA_EXTENSIONS="0")
    def audit():
        return subprocess.run(["bash", "-ec", build[start:end]], env=env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    assert audit().returncode == 0, "Operator-owned jars must not fail a native-only build"
    managed = output / "be/plugins/jni/hudi"
    managed.mkdir(parents=True)
    old_jar(managed / "zstd-jni-1.5.4-2.jar")
    assert audit().returncode != 0, "Retained managed jars must be checked"
print("zstd-jni distribution checks: PASS")
PYTEST
