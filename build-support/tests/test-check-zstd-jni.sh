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
    def failed(paths=None):
        with contextlib.redirect_stdout(io.StringIO()):
            return check.check(paths or [root], "1.6.0-1")
    assert failed(), "An empty scan must not pass"
    assert failed([root / "missing"]), "Missing outputs must not pass"
    write("zstd-jni-1.6.0-1.jar", ["com/github/luben/zstd/Zstd.class",
                                "linux/amd64/libzstd-jni-1.6.0-1.so"])
    write("caller.jar", ["org/apache/fluss/shaded/netty4/io/netty/handler/codec/compression/Zstd.class"])
    assert not failed()
    write("embedded.jar", ["com/github/luben/zstd/Zstd.class"])
    assert failed(), "Embedded classes must be rejected even without natives"
    (root / "embedded.jar").unlink()
    write("native-only.jar", ["linux/amd64/libzstd-jni-1.5.7-6.so"])
    assert failed(), "Embedded natives must be checked independently of Java classes"
    (root / "native-only.jar").unlink()
    write("zstd-jni-1.6.0-1.jar", ["linux/amd64/libzstd-jni-1.5.7-6.so"])
    assert failed(), "A renamed old jar must not pass"
print("zstd-jni distribution checks: PASS")
PYTEST
