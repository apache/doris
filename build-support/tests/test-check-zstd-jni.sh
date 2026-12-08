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
import shutil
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
# Boot JARs carry runtime providers inside BOOT-INF/lib, below the outer ZIP entries.
with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    def jar_bytes(entries):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as jar:
            for name, data in entries.items():
                jar.writestr(name, data)
        return buffer.getvalue()
    old = jar_bytes({"com/github/luben/zstd/Zstd.class": b"old",
                     "linux/amd64/libzstd-jni-1.5.0-2.so": b"old"})
    current = jar_bytes({"com/github/luben/zstd/Zstd.class": b"new",
                         "linux/amd64/libzstd-jni-1.6.0-1.so": b"new"})
    nested_path = "BOOT-INF/lib/zstd-jni-1.5.0-2.jar"
    boot = root / "cdc-client.jar"
    boot.write_bytes(jar_bytes({nested_path: old}))
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        result = check.check([root], "1.6.0-1", allow_empty=True)
    assert result, "An old nested provider must not pass the BE audit"
    assert "cdc-client.jar!/" + nested_path in output.getvalue(), "Report the nested provider path"
    boot.write_bytes(jar_bytes({"BOOT-INF/lib/zstd-jni-1.6.0-1.jar": current}))
    assert not failed(), "A managed nested provider must pass"
    boot.write_bytes(jar_bytes({"BOOT-INF/lib/zstd-jni-1.6.0-1.jar": old}))
    assert failed(), "Renaming an old nested provider must not pass"
    boot.write_bytes(jar_bytes({"BOOT-INF/lib/sdk.jar": jar_bytes({"lib/provider.jar": old})}))
    assert failed(), "Embedded providers must be checked at each nesting level"
# Execute the actual BE packaging audit, including its ownership and rebuild policy.
source_root = Path(sys.argv[1]).resolve().parents[1]
build = (source_root / "build.sh").read_text()
start = build.index("# Audit managed BE Java artifacts after the CDC client has been deployed.")
end = build.index('if [[ ${BUILD_CLOUD} -eq 1 ]]; then', start)
deploy_start = build.index('if [[ "${BUILD_BE_CDC_CLIENT}" -eq 1 ]]; then',
                           build.index("fi # BUILD_BE_JAVA_EXTENSIONS"))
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
               BUILD_BE_JAVA_EXTENSIONS="0", BUILD_BE="1", OUTPUT_BE_BINARY="1",
               BUILD_BE_CDC_CLIENT="0")
    def audit():
        return subprocess.run(["bash", "-ec", build[start:end]], env=env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    assert audit().returncode == 0, "Operator-owned jars must not fail a native-only build"
    managed = output / "be/plugins/jni/hudi"
    managed.mkdir(parents=True)
    old_jar(managed / "zstd-jni-1.5.4-2.jar")
    assert audit().returncode != 0, "Retained managed jars must be checked"
    (managed / "zstd-jni-1.5.4-2.jar").unlink()
    cdc = output / "be/lib/cdc_client"
    cdc.mkdir()
    (cdc / "cdc-client.jar").write_bytes(jar_bytes({nested_path: old}))
    assert audit().returncode != 0, "A native-only build must check the retained CDC provider"
    env["OUTPUT_BE_BINARY"] = "0"
    assert audit().returncode == 0, "A build without packaging must not audit retained output"
    env["OUTPUT_BE_BINARY"] = "1"

    # Execute the actual CDC deploy and following audit. The old output must be
    # replaced before it is checked, including a CDC-only build.
    checkout = output / "checkout"
    for name in ("tools/check-zstd-jni.py", "build-support/python3.sh"):
        destination = checkout / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(source_root / name, destination)
    cdc_source = checkout / "fs_brokers/cdc_client"
    (cdc_source / "target").mkdir(parents=True)
    (cdc_source / "build.sh").write_text("#!/bin/bash\nexit 0\n")
    packaged = cdc_source / "target/cdc-client.jar"
    packaged.write_bytes(jar_bytes({"BOOT-INF/lib/zstd-jni-1.6.0-1.jar": current}))
    env.update(DORIS_HOME=str(checkout), BUILD_BE_CDC_CLIENT="1")
    for output_be in ("0", "1"):
        env["OUTPUT_BE_BINARY"] = output_be
        (cdc / "cdc-client.jar").write_bytes(jar_bytes({nested_path: old}))
        result = subprocess.run(["bash", "-ec", build[deploy_start:end]], env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        assert result.returncode == 0, result.stdout + result.stderr
        assert (cdc / "cdc-client.jar").read_bytes() == packaged.read_bytes()
print("zstd-jni distribution checks: PASS")
PYTEST
