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
    assert not failed([root / "zstd-jni-1.6.0-1.jar"]), "Standalone files must be checked"
    write("embedded.jar", ["com/github/luben/zstd/Zstd.class"])
    assert failed(), "Embedded classes must be rejected even without natives"
    assert failed(allow_empty=True), "Allow-empty must still reject an old provider"
    (root / "embedded.jar").unlink()
    write("native-only.jar", ["linux/amd64/libzstd-jni-1.5.7-6.so"])
    assert failed(), "Embedded natives must be checked independently of Java classes"
    (root / "native-only.jar").unlink()
    write("zstd-jni-1.6.0-1.jar", ["linux/amd64/libzstd-jni-1.5.7-6.so"])
    assert failed(), "A renamed old jar must not pass"
# Nested JARs can carry runtime providers below the outer ZIP entries.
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
    boot = root / "plugin.jar"
    boot.write_bytes(jar_bytes({nested_path: old}))
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        result = check.check([root], "1.6.0-1", allow_empty=True)
    assert result, "An old nested provider must not pass the BE JVM audit"
    assert "plugin.jar!/" + nested_path in output.getvalue(), "Report the nested provider path"
    boot.write_bytes(jar_bytes({"BOOT-INF/lib/zstd-jni-1.6.0-1.jar": current}))
    assert not failed(), "A managed nested provider must pass"
    boot.write_bytes(jar_bytes({"BOOT-INF/lib/zstd-jni-1.6.0-1.jar": old}))
    assert failed(), "Renaming an old nested provider must not pass"
    boot.write_bytes(jar_bytes({"BOOT-INF/lib/sdk.jar": jar_bytes({"lib/provider.jar": old})}))
    assert failed(), "Embedded providers must be checked at each nesting level"
# Execute both packaging audits to check the requested scope boundaries.
source_root = Path(sys.argv[1]).resolve().parents[1]
build = (source_root / "build.sh").read_text()
start = build.index("# Audit artifacts loaded by the BE JVM.")
end = build.index('if [[ ${BUILD_CLOUD} -eq 1 ]]; then', start)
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
               BUILD_BE_JAVA_EXTENSIONS="0", OUTPUT_BE_BINARY="1", BUILD_BE_CDC_CLIENT="0")
    def audit():
        prefix = '. "$DORIS_HOME/build-support/python3.sh"\n'
        return subprocess.run(["bash", "-ec", prefix + build[start:end]], env=env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    assert audit().returncode == 0, "Operator-owned jars must not fail a native-only build"
    managed = output / "be/plugins/jni/hudi"
    managed.mkdir(parents=True)
    old_jar(managed / "zstd-jni-1.5.4-2.jar")
    assert audit().returncode != 0, "Retained BE JVM plugin jars must be checked"
    (managed / "zstd-jni-1.5.4-2.jar").unlink()
    cdc = output / "be/lib/cdc_client"
    cdc.mkdir()
    (cdc / "cdc-client.jar").write_bytes(jar_bytes({nested_path: old}))
    assert audit().returncode == 0, "The standalone CDC process is outside this upgrade"
    hadoop = output / "be/lib/hadoop_hdfs/lib"
    hadoop.mkdir(parents=True)
    old_jar(hadoop / "zstd-jni-1.5.4-2.jar")
    assert audit().returncode != 0, "The BE JVM system classpath must still be checked"
    for cdc_only in ("0", "1"):
        env.update(OUTPUT_BE_BINARY="0", BUILD_BE_CDC_CLIENT=cdc_only)
        assert audit().returncode == 0, "A build without BE packaging must not audit retained JVM output"

fe_start = build.index('    # Audit ordinary FE dependencies.')
fe_end = build.index("    # Replace Lance's Linux", fe_start)
with tempfile.TemporaryDirectory() as directory:
    output = Path(directory)
    core = output / "fe/lib"
    core.mkdir(parents=True)
    connector = output / "fe/plugins/connector/fluss/lib"
    connector.mkdir(parents=True)
    old_jar(connector / "fluss-client.jar")
    provider = core / "zstd-jni-1.6.0-1.jar"
    provider.write_bytes(current)
    env = dict(os.environ, DORIS_HOME=str(source_root), DORIS_OUTPUT=str(output))
    def audit_fe():
        prefix = '. "$DORIS_HOME/build-support/python3.sh"\n' + (
            'zstd_jni_dirs=("$DORIS_OUTPUT/fe/lib" "$DORIS_OUTPUT/fe/plugins/connector/fluss")\n')
        return subprocess.run(["bash", "-ec", prefix + build[fe_start:fe_end]], env=env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    assert audit_fe().returncode == 0, "FE embedded SDK copies are outside this upgrade"
    old_jar(connector / "zstd-jni-1.5.4-2.jar")
    assert audit_fe().returncode != 0, "Ordinary FE connector dependencies must still be checked"
    (connector / "zstd-jni-1.5.4-2.jar").unlink()
    provider.write_bytes(old)
    assert audit_fe().returncode != 0, "A renamed old standalone FE provider must fail"
    provider.unlink()
    assert audit_fe().returncode != 0, "Missing FE providers must not pass"
print("zstd-jni distribution checks: PASS")
PYTEST
