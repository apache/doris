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
    echo "new ${archive}" >"${fixture}/installed/lib64/${archive}"
    record_zstd_provenance "${fixture}/installed" "${archive}"
done
check_zstd_provenance "${fixture}/installed"
echo old >"${fixture}/installed/lib64/liblance_c.a"
if check_zstd_provenance "${fixture}/installed" 2>/dev/null; then
    echo "Replaced native archives must fail provenance checks" >&2
    exit 1
fi
# Run the standalone UT entry point in an isolated tree. Stop at CMake instead
# of compiling; stale dependencies must fail before submodule setup or CMake.
doris_python3 - "${ROOT}" <<'PYTEST'
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

source = Path(sys.argv[1])
with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    (root / "thirdparty").mkdir()
    shutil.copy(source / "run-be-ut.sh", root / "run-be-ut.sh")
    shutil.copy(source / "thirdparty/zstd-provenance.sh", root / "thirdparty/zstd-provenance.sh")
    events = root / "events"
    cmake = root / "cmake"
    cmake.write_text('#!/bin/bash\necho cmake >> "$EVENTS"\nexit 77\n')
    cmake.chmod(0o755)
    (root / "env.sh").write_text('''
export CMAKE_CMD="${DORIS_HOME}/cmake"
export GENERATOR=Ninja BUILD_SYSTEM=true
git() { echo submodule >> "$EVENTS"; }
''')
    env = dict(os.environ, DORIS_THIRDPARTY=str(root / "thirdparty"), EVENTS=str(events),
               EXTRA_BE_MODULES="", CMAKE_BUILD_DIR="", PARALLEL="2")
    def run(*args):
        if events.exists():
            events.unlink()
        result = subprocess.run(["bash", str(root / "run-be-ut.sh")] + list(args),
                                cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                universal_newlines=True)
        return result, events.read_text() if events.exists() else ""
    for args in ((), ("--compile-bench",)):
        result, calls = run(*args)
        assert result.returncode not in (0, 77), "Stale UT dependencies must fail before configure"
        assert not calls, "Stale UT dependencies must fail before submodule setup"
        assert "matching this Doris revision" in result.stderr, result.stderr
    result, calls = run("--jemalloc-hook")
    assert result.returncode == 77 and calls == "cmake\n", "Allocator-only tests do not use zstd"
    result, calls = run("-h")
    assert "Usage:" in result.stdout and not calls, "Help must not validate dependencies"

    installed = root / "thirdparty/installed/lib64"
    installed.mkdir(parents=True)
    for name in ("libzstd.a", "liblance_c.a", "libpaimon_c.a"):
        (installed / name).write_text("current")
    subprocess.run(["bash", "-ec", '''
. "$DORIS_THIRDPARTY/zstd-provenance.sh"
for archive in libzstd.a liblance_c.a libpaimon_c.a; do
    record_zstd_provenance "$DORIS_THIRDPARTY/installed" "$archive"
done
'''], env=env, check=True)
    result, calls = run()
    assert result.returncode == 77 and "cmake" in calls, result.stdout + result.stderr
    (installed / "libpaimon_c.a").write_text("old")
    result, calls = run()
    assert result.returncode not in (0, 77) and not calls, "Replaced UT archives must fail"
print("Standalone BE UT dependency checks: PASS")
PYTEST
# Drive a cold and warm Lance cache through the real builder; substitute only
# compilation/downloads. A warm cache must not reach the tool installer.
mkdir -p "${fixture}/bin" "${fixture}/source/java/lance-jni" "${fixture}/installed/lib64/pkgconfig"
tar czf "${fixture}/source.tar.gz" -C "${fixture}/source" .
cat >"${fixture}/installed/lib64/pkgconfig/libzstd.pc" <<'PC'
prefix=/old
Name: zstd
Description: fixture
Version: 1.6.0
Libs: -lzstd
PC
cat >"${fixture}/bin/cargo" <<'CARGO'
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
lance_jni_prepare_tools() { echo prepared >>"${fixture}/tools.log"; }
rustc() { echo 'rustc fixture'; }
patch() { cat >/dev/null; }
objdump() { echo GLIBC_2.17; }
cold=$(lance_jni_build_locked "${fixture}" Linux x86_64)
test -f "${cold}"
test "$(wc -l <"${fixture}/tools.log")" -eq 1
lance_jni_prepare_tools() {
    echo 'warm cache attempted tool setup' >&2
    return 1
}
warm=$(lance_jni_build_locked "${fixture}" Linux x86_64)
test "${warm}" = "${cold}"
echo 'Python resolution, native provenance and Lance cache checks: PASS'
