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
mkdir -p "${fixture}/installed/lib64/pkgconfig"
cat > "${fixture}/installed/lib64/pkgconfig/libzstd.pc" <<'PC'
prefix=/stale/build/machine
libdir=${prefix}/lib64
Name: zstd
Description: test fixture
Version: 1.6.0
Libs: -L${libdir} -lzstd
PC
# Rust's pkg-config crate gives these variables precedence over the generic ones.
# Include a name containing hyphens: Bash's variable enumeration does not see it.
cat > "${fixture}/check.py" <<'PYTHON'
import os
import subprocess
import sys
assert os.environ["ZSTD_SYS_USE_PKG_CONFIG"] == "1"
for key in os.environ:
    if key.startswith(("PKG_CONFIG", "HOST_PKG_CONFIG", "TARGET_PKG_CONFIG")):
        assert key in ("PKG_CONFIG_PATH", "PKG_CONFIG_LIBDIR"), key
assert subprocess.check_output(["pkg-config", "--variable=libdir", "libzstd"], universal_newlines=True).strip() == sys.argv[1] + "/installed/lib64"
PYTHON
env HOST_PKG_CONFIG_PATH=/wrong TARGET_PKG_CONFIG_LIBDIR=/wrong \
    PKG_CONFIG_PATH_x86_64-unknown-linux-gnu=/wrong \
    PKG_CONFIG_SYSROOT_DIR_x86_64_unknown_linux_gnu=/wrong \
    PKG_CONFIG=/nonexistent/pkg-config \
    bash -c '
        . "$1/thirdparty/rust-zstd.sh"
        with_rust_zstd "$2/installed" "$2/build" python3 "$2/check.py" "$2"
    ' bash "${ROOT}" "${fixture}"
sed -i.bak 's/Version: 1.6.0/Version: 1.5.7/' "${fixture}/installed/lib64/pkgconfig/libzstd.pc"
. "${ROOT}/thirdparty/rust-zstd.sh"
if with_rust_zstd "${fixture}/installed" "${fixture}/build" touch "${fixture}/ran" 2>/dev/null; then
    echo "ERROR: accepted old zstd" >&2
    exit 1
fi
test ! -e "${fixture}/ran"
echo "Rust zstd provider checks: PASS"
