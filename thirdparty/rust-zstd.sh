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

. "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/build-support/python3.sh"

# zstd-sys must use the same static library and legacy default as the CMake build.
# Run both the version check and Cargo in one environment: pkg-config's Rust crate
# otherwise prefers HOST_/TARGET_ and target-specific variables over generic ones.
with_rust_zstd() {
    doris_python3 - "$@" <<'PYTHON'
import os
from pathlib import Path
import subprocess
import sys

install_dir = Path(sys.argv[1]).resolve()
config_dir = Path(sys.argv[2]).resolve() / "zstd-pkgconfig"
config_dir.mkdir(parents=True, exist_ok=True)
source = (install_dir / "lib64/pkgconfig/libzstd.pc").read_text()
# Prebuilt archives retain the producer's prefix. Re-root a private copy.
config = "prefix=" + str(install_dir) + "\n"
config += "\n".join(line for line in source.splitlines() if not line.startswith("prefix=")) + "\n"
(config_dir / "libzstd.pc").write_text(config)
environment = {key: value for key, value in os.environ.items()
               if not key.startswith(("PKG_CONFIG", "HOST_PKG_CONFIG", "TARGET_PKG_CONFIG"))}
paths = [str(config_dir), str(install_dir / "lib/pkgconfig"), str(install_dir / "lib64/pkgconfig")]
environment.update(ZSTD_SYS_USE_PKG_CONFIG="1", PKG_CONFIG_PATH=os.pathsep.join(paths),
                   PKG_CONFIG_LIBDIR=os.pathsep.join(paths))
try:
    subprocess.run(["pkg-config", "--exact-version=1.6.0", "libzstd"],
                   env=environment, check=True)
except subprocess.CalledProcessError:
    sys.exit("Rust readers require Doris zstd 1.6.0. Rebuild thirdparty or refresh prebuilt dependencies.")
os.execvpe(sys.argv[3], sys.argv[3:], environment)
PYTHON
}
