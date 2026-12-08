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

# Override zstd-sys's links="zstd" build script on all supported BE targets.
# Use its pregenerated bindings. Enabling bindgen would require that build script.
# -bundle leaves ZSTD_* unresolved in the Rust staticlibs; BE supplies libzstd.a.
# The C library's legacy setting applies even when a Rust crate enables "legacy".
write_rust_zstd_config() {
    local prefix="$1" config="$2" target
    # Escape paths for TOML basic strings (including prefixes with spaces).
    prefix="${prefix//\\/\\\\}"
    prefix="${prefix//\"/\\\"}"
    : >"${config}"
    for target in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu \
            x86_64-apple-darwin aarch64-apple-darwin; do
        cat >>"${config}" <<EOF
[target.${target}.zstd]
rustc-link-lib = ["static:-bundle=zstd"]
rustc-link-search = ["native=${prefix}/lib64"]
include = "${prefix}/include"
EOF
    done
}
