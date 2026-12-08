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

# Record the checksum of the installed Doris zstd archive.
# A version-only marker would survive replacement with an older prebuilt archive.
record_zstd_provenance() (
    set -eo pipefail
    cd "$1/lib64"
    local archive="$2" stamp
    stamp="$(mktemp ".${archive}.zstd-1.6.0.XXXXXX")"
    trap 'rm -f "${stamp}"' EXIT
    sha256sum "${archive}" >"${stamp}"
    # Installed SDKs can be shared by accounts other than their builder.
    chmod 0644 "${stamp}"
    mv -f "${stamp}" "${archive}.zstd-1.6.0.sha256"
)

check_zstd_provenance() (
    set -eo pipefail
    cd "$1/lib64" || return 1
    local stamp="libzstd.a.zstd-1.6.0.sha256"
    if [[ ! -s "${stamp}" ]] || ! sha256sum --check --status "${stamp}"; then
        echo "Third-party libzstd.a lacks valid zstd 1.6.0 build provenance; rebuild zstd." >&2
        return 1
    fi
)

# Both server and standalone unit-test builds must use this checkout's decoder.
require_zstd_provenance() {
    if ! check_zstd_provenance "$1"; then
        echo "Third-party zstd validation failed for $1; this archive cannot be used by this build." >&2
        echo "Refresh the compilation image or rebuild zstd from a source tree matching this Doris revision." >&2
        return 1
    fi
}
