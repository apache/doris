#!/bin/bash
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

fixture_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cache_dir="${fixture_dir}/cache/jars"
repository="${MAVEN_REPOSITORY_URL:-https://repo.maven.apache.org/maven2}"
mkdir -p "${cache_dir}"

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

# Use repository-relative coordinates so each version and checksum is listed once.
while read -r artifact expected_sha256; do
    destination="${cache_dir}/${artifact##*/}"
    if [[ -f "${destination}" ]] && [[ "$(sha256_file "${destination}")" == "${expected_sha256}" ]]; then
        continue
    fi

    temporary="$(mktemp "${destination}.tmp.XXXXXX")"
    trap 'rm -f "${temporary}"' EXIT
    curl -fsSL --retry 3 --connect-timeout 15 --max-time 300 \
        "${repository%/}/${artifact}" -o "${temporary}"
    if [[ "$(sha256_file "${temporary}")" != "${expected_sha256}" ]]; then
        echo "Checksum mismatch for Iceberg fixture ${artifact##*/}" >&2
        exit 1
    fi
    chmod 0644 "${temporary}"
    mv -f "${temporary}" "${destination}"
    trap - EXIT
done <<'ARTIFACTS'
org/apache/iceberg/iceberg-aws-bundle/1.11.0/iceberg-aws-bundle-1.11.0.jar 38f01da7e96850cdd05e6616d758b77b43314b712a8808e3f9a824d56976162f
org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957
org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.12.0/iceberg-spark-runtime-4.0_2.13-1.12.0.jar 3f50e93e8ed322ae0da0e380f1b6c27116404329c62e55f0586697b1b8378306
org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.11.0/iceberg-spark-runtime-4.1_2.13-1.11.0.jar d6ea6c5d099288daeb7d5a92061bd3d7d8f296492632b42378e5f2f0e3066242
org/apache/paimon/paimon-s3/2.1.1/paimon-s3-2.1.1.jar b600c0d36995b08b0beb6eaea0c82679bfb29f2955f976d67b45c5bffc75f124
org/apache/paimon/paimon-spark-4.1_2.13/2.1.1/paimon-spark-4.1_2.13-2.1.1.jar fff632bdc8d825473d375609543a52fa45c848cf2761927c9e6acb1dbd969c2a
org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar 188976721ead8e8627eb6d8389d500dccc0c9bebd885268a3047180274a6031e
ARTIFACTS
