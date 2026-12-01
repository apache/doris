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
cache_dir="${fixture_dir}/cache/spark-jars"
repository="${MAVEN_REPOSITORY_URL:-https://repo.maven.apache.org/maven2}"
mkdir -p "${cache_dir}"

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

# Keep the Spark runtime and storage bundles aligned within each dependency family.
while read -r project artifact version expected_sha256; do
    filename="${artifact}-${version}.jar"
    destination="${cache_dir}/${filename}"
    if [[ -f "${destination}" ]] && [[ "$(sha256_file "${destination}")" == "${expected_sha256}" ]]; then
        continue
    fi

    temporary="$(mktemp "${destination}.tmp.XXXXXX")"
    trap 'rm -f "${temporary}"' EXIT
    curl -fsSL --retry 3 --connect-timeout 15 --max-time 300 \
        "${repository%/}/org/apache/${project}/${artifact}/${version}/${filename}" -o "${temporary}"
    if [[ "$(sha256_file "${temporary}")" != "${expected_sha256}" ]]; then
        echo "Checksum mismatch for Spark fixture ${filename}" >&2
        exit 1
    fi
    chmod 0644 "${temporary}"
    mv -f "${temporary}" "${destination}"
    trap - EXIT
done <<'ARTIFACTS'
iceberg iceberg-aws-bundle 1.12.0 dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957
iceberg iceberg-spark-runtime-4.1_2.13 1.12.0 3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82
paimon paimon-s3 2.1.1 b600c0d36995b08b0beb6eaea0c82679bfb29f2955f976d67b45c5bffc75f124
paimon paimon-spark-4.1_2.13 2.1.1 fff632bdc8d825473d375609543a52fa45c848cf2761927c9e6acb1dbd969c2a
ARTIFACTS
