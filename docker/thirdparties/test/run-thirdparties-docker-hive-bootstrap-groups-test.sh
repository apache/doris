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

set -eo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." &>/dev/null && pwd)"
. "${ROOT}/docker-compose/hive/scripts/bootstrap/bootstrap-groups.sh"
. "${ROOT}/docker-compose/hive/scripts/hive-common-lib.sh"

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

assert_eq() {
    local expected="$1"
    shift
    local actual
    actual="$("$@")"
    [[ "${actual}" == "${expected}" ]] || fail "expected '${expected}', got '${actual}' from: $*"
}

assert_selected() {
    local groups="$1"
    local kind="$2"
    local relative_path="$3"

    bootstrap_item_selected "${groups}" "${kind}" "${relative_path}" || \
        fail "expected selected: groups=${groups}, kind=${kind}, path=${relative_path}"
}

assert_not_selected() {
    local groups="$1"
    local kind="$2"
    local relative_path="$3"

    if bootstrap_item_selected "${groups}" "${kind}" "${relative_path}"; then
        fail "expected not selected: groups=${groups}, kind=${kind}, path=${relative_path}"
    fi
}

assert_eq "common" bootstrap_item_group run_sh "data/multi_catalog/test_complex_types/run.sh"
assert_selected "common,hive2_only" run_sh "data/multi_catalog/test_complex_types/run.sh"
assert_selected "common,hive3_only" run_sh "data/multi_catalog/test_complex_types/run.sh"

assert_eq "hive3_only" bootstrap_item_group run_sh "data/multi_catalog/test_wide_table/run.sh"
assert_not_selected "common,hive2_only" run_sh "data/multi_catalog/test_wide_table/run.sh"
assert_selected "common,hive3_only" run_sh "data/multi_catalog/test_wide_table/run.sh"

conf_dir="$(mktemp -d)"
trap 'rm -r "${conf_dir}"' EXIT

. "${ROOT}/docker-compose/hive/scripts/fixture-lib.sh"
test_key="regression/datalake/pipeline_data/tpch1.db.tar.gz"
mkdir -p "${conf_dir}/prefetched/${test_key%/*}"
echo "prefetched test fixture" >"${conf_dir}/prefetched/${test_key}"
sha=$(hive_sha256 "${conf_dir}/prefetched/${test_key}")
unset s3BucketName s3Endpoint ossBucket ossEndpoint HIVE_FIXTURE_ARTIFACT_DIR HIVE_FIXTURE_URL_PREFIX
assert_eq "" hive_fixture_prefix
ossBucket=test ossEndpoint=storage.example.test assert_eq "https://test.storage.example.test" hive_fixture_prefix
if hive_download_fixture "${conf_dir}/download" "$sha" "" "$test_key" 2>"${conf_dir}/missing-fixture.log"; then
    fail "cold Hive fixture download succeeded without coordinates"
fi
grep -Fq "Set s3BucketName and s3Endpoint or stage $test_key" "${conf_dir}/missing-fixture.log"
HIVE_FIXTURE_ARTIFACT_DIR="${conf_dir}/prefetched" hive_download_fixture "${conf_dir}/download" "$sha" "" "$test_key"
cmp "${conf_dir}/prefetched/${test_key}" "${conf_dir}/download"
(
    cd "$conf_dir"
    HIVE_FIXTURE_ARTIFACT_DIR=./prefetched hive_download_fixture relative-download "$sha" "" "$test_key"
    cmp "prefetched/$test_key" relative-download
)
hive_download_fixture "${conf_dir}/download" "$sha" "" "$test_key"
echo "corrupt" >"${conf_dir}/prefetched/${test_key}"
if HIVE_FIXTURE_ARTIFACT_DIR="${conf_dir}/prefetched" hive_download_fixture "${conf_dir}/bad" "$sha" "" "$test_key"; then
    fail "corrupt staged fixture passed verification"
fi
hive_site="${conf_dir}/hive-site.xml"
cat >"${hive_site}" <<'EOF'
<configuration>
  <property><name>fs.s3a.endpoint</name><value>aws.example.test</value></property>
</configuration>
EOF
original="$(cat "${hive_site}")"
HIVE_CONF_DIR="${conf_dir}" enableGCS=false configure_hive_gcs
assert_eq "${original}" cat "${hive_site}"

export HIVE_CONF_DIR="${conf_dir}"
export enableGCS=TRUE gcsBucket=fixture.gcs-bucket gcsEndpoint=gcs.example.test
export gcsAccessKey=fixture-key gcsSecretKey=fixture-secret
configure_hive_gcs
configure_hive_gcs
assert_eq "1" grep -c 'Doris Hive GCS begin' "${hive_site}"
grep -Fq 'fs.gs.impl</name><value>org.apache.hadoop.fs.s3a.S3AFileSystem' "${hive_site}"
grep -Fq 'fs.s3a.bucket.fixture.gcs-bucket.endpoint</name><value>${env.gcsEndpoint}' "${hive_site}"
grep -Fq 'fs.s3a.bucket.fixture.gcs-bucket.secret.key</name><value>${env.gcsSecretKey}' "${hive_site}"
grep -Fq 'fs.s3a.endpoint</name><value>aws.example.test' "${hive_site}"
if grep -Eq 'fixture-key|fixture-secret' "${hive_site}"; then
    fail "Hive GCS credentials must stay out of hive-site.xml"
fi
configured="$(cat "${hive_site}")"
if (unset gcsSecretKey; configure_hive_gcs) 2>/dev/null; then
    fail "enabling Hive GCS without its HMAC secret must fail"
fi

if gcsBucket=fixture_gcs_bucket configure_hive_gcs 2>/dev/null; then
    fail "enabling Hive GCS with a bucket that S3A cannot address must fail"
fi
assert_eq "${configured}" cat "${hive_site}"

echo "PASS"
