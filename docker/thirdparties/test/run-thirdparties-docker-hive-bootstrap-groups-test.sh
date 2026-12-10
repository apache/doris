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
. "${ROOT}/docker-compose/hive/scripts/bootstrap/paimon-hms-fixtures.sh"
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

(unset PAIMON_HMS_PROVIDERS; assert_eq $'hdfs\noss\nobs\ncos\ns3\ngcs' paimon_hms_providers)
PAIMON_HMS_PROVIDERS="kerberos" assert_eq "kerberos" paimon_hms_providers
PAIMON_HMS_PROVIDERS="gcs, hdfs" assert_eq $'gcs\nhdfs' paimon_hms_providers
if PAIMON_HMS_PROVIDERS="gcs,gcs" paimon_hms_providers >/dev/null 2>&1; then
    fail "expected duplicate providers to fail"
fi

conf_dir="$(mktemp -d)"
trap 'rm -r "${conf_dir}"' EXIT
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
export enableGCS=true GCSS3Bucket=fixture.gcs-bucket GCSEndpoint=gcs.example.test
export GCSAk=fixture-key GCSSk=fixture-secret
configure_hive_gcs
configure_hive_gcs
assert_eq "1" grep -c 'Doris Hive GCS begin' "${hive_site}"
grep -Fq 'fs.gs.impl</name><value>org.apache.hadoop.fs.s3a.S3AFileSystem' "${hive_site}"
grep -Fq 'fs.s3a.bucket.fixture.gcs-bucket.endpoint</name><value>${env.GCSEndpoint}' "${hive_site}"
grep -Fq 'fs.s3a.bucket.fixture.gcs-bucket.secret.key</name><value>${env.GCSSk}' "${hive_site}"
grep -Fq 'fs.s3a.endpoint</name><value>aws.example.test' "${hive_site}"
if grep -Eq 'fixture-key|fixture-secret' "${hive_site}"; then
    fail "Hive GCS credentials must stay out of hive-site.xml"
fi
configured="$(cat "${hive_site}")"
if (unset GCSSk; configure_hive_gcs) 2>/dev/null; then
    fail "enabling Hive GCS without its HMAC secret must fail"
fi

if GCSS3Bucket=fixture_gcs_bucket configure_hive_gcs 2>/dev/null; then
    fail "enabling Hive GCS with a bucket that S3A cannot address must fail"
fi
assert_eq "${configured}" cat "${hive_site}"

echo "PASS"
