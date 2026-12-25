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

HIVE_SCRIPTS_ROOT="/mnt/scripts"
HIVE_STATE_DIR="${HIVE_STATE_DIR:-/mnt/state}"

# Route all `hive -f` / `hive -e` invocations (including those inside
# scripts/data/**/run.sh) through a beeline-backed shim that talks to the
# already-running HiveServer2. This removes the ~3-5s Hive CLI JVM cold-start
# cost per call, which is the dominant cost when loading many small DDL files.
if [[ ":${PATH}:" != *":${HIVE_SCRIPTS_ROOT}/bin:"* ]]; then
    export PATH="${HIVE_SCRIPTS_ROOT}/bin:${PATH}"
fi

ensure_hive_state_layout() {
    mkdir -p "${HIVE_STATE_DIR}/modules"
}

prepare_hive_aux_lib() {
    local aux_lib="/mnt/hive-auxlib"
    local file target

    # The Hadoop 3 GCS and OBS providers are auto-discovered even on HDFS
    # reads. Neither can be loaded by Hive 2's Hadoop 2.7 FileSystem.
    for file in "${aux_lib}"/*.jar; do
        case "${file##*/}" in
        gcs-connector-hadoop3-*.jar|hadoop-huaweicloud-3.*.jar)
            if [[ ",${HIVE_BOOTSTRAP_GROUPS:-}," == *,hive2_only,* ]]; then
                continue
            fi
            ;;
        esac
        cp -f "$file" /opt/hive/lib/
    done

    for target in /opt/hadoop-3.2.1/share/hadoop/common/lib /opt/hadoop/share/hadoop/common/lib; do
        if [[ -d "${target}" ]]; then
            cp -f "${aux_lib}"/juicefs-hadoop-*.jar "${target}"/
        fi
    done
}

configure_hive_gcs() {
    local gcs_enabled="${enableGCS:-false}"
    if [[ "${gcs_enabled,,}" != "true" ]]; then
        return 0
    fi

    local bucket="${gcsBucket:-}"
    local dns_label='[a-z0-9]([a-z0-9-]*[a-z0-9])?'
    if [[ ! "${bucket}" =~ ^${dns_label}(\.${dns_label})*$ ]] ||
            [[ "${bucket}" == *.* && ! "${bucket##*.}" =~ ^[a-z] ]]; then
        echo "Set a DNS-compatible gcsBucket when enableGCS is true" >&2
        return 1
    fi

    # Hive resolves gs:// paths on the server. Keep this bucket's endpoint
    # and HMAC credentials separate from the existing AWS settings.
    local conf_file="${HIVE_CONF_DIR:-/opt/hive/conf}/hive-site.xml"
    local prefix="fs.s3a.bucket.${bucket}"
    local gcs_xml
    gcs_xml=$(cat <<EOF
  <property><name>fs.gs.impl</name><value>org.apache.hadoop.fs.s3a.S3AFileSystem</value></property>
  <property><name>${prefix}.endpoint</name><value>\${env.gcsEndpoint}</value></property>
  <property><name>${prefix}.access.key</name><value>\${env.gcsAccessKey}</value></property>
  <property><name>${prefix}.secret.key</name><value>\${env.gcsSecretKey}</value></property>
  <property><name>${prefix}.aws.credentials.provider</name><value>org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider</value></property>
  <property><name>${prefix}.signing-algorithm</name><value>AWSS3V4SignerType</value></property>
  <property><name>${prefix}.path.style.access</name><value>true</value></property>
  <property><name>${prefix}.list.version</name><value>1</value></property>
  <property><name>${prefix}.multiobjectdelete.enable</name><value>false</value></property>
EOF
)

    # Replace our block on restart. Hadoop resolves the credential variables.
    HIVE_GCS_XML="${gcs_xml}" perl -0pi -e '
        BEGIN {
            for my $key (qw(gcsEndpoint gcsAccessKey gcsSecretKey)) {
                die "Set $key when enableGCS is true\n" unless length($ENV{$key} // "");
            }
        }
        s/  <!-- Doris Hive GCS (?:HMAC )?begin -->.*?<!-- Doris Hive GCS (?:HMAC )?end -->\n//s;
        s{</configuration>}{  <!-- Doris Hive GCS begin -->\n$ENV{HIVE_GCS_XML}\n  <!-- Doris Hive GCS end -->\n</configuration>};
    ' "${conf_file}"
}

start_hive_metastore_service() {
    nohup /opt/hive/bin/hive --service metastore >/tmp/hive-metastore.log 2>&1 &
}

wait_hive_metastore_ready() {
    while ! bash -c "exec 3<>/dev/tcp/127.0.0.1/${HMS_PORT:-9083}" 2>/dev/null; do
        sleep 5s
    done
}

run_hive_hql() {
    local hql_path="$1"
    local description="$2"
    shift 2
    local start_time
    local end_time
    local execution_time

    start_time=$(date +%s)
    hive "$@" -f "${hql_path}" || return
    end_time=$(date +%s)
    execution_time=$((end_time - start_time))
    echo "${description} executed in ${execution_time} seconds"
}
