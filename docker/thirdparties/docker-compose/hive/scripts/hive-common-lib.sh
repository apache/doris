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

hive_gcs_native_options() {
    local mapping property key
    local -a mappings=(
        'fs.gs.project.id=GCSProjectId'
        'fs.gs.auth.service.account.email=GCSAccountEmail'
        'fs.gs.auth.service.account.private.key.id=GCSAccountPrivateKeyId'
        'fs.gs.auth.service.account.private.key=GCSAccountPrivateKey'
        'fs.gs.proxy.address=GCSProxyAddress'
    )
    for mapping in "${mappings[@]}"; do
        property="${mapping%%=*}"
        key="${mapping#*=}"
        if printenv "${key}" | awk 'NF { present = 1 } END { exit !present }'; then
            printf '  <property><name>%s</name><value>${env.%s}</value></property>\n' "${property}" "${key}"
        fi
    done
}

configure_hive_gcs() {
    local bucket="${GCSS3Bucket:-}"
    local use_hmac=false
    local conf_file="${HIVE_CONF_DIR:-/opt/hive/conf}/hive-site.xml"
    local gcs_xml

    if [[ "${enableGCS:-false}" == "true" ]]; then
        if [[ ! "${bucket}" =~ ^[a-z0-9][a-z0-9._-]*[a-z0-9]$ ]]; then
            echo "Set a valid GCSS3Bucket when enableGCS is true" >&2
            return 1
        fi
        # S3A requires the bucket to parse as a URI host. The native GCS
        # connector accepts GCS bucket names that are not DNS host names.
        local dns_label='[a-z0-9]([a-z0-9-]*[a-z0-9])?'
        if [[ "${bucket}" =~ ^${dns_label}(\.${dns_label})*$ ]] &&
                [[ "${bucket}" != *.* || "${bucket##*.}" =~ ^[a-z] ]]; then
            use_hmac=true
        fi
    fi

    if [[ "${use_hmac}" == "true" ]]; then
        # Hive resolves gs:// paths on the server. Keep this bucket's endpoint
        # and HMAC credentials separate from the existing AWS settings.
        local prefix="fs.s3a.bucket.${bucket}"
        gcs_xml=$(cat <<EOF
  <property><name>fs.gs.impl</name><value>org.apache.hadoop.fs.s3a.S3AFileSystem</value></property>
  <property><name>${prefix}.endpoint</name><value>\${env.GCSEndpoint}</value></property>
  <property><name>${prefix}.access.key</name><value>\${env.GCSAk}</value></property>
  <property><name>${prefix}.secret.key</name><value>\${env.GCSSk}</value></property>
  <property><name>${prefix}.aws.credentials.provider</name><value>org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider</value></property>
  <property><name>${prefix}.signing-algorithm</name><value>AWSS3V4SignerType</value></property>
  <property><name>${prefix}.path.style.access</name><value>true</value></property>
  <property><name>${prefix}.list.version</name><value>1</value></property>
  <property><name>${prefix}.multiobjectdelete.enable</name><value>false</value></property>
EOF
)
    else
        gcs_xml="$(hive_gcs_native_options)"
        if [[ "${enableGCS:-false}" != "true" && -z "${gcs_xml}" ]]; then
            return 0
        fi
        gcs_xml=$(cat <<EOF
  <property><name>fs.gs.impl</name><value>com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem</value></property>
  <property><name>fs.AbstractFileSystem.gs.impl</name><value>com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS</value></property>
  <property><name>google.cloud.auth.service.account.enable</name><value>true</value></property>
${gcs_xml}
EOF
)
    fi

    # Replace our block on restart. Hadoop resolves the credential variables.
    HIVE_GCS_XML="${gcs_xml}" HIVE_GCS_USE_HMAC="${use_hmac}" perl -0pi -e '
        BEGIN {
            if ($ENV{HIVE_GCS_USE_HMAC} eq "true") {
                for my $key (qw(GCSEndpoint GCSAk GCSSk)) {
                    die "Set $key when enableGCS is true\n" unless length($ENV{$key} // "");
                }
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
