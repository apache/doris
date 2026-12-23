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

RUNTIME_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TEST_DIR=$(mktemp -d)
trap 'chmod -R u+w "${TEST_DIR}"; rm -rf "${TEST_DIR}"' EXIT

log_stderr() { :; }
add_fqdn_config() { echo 'enable_fqdn_mode = true' >> "${DORIS_HOME}/conf/fe.conf"; }

add_cluster_info_to_conf() { echo 'deploy_mode = cloud' >> "${DORIS_HOME}/conf/fe.conf"; }

for variant in fe be fe_disaggregated be_disaggregated; do
    (
        component=${variant%%_*}
        DORIS_HOME="${TEST_DIR}/${variant} home"
        CONFIGMAP_MOUNT_PATH="${TEST_DIR}/${variant} configmap"
        mkdir -p "${DORIS_HOME}/conf" "${CONFIGMAP_MOUNT_PATH}/..data"
        printf '# projected config\n' > "${CONFIGMAP_MOUNT_PATH}/..data/${component}.conf"
        chmod 444 "${CONFIGMAP_MOUNT_PATH}/..data/${component}.conf"
        ln -s "..data/${component}.conf" "${CONFIGMAP_MOUNT_PATH}/${component}.conf"
        printf '# original config\n' > "${DORIS_HOME}/conf/${component}.conf"
        # Load only the configuration function, without executing the entrypoint.
        if [[ "${variant}" == fe_disaggregated ]]; then
            # shellcheck disable=SC1090
            source <(sed -n '/^function link_config_files()/,/^}/p' \
                "${RUNTIME_DIR}/fe/resource/fe_disaggregated_entrypoint.sh")
            link_config_files
        else
            # shellcheck disable=SC1090
            source <(sed -n '/^update_conf_from_configmap()/,/^}/p' \
                "${RUNTIME_DIR}/${component}/resource/${variant}_entrypoint.sh")
            update_conf_from_configmap
        fi
        test ! -L "${DORIS_HOME}/conf/${component}.conf"
        grep -q '^# projected config$' "${DORIS_HOME}/conf/${component}.conf"
        grep -q '^# original config$' "${DORIS_HOME}/conf/${component}.conf.bak"
        echo 'test_setting = true' >> "${DORIS_HOME}/conf/${component}.conf"
        test "$(wc -l < "${CONFIGMAP_MOUNT_PATH}/${component}.conf")" -eq 1
        if [[ "${variant}" == be_disaggregated ]]; then
            CONFIGMAP_MOUNT_PATH="${TEST_DIR}/unmounted"
            update_conf_from_configmap
            update_conf_from_configmap
            test "$(grep -c '^deploy_mode[[:space:]]*=' "${DORIS_HOME}/conf/be.conf")" -eq 1
        fi
    )
done

# Exercise the actual call order, not just the copy helper. A projected file
# replaces the image's fe.conf, so defaults must be applied after the copy.
(
    DORIS_HOME="${TEST_DIR}/cloud-fe-start"
    FE_CONFFILE="${DORIS_HOME}/conf/fe.conf"
    CONFIGMAP_MOUNT_PATH="${TEST_DIR}/cloud-fe-project"
    export MS_ENDPOINT=ms:5000
    export CLUSTER_ID=42
    mkdir -p "${DORIS_HOME}/conf" "${CONFIGMAP_MOUNT_PATH}"
    printf 'http_port = 8030\n' > "${FE_CONFFILE}"
    printf 'http_port = 8040\n' > "${CONFIGMAP_MOUNT_PATH}/fe.conf"
    chmod 444 "${CONFIGMAP_MOUNT_PATH}/fe.conf"
    entrypoint="${RUNTIME_DIR}/fe/resource/fe_disaggregated_entrypoint.sh"
    # shellcheck disable=SC1090
    source <(sed -n '/^parse_confval_from_fe_conf()/,/^}/p; /^function check_and_modify_fqdn_config()/,/^}/p; /^function add_cluster_info_to_conf()/,/^}/p; /^function link_config_files()/,/^}/p' "${entrypoint}")
    set -- fe-service
    # Match the literal positional argument in the entrypoint source.
    # shellcheck disable=SC1090,SC2016
    source <(sed -n '/^fe_addrs=\$1$/,/^# resolve password/p' "${entrypoint}")
    if ! grep -qx 'enable_fqdn_mode = true' "${FE_CONFFILE}"; then
        echo 'Disaggregated FE lost the default FQDN mode after installing the projected config' >&2
        exit 1
    fi
    grep -qx 'http_port = 8040' "${FE_CONFFILE}"
    grep -qx 'meta_service_endpoint=ms:5000' "${FE_CONFFILE}"
    CONFIGMAP_MOUNT_PATH="${TEST_DIR}/unmounted"
    # Match the literal positional argument in the entrypoint source.
    # shellcheck disable=SC1090,SC2016
    source <(sed -n '/^fe_addrs=\$1$/,/^# resolve password/p' "${entrypoint}")
    for property in enable_fqdn_mode meta_service_endpoint cluster_id deploy_mode; do
        test "$(grep -c "^${property}[[:space:]]*=" "${FE_CONFFILE}")" -eq 1
    done
    CONFIGMAP_MOUNT_PATH="${TEST_DIR}/cloud-fe-project"
    chmod u+w "${CONFIGMAP_MOUNT_PATH}/fe.conf"
    printf 'enable_fqdn_mode = false\n' >> "${CONFIGMAP_MOUNT_PATH}/fe.conf"
    chmod 444 "${CONFIGMAP_MOUNT_PATH}/fe.conf"
    # Match the literal positional argument in the entrypoint source.
    # shellcheck disable=SC1090,SC2016
    source <(sed -n '/^fe_addrs=\$1$/,/^# resolve password/p' "${entrypoint}")
    grep -qx 'enable_fqdn_mode = false' "${FE_CONFFILE}"
    test "$(grep -c '^enable_fqdn_mode[[:space:]]*=' "${FE_CONFFILE}")" -eq 1
)

# The same call order for the integrated FE. FE runs in FQDN mode unless fe.conf sets
# enable_fqdn_mode = false, the deprecated IP mode for Pods whose IPs never change.
(
    DORIS_HOME="${TEST_DIR}/fe-start"
    FE_CONFFILE="${DORIS_HOME}/conf/fe.conf"
    mkdir -p "${DORIS_HOME}/conf" "${TEST_DIR}/fe-project"
    entrypoint="${RUNTIME_DIR}/fe/resource/fe_entrypoint.sh"
    # shellcheck disable=SC1090
    source <(sed -n '/^parse_confval_from_fe_conf()/,/^}/p; /^function add_fqdn_config()/,/^}/p; /^warn_fqdn_mode_defaulted_for_meta()/,/^}/p; /^update_conf_from_configmap()/,/^}/p' "${entrypoint}")
    log="${TEST_DIR}/fe-start.log"
    log_stderr() { printf '%s\n' "$*" >> "${log}"; }
    # start_twice_expect <lines> <warning>: the enable_fqdn_mode lines of the effective
    # fe.conf after two starts, and whether FE with metadata warns that FQDN mode was added.
    start_twice_expect() {
        local lines i
        for i in 1 2; do
            unset FQDN_MODE_DEFAULTED
            : > "${log}"
            update_conf_from_configmap
            warn_fqdn_mode_defaulted_for_meta
        done
        lines=$(grep '^enable_fqdn_mode[[:space:]]*=' "${FE_CONFFILE}" || true)
        if [[ "${lines}" != "$1" ]]; then
            printf 'FE fe.conf sets [%s], expected [%s]\n' "${lines//$'\n'/; }" "$1" >&2
            exit 1
        fi
        if [[ "$(grep -c 'does not set enable_fqdn_mode, so FE starts in FQDN mode' "${log}")" != "$2" ]]; then
            printf 'expected %s metadata warnings in:\n%s\n' "$2" "$(cat "${log}")" >&2
            exit 1
        fi
    }
    project() {
        rm -f "${CONFIGMAP_MOUNT_PATH}/fe.conf"
        # shellcheck disable=SC2059
        printf "$@" > "${CONFIGMAP_MOUNT_PATH}/fe.conf"
        chmod 444 "${CONFIGMAP_MOUNT_PATH}/fe.conf"
    }

    printf 'http_port = 8030\n' > "${FE_CONFFILE}"
    CONFIGMAP_MOUNT_PATH="${TEST_DIR}/unmounted"
    start_twice_expect 'enable_fqdn_mode = true' 0

    # A ConfigMap without fe.conf leaves the image's fe.conf in place.
    CONFIGMAP_MOUNT_PATH="${TEST_DIR}/fe-project"
    printf '<configuration/>\n' > "${CONFIGMAP_MOUNT_PATH}/core-site.xml"
    start_twice_expect 'enable_fqdn_mode = true' 0
    grep -qx 'http_port = 8030' "${FE_CONFFILE}"

    # Earlier images used a projected fe.conf without the key as is, in IP mode.
    project 'http_port = 8040\n'
    start_twice_expect 'enable_fqdn_mode = true' 1
    grep -qx 'http_port = 8040' "${FE_CONFFILE}"
    project 'http_port = 8040\nenable_fqdn_mode = true\n'
    start_twice_expect 'enable_fqdn_mode = true' 0
    project 'http_port = 8040\nenable_fqdn_mode = false\n'
    start_twice_expect 'enable_fqdn_mode = false' 0
    grep -q 'sets enable_fqdn_mode = false, so FE identifies itself by its Pod IP (IP mode). IP mode is deprecated' "${log}"
)

echo 'Non-root projected configuration tests passed'

for variant in fe be be_disaggregated; do
    (
        component=${variant%%_*}
        DORIS_HOME="${TEST_DIR}/${variant} home"
        KRB5_MOUNT_PATH="${TEST_DIR}/${variant}-kerberos"
        KRB5_CONFIG="${TEST_DIR}/${variant}-etc/krb5.conf"
        export KEYTAB_MOUNT_PATH=
        export KEYTAB_FINAL_USED_PATH=
        mkdir -p "${KRB5_MOUNT_PATH}" "$(dirname "${KRB5_CONFIG}")"
        printf '[libdefaults]\n default_realm = TEST.LOCAL\n' > "${KRB5_MOUNT_PATH}/krb5.conf"
        ln -s "${DORIS_HOME}/conf/krb5.conf" "${KRB5_CONFIG}"
        chmod 555 "$(dirname "${KRB5_CONFIG}")"
        # shellcheck disable=SC1090
        source <(sed -n '/^mount_kerberos_config()/,/^}/p' \
            "${RUNTIME_DIR}/${component}/resource/${variant}_entrypoint.sh")
        mount_kerberos_config
        mount_kerberos_config
        test "$(readlink -f "${KRB5_CONFIG}")" = "$(readlink -f "${KRB5_MOUNT_PATH}/krb5.conf")"
        test -L "${DORIS_HOME}/conf/krb5.conf"
    )
done

echo 'Non-root Kerberos configuration tests passed'

(
    DORIS_HOME="${TEST_DIR}/ms"
    CONFIGMAP_PATH="${TEST_DIR}/ms-configmap"
    FDB_ENDPOINT='test:test@fdb:4500'
    mkdir -p "${DORIS_HOME}/ms/conf" "${CONFIGMAP_PATH}/..data"
    printf '# original config\n' > "${DORIS_HOME}/ms/conf/doris_cloud.conf"
    printf '# projected config\nfdb_cluster=old:old@old:4500\n' > "${CONFIGMAP_PATH}/..data/doris_cloud.conf"
    chmod 444 "${CONFIGMAP_PATH}/..data/doris_cloud.conf"
    ln -s '..data/doris_cloud.conf' "${CONFIGMAP_PATH}/doris_cloud.conf"
    printf '<configuration/>\n' > "${CONFIGMAP_PATH}/core-site.xml"
    # shellcheck disable=SC1090
    source <(sed -n '/^update_conf_from_configmap()/,/^}/p' \
        "${RUNTIME_DIR}/ms/resource/ms_disaggregated_entrypoint.sh")
    update_conf_from_configmap
    grep -q '^# original config$' "${DORIS_HOME}/ms/conf/doris_cloud.conf.bak"
    update_conf_from_configmap
    test ! -L "${DORIS_HOME}/ms/conf/doris_cloud.conf"
    test -L "${DORIS_HOME}/ms/conf/core-site.xml"
    grep -qx "fdb_cluster=${FDB_ENDPOINT}" "${DORIS_HOME}/ms/conf/doris_cloud.conf"
    test "$(grep -c '^fdb_cluster=' "${DORIS_HOME}/ms/conf/doris_cloud.conf")" -eq 1
    grep -qx 'fdb_cluster=old:old@old:4500' "${CONFIGMAP_PATH}/doris_cloud.conf"
    echo 'test_setting = true' >> "${DORIS_HOME}/ms/conf/doris_cloud.conf"

    # Without a ConfigMap, repeated starts replace the endpoint in the image config.
    CONFIGMAP_PATH="${TEST_DIR}/no-configmap"
    FDB_ENDPOINT='new:new@new-fdb:4500'
    update_conf_from_configmap
    update_conf_from_configmap
    grep -qx "fdb_cluster=${FDB_ENDPOINT}" "${DORIS_HOME}/ms/conf/doris_cloud.conf"
    test "$(grep -c '^fdb_cluster=' "${DORIS_HOME}/ms/conf/doris_cloud.conf")" -eq 1
    unset FDB_ENDPOINT
    update_conf_from_configmap
    grep -qx 'fdb_cluster=new:new@new-fdb:4500' "${DORIS_HOME}/ms/conf/doris_cloud.conf"
)

echo 'Non-root MS configuration tests passed'
