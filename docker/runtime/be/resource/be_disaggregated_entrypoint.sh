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


# the fe query port for mysql.
FE_QUERY_PORT=${FE_QUERY_PORT:-9030}
# timeout for probe fe master.
PROBE_TIMEOUT=60
# interval time to probe fe.
PROBE_INTERVAL=2
# rpc port for fe communicate with be.
HEARTBEAT_PORT=9050
# timeout for fqdn ready check.
DNS_READY_TIMEOUT=${DNS_READY_TIMEOUT:-120}
# interval for fqdn ready check.
DNS_READY_INTERVAL=${DNS_READY_INTERVAL:-2}
# fqdn or ip
MY_SELF=
MY_IP=${POD_IP:-$(hostname -I | awk '{print $1}')}
MY_HOSTNAME=`hostname -f`
DORIS_ROOT=${DORIS_ROOT:-"/opt/apache-doris"}
# if config secret for basic auth about operate node of doris, the path must be `/etc/basic_auth`. This is set by operator and the key of password must be `password`.
AUTH_PATH="/etc/basic_auth"
DORIS_HOME=${DORIS_ROOT}/be
BE_CONFIG=$DORIS_HOME/conf/be.conf

DB_ADMIN_USER=${USER:-"root"}

DB_ADMIN_PASSWD=$PASSWD

#the latest compute group name.
COMPUTE_GROUP_NAME=${COMPUTE_GROUP_NAME}

STATEFULSET_NAME=${STATEFULSET_NAME}

ENABLE_WORKLOAD_GROUP=${ENABLE_WORKLOAD_GROUP:-false}
WORKLOAD_GROUP_PATH="/sys/fs/cgroup/cpu/doris"
TERMINATING_SENTINEL_PATH=${TERMINATING_SENTINEL_PATH:-"/var/run/doris-operator/terminating"}

# enable_tls specify use tls connection or not.
ENABLE_TLS=

# tls_certificate_path specify the client certificate
TLS_PRIVATE_KEY_PATH=

# tls_certificate_path specify the path of public crt.
TLS_CERTIFICATE_PATH=

#tls_ca_certificate_path specify the path of root ca.
TLS_CA_CERTIFICATE_PATH=

log_stderr()
{
    echo "[`date`] $@" >&2
}

exit_if_terminating_sentinel_exists()
{
    if [[ -f "$TERMINATING_SENTINEL_PATH" ]]; then
        log_stderr "[info] terminating sentinel detected at $TERMINATING_SENTINEL_PATH, skip starting BE in terminating pod."
        exit 0
    fi
}

# start workload
function add_workloadgroup_config()
{
    if [[ "x$ENABLE_WORKLOAD_GROUP" == "xtrue" ]]; then
          echo "doris_cgroup_cpu_path = $WORKLOAD_GROUP_PATH" >> ${DORIS_HOME}/conf/be.conf
    fi
}

# add cpu limit config from environment variable BE_CPU_LIMIT(pod`s cpu limit)
function add_cpu_limit_config()
{
    if [[ -n "${BE_CPU_LIMIT}" ]]; then
        echo "# num_cores setting"
        echo "num_cores = ${BE_CPU_LIMIT}" >> ${DORIS_HOME}/conf/be.conf
    fi
}

# Install the projected config before setting the cloud deployment mode.
update_conf_from_configmap()
{
    if [[ -d "${CONFIGMAP_MOUNT_PATH:-}" ]]; then
        local source target file
        for source in "${CONFIGMAP_MOUNT_PATH}"/*; do
            [[ -e "${source}" ]] || continue
            file=${source##*/}
            target="${DORIS_HOME}/conf/${file}"
            if [[ -e "${target}" || -L "${target}" ]]; then
                mv -fT -- "${target}" "${target}.bak" || return 1
            fi
            if [[ "${file}" == be.conf ]]; then
                cp -- "${source}" "${target}" && chmod u+w "${target}" || return 1
            else
                ln -sfT -- "${source}" "${target}" || return 1
            fi
        done
    fi

    local config="${DORIS_HOME}/conf/be.conf"
    sed -i -E '/^[[:space:]]*deploy_mode[[:space:]]*=/d; /^########## doris-operator automatically adds ##########$/d' "${config}" || return 1
    if [[ -n "$(tail -c 1 -- "${config}")" ]]; then
        printf '\n' >> "${config}"
    fi
    printf '########## doris-operator automatically adds ##########\ndeploy_mode = cloud\n' >> "${config}"
}

# resolve password for root
resolve_password_from_secret()
{
    if [[ -f "$AUTH_PATH/password" ]]; then
        DB_ADMIN_PASSWD=`cat $AUTH_PATH/password`
    fi
    if [[ -f "$AUTH_PATH/username" ]]; then
        DB_ADMIN_USER=`cat $AUTH_PATH/username`
    fi
}

show_backends_with_tls(){
    local svc=$1
    backends=`timeout 15 mysql --ssl-mode=VERIFY_CA --tls-version="TLSv1.2" --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -uroot --skip-column-names --batch -e 'SHOW BACKENDS;' 2>&1`
    log_stderr "[info] use root no password show backends result $backends ."
    if echo $backends | grep -w "1045" | grep -q -w "28000" &>/dev/null; then
        log_stderr "[info] use username and password that configured to show backends."
        backends=`timeout 15 mysql --ssl-mode=VERIFY_CA --tls-version="TLSv1.2" --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u$DB_ADMIN_USER -p$DB_ADMIN_PASSWD --skip-column-names --batch -e 'SHOW BACKENDS;'`
    fi

    echo "$backends"
}

# get all backends info to check self exist or not.
show_backends_with_no_tls(){
    local svc=$1
    backends=`timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -uroot --skip-column-names --batch -e 'SHOW BACKENDS;' 2>&1`
    log_stderr "[info] use root no password show backends result $backends ."
    if echo $backends | grep -w "1045" | grep -q -w "28000" &>/dev/null; then
        log_stderr "[info] use username and password that configured to show backends."
        backends=`timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u$DB_ADMIN_USER -p$DB_ADMIN_PASSWD --skip-column-names --batch -e 'SHOW BACKENDS;'`
    fi

    echo "$backends"
}

show_backends()
{
    if [[ "$ENABLE_TLS" == "true" ]]; then
        show_backends_with_tls $1
    else
        show_backends_with_no_tls $1
    fi
}

show_frontends_with_no_tls()
{
    local addr=$1
    frontends=`timeout 15 mysql --connect-timeout 2 -h $addr -P $FE_QUERY_PORT -uroot --batch -e 'show frontends;' 2>&1`
    log_stderr "[info] use root no password show frontends result $frontends ."
    if echo $frontends | grep -w "1045" | grep -q -w "28000" &>/dev/null; then
        log_stderr "[info] use username and passwore that configured to show frontends."
        frontends=`timeout 15 mysql --connect-timeout 2 -h $addr -P $FE_QUERY_PORT -u$DB_ADMIN_USER -p$DB_ADMIN_PASSWD --batch -e 'show frontends;'`
    fi

    echo "$frontends"
}

show_frontends_with_tls()
{
    local addr=$1
    frontends=`timeout 15 mysql --ssl-mode=VERIFY_CA --tls-version="TLSv1.2" --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --connect-timeout 2 -h $addr -P $FE_QUERY_PORT -uroot --batch -e 'show frontends;' 2>&1`
    log_stderr "[info] use root no password show frontends result $frontends ."
    if echo $frontends | grep -w "1045" | grep -q -w "28000" &>/dev/null; then
        log_stderr "[info] use username and password that configured to show frontends."
        frontends=`timeout 15 mysql --ssl-mode=VERIFY_CA --tls-version="TLSv1.2" --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --connect-timeout 2 -h $addr -P $FE_QUERY_PORT -u$DB_ADMIN_USER -p$DB_ADMIN_PASSWD --batch -e 'show frontends;'`
    fi

    echo "$frontends"
}

# get all registered fe in cluster, for check the fe have `MASTER`.
function show_frontends()
{
    if [[ "$ENABLE_TLS" == "true" ]]; then
        show_frontends_with_tls $1
    else
        show_frontends_with_no_tls $1
    fi
}

#parse the `$BE_CONFIG` file, passing the key need resolve as parameter.
parse_confval_from_conf()
{
    local confkey=$1

    esc_key=$(printf '%s\n' "$confkey" | sed 's/[[\.*^$()+?{|]/\\&/g')
    local confvalue=$(
        grep -v '^[[:space:]]*#' "$BE_CONFIG" |
        grep -E "^[[:space:]]*${esc_key}[[:space:]]*=" |
        tail -n1 |
        sed -E 's/^[[:space:]]*[^=]+[[:space:]]*=[[:space:]]*//' |
        sed -E 's/[[:space:]]*#.*$//' |
        sed -E 's/^[[:space:]]+|[[:space:]]+$//g'
    )
    log_stderr "[info] read 'be.conf' config [ $confkey: $confvalue]"
    echo "$confvalue"
}

# parse `heartbeat_port` and set `my_self` as `deploy_mode`. deploy_mode=IP,FQDN
collect_env_info()
{
    # heartbeat_port from conf file
    local heartbeat_port=`parse_confval_from_conf "heartbeat_service_port"`
    if [[ "x$heartbeat_port" != "x" ]] ; then
        HEARTBEAT_PORT=$heartbeat_port
    fi

    if [[ "x$HOST_TYPE" == "xIP" ]] ; then
        MY_SELF=$MY_IP
    else
        MY_SELF=$MY_HOSTNAME
    fi
}

wait_for_fqdn_ready()
{
    if [[ "x$HOST_TYPE" == "xIP" ]] ; then
        return 0
    fi

    local fqdn=$MY_HOSTNAME
    local start=`date +%s`
    while true
    do
        if getent hosts "$fqdn" >/dev/null 2>&1 || nslookup "$fqdn" >/dev/null 2>&1 ; then
            log_stderr "[info] fqdn $fqdn is ready."
            return 0
        fi

        local now=`date +%s`
        let "expire=start+DNS_READY_TIMEOUT"
        if [[ $expire -le $now ]] ; then
            log_stderr "[error] timeout waiting fqdn ready: $fqdn"
            return 1
        fi

        log_stderr "[info] fqdn $fqdn not ready, sleep ${DNS_READY_INTERVAL}s ..."
        sleep $DNS_READY_INTERVAL
    done
}

parse_tls_connection_variables()
{
    ENABLE_TLS=$(parse_confval_from_conf "enable_tls")
    TLS_PRIVATE_KEY_PATH=$(parse_confval_from_conf "tls_private_key_path")
    TLS_CERTIFICATE_PATH=$(parse_confval_from_conf "tls_certificate_path")
    TLS_CA_CERTIFICATE_PATH=$(parse_confval_from_conf "tls_ca_certificate_path")
}

get_compute_group_name_with_tls()
{
    local pod_0_fqdn=$1
    local fe_host=$2
    local compute_group_name
    if [[ "x$DB_ADMIN_PASSWD" == "x" ]]; then
        compute_group_name=`./dorisctl get node "${pod_0_fqdn}" --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --fe-host "${fe_host}" --user $DB_ADMIN_USER --query-port $FE_QUERY_PORT -o custom-columns=tag.compute_group_name`
    else
        compute_group_name=`./dorisctl get node "${pod_0_fqdn}"  --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --fe-host "${fe_host}" --user $DB_ADMIN_USER --password $DB_ADMIN_PASSWD --query-port $FE_QUERY_PORT -o custom-columns=tag.compute_group_name`
    fi
    echo $compute_group_name
}

get_compute_group_name_with_no_tls()
{
    local pod_0_fqdn=$1
    local fe_host=$2
    local compute_group_name
    if [[ "x$DB_ADMIN_PASSWD" == "x" ]]; then
        compute_group_name=`./dorisctl get node "${pod_0_fqdn}" --fe-host "${fe_host}" --user $DB_ADMIN_USER --query-port $FE_QUERY_PORT -o custom-columns=tag.compute_group_name`
    else
        compute_group_name=`./dorisctl get node "${pod_0_fqdn}" --fe-host "${fe_host}" --user $DB_ADMIN_USER --password $DB_ADMIN_PASSWD --query-port $FE_QUERY_PORT -o custom-columns=tag.compute_group_name`
    fi
    echo $compute_group_name
}

get_compute_group_name_use_ctl()
{
    local pod_0_fqdn=$1
    local fe_host=$2
    if [[ "$ENABLE_TLS" == "true" ]]; then
        get_compute_group_name_with_tls "$pod_0_fqdn" "$fe_host"
    else
        get_compute_group_name_with_no_tls "$pod_0_fqdn" "$fe_host"
    fi
}

# get compute group name use the file that contains the statefulset and compute_group_id response, if not exists, use config `COMPUTE_GROUP_CONFIG`.
function get_compute_group_name()
{
    local fe_host=$1
    if [[ ! -f ${DORIS_ROOT}/dorisctl ]]; then
        log_stderr "${DORIS_ROOT}/dorisctl not exist, use the COMPUTE_GROUP_NAME environment as compute group name."
        # echo for check get success or not.
        return 0
    fi

    local pod_index=`echo $MY_HOSTNAME | awk -F'.' '{print $1}' | awk -F '-' '{print $NF}'`
    if [[ "$pod_index" -eq 0 ]]; then
        log_stderr "when first deploying, the first pod use the COMPUTE_GROUP_NAME environment as compute group name."
        return 0
    fi
    if [[ "x$HOST_TYPE" == "xIP" ]]; then
        log_stderr "IP mode uses the COMPUTE_GROUP_NAME environment as compute group name."
        return 0
    fi

    local pod_name=`echo $MY_HOSTNAME | awk -F'.' '{print $1}'`
    local pod_0_name=${STATEFULSET_NAME}"-0"
    local pod_0_fqdn=`echo $MY_HOSTNAME | sed "s|${pod_name}|${pod_0_name}|g"`
    local compute_group_name=$(get_compute_group_name_use_ctl "$pod_0_fqdn" "$fe_host")
    if [[ "x$compute_group_name" != "x" ]];then
        log_stderr "use the first deployed pod's fqdn find the compute group name ${compute_group_name} ."
        COMPUTE_GROUP_NAME=${compute_group_name}
    else
       log_stderr "get compute group name failed, use the config value, if first deploying may be waiting the first pod ready."
       return 1
    fi
    return 0
}

create_account_with_no_tls()
{
    master=$1
    users=`mysql --connect-timeout 2 -h $master -P $FE_QUERY_PORT -uroot --skip-column-names --batch -e 'SHOW ALL GRANTS;' 2>&1`
    if echo $users | grep -w "1045" | grep -q -w "28000" &>/dev/null; then
        log_stderr "the 'root' account have set password! not need auto create management account."
        return 0
    fi
    if echo $users | awk '{print $1}' | grep -q -w "$DB_ADMIN_USER" &>/dev/null; then
       log_stderr "the $DB_ADMIN_USER have exist in doris."
       return 0
    fi
    mysql --connect-timeout 2 -h $master -P$FE_QUERY_PORT -uroot --skip-column-names --batch -e "CREATE USER '$DB_ADMIN_USER' IDENTIFIED BY '$DB_ADMIN_PASSWD';GRANT NODE_PRIV ON *.*.* TO $DB_ADMIN_USER;" 2>&1
    log_stderr "created new account and grant NODE_PRIV!"
}

create_account_with_tls()
{
    master=$1
    users=`mysql --ssl-mode=VERIFY_CA --tls-version="TLSv1.2" --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --connect-timeout 2 -h $master -P $FE_QUERY_PORT -uroot --skip-column-names --batch -e 'SHOW ALL GRANTS;' 2>&1`
    if echo $users | grep -w "1045" | grep -q -w "28000" &>/dev/null; then
        log_stderr "the 'root' account have set password! not need auto create management account."
        return 0
    fi
    if echo $users | awk '{print $1}' | grep -q -w "$DB_ADMIN_USER" &>/dev/null; then
       log_stderr "the $DB_ADMIN_USER have exist in doris."
       return 0
    fi
    mysql --ssl-mode=VERIFY_CA --tls-version="TLSv1.2" --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --connect-timeout 2 -h $master -P$FE_QUERY_PORT -uroot --skip-column-names --batch -e "CREATE USER '$DB_ADMIN_USER' IDENTIFIED BY '$DB_ADMIN_PASSWD';GRANT NODE_PRIV ON *.*.* TO $DB_ADMIN_USER;" 2>&1
    log_stderr "created new account and grant NODE_PRIV!"
}

# create the adminastrater account when first deploying.
function create_account()
{
    if [[ "$ENABLE_TLS" == "true" ]]; then
        create_account_with_tls $1
    else
        create_account_with_no_tls $1
    fi
}

add_self_as_backend_with_no_tls()
{
    local add_sql=$1
    log_stderr "[info] add backend sql: $add_sql"
    add_result=`timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -uroot --skip-column-names --batch -e "$add_sql" 2>&1`
    add_status=$?
    if echo $add_result | grep -w "1045" | grep -q -w "28000" &>/dev/null ; then
        add_result=`timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u$DB_ADMIN_USER -p$DB_ADMIN_PASSWD --skip-column-names --batch -e "$add_sql" 2>&1`
        add_status=$?
    fi
    log_stderr "[info] add backend result: $add_result"
    if [[ $add_status -ne 0 ]]; then
        log_stderr "[error] add backend failed with status $add_status."
        return $add_status
    fi
}

add_self_as_backend_with_tls()
{
    local add_sql=$1
    log_stderr "[info] add backend sql: $add_sql"
    add_result=`timeout 15 mysql --ssl-mode=VERIFY_CA --tls-version="TLSv1.2" --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -uroot --skip-column-names --batch -e "$add_sql" 2>&1`
    add_status=$?
    if echo $add_result | grep -w "1045" | grep -q -w "28000" &>/dev/null ; then
        add_result=`timeout 15 mysql --ssl-mode=VERIFY_CA --tls-version="TLSv1.2" --ssl-ca=$TLS_CA_CERTIFICATE_PATH --ssl-cert=$TLS_CERTIFICATE_PATH --ssl-key=$TLS_PRIVATE_KEY_PATH --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u$DB_ADMIN_USER -p$DB_ADMIN_PASSWD --skip-column-names --batch -e "$add_sql" 2>&1`
        add_status=$?
    fi
    log_stderr "[info] add backend result: $add_result"
    if [[ $add_status -ne 0 ]]; then
        log_stderr "[error] add backend failed with status $add_status."
        return $add_status
    fi
}

add_self_as_backend()
{
    if [[ "$ENABLE_TLS" == "true" ]]; then
        add_self_as_backend_with_tls "$1"
    else
        add_self_as_backend_with_no_tls "$1"
    fi
}

# add my self in fe, if config user and password not exist, create the account.
function first_deploy_start()
{
    local svc=$1
    local deadline memlist fe_memlist add_result=""
    local waiting_for_visibility=false
    deadline=$(($(date +%s) + PROBE_TIMEOUT))

    while true
    do
        # SHOW BACKENDS --batch returns BackendId, Host and HeartbeatPort first.
        # A different port on the same host is a different BE.
        memlist=$(show_backends "$svc")
        if awk -F '\t' -v ip="$MY_IP" -v host="$MY_HOSTNAME" -v port="$HEARTBEAT_PORT" \
            -v group="$requested_group" '
            $2 != "" && ($2 == ip || $2 == host) && $3 == port {
                # After ADD, reject a conflicting compute group in the Tag column.
                # Older FEs may omit the group or use its former name.
                if (group != "" && match($20, /"(compute_group_name|cloud_cluster_name)" *: *"[^"]*"/)) {
                    split(substr($20, RSTART, RLENGTH), parts, /"/)
                    if (parts[4] != group) next
                }
                found = 1
            }
            END { exit !found }
        ' <<< "$memlist"; then
            log_stderr "[info] Backend $MY_SELF:$HEARTBEAT_PORT is visible on FE $svc."
            return 0
        fi

        # Bound every retry, including leader and compute group discovery.
        if (( $(date +%s) >= deadline )); then
            log_stderr "[error] Timed out waiting for $MY_SELF:$HEARTBEAT_PORT on FE $svc. Last ADD result: $add_result"
            return 1
        fi
        if [[ $waiting_for_visibility == true ]]; then
            sleep "$PROBE_INTERVAL"
            continue
        fi

        # check fe cluster have master, if fe have not master wait.
        fe_memlist=`show_frontends $svc`
        local pos=`echo "$fe_memlist" | grep '\<IsMaster\>' | awk -F '\t' '{for(i=1;i<NF;i++) {if ($i == "IsMaster") print i}}'`
        local leader=`echo "$fe_memlist" | grep '\<FOLLOWER\>' | awk -v p="$pos" -F '\t' '{if ($p=="true") print $2}'`
        log_stderr "'IsMaster' sequence in columns is $pos master=$leader ."

        if [[ "x$leader" == "x" ]]; then
            log_stderr "[info] resolve the eighth column for finding master !"
            leader=`echo "$fe_memlist" | grep '\<FOLLOWER\>' | awk -F '\t' '{if ($8=="true") print $2}'`
        fi
        if [[ "x$leader" == "x" ]]; then
            # compatible 2.1.0
            log_stderr "[info] resoluve the ninth column for finding master!"
            leader=`echo "$fe_memlist" | grep '\<FOLLOWER\>' | awk -F '\t' '{if ($9=="true") print $2}'`
        fi

        if [[ "x$leader" != "x" ]]; then
            # find the right compute group name to register myself.
            log_stderr "find the right compute group name to register myself."
            # use return to check success or not ,if use echo the COMPUTE_GROUP_NAME assign not effect out function.
            if ! get_compute_group_name "$svc"; then
                log_stderr "use first deploed pod's fqdn find compute group name failed. sleep 2s..."
                sleep $PROBE_INTERVAL
                continue
            fi

            local add_sql="ALTER SYSTEM ADD BACKEND \"$MY_SELF:$HEARTBEAT_PORT\""
            if [[ $COMPUTE_GROUP_NAME != "" ]]; then
                add_sql=$add_sql" properties(\"tag.compute_group_name\"=\"$COMPUTE_GROUP_NAME\");"
            fi
            create_account $leader
            log_stderr "[info] myself ($MY_SELF:$HEARTBEAT_PORT)  not exist in FE and fe have leader register myself into fe."
            # The operator may have registered this endpoint in the meta service
            # before the FE has refreshed its backend list. Poll without issuing
            # another ADD, but still fail over immediately on unrelated errors.
            if ! add_self_as_backend "$add_sql" &&
                    [[ $add_result != *"compute node endpoint has been added"* ]]; then
                return 1
            fi
            requested_group=$COMPUTE_GROUP_NAME
            waiting_for_visibility=true
        fi
        log_stderr "[info] sleep 2s, next time to check myself in fe..."
        sleep $PROBE_INTERVAL
    done
}

# check be exist or not, if exist return 0, or register self in fe cluster. when all fe address failed exit script.
# `xxx1:port,xxx2:port` as parameter to function.
function check_and_register()
{
    # Keep the group selected for ADD when checking the next FE.
    local requested_group=""
    addrs=$1
    local addrArr=(${addrs//,/ })
    for addr in ${addrArr[@]}
    do
        if first_deploy_start $addr; then
            return 0
        fi
    done

    log_stderr "[error] Could not confirm backend $MY_SELF:$HEARTBEAT_PORT on any configured FE."
    return 1
}

# when start workload group resource control, should pre mkdir the directory `/sys/fs/cgroup/cpu/doris`
function make_dir_for_workloadgroup() {
    output=$(cat /proc/filesystems | grep cgroup)
    if [ -z "$output" ]; then
        log_stderr "[error] The host machine does not have cgroup installed, so the workload group function will be limited."
        exit 1
    fi

    mkdir -p /sys/fs/cgroup/cpu/doris
    chmod 770 /sys/fs/cgroup/cpu/doris
    chown -R root:root /sys/fs/cgroup/cpu/doris

    if [[ -f "/sys/fs/cgroup/cgroup.controllers" ]]; then
        log_stderr "[info] The host machine cgroup version: v2."
        chmod a+w /sys/fs/cgroup/cgroup.procs
    else
        log_stderr "[info] The host machine cgroup version: v1."
    fi
}

# kerberos
mount_kerberos_config()
{
    if [[ ! -n "$KRB5_MOUNT_PATH" ]]; then
        return
    fi

    KRB5_CONFIG_DIR=$(dirname "$KRB5_CONFIG")
    # Resolve only the first link: the conf file may already link to a read-only ConfigMap.
    if [[ -L "$KRB5_CONFIG" ]]; then
        local config_link
        config_link=$(readlink "$KRB5_CONFIG")
        if [[ "$config_link" == /* ]]; then
            KRB5_CONFIG_DIR=$(dirname "$config_link")
        else
            KRB5_CONFIG_DIR="$KRB5_CONFIG_DIR/$(dirname "$config_link")"
        fi
    fi
    # If the krb5 directory does not exist, need to create it.
    if [[ ! -d "$KRB5_CONFIG_DIR" ]]; then
        log_stderr "[info] Creating krb5 directory: $KRB5_CONFIG_DIR"
        mkdir -p "$KRB5_CONFIG_DIR"
    fi

    log_stderr "[info] Creating krb5 symlinks for each file from $KRB5_MOUNT_PATH to $KRB5_CONFIG_DIR"
    # The files under KRB5_MONT_PATH are soft links from other directories. Therefore, a for loop is needed to directly soft link the files.
    for file in "$KRB5_MOUNT_PATH"/*; do
        if [ -e "$file" ]; then
            filename=$(basename "$file")
            log_stderr "[info] Creating krb5 symlink for $filename"
            ln -sf "$file" "$KRB5_CONFIG_DIR/$filename"
        fi
    done

    if [[ "$KEYTAB_MOUNT_PATH" == "$KEYTAB_FINAL_USED_PATH" ]]; then
        log_stderr "[info] KEYTAB_MOUNT_PATH is same as KEYTAB_FINAL_USED_PATH, skip creating symlinks"
        return
    fi

    # If the keytab directory does not exist, need to create it.
    if [[ ! -d "$KEYTAB_FINAL_USED_PATH" ]]; then
        log_stderr "[info] Creating keytab directory: $KEYTAB_FINAL_USED_PATH"
        mkdir -p "$KEYTAB_FINAL_USED_PATH"
    fi

    log_stderr "[info] Creating keytab symlinks for each file from $KEYTAB_MOUNT_PATH to $KEYTAB_FINAL_USED_PATH"
    # The files under KEYTAB_MOUNT_PATH are soft links from other directories. Therefore, a for loop is needed to directly soft link the files.
    for file in "$KEYTAB_MOUNT_PATH"/*; do
        if [ -e "$file" ]; then
            filename=$(basename "$file")
            log_stderr "[info] Creating keytab symlink for $filename"
            ln -sf "$file" "$KEYTAB_FINAL_USED_PATH/$filename"
        fi
    done
}

function post_exit() {
    local log_dir=`parse_confval_from_conf "LOG_DIR"`
    if [[ x"$log_dir" == "x" ]]; then
        log_dir="/opt/apache-doris/be/log"
    fi

    if ls | grep "core"  &>/dev/null; then
        local log_replace_var_dir=`eval echo ${log_dir}`
        `ls $log_replace_var_dir | grep "core" | xargs -I {} rm $log_replace_var_dir/{}`
        `ls /opt/apache-doris/ | grep "core" | xargs -I {} mv {} $log_replace_var_dir`
    fi
}

# be_disaggregated_prestop.sh writes its PID to this file before it stops the BE. The container
# ends when this script exits, and kubelet then kills a hook that is still running and reports
# FailedPreStopHook (exit code 137), although the BE stopped gracefully. stop_be.sh notices the
# exit within 2 seconds, so wait for the hook, but not longer than PRESTOP_WAIT_SECONDS.
wait_for_prestop_hook()
{
    local hook_pid deadline
    hook_pid=$(cat "$DORIS_HOME/bin/prestop.pid" 2>/dev/null)
    if [[ ! "$hook_pid" =~ ^[0-9]+$ ]]; then
        return 0
    fi
    deadline=$(($(date +%s) + ${PRESTOP_WAIT_SECONDS:-30}))
    while kill -0 "$hook_pid" 2>/dev/null; do
        if [[ $(date +%s) -ge $deadline ]]; then
            log_stderr "[warn] the preStop hook (pid $hook_pid) is still running, exit anyway."
            return 0
        fi
        sleep 0.2
    done
    log_stderr "[info] the preStop hook (pid $hook_pid) has finished."
}


# scripts start position.
exit_if_terminating_sentinel_exists

fe_addrs=$1
if [[ "x$fe_addrs" == "x" ]]; then
    echo "need fe address as paramter!"
    echo "  Example $0 <fe_addr>"
    exit 1
fi

if [[ "x$ENABLE_WORKLOAD_GROUP" == "xtrue" ]]; then
      log_stderr '[info] Enable workload group !'
      make_dir_for_workloadgroup
fi


# pre check for starting
if cat /proc/cpuinfo | grep -q "avx2" &>/dev/null; then
    log_stderr "[info] the host machine support avx2 instruction set."
else
    log_stderr "[info] the host machine not support avx2 instruction set."
fi

update_conf_from_configmap || exit 1
add_workloadgroup_config
add_cpu_limit_config
mount_kerberos_config
# resolve password for root to manage nodes in doris.
resolve_password_from_secret
# parse tls connection variables, if config `enbale_tls=true`, use tls connection to manage node.
parse_tls_connection_variables
collect_env_info
wait_for_fqdn_ready || exit 1
./doris-debug --component be
#add_self $fe_addr || exit $?
check_and_register $fe_addrs || exit 1
ulimit -c unlimited
log_stderr "run start_be.sh"
# the server will start in the current terminal session, and the log output and console interaction will be printed to that terminal
$DORIS_HOME/bin/start_be.sh --console
# Keep the exit code: a failed start (for example a failed startup check) must not end the
# container with the status of post_exit, which Kubernetes shows as Completed.
be_exit_code=$?
log_stderr "run post_exit"
post_exit
wait_for_prestop_hook
log_stderr "[info] start_be.sh exited with code $be_exit_code."
exit $be_exit_code
