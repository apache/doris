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

# Both Kubernetes entrypoints supply the resolved management login, TLS
# settings and log_stderr. The image is built from this component's directory.
# shellcheck disable=SC2154

# The global option files still apply. Read the user's options before the
# management password so that a stale default cannot replace the mounted one.
# Only this child skips the implicit second read of the home and login files.
management_options() {
    local password=${DB_ADMIN_PASSWD//\\/\\\\}
    password=${password//\"/\\\"}
    password=${password//$'\n'/\\n}
    password=${password//$'\r'/\\r}
    if [[ -n "${HOME}" && -r "${HOME}/.my.cnf" ]]; then
        printf '!include %s/.my.cnf\n' "${HOME}"
    fi
    printf '[client]\npassword="%s"\n' "${password}"
}

management_mysql() {
    # Use a pipe so neither process arguments nor a temporary file contain
    # the password. Keep the file descriptor open through timeout.
    HOME=/dev/null MYSQL_TEST_LOGIN_FILE=/dev/null/disabled timeout 15 mysql \
        --defaults-extra-file=<(management_options) --user="${DB_ADMIN_USER}" "$@"
}

# Retry connection failures during leader election. A rejected login
# must not leave the BE waiting indefinitely for a leader.
show_membership() {
    local host=$1 result
    shift
    local -a mysql_opts=(--connect-timeout 2 -h "${host}" -P "${FE_QUERY_PORT}" --batch "$@")
    if [[ ${ENABLE_TLS} == true ]]; then
        mysql_opts+=(--ssl-mode=VERIFY_CA --tls-version=TLSv1.2 --ssl-ca="${TLS_CA_CERTIFICATE_PATH}"
            --ssl-cert="${TLS_CERTIFICATE_PATH}" --ssl-key="${TLS_PRIVATE_KEY_PATH}")
    fi
    local attempt status deadline=$((SECONDS + PROBE_TIMEOUT))
    for ((attempt = 1; ; attempt++)); do
        status=0
        result=$(timeout 15 mysql -uroot "${mysql_opts[@]}" 2>&1) || status=$?
        if (( status == 0 )); then
            printf '%s\n' "${result}"
            return 0
        fi
        case "${result}" in
            *'ERROR 2002 ('*|*'ERROR 2003 ('*|*'ERROR 2005 ('*)
                # Only an unreachable service on the first probe can mean
                # the cluster does not exist. A previous reply proves it does.
                if (( attempt == 1 )); then
                    log_stderr "[info] Waiting for ${host} to accept MySQL connections."
                    return 0
                fi ;;
            *'ERROR 1045 (28000)'*|*'ERROR 1820 (HY000)'*)
                status=0
                result=$(management_mysql "${mysql_opts[@]}" 2>&1) || status=$?
                if (( status == 0 )); then
                    printf '%s\n' "${result}"
                    return 0
                fi ;;
            *) : ;;
        esac
        # Without a master, an FE refuses SHOW, or tries to forward it until
        # timeout stops the client with status 124. A follower may also lose
        # its connection to a restarted master. Keep asking: each exit of the
        # container delays its next start, up to five minutes. Retry only
        # read-only discovery queries.
        case "${status} ${result}" in
            '124 '*|*'ERROR 1105 ('*|*'ERROR 200'[2356]' ('*|*'ERROR 2013 ('*)
                if (( SECONDS < deadline )); then
                    log_stderr "[info] Retrying membership query on ${host}."
                    sleep "${PROBE_INTERVAL}"
                    continue
                fi ;;
            *) : ;;
        esac
        break
    done
    # Never feed client diagnostics into the membership parser. Only log the
    # error number, since client option errors can contain credential values.
    if [[ ${result} =~ ERROR[[:space:]]+([0-9]+) ]]; then
        log_stderr "[error] Membership query on ${host} failed with MySQL error ${BASH_REMATCH[1]}."
    elif (( status == 124 )); then
        log_stderr "[error] Membership query on ${host} got no answer."
    fi
    if [[ ${result} == *'ERROR 1045 (28000)'* || ${result} == *'ERROR 1820 (HY000)'* ]]; then
        log_stderr "[error] Check the management credentials. For a new cluster, initialize root on FE-0 before registering nodes."
    else
        log_stderr "[error] Check FE availability, the MySQL client, TLS settings and membership permissions on ${host}."
    fi
    return 1
}

# A node can be registered although SHOW BACKENDS does not list it yet, for
# example if its container restarted right after ADD. The caller then waits
# for the node to be listed, as it does after an accepted ADD.
already_registered() {
    case "$1" in
        *'Same backend already exists'*|*'compute node endpoint has been added'*)
            log_stderr "[info] This node is already registered. Waiting for SHOW BACKENDS to list it."
            return 0 ;;
        *) return 1 ;;
    esac
}

show_frontends() {
    show_membership "$1" -e 'SHOW FRONTENDS;'
}

show_backends() {
    show_membership "$1" --skip-column-names -e 'SHOW BACKENDS;'
}
