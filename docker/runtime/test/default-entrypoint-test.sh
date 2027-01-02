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

# Checks the default entry scripts of the FE and BE images, init_fe.sh and entry_point.sh with
# init_be.sh, which `docker run` and docker compose use:
# - node addresses may be IP addresses (IP mode, as before) or host names (FQDN mode), not both;
# - in FQDN mode the FE writes enable_fqdn_mode on every start, nodes register by host name, and
#   a node whose host name does not match its address stops with a message;
# - the conf block from FE_CONFIG_EXTRA, BE_CONFIG_EXTRA and FE_HEAP is replaced on every start;
# - registration goes through any FE that answers, and nodes are matched by whole host names;
# - the BE entry script waits until an FE lists the BE as alive, longer in FQDN mode, and gives up
#   at once when the BE has ended.
#
# The functions of the scripts run against a fake FE (the mysql command), fake name resolution
# (hostname, getent) and fake start scripts, so the tests need neither Docker nor Doris.

# Most variables here are read or set by the functions of the entry scripts, which are loaded at
# run time where shellcheck does not see them.
# shellcheck disable=SC2034,SC2154

set -eo pipefail

if ((BASH_VERSINFO[0] < 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] < 4))); then
    echo 'Default entrypoint tests need bash 4.4 or later, like the entry scripts' >&2
    exit 1
fi

RUNTIME_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TEST_DIR=$(mktemp -d)
trap 'rm -rf "${TEST_DIR}"' EXIT

FE_SCRIPT="${RUNTIME_DIR}/fe/resource/init_fe.sh"
BE_ENTRY_SCRIPT="${RUNTIME_DIR}/be/resource/entry_point.sh"
BE_INIT_SCRIPT="${RUNTIME_DIR}/be/resource/init_be.sh"

# The constants of the entry scripts, with no waiting between attempts
MAX_RETRY_TIMES=3
RETRY_INTERVAL=0
MYSQL_PORT=9030
FQDN_SERVERS="fe1:fe-1:9010,fe2:fe-2:9010,fe3:fe-3:9010"
IP_SERVERS="fe1:172.20.80.2:9010,fe2:172.20.80.3:9010,fe3:172.20.80.4:9010"

fail() {
    echo "FAILED: $*" >&2
    exit 1
}

# load_functions <script>: define the functions and the conf block markers of an entry script
# without running its main code
load_functions() {
    # shellcheck disable=SC1090
    source <(sed -n -E '/^readonly CONF_BLOCK_(BEGIN|END)=/p; /^[a-z_]+\(\) \{$/,/^}$/p' "$1")
}

# expect_failure <message fragment> <command...>: the command fails and prints the fragment
expect_failure() {
    local fragment="$1" status
    shift
    set +e
    (
        set -e
        "$@"
    ) >"${TEST_DIR}/output" 2>&1
    status=$?
    set -e
    [[ "${status}" -ne 0 ]] || fail "expected '$*' to fail with: ${fragment}"
    grep -qF -- "${fragment}" "${TEST_DIR}/output" ||
        fail "expected '${fragment}' from '$*', got: $(cat "${TEST_DIR}/output")"
}

# reset_fake <case>: a fresh home with shipped-like conf files and fake start scripts, and a fake
# cluster with no FE up and no node registered
reset_fake() {
    FAKE="${TEST_DIR}/$1"
    DORIS_HOME="${FAKE}/home"
    FE_CONFIG_FILE="${DORIS_HOME}/fe/conf/fe.conf"
    BE_CONFIG_FILE="${DORIS_HOME}/be/conf/be.conf"
    mkdir -p "${FAKE}/fe-up" "${DORIS_HOME}/fe/conf" "${DORIS_HOME}/fe/bin" \
        "${DORIS_HOME}/be/conf" "${DORIS_HOME}/be/bin"
    : >"${FAKE}/frontends"
    : >"${FAKE}/backends"
    : >"${FAKE}/sql.log"
    printf '%s\n' '# shipped fe.conf' \
        'JAVA_OPTS_FOR_JDK_21="-Dfile.encoding=UTF-8 -Xmx8192m -Xms8192m -XX:+UseG1GC"' \
        'http_port = 8030' >"${FE_CONFIG_FILE}"
    printf '%s\n' '# shipped be.conf' 'be_port = 9060' >"${BE_CONFIG_FILE}"
    local script
    for script in fe/bin/start_fe.sh be/bin/start_be.sh; do
        printf '#!/bin/bash\necho "$*" > "%s"\n' "${FAKE}/$(basename "${script}" .sh).args" \
            >"${DORIS_HOME}/${script}"
        chmod +x "${DORIS_HOME}/${script}"
    done
}

# The fake FE: answers when ${FAKE}/fe-up/<host> exists, lists the nodes of ${FAKE}/frontends
# and ${FAKE}/backends (host, port and Alive, tab-separated), adds the nodes of ALTER SYSTEM ADD,
# and logs every statement it answers in ${FAKE}/sql.log
mysql() {
    local host="" sql="" node
    while [[ $# -gt 0 ]]; do
        case "$1" in
        -h*) host="${1#-h}" ;;
        -e)
            sql="$2"
            shift
            ;;
        *) ;;
        esac
        shift
    done
    [[ -e "${FAKE}/fe-up/${host}" ]] || return 1
    echo "${host}: ${sql}" >>"${FAKE}/sql.log"
    case "${sql,,}" in
    'show frontends')
        # Columns in another order than in Doris, as the scripts find them by name
        printf 'Alive\tName\tHost\tEditLogPort\n'
        awk -F'\t' '{ printf "%s\tfe_%d\t%s\t%s\n", $3, NR, $1, $2 }' "${FAKE}/frontends"
        ;;
    'show backends')
        printf 'BackendId\tAlive\tHost\tHeartbeatPort\n'
        awk -F'\t' '{ printf "%d\t%s\t%s\t%s\n", 10000 + NR, $3, $1, $2 }' "${FAKE}/backends"
        ;;
    "alter system add follower '"* | "alter system add backend '"*)
        node="${sql#*\'}"
        node="${node%\'*}"
        if [[ "${sql,,}" == *follower* ]]; then
            printf '%s\t%s\tfalse\n' "${node%:*}" "${node##*:}" >>"${FAKE}/frontends"
        else
            printf '%s\t%s\tfalse\n' "${node%:*}" "${node##*:}" >>"${FAKE}/backends"
        fi
        ;;
    *) return 1 ;;
    esac
}

# Fake name resolution: FAKE_HOSTNAME is the container host name, FAKE_ADDRESSES its addresses,
# and FAKE_DNS the names other containers have, as name=address pairs
hostname() {
    case "$1" in
    -f) [[ -n "${FAKE_HOSTNAME}" ]] && echo "${FAKE_HOSTNAME}" ;;
    -I) echo "${FAKE_ADDRESSES} " ;;
    *) return 1 ;;
    esac
}

getent() {
    local entry found=1
    [[ "$1" == ahostsv4 ]] || return 2
    for entry in ${FAKE_DNS}; do
        if [[ "${entry%%=*}" == "$2" ]]; then
            printf '%s       STREAM %s\n%s       DGRAM\n' "${entry#*=}" "$2" "${entry#*=}"
            found=0
        fi
    done
    return $((found * 2))
}

sleep() { :; }

# last_value <conf file> <key>: the value of the last assignment of the key
last_value() {
    awk -F'=' -v key="$2" '{ k = $1; gsub(/[[:space:]]/, "", k) } k == key { v = substr($0, index($0, "=") + 1) }
        END { gsub(/^[[:space:]]+|[[:space:]]+$/, "", v); print v }' "$1"
}

inode() {
    ls -i "$1" | awk '{ print $1 }'
}

# file_is <file> <line>...: the file holds exactly these lines
file_is() {
    local file="$1"
    shift
    [[ "$(cat "${file}")" == "$(printf '%s\n' "$@")" ]]
}

# Addresses: an IP address or a host name, never both
(
    load_functions "${FE_SCRIPT}"
    for host in 172.20.80.2 10.0.0.1 ::1 fe80::1; do
        [[ "$(address_kind "${host}")" == ip ]] || fail "${host} is an IP address"
    done
    for host in fe-1 be-10 doris-fe-0.doris-fe.default.svc.cluster.local 1e100.net; do
        [[ "$(address_kind "${host}")" == fqdn ]] || fail "${host} is a host name"
    done
    for host in '' fe_1 -fe fe- fe-1. .fe a..b 1.2.3 'fe 1' fe1:9010; do
        if address_kind "${host}" >/dev/null; then
            fail "'${host}' is neither an IP address nor a host name"
        fi
    done

    FE_SERVERS="${FQDN_SERVERS}"
    FE_ID=2
    validate_environment >/dev/null
    [[ "${run_mode}" == ELECTION && "${address_mode}" == fqdn ]] || fail "host names select FQDN mode"
    [[ "${fe_hosts[*]}" == "fe-1 fe-2 fe-3" && "${fe_edit_log_ports[*]}" == "9010 9010 9010" ]] ||
        fail "FE_SERVERS gives the FE hosts and edit log ports"
    FE_SERVERS="${IP_SERVERS}"
    validate_environment >/dev/null
    [[ "${address_mode}" == ip ]] || fail "IP addresses keep IP mode"

    FE_SERVERS="fe1:fe-1:9010,fe2:172.20.80.3:9010" expect_failure 'mix IP addresses and host names' validate_environment
    for servers in fe1:fe-1 fe1:fe_1:9010 fe1:fe-1:99999 fe1:fe-1:9010: fe1:fe-1:9010,,fe2:fe-2:9010 :fe-1:9010; do
        FE_SERVERS="${servers}" expect_failure 'Invalid' validate_environment
    done
    unset FE_SERVERS FE_ID
    FE_MASTER_IP=fe-1 FE_MASTER_PORT=9010 FE_CURRENT_IP=fe-2 FE_CURRENT_PORT=9010 validate_environment >/dev/null
    [[ "${run_mode}" == ASSIGN && "${address_mode}" == fqdn ]] || fail "host names select FQDN mode in assign mode"
    FE_MASTER_IP=fe-1 FE_MASTER_PORT=9010 FE_CURRENT_IP=172.20.80.3 FE_CURRENT_PORT=9010 \
        expect_failure 'mix IP addresses and host names' validate_environment
)
echo 'Address checks passed'

# In FQDN mode the FE must be known by its own host name, which it registers itself with
(
    load_functions "${FE_SCRIPT}"
    reset_fake fe-identity
    FE_SERVERS="${FQDN_SERVERS}"
    FE_ID=2
    validate_environment >/dev/null
    FAKE_HOSTNAME=3f2a9c1b8d7e expect_failure 'set the container host name to fe-2' setup_fe_node
    FAKE_HOSTNAME=fe-2 setup_fe_node >/dev/null
    [[ -z "${priority_networks}" ]] || fail "FQDN mode derives no priority networks"

    # IP mode does not look at the host name and prefers the network of the FE's IP
    FE_SERVERS="${IP_SERVERS}"
    validate_environment >/dev/null
    FAKE_HOSTNAME='' setup_fe_node >/dev/null
    [[ "${priority_networks}" == 172.20.80.0/24 ]] || fail "IP mode derives the /24 network"
)
echo 'FE identity checks passed'

# The conf block: written on every start, replaced rather than appended, and the last word
(
    load_functions "${FE_SCRIPT}"
    reset_fake fe-conf
    cp "${FE_CONFIG_FILE}" "${FAKE}/shipped.conf"
    before=$(inode "${FE_CONFIG_FILE}")
    address_mode=fqdn
    FE_CONFIG_EXTRA=$'enable_fqdn_mode = false\nqe_max_connection = 2048'
    FE_HEAP=1g
    write_fe_conf
    echo 'user_setting = 1' >>"${FE_CONFIG_FILE}"
    write_fe_conf
    [[ "$(grep -cxF "${CONF_BLOCK_BEGIN}" "${FE_CONFIG_FILE}")" == 1 ]] || fail "one block after two starts"
    [[ "$(last_value "${FE_CONFIG_FILE}" enable_fqdn_mode)" == true ]] || fail "FQDN mode wins over FE_CONFIG_EXTRA"
    [[ "$(last_value "${FE_CONFIG_FILE}" qe_max_connection)" == 2048 ]] || fail "FE_CONFIG_EXTRA is applied"
    [[ "$(last_value "${FE_CONFIG_FILE}" user_setting)" == 1 ]] || fail "lines outside the block are kept"
    heap=$(last_value "${FE_CONFIG_FILE}" JAVA_OPTS_FOR_JDK_21)
    [[ "${heap}" == '"-Dfile.encoding=UTF-8 -Xmx1g -Xms1g -XX:+UseG1GC"' ]] || fail "FE_HEAP sets -Xmx and -Xms: ${heap}"
    grep -qF -- '-Xmx8192m -Xms8192m' "${FE_CONFIG_FILE}" || fail "the shipped JAVA_OPTS line is kept"
    [[ "$(inode "${FE_CONFIG_FILE}")" == "${before}" ]] || fail "the conf file is rewritten in place"

    # FE_HEAP applies to the JAVA_OPTS that FE_CONFIG_EXTRA sets
    FE_CONFIG_EXTRA='JAVA_OPTS_FOR_JDK_21="-Xmx4g -Xms4g -Duser.timezone=UTC"'
    write_fe_conf
    [[ "$(last_value "${FE_CONFIG_FILE}" JAVA_OPTS_FOR_JDK_21)" == '"-Xmx1g -Xms1g -Duser.timezone=UTC"' ]] ||
        fail "FE_HEAP applies to the JAVA_OPTS of FE_CONFIG_EXTRA"

    FE_HEAP=lots expect_failure 'Invalid FE_HEAP' write_fe_conf
    FE_CONFIG_EXTRA='JAVA_OPTS_FOR_JDK_21="-Duser.timezone=UTC"' expect_failure 'has an -Xmx to set' write_fe_conf

    # Without host names and settings there is no block: the file is as shipped, plus user lines
    address_mode=ip
    unset FE_CONFIG_EXTRA FE_HEAP
    write_fe_conf
    file_is "${FE_CONFIG_FILE}" "$(cat "${FAKE}/shipped.conf")" 'user_setting = 1' ||
        fail "no block is left without settings: $(cat "${FE_CONFIG_FILE}")"

    # A read-only conf file works as long as nothing has to be written into it
    chmod 444 "${FE_CONFIG_FILE}"
    write_fe_conf
    if ((EUID != 0)); then
        address_mode=fqdn expect_failure 'is not writable' write_fe_conf
    fi
    chmod 644 "${FE_CONFIG_FILE}"
)
echo 'FE conf block checks passed'

# node_alive compares whole host names and finds the columns by name
(
    load_functions "${FE_SCRIPT}"
    reset_fake node-alive
    touch "${FAKE}/fe-up/fe-1"
    printf 'my-fe-1\t9010\ttrue\nfe-1\t9020\ttrue\n' >"${FAKE}/frontends"
    [[ -z "$(node_alive fe-1 frontends fe-1 9010)" ]] || fail "my-fe-1 and fe-1:9020 are other nodes"
    printf 'fe-1\t9010\tfalse\n' >>"${FAKE}/frontends"
    [[ "$(node_alive fe-1 frontends fe-1 9010)" == false ]] || fail "the Alive column of fe-1:9010"
    if node_alive fe-2 frontends fe-1 9010 >/dev/null; then
        fail "an FE that does not answer fails the check"
    fi
)
echo 'Node status checks passed'

# FE starts, from main, each in its own shell like a container start: the first start of a
# follower, a restart, and IP mode as before
fe_start() {
    load_functions "${FE_SCRIPT}"
    FE_SERVERS="${FQDN_SERVERS}"
    FE_ID=2
    FAKE_HOSTNAME=fe-2
    reset_fake "$1"
}
(
    fe_start fe-follower
    touch "${FAKE}/fe-up/fe-1"
    printf 'fe-1\t9010\ttrue\n' >"${FAKE}/frontends"
    main >/dev/null
    grep -qxF "fe-1: ALTER SYSTEM ADD FOLLOWER 'fe-2:9010'" "${FAKE}/sql.log" || fail "fe-2 registers by name"
    [[ "$(cat "${FAKE}/start_fe.args")" == '--helper fe-1:9010 --console' ]] || fail "fe-2 joins through fe-1"
    [[ "$(last_value "${FE_CONFIG_FILE}" enable_fqdn_mode)" == true ]] || fail "the FE starts in FQDN mode"
    if grep -q '^priority_networks' "${FE_CONFIG_FILE}"; then
        fail "FQDN mode writes no priority networks"
    fi
)
(
    # The restart of a recreated container: the conf is the shipped one again, and the
    # metadata is there
    fe_start fe-restart
    mkdir -p "${DORIS_HOME}/fe/doris-meta/image"
    touch "${DORIS_HOME}/fe/doris-meta/image/VERSION"
    main >/dev/null
    [[ "$(cat "${FAKE}/start_fe.args")" == '--helper fe-1:9010 --console' ]] || fail "fe-2 restarts as a follower"
    (main >/dev/null)
    [[ ! -s "${FAKE}/sql.log" ]] || fail "a restart registers nothing: $(cat "${FAKE}/sql.log")"
    [[ "$(grep -c '^enable_fqdn_mode' "${FE_CONFIG_FILE}")" == 1 ]] || fail "FQDN mode is written once per start"
)
(
    # fe-1 is down: fe-2 registers through fe-3 and joins through it
    fe_start fe-follower-through-fe-3
    touch "${FAKE}/fe-up/fe-3"
    printf 'fe-1\t9010\tfalse\nfe-3\t9010\ttrue\n' >"${FAKE}/frontends"
    main >/dev/null
    grep -qxF "fe-3: ALTER SYSTEM ADD FOLLOWER 'fe-2:9010'" "${FAKE}/sql.log" || fail "fe-2 registers through fe-3"
    [[ "$(cat "${FAKE}/start_fe.args")" == '--helper fe-3:9010 --console' ]] || fail "fe-2 joins through fe-3"
)
(
    # Already registered: no second ALTER SYSTEM ADD
    fe_start fe-follower-registered
    touch "${FAKE}/fe-up/fe-1"
    printf 'fe-1\t9010\ttrue\nfe-2\t9010\tfalse\n' >"${FAKE}/frontends"
    main >/dev/null
    if grep -q 'ALTER SYSTEM' "${FAKE}/sql.log"; then
        fail "a registered FE is not added again"
    fi
)
(
    fe_start fe-follower-alone
    expect_failure 'No FE answered' main
)
(
    # IP mode as before: the master's first start writes the /24 network and nothing else
    fe_start fe-ip-master
    cp "${FE_CONFIG_FILE}" "${FAKE}/shipped.conf"
    FE_SERVERS="${IP_SERVERS}"
    FE_ID=1
    main >/dev/null
    file_is "${FE_CONFIG_FILE}" "$(cat "${FAKE}/shipped.conf")" 'priority_networks = 172.20.80.0/24' ||
        fail "IP mode changes fe.conf as before: $(cat "${FE_CONFIG_FILE}")"
    [[ "$(cat "${FAKE}/start_fe.args")" == '--console' ]] || fail "the master starts without a helper"
)
echo 'FE start checks passed'

# BE: addresses and identity (entry_point.sh), registration and conf (init_be.sh)
(
    load_functions "${BE_ENTRY_SCRIPT}"
    FE_SERVERS="${IP_SERVERS}"
    BE_ADDR=172.20.80.5:9050
    validate_environment >/dev/null
    parse_config
    [[ "${ADDRESS_MODE}" == ip && "${PRIORITY_NETWORKS}" == 172.20.80.0/24 && "${MASTER_FE_IP}" == 172.20.80.2 ]] ||
        fail "IP addresses keep IP mode for the BE"

    FE_SERVERS="${FQDN_SERVERS}" BE_ADDR=172.20.80.5:9050 expect_failure 'mix IP addresses and host names' validate_environment
    for addr in be-1 be_1:9050 be-1:abc be-1:9050:1 :9050; do
        BE_ADDR="${addr}" FE_SERVERS="${FQDN_SERVERS}" expect_failure 'Invalid BE_ADDR format' validate_environment
    done
    FE_SERVERS='' BE_ADDR='' FE_MASTER_IP=fe-1 BE_IP=be-1 BE_PORT=9050 validate_environment >/dev/null
    [[ "${run_mode}" == ASSIGN && "${address_mode}" == fqdn ]] || fail "host names select FQDN mode in assign mode"
    FE_SERVERS='' BE_ADDR='' FE_MASTER_IP=172.20.80.2 BE_IP=be-1 BE_PORT=9050 \
        expect_failure 'mix IP addresses and host names' validate_environment

    FE_SERVERS="${FQDN_SERVERS}"
    BE_ADDR=be-1:9050
    validate_environment >/dev/null
    parse_config
    [[ "${ADDRESS_MODE}" == fqdn && -z "${PRIORITY_NETWORKS}" && "${FE_HOSTS}" == "fe-1 fe-2 fe-3" ]] ||
        fail "host names select FQDN mode for the BE, which tries every FE"
    [[ "${CURRENT_BE_IP}" == be-1 && "${CURRENT_BE_PORT}" == 9050 ]] || fail "BE_ADDR gives the BE host and port"

    # The BE accepts its name from the FE only when the name resolves to an address of its own
    FAKE_ADDRESSES=172.18.0.5
    FAKE_DNS='be-1=172.18.0.5' check_fqdn_identity
    FAKE_DNS='be-1=172.18.0.7' expect_failure 'which is not an address of this container' check_fqdn_identity
    FAKE_DNS='' expect_failure 'does not resolve' check_fqdn_identity

    # The BE is ready once any FE lists it as alive
    reset_fake be-status
    touch "${FAKE}/fe-up/fe-2"
    printf 'my-be-1\t9050\ttrue\n' >"${FAKE}/backends"
    if check_be_status "$$" >/dev/null; then
        fail "my-be-1 is another BE"
    fi
    printf 'be-1\t9050\ttrue\n' >>"${FAKE}/backends"
    check_be_status "$$" >/dev/null || fail "fe-2 lists be-1 as alive while fe-1 is down"

    # An FE can need more than MAX_RETRY_TIMES attempts to find the new address of a BE by name
    for ADDRESS_MODE in fqdn ip; do
        reset_fake "be-status-late-${ADDRESS_MODE}"
        touch "${FAKE}/fe-up/fe-1"
        attempts=0
        sleep() {
            attempts=$((attempts + 1))
            if ((attempts == MAX_RETRY_TIMES)); then
                printf 'be-1\t9050\ttrue\n' >"${FAKE}/backends"
            fi
        }
        if check_be_status "$$" >/dev/null; then status=alive; else status=failed; fi
        [[ "${ADDRESS_MODE}:${status}" == fqdn:alive || "${ADDRESS_MODE}:${status}" == ip:failed ]] ||
            fail "${ADDRESS_MODE} mode: the BE is ${status} when an FE finds it after ${MAX_RETRY_TIMES} attempts"
    done

    # A BE that cannot start is reported at once, however long the wait for a running one is
    ADDRESS_MODE=fqdn
    reset_fake be-status-ended
    touch "${FAKE}/fe-up/fe-1"
    attempts=0
    true &
    wait "$!"
    if check_be_status "$!" >/dev/null; then
        fail "the BE counts as ready after init_be.sh has ended"
    fi
    [[ "${attempts}" == 0 ]] || fail "${attempts} attempts after init_be.sh has ended"
)
echo 'BE address checks passed'

# BE starts: init_be.sh runs with what entry_point.sh exported, each start in its own shell
be_start() {
    load_functions "${BE_ENTRY_SCRIPT}"
    FE_SERVERS="$1"
    BE_ADDR="$2"
    validate_environment >/dev/null
    parse_config
    load_functions "${BE_INIT_SCRIPT}"
    reset_fake "$3"
}
(
    be_start "${FQDN_SERVERS}" be-1:9050 be-first-start
    touch "${FAKE}/fe-up/fe-2"
    BE_CONFIG_EXTRA='mem_limit = 20%'
    main >/dev/null
    grep -qxF "fe-2: ALTER SYSTEM ADD BACKEND 'be-1:9050'" "${FAKE}/sql.log" || fail "be-1 registers by name"
    [[ "$(cat "${FAKE}/start_be.args")" == '--console' ]] || fail "the BE starts"
    [[ "$(last_value "${BE_CONFIG_FILE}" mem_limit)" == '20%' ]] || fail "BE_CONFIG_EXTRA is applied"
    if grep -q '^priority_networks' "${BE_CONFIG_FILE}"; then
        fail "FQDN mode writes no priority networks"
    fi
)
(
    be_start "${FQDN_SERVERS}" be-1:9050 be-restart
    mkdir -p "${DORIS_HOME}/be/storage/data"
    BE_CONFIG_EXTRA='mem_limit = 20%'
    main >/dev/null
    (main >/dev/null)
    [[ ! -s "${FAKE}/sql.log" ]] || fail "a restart registers nothing"
    [[ "$(grep -cxF "${CONF_BLOCK_BEGIN}" "${BE_CONFIG_FILE}")" == 1 ]] || fail "one block after two starts"
)
(
    be_start "${FQDN_SERVERS}" be-1:9050 be-registered
    touch "${FAKE}/fe-up/fe-1"
    printf 'be-1\t9050\tfalse\n' >"${FAKE}/backends"
    main >/dev/null
    if grep -q 'ALTER SYSTEM' "${FAKE}/sql.log"; then
        fail "a registered BE is not added again"
    fi
)
(
    be_start "${FQDN_SERVERS}" be-1:9050 be-alone
    expect_failure 'No FE answered' main
)
(
    # IP mode as before
    be_start "${IP_SERVERS}" 172.20.80.5:9050 be-ip
    touch "${FAKE}/fe-up/172.20.80.2"
    cp "${BE_CONFIG_FILE}" "${FAKE}/shipped.conf"
    main >/dev/null
    grep -qxF "172.20.80.2: ALTER SYSTEM ADD BACKEND '172.20.80.5:9050'" "${FAKE}/sql.log" || fail "the BE registers by IP"
    file_is "${BE_CONFIG_FILE}" "$(cat "${FAKE}/shipped.conf")" 'priority_networks = 172.20.80.0/24' ||
        fail "IP mode changes be.conf as before: $(cat "${BE_CONFIG_FILE}")"
)
(
    be_start "${FQDN_SERVERS}" be-1:9050 be-no-mode
    ADDRESS_MODE='' expect_failure 'ADDRESS_MODE' main
)
echo 'BE start checks passed'

echo 'Default entrypoint tests passed'
