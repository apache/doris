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

set -eo pipefail
shopt -s nullglob

# Constant Definition
readonly DORIS_HOME="/opt/apache-doris"
readonly MAX_RETRY_TIMES=60
readonly RETRY_INTERVAL=1
readonly MYSQL_PORT=9030

# Log Function
log_message() {
    local level="$1"
    shift
    local message="$*"
    if [ "$#" -eq 0 ]; then 
        message="$(cat)"
    fi
    local timestamp="$(date -Iseconds)"
    printf '%s [%s] [Entrypoint]: %s\n' "${timestamp}" "${level}" "${message}"
}

log_info() {
    log_message "INFO" "$@"
}

log_warn() {
    log_message "WARN" "$@" >&2
}

log_error() {
    log_message "ERROR" "$@" >&2
    exit 1
}

# MySQL reads the credentials from the option file without putting them on the command line.
MYSQL_CLIENT_OPTIONS=(-uroot)
if [[ -n "${DORIS_MYSQL_DEFAULTS_FILE:-}" ]]; then
    if [[ ! -f "$DORIS_MYSQL_DEFAULTS_FILE" || ! -r "$DORIS_MYSQL_DEFAULTS_FILE" ]]; then
        log_error "DORIS_MYSQL_DEFAULTS_FILE must name a readable MySQL option file"
    fi
    MYSQL_CLIENT_OPTIONS=("--defaults-file=$DORIS_MYSQL_DEFAULTS_FILE")
fi
readonly -a MYSQL_CLIENT_OPTIONS

# Check whether it is a source file call
is_sourced() {
    [ "${#FUNCNAME[@]}" -ge 2 ] && 
    [ "${FUNCNAME[0]}" = 'is_sourced' ] && 
    [ "${FUNCNAME[1]}" = 'source' ]
}

# Verify IP address format
validate_ip_address() {
    local ip="$1"
    local ipv4_regex="^[1-2]?[0-9]?[0-9](\.[1-2]?[0-9]?[0-9]){3}$"
    local ipv6_regex="^([0-9a-fA-F]{1,4}:){7,7}[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,7}:|([0-9a-fA-F]{1,4}:){1,6}:[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,5}(:[0-9a-fA-F]{1,4}){1,2}|([0-9a-fA-F]{1,4}:){1,4}(:[0-9a-fA-F]{1,4}){1,3}|([0-9a-fA-F]{1,4}:){1,3}(:[0-9a-fA-F]{1,4}){1,4}|([0-9a-fA-F]{1,4}:){1,2}(:[0-9a-fA-F]{1,4}){1,5}|[0-9a-fA-F]{1,4}:((:[0-9a-fA-F]{1,4}){1,6})|:((:[0-9a-fA-F]{1,4}){1,7}|:)$"
    
    if [[ $ip =~ $ipv4_regex ]] || [[ $ip =~ $ipv6_regex ]]; then
        return 0
    fi
    return 1
}

# Verify host name format: dot-separated labels of letters, digits and hyphens. A host name needs
# a letter, so that a malformed IPv4 address is not taken for one.
validate_host_name() {
    local host="$1"
    local label="[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
    [[ ${#host} -le 253 && $host =~ ^${label}(\.${label})*$ && $host =~ [A-Za-z] ]]
}

# Print "ip" for an IP address and "fqdn" for a host name; fail for anything else
address_kind() {
    if validate_ip_address "$1"; then
        echo "ip"
    elif validate_host_name "$1"; then
        echo "fqdn"
    else
        return 1
    fi
}

# Set address_mode from the node addresses given to this container. Host names mean the cluster
# runs in FQDN mode (enable_fqdn_mode on the FEs): the BE is registered by its host name and keeps
# its identity when its IP changes, for example when docker compose recreates its container. IP
# addresses keep IP mode. The two cannot be mixed.
set_address_mode() {
    declare -g address_mode=""
    local host kind
    for host in "$@"; do
        kind=$(address_kind "$host") || log_error "Invalid node address '${host}'. Expected an IP address or a host name"
        if [ -z "$address_mode" ]; then
            address_mode="$kind"
        elif [ "$kind" != "$address_mode" ]; then
            log_error "Node addresses mix IP addresses and host names ($*). Use host names for all nodes (FQDN mode) or IP addresses for all nodes"
        fi
    done
}

# Verify port number
validate_port() {
    local port="$1"
    if [[ $port =~ ^[1-6]?[0-9]{1,4}$ ]] && [ "$port" -le 65535 ]; then
        return 0
    fi
    return 1
}

# Verify the necessary environment variables
validate_environment() {
    declare -g run_mode

    # Election Mode Verification
    if [[ -n "$FE_SERVERS" && -n "$BE_ADDR" ]]; then
        validate_election_mode
        return
    fi

    # Specifying a schema for validation
    if [[ -n "$FE_MASTER_IP" && -n "$BE_IP" && -n "$BE_PORT" ]]; then
        validate_assign_mode
        return
    fi

    log_error "Missing required parameters. Please check documentation."
}

# Verify election mode configuration
validate_election_mode() {
    run_mode="ELECTION"
    
    # Verify FE_SERVERS format: name:host:port[,name:host:port]..., where host is an IPv4
    # address or a host name; keep the hosts in fe_hosts
    declare -g -a fe_hosts=()
    local fe_server_array node port
    IFS=',' read -r -a fe_server_array <<< "$FE_SERVERS"
    for node in "${fe_server_array[@]}"; do
        if ! [[ $node =~ ^[^:]+:([^:]+):([0-9]+)$ ]]; then
            log_error "Invalid FE_SERVERS format. Expected: name:host:port[,name:host:port]..."
        fi
        fe_hosts+=("${BASH_REMATCH[1]}")
        port="${BASH_REMATCH[2]}"
        if ! validate_port "$port"; then
            log_error "Invalid FE_SERVERS format. Expected: name:host:port[,name:host:port]..."
        fi
    done

    # Verify BE_ADDR format
    if ! [[ $BE_ADDR =~ ^([^:]+):([0-9]+)$ ]]; then
        log_error "Invalid BE_ADDR format. Expected: host:port"
    fi
    local be_host="${BASH_REMATCH[1]}" be_port="${BASH_REMATCH[2]}"
    if ! address_kind "$be_host" >/dev/null || ! validate_port "$be_port"; then
        log_error "Invalid BE_ADDR format. Expected: host:port"
    fi
    set_address_mode "${fe_hosts[@]}" "$be_host"
    
    log_info "Running in Election mode"
}

# Verify the specified mode configuration
validate_assign_mode() {
    run_mode="ASSIGN"
    
    # Verify the addresses: IP addresses, or host names for FQDN mode
    if ! address_kind "$FE_MASTER_IP" >/dev/null; then
        log_error "Invalid FE_MASTER_IP format"
    fi
    if ! address_kind "$BE_IP" >/dev/null; then
        log_error "Invalid BE_IP format"
    fi
    set_address_mode "$FE_MASTER_IP" "$BE_IP"

    # Verify port
    if ! validate_port "$BE_PORT"; then
        log_error "Invalid BE_PORT"
    fi
    
    log_info "Running in Assign mode"
}

# Parsing configuration parameters
parse_config() {
    # The *_IP variables hold IP addresses in IP mode and host names in FQDN mode
    declare -g MASTER_FE_IP CURRENT_BE_IP CURRENT_BE_PORT PRIORITY_NETWORKS ADDRESS_MODE FE_HOSTS

    if [ "$run_mode" = "ELECTION" ]; then
        # Analyze the main FE node information
        MASTER_FE_IP=$(echo "$FE_SERVERS" | cut -d, -f1 | cut -d: -f2)
        # Every FE, for the checks that any FE can answer
        FE_HOSTS="${fe_hosts[*]}"
        
        # Parsing BE node information
        CURRENT_BE_IP=$(echo "$BE_ADDR" | cut -d: -f1)
        CURRENT_BE_PORT=$(echo "$BE_ADDR" | cut -d: -f2)
    else
        MASTER_FE_IP="$FE_MASTER_IP"
        FE_HOSTS="$FE_MASTER_IP"
        CURRENT_BE_IP="$BE_IP"
        CURRENT_BE_PORT="$BE_PORT"
    fi
    ADDRESS_MODE="$address_mode"

    # Set up a preferred network for a BE known by its IP
    PRIORITY_NETWORKS=""
    if [ "$ADDRESS_MODE" = "ip" ]; then
        PRIORITY_NETWORKS=$(echo "$CURRENT_BE_IP" | awk -F. '{print $1"."$2"."$3".0/24"}')
    fi

    # Exporting environment variables
    export MASTER_FE_IP CURRENT_BE_IP CURRENT_BE_PORT PRIORITY_NETWORKS ADDRESS_MODE FE_HOSTS
}

# In FQDN mode the FE tells the BE its host name in every heartbeat, and the BE accepts the name
# only when it resolves to one of its own addresses. Check that before the name is registered.
check_fqdn_identity() {
    local retry_count=0 resolved="" address
    while [ $retry_count -lt $MAX_RETRY_TIMES ]; do
        resolved=$(getent ahostsv4 "$CURRENT_BE_IP" | awk '{ print $1 }' | sort -u) || resolved=""
        if [ -n "$resolved" ]; then
            break
        fi
        retry_count=$((retry_count + 1))
        if [ $((retry_count % 20)) -eq 1 ]; then
            log_info "Waiting for ${CURRENT_BE_IP} to resolve... ($retry_count/$MAX_RETRY_TIMES)"
        fi
        sleep "$RETRY_INTERVAL"
    done
    if [ -z "$resolved" ]; then
        log_error "The BE host name ${CURRENT_BE_IP} does not resolve"
    fi

    local own_addresses
    read -r -a own_addresses <<< "$(hostname -I)"
    for address in $resolved; do
        if [[ " ${own_addresses[*]} " == *" ${address} "* ]]; then
            return 0
        fi
    done
    log_error "The BE host name ${CURRENT_BE_IP} resolves to ${resolved//$'\n'/ }, which is not an address of this container (${own_addresses[*]}). In FQDN mode a BE has to be registered by a name of its own"
}

# node_alive <FE host> <frontends|backends> <host> <port>: print the Alive column (true or false)
# of the node with this host and port in SHOW FRONTENDS or SHOW BACKENDS, nothing when the node
# is not listed; fail when the FE does not answer. Columns are found by name in the header line,
# and the host is compared as a whole, so that be-1 does not match be-10.
node_alive() {
    local output port_column
    case "$2" in
        frontends) port_column="EditLogPort" ;;
        backends) port_column="HeartbeatPort" ;;
    esac
    output=$(mysql "${MYSQL_CLIENT_OPTIONS[@]}" -P"${MYSQL_PORT}" -h"$1" --batch --connect-timeout=2 -e "SHOW $2" 2>/dev/null) || return 1
    awk -F'\t' -v host="$3" -v port="$4" -v port_column="$port_column" '
        NR == 1 { for (i = 1; i <= NF; i++) column[$i] = i; next }
        $column["Host"] == host && $column[port_column] == port { print $column["Alive"]; exit }' <<< "$output"
}

# check_be_status <pid of init_be.sh>: wait until an FE, any of FE_HOSTS, lists this BE as alive;
# fail as soon as init_be.sh, which registers and runs the BE, has ended. In FQDN mode the wait
# can take over two minutes: the FEs of Doris 4.1.6 and 4.2.0 send heartbeats to an address from
# their own DNS cache, which they refresh 120 s after they start and then once a minute.
check_be_status() {
    local retry_count=0 max_retry_times=$MAX_RETRY_TIMES fe
    if [ "$ADDRESS_MODE" = "fqdn" ]; then
        max_retry_times=$((MAX_RETRY_TIMES * 3))
    fi
    while [ $retry_count -lt $max_retry_times ] && kill -0 "$1" 2>/dev/null; do
        for fe in $FE_HOSTS; do
            if [ "$(node_alive "$fe" backends "$CURRENT_BE_IP" "$CURRENT_BE_PORT")" = "true" ]; then
                log_info "BE node is ready"
                return 0
            fi
        done
        
        retry_count=$((retry_count + 1))
        if [ $((retry_count % 20)) -eq 1 ]; then
            log_info "Waiting for BE node... ($retry_count/$max_retry_times)"
        fi
        sleep "$RETRY_INTERVAL"
    done
    
    return 1
}

# Processing initialization files
process_init_files() {
    local f
    for f; do
        case "$f" in
            *.sh)
                if [ -x "$f" ]; then
                    log_info "Executing $f"
                    "$f"
                else
                    log_info "Sourcing $f"
                    . "$f"
                fi
                ;;
            *.sql)    
                log_info "Executing SQL file $f"
                mysql "${MYSQL_CLIENT_OPTIONS[@]}" -P"${MYSQL_PORT}" -h"${MASTER_FE_IP}" < "$f"
                ;;
            *.sql.gz)  
                log_info "Executing compressed SQL file $f"
                gunzip -c "$f" | mysql "${MYSQL_CLIENT_OPTIONS[@]}" -P"${MYSQL_PORT}" -h"${MASTER_FE_IP}"
                ;;
            *)         
                log_warn "Ignoring $f"
                ;;
        esac
    done
}

# Cleanup Function: this script is the first process of the container and gets the stop signal,
# which init_be.sh in the background does not see, so it stops the BE itself
cleanup() {
    log_info "Stopping BE node"
    ${DORIS_HOME}/be/bin/stop_be.sh
}

# Main Function
main() {
    validate_environment
    parse_config
    if [ "$ADDRESS_MODE" = "fqdn" ]; then
        check_fqdn_identity
    fi
    trap cleanup SIGTERM SIGINT

    # Start BE Node. Its warnings and errors, such as a failed registration, reach the container
    # log; the BE writes its own stderr to be.out.
    {
        set +e
        bash init_be.sh
    } &

    # Waiting for BE node to be ready
    if ! check_be_status "$!"; then
        log_error "BE node failed to start"
    fi

    # Processing initialization files
    if [ -d "/docker-entrypoint-initdb.d" ]; then
        sleep 15  # Wait for the system to fully boot up
        process_init_files /docker-entrypoint-initdb.d/*
    fi

    # Waiting for BE process
    wait
}

if ! is_sourced; then
    main "$@"
fi
