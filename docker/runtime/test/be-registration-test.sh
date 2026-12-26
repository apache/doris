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

# Exercise registration without starting a BE or contacting a real FE.
set -euo pipefail
entrypoint="$(dirname "${BASH_SOURCE[0]}")/../be/resource/be_disaggregated_entrypoint.sh"
functions=$(mktemp)
trap 'rm -f "$functions"' EXIT
sed -n -E '/^function (first_deploy_start|check_and_register)\(\)/,/^}/p' "$entrypoint" > "$functions"
source "$functions"

MY_HOSTNAME=be-1.example
MY_IP=192.0.2.1
MY_SELF=$MY_HOSTNAME
HEARTBEAT_PORT=9050
COMPUTE_GROUP_NAME=analytics
PROBE_INTERVAL=1
PROBE_TIMEOUT=3

log_stderr() { :; }
create_account() { :; }
get_compute_group_name() { [[ $scenario != no_group ]]; }
# Use a deterministic clock for the polling deadline.
unset SECONDS
sleep() {
    now=$((now + $1))
    SECONDS=$now
    if (( now > 110 )); then
        echo "$scenario exceeded the probe budget" >&2
        exit 1
    fi
}

show_frontends() {
    [[ $scenario != frontend_error ]] || return 1
    if [[ $scenario != no_leader ]]; then
        printf 'Name\tHost\tRole\tIsMaster\tPort\nfe\t192.0.2.2\tFOLLOWER\ttrue\t9030\n'
    fi
}

show_backends() {
    [[ $scenario != backend_error ]] || return 1
    if [[ $scenario == visible || ($scenario == failover && $1 == fe2) ]]; then
        printf '1\t%s\t9050\n' "$MY_IP"
    elif [[ $scenario == delayed && $now -ge 102 ]]; then
        printf '1\t%s\t9050\n' "$MY_HOSTNAME"
    elif [[ $scenario == *_tag && $now -ge 101 ]]; then
        local group=analytics
        [[ $scenario != wrong_tag ]] || group=other
        printf '1\t%s\t9050' "$MY_HOSTNAME"
        printf '\t%.0s' {1..17}
        printf '{"compute_group_name" : "%s"}\n' "$group"
    elif [[ $scenario == wrong_port ]]; then
        printf '1\t%s\t9051\n' "$MY_HOSTNAME"
    elif [[ $scenario == other_host ]]; then
        printf '1\tbe-1Xexample\t9050\n'
    fi
}

add_self_as_backend() {
    adds=$((adds + 1))
    if [[ $scenario == invisible || $scenario == correct_tag ]]; then
        add_result=""
        return 0
    fi
    add_result="compute node endpoint has been added, registered be node=$MY_SELF:$HEARTBEAT_PORT"
    if [[ $scenario == denied ]]; then
        add_result="Access denied"
    fi
    return 1
}

check() {
    local scenario=$1 now=100 adds=0 rc=0
    SECONDS=$now
    check_and_register "$2" || rc=$?
    if [[ "$rc:$adds:$now" != "$3" ]]; then
        echo "$scenario expected status:adds:time $3, got $rc:$adds:$now" >&2
        exit 1
    fi
    echo "$scenario passed"
}

check visible fe1 0:0:100
check delayed fe1 0:1:102
check correct_tag fe1 0:1:101
check wrong_tag fe1,fe2 1:2:106
check absent fe1 1:1:103
check invisible fe1 1:1:103
check wrong_port fe1 1:1:103
check other_host fe1 1:1:103
check no_leader fe1 1:0:103
check no_group fe1 1:0:103
check denied fe1 1:1:100
check failover fe1,fe2 0:1:103
check frontend_error fe1 1:0:100
check backend_error fe1 1:0:100
