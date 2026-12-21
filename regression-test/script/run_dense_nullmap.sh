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

# Run from the repository root against a disposable local FE (root, no password)
# with exactly one registered, stopped BE. Requires build.sh --be --meta-tool,
# JAVA_HOME and the default local storage directory. Never run on a shared BE.
set -euo pipefail
if [[ $# != 2 || $1 != --isolated ]]; then
    echo "Usage: $0 --isolated <local regression-conf.groovy>" >&2
    exit 2
fi
conf=output/be/conf/be.conf
# Both BE scripts honor PID_DIR. The preflight and EXIT trap below must see
# the same pid file even if the write phase fails before its explicit stop.
if grep -Eq '^[[:space:]]*PID_DIR[[:space:]]*=' "$conf"; then
    echo "The isolated restart test requires the default BE PID directory; unset PID_DIR in $conf" >&2
    exit 2
fi
query_port=$(awk -F= '/^[[:space:]]*query_port[[:space:]]*=/ {gsub(/[[:space:]]/, "", $2); print $2}' output/fe/conf/fe.conf | tail -n 1)
heartbeat=$(awk -F= '/^[[:space:]]*heartbeat_service_port[[:space:]]*=/ {gsub(/[[:space:]]/, "", $2); print $2}' "$conf" | tail -n 1)
[[ $query_port =~ ^[0-9]+$ && $heartbeat =~ ^[0-9]+$ ]]
[[ -f $2 ]]
# The framework merges regression-conf-custom.groovy before applying --jdbc.
# Pin both phases to the FE checked below, including database creation at startup.
jdbc="jdbc:mysql://127.0.0.1:$query_port/?useLocalSessionState=true&allowLoadLocalInfile=true&zeroDateTimeBehavior=round"
sql=(mysql -h127.0.0.1 -P"$query_port" -uroot -e)
[[ $("${sql[@]}" 'SHOW BACKENDS\G' | awk '/HeartbeatPort:/ {print $2}') == "$heartbeat" ]]
be_id=$("${sql[@]}" 'SHOW BACKENDS\G' | awk '/BackendId:/ {print $2}')
[[ $be_id =~ ^[0-9]+$ ]]
[[ ! -e output/be/bin/be.pid && -x output/be/lib/meta_tool ]]
if grep -Eq '^[[:space:]]*enable_experimental_dense_nullmap[[:space:]]*=' "$conf"; then
    echo "Start with the default dense write setting" >&2
    exit 2
fi

tmp=$(mktemp -d)
cp "$conf" "$tmp/be.conf"
cleanup() {
    local rc=$? cleanup_rc=0
    # A failed startup may leave a stale pid. A stop error must not leave
    # dense writes enabled for the next startup or mask the original error.
    if [[ -e output/be/bin/be.pid ]]; then
        output/be/bin/stop_be.sh || cleanup_rc=$?
    fi
    if cp "$tmp/be.conf" "$conf"; then
        rm -rf "$tmp" || cleanup_rc=$?
    else
        cleanup_rc=$?
        echo "Cannot restore $conf; backup retained at $tmp/be.conf" >&2
    fi
    exit "$((rc != 0 ? rc : cleanup_rc))"
}
trap cleanup EXIT
for phase in write reopen; do
    if [[ $phase == write ]]; then
        printf '\nenable_experimental_dense_nullmap = true\n' >> "$conf"
    else
        cp "$tmp/be.conf" "$conf"
    fi
    output/be/bin/start_be.sh --daemon
    expected=$([[ $phase == write ]] && echo true || echo false)
    for ((i = 0; i < 90; ++i)); do
        if "${sql[@]}" 'SHOW BACKENDS\G' | grep -q 'Alive: true' &&
           "${sql[@]}" "SHOW BACKEND CONFIG LIKE 'enable_experimental_dense_nullmap' FROM $be_id" 2>/dev/null |
               grep -qw "$expected"; then
            break
        fi
        sleep 2
    done
    ((i < 90))
    DORIS_DENSE_NULLMAP_MANIFEST="$tmp/$phase" \
        LD_LIBRARY_PATH="$JAVA_HOME/lib/server${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
        DORIS_DENSE_NULLMAP_PHASE="$phase" ./run-regression-test.sh --conf "$2" --run \
        --jdbc "$jdbc" -d datatype_p0/scalar_types -s test_dense_nullmap
    [[ -s "$tmp/$phase" ]]
    output/be/bin/stop_be.sh
done
cmp "$tmp/write" "$tmp/reopen"
