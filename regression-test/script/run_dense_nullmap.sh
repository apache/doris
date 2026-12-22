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

# Run from the repository root on a disposable Linux installation (flock, Python 3, ss).
# Register exactly one stopped BE at 127.0.0.1 on the local FE. Requires JAVA_HOME,
# build.sh --be --meta-tool and the default storage and PID directories. Never share this BE.
set -euo pipefail
if [[ $# != 2 || $1 != --isolated ]]; then
    echo "Usage: $0 --isolated <local regression-conf.groovy>" >&2
    exit 2
fi
conf=output/be/conf/be.conf
pidfile=output/be/bin/be.pid
# Serialize the whole restart, including preflight and failure cleanup. Never edit be.conf.
exec 9<"$conf"
flock -n 9 || { echo "Another restart test owns $conf" >&2; exit 2; }
# The supervisor expects start_be.sh to use the stock PID path.
if [[ -e output/be/bin/palo_env.sh ]] || grep -Eq '^[[:space:]]*PID_DIR[[:space:]]*=' "$conf"; then
    echo "Use a stock BE without palo_env.sh or a PID_DIR override" >&2
    exit 2
fi
if grep -Eq '^[[:space:]]*enable_experimental_dense_nullmap[[:space:]]*=' "$conf"; then
    echo "Start with the default dense write setting" >&2
    exit 2
fi
# Match the service defaults only for absent keys, not explicit empty values.
listener_port() {
    awk -F= -v key="$1" -v port="$2" '
        $1 ~ "^[[:space:]]*" key "[[:space:]]*$" && NF > 1 {
            gsub(/[[:space:]]/, "", $2); port = $2
        }
        END { print port }' "$3"
}
query_port=$(listener_port query_port 9030 output/fe/conf/fe.conf)
heartbeat=$(listener_port heartbeat_service_port 9050 "$conf")
[[ $query_port =~ ^[0-9]+$ && $heartbeat =~ ^[0-9]+$ ]]
# Config.groovy looks for overrides in the config's parent directory.
regression_conf=$2
[[ $regression_conf == /* ]] || regression_conf="$PWD/$regression_conf"
[[ -f $regression_conf && -x output/be/lib/meta_tool ]]
# The framework merges regression-conf-custom.groovy before applying --jdbc.
# Pin both phases to the FE checked below, including database creation at startup.
jdbc="jdbc:mysql://127.0.0.1:$query_port/?useLocalSessionState=true&allowLoadLocalInfile=true&zeroDateTimeBehavior=round"
sql=(mysql -h127.0.0.1 -P"$query_port" -uroot -e)
# Do not put mysql in a command substitution: Bash would defer TERM until
# the FE replied. Only wait on a supervised child, with the shell as sole writer.
run_command() {
    python3 regression-test/script/dense_nullmap_be.py "$@" <&7 7<&- 8>&- &
    command_pid=$!
    wait "$command_pid"
    command_pid=
}
query() {
    run_command --sql "${sql[@]}" "$1" > "$tmp/query"
}
be_id=
backend() {
    local row id
    query 'SHOW BACKENDS\G'
    row=$(awk -v port="$heartbeat" '
        $1 == "BackendId:"     { count++; id = $2 }
        $1 == "Host:"          { host = $2 }
        $1 == "HeartbeatPort:" { heartbeat = $2 }
        $1 == "HttpPort:"      { http = $2 }
        $1 == "LastHeartbeat:" { last = $2 $3 }
        $1 == "Alive:"         { alive = $2 }
        END {
            if (count != 1 || host != "127.0.0.1" || heartbeat != port) exit 1
            print id, alive, http, last
        }' "$tmp/query")
    read -r id alive http last <<< "$row"
    [[ $id =~ ^[0-9]+$ && ( -z $be_id || $be_id == "$id" ) ]]
    be_id=$id
}

tmp=$(mktemp -d)
supervisor=
command_pid=
owns_be() {
    [[ -s $pidfile ]] && read -r pid < "$pidfile" && [[ $pid =~ ^[1-9][0-9]*$ ]] &&
        [[ $(ps -o ppid= -p "$pid" | tr -d ' ') == "$supervisor" ]] &&
        [[ /proc/$pid/exe -ef output/be/lib/doris_be ]]
}
owns_port() {
    ss -H -lntp "sport = :$1" | awk -v owner="pid=$pid," '
        !index($0, owner) { exit 1 }
        END { if (!NR) exit 1 }'
}
stop_children() {
    # EOF requests shutdown even when startup has not published a PID yet.
    local rc=0
    exec 7<&- 8>&-
    if [[ -n $command_pid ]]; then
        # Cancellation interrupted wait, possibly even before BE startup.
        wait "$command_pid" || :
        command_pid=
    fi
    if [[ -n $supervisor ]]; then
        wait "$supervisor" || rc=$?
        supervisor=
        [[ $rc == 0 && ! -e $pidfile ]]
    fi
}
cleanup() {
    local rc=$?
    trap '' HUP INT TERM
    stop_children || rc=1
    rm -rf "$tmp"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

for phase in write reopen; do
    # A daemon can exit and be reaped by start_be.sh itself before adoption.
    # Let the stock startup script discard a stale file, never a live PID.
    if [[ -s $pidfile ]]; then
        read -r pid < "$pidfile"
        [[ $pid =~ ^[1-9][0-9]*$ && ! -e /proc/$pid ]]
    fi
    listeners=$(ss -H -lnt "sport = :$heartbeat")
    [[ -z $listeners ]]
    # A directly launched child is waitable even in Bash 4.2. Open the read
    # end before spawning so cancellation cannot strand a child opening the FIFO.
    mkfifo "$tmp/$phase.pipe"
    exec 8<>"$tmp/$phase.pipe" 7<"$tmp/$phase.pipe"
    # FE can still report Alive for a few heartbeats after the previous stop.
    for ((i = 0; i < 90; ++i)); do
        backend
        [[ $alive == false ]] && break
        sleep 2
    done
    [[ $alive == false ]]
    previous=$last
    python3 regression-test/script/dense_nullmap_be.py <&7 7<&- 8>&- &
    supervisor=$!
    for ((i = 0; i < 90; ++i)); do
        # A failed daemon stays waitable by the supervisor until shutdown.
        if [[ -s $pidfile ]] && read -r pid < "$pidfile" && [[ $pid =~ ^[1-9][0-9]*$ ]] &&
            [[ $(ps -o stat= -p "$pid") == Z* ]]; then
            echo "BE exited during startup" >&2
            exit 1
        fi
        backend
        if [[ $alive == true && -n $last && $last != "$previous" && $http =~ ^[0-9]+$ ]] &&
            owns_be && owns_port "$heartbeat" && owns_port "$http"; then
            break
        fi
        sleep 2
    done
    ((i < 90))
    setting=enable_experimental_dense_nullmap
    query "SHOW BACKEND CONFIG LIKE '$setting' FROM $be_id\G"
    current=$(awk '$1 == "Value:" {print $2}' "$tmp/query")
    [[ $current == false ]]
    if [[ $phase == write ]]; then
        # A failed run cannot leave the next startup opted in.
        curl -qfsS --max-time 30 --noproxy '*' -X POST "http://127.0.0.1:$http/api/update_config?$setting=true&persist=false"
    fi
    # Both supervisors observe EOF when the launcher exits. Unlike a foreground
    # command, wait lets the signal traps start cleanup while the suite is blocked.
    DORIS_DENSE_NULLMAP_MANIFEST="$tmp/$phase" DORIS_DENSE_NULLMAP_BE_ID="$be_id" \
        LD_LIBRARY_PATH="$JAVA_HOME/lib/server${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
        DORIS_DENSE_NULLMAP_PHASE="$phase" run_command \
        --suite ./run-regression-test.sh --conf "$regression_conf" --run --jdbc "$jdbc" \
        -d datatype_p0/scalar_types -s test_dense_nullmap
    [[ -s "$tmp/$phase" ]]
    owns_be
    stop_children
done
cmp "$tmp/write" "$tmp/reopen"
