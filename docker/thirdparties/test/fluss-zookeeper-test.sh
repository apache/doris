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

set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../docker-compose/fluss" && pwd)"
tmp=$(mktemp -d)
trap 'if [[ -n ${pid:-} ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi; rm -rf "$tmp"' EXIT
export ZK_CLI="$tmp/zkCli.sh" PROBE_TEST="$tmp"
cat >"$ZK_CLI" <<'CLI'
#!/usr/bin/env bash
set -eu
echo session >>"$PROBE_TEST/calls"
echo 'WATCHER::'
i=0
while read -r cmd path; do
    [[ $cmd != quit ]] || break
    ((++i))
    case "$path" in
        /fluss/metadata/databases/fluss_test/tables/*)
            printf '{"version":2,"table_id":%d}\n' "$i"
            ;;
        /fluss/tabletservers/tables/"$i"/laketable)
            if [[ $i == 2 && -e $PROBE_TEST/missing ]]; then
                echo 'Node does not exist'
            elif [[ $i == 1 ]]; then
                echo '{"version":1,"snapshot_id":100}'
            else
                printf '{"version":2,"lake_snapshots":[{"snapshot_id":1,"readable_offsets":"a"},{"snapshot_id":%d,"readable_offsets":"b"},{"snapshot_id":99,"tiered_offsets":"c"}]}\n' "$i"
            fi
            ;;
        *) exit 1 ;;
    esac
done
[[ $i == 15 ]]
CLI
chmod +x "$ZK_CLI"
sed "s|^CONTROL_DIR=.*|CONTROL_DIR=$tmp/control|" "$root/scripts/run-zookeeper-probe.sh" >"$tmp/probe"
bash "$tmp/probe" &
pid=$!
wait_for_file() {
    for ((i=0; i<100; i++)); do
        [[ ! -f "$1" ]] || return 0
        kill -0 "$pid"
        sleep 0.1
    done
    echo "Timeout waiting for $1" >&2
    return 1
}
request() {
    echo "$1" >"$tmp/request"
    mv "$tmp/request" "$tmp/control/EXPORT_REQUEST"
}
wait_for_file "$tmp/control/READY"
request 1-2-3
reply="$tmp/control/SNAPSHOTS.1-2-3"
wait_for_file "$reply"
[[ $(wc -l <"$tmp/calls") -eq 2 && $(wc -l <"$reply") -eq 16 ]]
grep -qx 'generation=1-2-3' "$reply"
grep -qx 'lake_log=100' "$reply"
grep -qx 'lake_cold=2' "$reply"
grep -qx 'big_pk=15' "$reply"

touch "$tmp/missing"
request 4-5-6
wait_for_file "$tmp/control/EXPORT_FAILED.4-5-6"
[[ ! -e "$tmp/control/SNAPSHOTS.4-5-6" ]]
echo 'Fluss ZooKeeper batch, generation and partial response tests passed'
