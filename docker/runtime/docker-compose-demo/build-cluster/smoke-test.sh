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
#
# Smoke test for docker-compose/3fe_3be/docker-compose.yaml: brings the cluster
# up under its own project name, subnet and host ports (so a cluster you are
# working with stays untouched), then gives nodes new IPs the way docker compose
# does when it recreates containers, and checks that the cluster keeps working.
# It removes the cluster and its volumes at the end.
#
#   ./smoke-test.sh [fe image] [be image]
#
# The images default to DORIS_FE_IMAGE and DORIS_BE_IMAGE, then to the tags that
# docker/runtime/docker-build.sh builds, doris.fe:4.1.5 and doris.be:4.1.5.

set -euo pipefail

export DORIS_FE_IMAGE=${1:-${DORIS_FE_IMAGE:-doris.fe:4.1.5}}
export DORIS_BE_IMAGE=${2:-${DORIS_BE_IMAGE:-doris.be:4.1.5}}
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WAIT_SECONDS=${WAIT_SECONDS:-600}
SUBNET=172.31.93
export COMPOSE_PROJECT_NAME=doris-smoke-3fe-3be
export FE_QUERY_PORT=29030 FE_HTTP_PORT=28030 BE1_HTTP_PORT=28041 BE2_HTTP_PORT=28042 BE3_HTTP_PORT=28043
NETWORK="${COMPOSE_PROJECT_NAME}_default"

# A subnet of its own, so that a placeholder container can take the old IP of a node; the
# compose file pins no address
OVERRIDE=$(mktemp)
cat >"${OVERRIDE}" <<EOF
networks:
  default:
    ipam:
      config:
        - subnet: ${SUBNET}.0/24
EOF

compose() { docker compose -f "${HERE}/docker-compose/3fe_3be/docker-compose.yaml" -f "${OVERRIDE}" "$@"; }
remove_placeholders() {
    local ids
    ids=$(docker ps -aq --filter "label=doris-smoke=${COMPOSE_PROJECT_NAME}")
    [[ -z "${ids}" ]] || docker rm -f ${ids} >/dev/null
}
cleanup() {
    local rc=$?
    if ((rc != 0)); then
        echo "--- compose state ---" >&2
        compose ps >&2 || true
        echo "--- recent logs ---" >&2
        compose logs --tail 40 --no-log-prefix 2>&1 | tail -120 >&2 || true
    fi
    compose down -v --remove-orphans >/dev/null 2>&1 || true
    remove_placeholders || true
    rm -f "${OVERRIDE}"
    exit "${rc}"
}
trap cleanup EXIT

step() { printf '\n== %s\n' "$*"; }
fail() {
    echo "FAIL: $*" >&2
    exit 1
}
# q <fe service> <sql>: batch output, no header
q() { compose exec -T "$1" mysql -uroot -h127.0.0.1 -P9030 -N --batch --connect-timeout=3 -e "$2"; }
# column <fe service> <show statement> <column name> [<filter column> <value>]
column() {
    compose exec -T "$1" mysql -uroot -h127.0.0.1 -P9030 --batch --connect-timeout=3 -e "$2" |
        awk -F'\t' -v want="$3" -v fc="${4:-}" -v fv="${5:-}" '
            NR == 1 { for (i = 1; i <= NF; i++) col[$i] = i; next }
            fc == "" || $col[fc] == fv { print $col[want] }'
}
master_fe() { column "$1" 'show frontends' Host IsMaster true; }
wait_for() { # wait_for <seconds> <description> <command...>
    local timeout=$1 what=$2
    shift 2
    local deadline=$((SECONDS + timeout))
    while ((SECONDS < deadline)); do
        if "$@" >/dev/null 2>&1; then return 0; fi
        sleep 2
    done
    fail "timed out waiting for ${what}"
}
healthy() { [[ "$(docker inspect -f '{{.State.Health.Status}}' "$(compose ps -q "$1")" 2>/dev/null)" == healthy ]]; }
ip_of() { docker inspect -f "{{(index .NetworkSettings.Networks \"${NETWORK}\").IPAddress}}" "$(compose ps -q "$1")"; }
# all_alive <fe service>: the three FEs and the three BEs, by host name, are alive
all_alive() {
    [[ "$(column "$1" 'show frontends' Host Alive true | sort | tr '\n' ' ')" == 'fe-1 fe-2 fe-3 ' ]] &&
        [[ "$(column "$1" 'show backends' Host Alive true | sort | tr '\n' ' ')" == 'be-1 be-2 be-3 ' ]]
}
# hold <ip>: a placeholder container on the old address of a node, so that the node gets another
hold() {
    docker run -d --label "doris-smoke=${COMPOSE_PROJECT_NAME}" --network "${NETWORK}" --ip "$1" \
        --entrypoint sleep "${DORIS_BE_IMAGE}" 3600 >/dev/null
}
rows() { q "$1" 'select count(*) from smoke.t'; }
rows_are() { [[ "$(rows "$1")" == "$2" ]]; }
# Right after a node gets a new IP, the first loads and queries can fail while other nodes still
# use its old address, from a DNS cache or an RPC connection; how long depends on the Doris
# version (see README.md). These two retry and report how long it took.
# write <fe service> <row>: insert the row through the FE
write() {
    local started=${SECONDS}
    wait_for "${WAIT_SECONDS}" "a write through $1" q "$1" "insert into smoke.t values $2"
    echo "  wrote through $1 after $((SECONDS - started))s"
}
# expect_rows <fe service> <count>: a read through the FE returns the count
expect_rows() {
    local started=${SECONDS}
    wait_for "${WAIT_SECONDS}" "$2 rows through $1" rows_are "$1" "$2"
    echo "  $2 rows through $1 after $((SECONDS - started))s"
}
# recreate <service> <fe service to ask>: recreate the container of a node on another IP
recreate() {
    local old new
    old=$(ip_of "$1")
    compose rm -sf "$1" >/dev/null 2>&1
    hold "${old}"
    compose up -d --no-deps "$1" >/dev/null 2>&1
    new=$(ip_of "$1")
    [[ "${new}" != "${old}" ]] || fail "$1 kept ${old}"
    wait_for "${WAIT_SECONDS}" "$1 healthy" healthy "$1"
    wait_for "${WAIT_SECONDS}" "every node alive" all_alive "$2"
    echo "  $1: ${old} -> ${new}, everything alive again"
}

step "starting from ${DORIS_FE_IMAGE} and ${DORIS_BE_IMAGE} (project ${COMPOSE_PROJECT_NAME}, subnet ${SUBNET}.0/24)"
compose up -d --wait --wait-timeout "${WAIT_SECONDS}" >/dev/null
echo "  up after ${SECONDS}s"
wait_for "${WAIT_SECONDS}" "every node alive" all_alive fe-1
compose ps --format 'table {{.Service}}\t{{.Status}}' | sed 's/^/  /'
for service in fe-1 fe-2 fe-3 be-1 be-2 be-3; do
    printf '  %s is at %s\n' "${service}" "$(ip_of "${service}")"
done

step "nodes are registered by name"
column fe-1 'show frontends' Host | sort | tr '\n' ' ' | grep -qx 'fe-1 fe-2 fe-3 ' || fail "FEs by name"
column fe-1 'show backends' Host | sort | tr '\n' ' ' | grep -qx 'be-1 be-2 be-3 ' || fail "BEs by name"
echo "  master is $(master_fe fe-1)"

step "create, insert, read back, three replicas"
q fe-1 "create database if not exists smoke"
q fe-1 "drop table if exists smoke.t"
# A BE is alive before it has reported its disks, and until all three have, a table with three
# replicas cannot be created
wait_for "${WAIT_SECONDS}" "a table with three replicas" q fe-1 "create table if not exists smoke.t (k int, v varchar(32))
    duplicate key(k) distributed by hash(k) buckets 4 properties ('replication_num' = '3')"
q fe-1 "insert into smoke.t values (1,'a'),(2,'b'),(3,'c')"
[[ "$(rows fe-1)" == 3 ]] || fail "insert/select mismatch"
echo "  3 rows"

step "stream load from the host: the FE redirects to the public endpoints of the BEs"
for i in 1 2 3; do
    port_var="BE${i}_HTTP_PORT"
    q fe-1 "alter system modify backend 'be-${i}:9050' set ('tag.location' = 'default', 'tag.public_endpoint' = '127.0.0.1:${!port_var}')"
done
location=$(curl -sS -o /dev/null -w '%{redirect_url}' -u root: -H 'redirect-policy: public' \
    -H 'Expect: 100-continue' -T /dev/null "http://127.0.0.1:${FE_HTTP_PORT}/api/smoke/t/_stream_load")
[[ "${location}" =~ ^http://(root:@)?127\.0\.0\.1:2804[123]/api/smoke/t/_stream_load ]] ||
    fail "redirected to ${location}"
echo "  redirected to ${location}"
printf '4,d\n5,e\n' | curl -sS --location-trusted -u root: -H 'redirect-policy: public' \
    -H 'column_separator:,' -H 'Expect:100-continue' -T - \
    "http://127.0.0.1:${FE_HTTP_PORT}/api/smoke/t/_stream_load" | grep -q '"Status": *"Success"' ||
    fail "stream load from the host did not report Success"
[[ "$(rows fe-1)" == 5 ]] || fail "row count after the stream load"
echo "  5 rows"

step "recreate a BE on another IP"
recreate be-1 fe-1
write fe-1 "(6,'f')"
expect_rows fe-1 6

step "recreate a follower FE on another IP"
follower=$(column fe-1 'show frontends' Host IsMaster false | sort | head -1)
recreate "${follower}" fe-1
expect_rows "${follower}" 6

step "recreate the master FE on another IP"
old_master=$(master_fe fe-1)
other=$(column fe-1 'show frontends' Host IsMaster false | sort | head -1)
recreate "${old_master}" "${other}"
echo "  master is now $(master_fe "${other}")"
write "${old_master}" "(7,'g')"
expect_rows "${old_master}" 7

step "restart the whole cluster with every node on another IP"
declare -A old_ip
for service in fe-1 fe-2 fe-3 be-1 be-2 be-3; do
    old_ip[${service}]=$(ip_of "${service}")
done
stopped_at=${SECONDS}
compose stop >/dev/null 2>&1
echo "  stopped in $((SECONDS - stopped_at))s"
for service in fe-1 fe-2 fe-3 be-1 be-2 be-3; do
    # 137 means the stop signal went unanswered and docker killed the container
    code=$(docker inspect -f '{{.State.ExitCode}}' "$(compose ps -aq "${service}")")
    [[ "${code}" != 137 ]] || fail "${service} did not stop on the stop signal and was killed"
    hold "${old_ip[${service}]}"
done
compose up -d --wait --wait-timeout "${WAIT_SECONDS}" >/dev/null
wait_for "${WAIT_SECONDS}" "every node alive" all_alive fe-1
for service in fe-1 fe-2 fe-3 be-1 be-2 be-3; do
    [[ "$(ip_of "${service}")" != "${old_ip[${service}]}" ]] || fail "${service} kept its IP"
    printf '  %s: %s -> %s\n' "${service}" "${old_ip[${service}]}" "$(ip_of "${service}")"
done
# The FEs start before the BE containers do, so their first lookups of the BE names fail. An FE
# without the DNS cache refresh of #71804 keeps such a failed lookup until its periodic refresh.
expect_rows fe-1 7
write fe-1 "(8,'h')"
expect_rows fe-1 8
echo "  master is $(master_fe fe-1)"

printf '\nsmoke test passed (%s, %s, %ss)\n' "${DORIS_FE_IMAGE}" "${DORIS_BE_IMAGE}" "${SECONDS}"
