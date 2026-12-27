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

set -eo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." &>/dev/null && pwd)"
TEST_DIR="$(mktemp -d /tmp/doris-docker-test.XXXXXX)"
TEST_LOG="${TEST_DIR}/commands.log"
ORIGINAL_PATH="${PATH}"
trap 'rm -rf "${TEST_DIR}"' EXIT

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

mkdir -p "${TEST_DIR}/bin"

cat >"${TEST_DIR}/bin/docker" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == "info" ]]; then
    if [[ "${DOCKER_INFO_EXIT:-0}" -ne 0 ]]; then
        exit "${DOCKER_INFO_EXIT}"
    fi
    if [[ "${2:-}" == "--format" ]]; then
        if [[ "${3}" == '{{.ServerVersion}}' ]]; then
            printf '%s\n' "${DOCKER_SERVER_VERSION}"
        else
            printf '["name=%s"]\n' "${DOCKER_SECURITY_MODE}"
        fi
    fi
    exit 0
fi
printf 'docker %s\n' "$*" >>"${TEST_LOG}"
if [[ "${1:-}" == "run" && -n "${DOCKER_TEST_CID:-}" ]]; then
    cidfile=""
    prev=""
    for arg in "$@"; do
        if [[ "$prev" == "--cidfile" ]]; then
            cidfile="$arg"
            break
        fi
        prev="$arg"
    done
    [[ -n "$cidfile" && ! -e "$cidfile" ]] || exit 98
    printf '%s\n' "${DOCKER_TEST_CID}" >"$cidfile"
    if [[ -n "${DOCKER_TEST_WAIT_PID:-}" ]]; then
        trap '' TERM
        printf '%s\n' "$$" >"${DOCKER_TEST_WAIT_PID}"
        # Ignore TERM until docker rm removes this container, modeling a stuck payload.
        for _ in $(seq 1 600); do
            [[ -f "${DOCKER_TEST_REMOVED_DIR:-}/${DOCKER_TEST_CID}" ]] && exit 137
            sleep 0.05
        done
        exit 99
    fi
    exit "${DOCKER_RUN_EXIT:-0}"
fi
if [[ "${1:-}" == "rm" && -n "${DOCKER_TEST_REMOVED_DIR:-}" ]]; then
    mkdir -p "${DOCKER_TEST_REMOVED_DIR}"
    : >"${DOCKER_TEST_REMOVED_DIR}/${!#}"
fi
if [[ "${1:-}" == "inspect" && -n "${DOCKER_INSPECT_OUT:-}" ]]; then
    printf '%s\n' "${DOCKER_INSPECT_OUT}"
fi
EOF

cat >"${TEST_DIR}/bin/sudo" <<'EOF'
#!/usr/bin/env bash
printf 'sudo %s\n' "$*" >>"${TEST_LOG}"
exit 125
EOF

chmod +x "${TEST_DIR}/bin/docker" "${TEST_DIR}/bin/sudo"
export PATH="${TEST_DIR}/bin:${ORIGINAL_PATH}"
export TEST_LOG DOCKER_SECURITY_MODE
HOST_OS=Linux

# shellcheck source=../docker-command.sh
. "${ROOT}/docker-command.sh"

docker_cli() {
    docker "$@"
}

unset DOCKER_HOST DOCKER_CONTEXT
DOCKER_SECURITY_MODE=rootless
configure_docker_access
: >"${TEST_LOG}"
export DOCKER_USE_SUDO=1 # A legacy environment must not enable elevation.
docker_cli ps
unset DOCKER_USE_SUDO
grep -Fxq 'docker ps' "${TEST_LOG}" || fail "docker_cli did not call Docker directly"
if grep -q '^sudo ' "${TEST_LOG}"; then
    fail "rootless mode invoked sudo"
fi

export DOCKER_SERVER_VERSION=29.4.0
if require_rootless_host_network 2>/dev/null; then
    fail "rootless Docker before 29.5 was accepted for host networking"
fi
DOCKER_SERVER_VERSION=29.5.0
require_rootless_host_network || fail "rootless Docker 29.5 was rejected"
DOCKER_SERVER_VERSION=30.0.0
require_rootless_host_network || fail "newer rootless Docker was rejected"

DOCKER_SECURITY_MODE=seccomp
: >"${TEST_LOG}"
if configure_docker_access 2>/dev/null; then
    fail "Linux accepted a rootful daemon"
fi
[[ ! -s "${TEST_LOG}" ]] || fail "a rootful daemon triggered elevation"

# macOS keeps direct Docker Desktop access without Linux rootless detection.
HOST_OS=Darwin
configure_docker_access || fail "Docker Desktop was rejected"
require_rootless_host_network || fail "Linux version requirement applied to macOS"
HOST_OS=Linux
DOCKER_SECURITY_MODE=rootless

# Discover the user's socket even if the default system daemon is accessible.
export XDG_RUNTIME_DIR="${TEST_DIR}/runtime"
mkdir -p "${XDG_RUNTIME_DIR}"
python3 - "${XDG_RUNTIME_DIR}/docker.sock" <<'PY'
import socket
import sys
connection = socket.socket(socket.AF_UNIX)
connection.bind(sys.argv[1])
connection.close()
PY
unset DOCKER_HOST DOCKER_CONTEXT
configure_docker_access
[[ "${DOCKER_HOST}" == "unix://${XDG_RUNTIME_DIR}/docker.sock" ]] || fail "user socket was not discovered"

DOCKER_HOST=unix:///explicit/docker.sock
configure_docker_access
[[ "${DOCKER_HOST}" == unix:///explicit/docker.sock ]] || fail "explicit endpoint was replaced"
unset DOCKER_HOST
export DOCKER_CONTEXT=review-rootless
configure_docker_access
[[ -z "${DOCKER_HOST+x}" ]] || fail "explicit context was replaced"
unset DOCKER_CONTEXT

# A failed daemon probe must not run a host operation or silently escalate it.
export DOCKER_INFO_EXIT=17
export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/docker.sock"
: >"${TEST_LOG}"
status=0
(configure_docker_access && touch "${TEST_DIR}/unexpected") 2>/dev/null || status=$?
[[ "${status}" -eq 1 ]] || fail "failed daemon probe did not propagate its error"
[[ ! -e "${TEST_DIR}/unexpected" ]] || fail "host command ran after daemon probe failed"
[[ ! -s "${TEST_LOG}" ]] || fail "failed daemon probe invoked sudo or another Docker operation"

# Standalone verification must discover the same daemon as the launcher
# without requiring a registry, an export platform or a fresh snapshot.
unset DOCKER_HOST DOCKER_CONTEXT CONTAINER_UID
printf '#!/bin/sh\necho Linux\n' >"$TEST_DIR/bin/uname"
chmod +x "$TEST_DIR/bin/uname"
cp "$ROOT"/{docker-command.sh,prebake-common.sh,custom_settings.env} "$TEST_DIR/"
for component in hive iceberg; do
    fixture="$TEST_DIR/docker-compose/$component"
    mkdir -p "$fixture/scripts"
    cp "$ROOT/docker-compose/$component/prebake.sh" "$fixture/"
    cat >"$fixture/scripts/verify-fixture.sh" <<'EOF'
printf '%s|%s|%s|%s\n' "${DOCKER_HOST-}" "${DOCKER_CONTEXT-}" "${CONTAINER_UID-unset}" "$*" >"$TEST_LOG"
EOF
    verify=(bash "$fixture/prebake.sh" verify)
    if [[ $component == hive ]]; then verify+=(hive2); fi
    if [[ $component == hive ]]; then verify+=(--mode restore); else verify+=(--mode full); fi
    : >"$TEST_LOG"
    if "${verify[@]}" 2>/dev/null || [[ -s $TEST_LOG ]]; then fail "$component skipped Docker access check"; fi
    # Fingerprints are available even when the Docker probe fails.
    bash "$ROOT/docker-compose/$component/prebake.sh" fingerprint | grep -Eq '^[a-f0-9]{64}$' \
        || fail "$component fingerprint required Docker"
    unset DOCKER_INFO_EXIT
    if DOCKER_SECURITY_MODE=seccomp "${verify[@]}" 2>/dev/null || [[ -s $TEST_LOG ]]; then
        fail "$component accepted a rootful daemon"
    fi
    "${verify[@]}"
    case "$component" in
        hive)
            grep -Fxq "unix://$XDG_RUNTIME_DIR/docker.sock||doris--|hive2 --mode restore" "$TEST_LOG"
            CONTAINER_UID="" DOCKER_CONTEXT=review-rootless "${verify[@]}"
            grep -Fxq '|review-rootless||hive2 --mode restore' "$TEST_LOG"
            CONTAINER_UID=custom- DOCKER_HOST=unix:///explicit.sock bash "$fixture/prebake.sh" verify hive3 --mode export
            grep -Fxq 'unix:///explicit.sock||custom-|hive3 --mode export' "$TEST_LOG" ;;
        iceberg)
            grep -Fxq "unix://$XDG_RUNTIME_DIR/docker.sock||unset|--mode full" "$TEST_LOG"
            DOCKER_CONTEXT=review-rootless "${verify[@]}"
            grep -Fxq '|review-rootless|unset|--mode full' "$TEST_LOG" ;;
    esac
    export DOCKER_INFO_EXIT=17
done

# Ephemeral containers must always force-remove a recorded cidfile on exit,
# failed start (e.g. stuck in status=created) and signal cancellation.
: >"${TEST_LOG}"
DOCKER_TEST_CID="1111222233334444" DOCKER_RUN_EXIT=0 docker_run_ephemeral --network none alpine:3.20 true
grep -Fq 'docker rm -fv 1111222233334444' "${TEST_LOG}" || fail "normal ephemeral run did not ensure cleanup"
if grep -q '^docker inspect ' "${TEST_LOG}"; then
    fail "successful ephemeral run should not inspect container"
fi

: >"${TEST_LOG}"
status=0
DOCKER_TEST_CID="deadbeefcafe0001" DOCKER_RUN_EXIT=125 DOCKER_INSPECT_OUT="created|simulated mount failure" \
    docker_run_ephemeral --network none alpine:3.20 true 2>"${TEST_DIR}/ephemeral.err" || status=$?
[[ "${status}" -eq 125 ]] || fail "failed ephemeral run lost exit code: ${status}"
grep -Fq 'Removing leftover ephemeral container deadbeefcafe (created|simulated mount failure)' "${TEST_DIR}/ephemeral.err" \
    || fail "failed ephemeral run did not log diagnostic state"
grep -Fq 'docker rm -fv deadbeefcafe0001' "${TEST_LOG}" || fail "failed ephemeral run leaked created container"

: >"${TEST_LOG}"
wait_pid_file="${TEST_DIR}/wait.pid"
removed_dir="${TEST_DIR}/removed"
python3 - "${ROOT}" "${wait_pid_file}" "${removed_dir}" <<'PY'
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

root, wait_pid_file, removed_dir = sys.argv[1:4]
env = dict(os.environ, DOCKER_TEST_CID="feedface12345678",
           DOCKER_TEST_WAIT_PID=wait_pid_file, DOCKER_TEST_REMOVED_DIR=removed_dir)
# Model real launcher cancellation: send SIGTERM to the worker's process group
# while the docker stub ignores TERM. docker_run_ephemeral must interrupt wait
# and issue docker rm -fv immediately without waiting for docker run to exit.
proc = subprocess.Popen(
    ["bash", "-c", 'trap "exit 143" TERM; . "$1/docker-command.sh"; docker_run_ephemeral --network none alpine:3.20 true',
     "_", root],
    env=env, start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
)
for _ in range(100):
    if Path(wait_pid_file).is_file() and Path(wait_pid_file).stat().st_size > 0:
        break
    time.sleep(0.05)
else:
    proc.kill()
    sys.exit("FAIL: ephemeral signal test did not start docker stub")
os.killpg(proc.pid, signal.SIGTERM)
try:
    rc = proc.wait(timeout=5)
except subprocess.TimeoutExpired:
    os.killpg(proc.pid, signal.SIGKILL)
    sys.exit("FAIL: interrupted ephemeral run hung instead of removing container")
assert rc == 143, f"expected exit 143, got {rc}"
PY
grep -Fq 'docker rm -fv feedface12345678' "${TEST_LOG}" || fail "interrupted ephemeral run leaked container"

echo "PASS"
