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

# Checks how the Kubernetes entrypoints end:
# - the entrypoint exits with the exit code of the start script, so a BE that fails its
#   startup checks ends as Error instead of Completed;
# - when the preStop hook stops the server, the entrypoint waits for the hook. The container
#   ends with the entrypoint, and kubelet reports FailedPreStopHook for a hook it had to kill.
#
# The servers are fake, the preStop scripts and the stop scripts are the real ones. Like the
# images, the stop scripts need Linux: they identify the server by its process name.

set -euo pipefail

if [[ "$(uname -s)" != Linux ]]; then
    echo 'Entrypoint stop and exit tests skipped: they need Linux' >&2
    exit 0
fi

RUNTIME_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
REPO_DIR=$(cd "${RUNTIME_DIR}/../.." && pwd)
TEST_DIR=$(mktemp -d)
trap 'rm -rf "${TEST_DIR}"' EXIT

fail() {
    echo "FAILED: $*" >&2
    exit 1
}

# make_server <path> <pid file> <stop signal>: a fake server that records its PID like the real
# ones and exits with 0 shortly after the stop signal.
make_server() {
    cat > "$1" <<EOF
#!/bin/bash
echo \$\$ > "$2"
trap 'sleep 0.3; exit 0' $3
while true; do sleep 1 & wait \$!; done
EOF
    chmod +x "$1"
}

# make_start_script <path> <command>: a start script that runs the command in the foreground.
make_start_script() {
    printf '#!/bin/bash\n%s\n' "$2" > "$1"
    chmod +x "$1"
}

wait_for_file() {
    local deadline=$((SECONDS + 10))
    until [[ -s "$1" ]]; do
        [[ "${SECONDS}" -lt "${deadline}" ]] || fail "$1 was not created"
        sleep 0.1
    done
}

# running <pid>: the process exists and is not a zombie waiting to be reaped.
running() {
    local state
    state=$(ps -o stat= -p "$1" 2>/dev/null) && [[ "${state}" != Z* ]]
}

# wait_until_exited <pid> <seconds> <what>
wait_until_exited() {
    local deadline=$((SECONDS + $2))
    while running "$1"; do
        if [[ "${SECONDS}" -ge "${deadline}" ]]; then
            kill -9 "$1" 2>/dev/null || true
            fail "$3 did not exit within $2 seconds"
        fi
        sleep 0.1
    done
}

# be_layout <root>: a BE home with the real stop_be.sh.
be_layout() {
    mkdir -p "$1/be/bin" "$1/be/conf" "$1/be/lib" "$1/be/log"
    printf 'LOG_DIR = ${DORIS_HOME}/log/\n' > "$1/be/conf/be.conf"
    install -m 0755 "${REPO_DIR}/bin/stop_be.sh" "$1/be/bin/stop_be.sh"
    make_server "$1/be/lib/doris_be" "$1/be/bin/be.pid" TERM
    make_start_script "$1/be/bin/start_be.sh" "\"$1/be/lib/doris_be\""
}

# fe_layout <root>: an FE home with the real stop_fe.sh; the FE process is called java.
fe_layout() {
    mkdir -p "$1/fe/bin" "$1/fe/conf" "$1/fe/lib" "$1/fe/log"
    printf 'LOG_DIR = ${DORIS_HOME}/log\n' > "$1/fe/conf/fe.conf"
    install -m 0755 "${REPO_DIR}/bin/stop_fe.sh" "$1/fe/bin/stop_fe.sh"
    make_server "$1/fe/lib/java" "$1/fe/bin/fe.pid" TERM
    make_start_script "$1/fe/bin/start_fe.sh" "\"$1/fe/lib/java\""
}

# ms_layout <root>: a meta service home with the real stop.sh, which sends SIGINT. The source
# file is not executable; the build installs it with the execute bit.
ms_layout() {
    mkdir -p "$1/ms/bin" "$1/ms/conf" "$1/ms/lib"
    install -m 0755 "${REPO_DIR}/cloud/script/stop.sh" "$1/ms/bin/stop.sh"
    make_server "$1/ms/lib/doris_cloud" "$1/ms/bin/doris_cloud.pid" INT
    make_start_script "$1/ms/bin/start.sh" "\"$1/ms/lib/doris_cloud\""
    make_start_script "$1/doris-debug" 'exit 0'
}

# run_be_entrypoint <variant> <root>: run the end of a BE entrypoint, from start_be.sh on.
run_be_entrypoint() {
    local entrypoint="${RUNTIME_DIR}/be/resource/$1_entrypoint.sh"
    (
        set +euo pipefail
        DORIS_HOME="$2/be"
        export BE_CONFIG="${DORIS_HOME}/conf/be.conf"
        # shellcheck disable=SC1090
        source <(sed -n -E '/^(function )?(log_stderr|parse_confval_from_conf|post_exit|wait_for_prestop_hook)\(\)/,/^}/p' "${entrypoint}")
        # Match the literal command in the entrypoint source.
        # shellcheck disable=SC1090,SC2016
        source <(sed -n '/^\$DORIS_HOME\/bin\/start_be.sh --console$/,$p' "${entrypoint}")
    )
}

# run_fe_entrypoint <variant> <root>: run the end of an FE entrypoint after start_fe.sh.
run_fe_entrypoint() {
    local entrypoint="${RUNTIME_DIR}/fe/resource/$1_entrypoint.sh"
    (
        set +euo pipefail
        DORIS_HOME="$2/fe"
        # shellcheck disable=SC1090
        source <(sed -n -E '/^(function )?(log_stderr|wait_for_prestop_hook)\(\)/,/^}/p' "${entrypoint}")
        "${DORIS_HOME}/bin/start_fe.sh" --console
        # Match the literal statement in the entrypoint source.
        # shellcheck disable=SC1090,SC2016
        source <(sed -n '/^fe_exit_code=\$?$/,$p' "${entrypoint}")
    )
}

run_ms_entrypoint() {
    DORIS_HOME="$2" CONFIGMAP_PATH="$2/no-configmap" bash "${RUNTIME_DIR}/ms/resource/ms_disaggregated_entrypoint.sh"
}

# check_graceful_stop <component> <variant> <server pid file>: start the entrypoint, stop the
# server through the real preStop hook, and require that the hook has finished, with exit code
# 0, by the time the entrypoint exits.
check_graceful_stop() {
    local component=$1 variant=$2 server_pid_file=$3
    local root="${TEST_DIR}/${variant}"
    local entry_pid hook_pid entry_rc=0 hook_rc=0
    "${component}_layout" "${root}"
    # Without job control, bash starts background jobs with SIGINT ignored, and the meta
    # service is stopped with SIGINT.
    set -m
    "run_${component}_entrypoint" "${variant}" "${root}" > "${root}/entrypoint.log" 2>&1 &
    entry_pid=$!
    set +m
    wait_for_file "${root}/${server_pid_file}"
    # be_disaggregated_prestop.sh derives its root from DORIS_HOME, the others from DORIS_ROOT.
    DORIS_ROOT="${root}" DORIS_HOME="${root}" \
        bash "${RUNTIME_DIR}/${component}/resource/${variant}_prestop.sh" > "${root}/prestop.log" 2>&1 &
    hook_pid=$!
    wait_until_exited "${entry_pid}" 60 "${variant}: the entrypoint"
    wait "${entry_pid}" || entry_rc=$?
    # The container would end here, and with it any process left in it.
    if running "${hook_pid}"; then
        kill -9 "${hook_pid}" 2>/dev/null || true
        fail "${variant}: the entrypoint exited while the preStop hook was still running"
    fi
    wait "${hook_pid}" || hook_rc=$?
    [[ "${entry_rc}" -eq 0 ]] || fail "${variant}: the entrypoint exited with ${entry_rc} after a graceful stop"
    [[ "${hook_rc}" -eq 0 ]] || fail "${variant}: the preStop hook exited with ${hook_rc}"
    [[ ! -e "${root}/${component}/bin/prestop.pid" ]] || fail "${variant}: the preStop hook left prestop.pid behind"
    grep -q 'has finished' "${root}/entrypoint.log" || [[ "${component}" == ms ]] ||
        fail "${variant}: the entrypoint did not wait for the preStop hook"
}

check_graceful_stop be be be/bin/be.pid
check_graceful_stop be be_disaggregated be/bin/be.pid
check_graceful_stop fe fe fe/bin/fe.pid
check_graceful_stop fe fe_disaggregated fe/bin/fe.pid
check_graceful_stop ms ms_disaggregated ms/bin/doris_cloud.pid

echo 'Graceful stop tests passed'

# A start script that fails (for example the BE startup checks) must fail the container.
for variant in be be_disaggregated; do
    root="${TEST_DIR}/${variant}-failed-start"
    be_layout "${root}"
    make_start_script "${root}/be/bin/start_be.sh" \
        "echo \"Disable swap memory before starting be\"; exit 1"
    rc=0
    run_be_entrypoint "${variant}" "${root}" > "${root}/entrypoint.log" 2>&1 || rc=$?
    [[ "${rc}" -eq 1 ]] || fail "${variant}: a failed start_be.sh ended the entrypoint with ${rc}"
    grep -q 'start_be.sh exited with code 1' "${root}/entrypoint.log" ||
        fail "${variant}: the exit code of start_be.sh was not logged"
done
for variant in fe fe_disaggregated; do
    root="${TEST_DIR}/${variant}-failed-start"
    fe_layout "${root}"
    make_start_script "${root}/fe/bin/start_fe.sh" 'exit 3'
    rc=0
    run_fe_entrypoint "${variant}" "${root}" > "${root}/entrypoint.log" 2>&1 || rc=$?
    [[ "${rc}" -eq 3 ]] || fail "${variant}: a failed start_fe.sh ended the entrypoint with ${rc}"
done
root="${TEST_DIR}/ms-failed-start"
ms_layout "${root}"
make_start_script "${root}/ms/bin/start.sh" 'exit 4'
rc=0
run_ms_entrypoint ms_disaggregated "${root}" > "${root}/entrypoint.log" 2>&1 || rc=$?
[[ "${rc}" -eq 4 ]] || fail "ms_disaggregated: a failed start.sh ended the entrypoint with ${rc}"

echo 'Entrypoint exit code tests passed'
