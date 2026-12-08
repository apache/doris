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

################################################################
# This script will restart all thirdparty containers
################################################################

set -eo pipefail

if ((BASH_VERSINFO[0] < 4)); then
    echo "ERROR: run-thirdparties-docker.sh requires Bash 4 or newer." >&2
    echo "On macOS, install a newer Bash with: brew install bash" >&2
    exit 1
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"
HOST_OS="$(uname -s)"

. "${ROOT}/docker-command.sh"

docker_cli() {
    docker "$@"
}

. "${ROOT}/custom_settings.env"
. "${ROOT}/juicefs-helpers.sh"
. "${ROOT}/docker-compose/hive/scripts/bootstrap/paimon-hms-fixtures.sh"
. "${ROOT}/docker-compose/hive/scripts/bootstrap/hive-fixture-artifacts.sh"
. "${ROOT}/docker-health.sh"
. "${ROOT}/docker-compose/hive/scripts/bootstrap/bootstrap-groups.sh"

usage() {
    echo "
Usage: $0 <options>
  Optional options:
     [no option]        start all components
     --help,-h          show this usage
     -c mysql           start MySQL
     -c mysql,hive3     start MySQL and Hive3
     --stop             stop the specified components
     --reserve-ports    unsupported; configure host port reservations separately
     --no-load-data     do not load data into the components
     --load-parallel <num>  positive number of data-loading workers (default half the CPU count, minimum 1)
     --hive-mode <mode>     hive startup mode: fast, refresh, rebuild
     --hive-modules <list>  comma separated hive modules to refresh

  All valid components:
    mysql,pg,oracle,sqlserver,clickhouse,es,hive2,hive3,iceberg,iceberg-rest,hudi,kafka,mariadb,db2,oceanbase,kerberos,ranger,polaris,minio,fluss,mongodb
  "
    exit 1
}
DEFAULT_COMPONENTS="mysql,es,hive2,hive3,pg,oracle,sqlserver,clickhouse,mariadb,iceberg,hudi,db2,oceanbase,kerberos,minio"
ALL_COMPONENTS="${DEFAULT_COMPONENTS},iceberg-rest,kafka,ranger,polaris,fluss,mongodb"
COMPONENTS=$2
HELP=0
STOP=0
NEED_RESERVE_PORTS=0
export NEED_LOAD_DATA=1
cpu_count=$(getconf _NPROCESSORS_ONLN)
export LOAD_PARALLEL=$(( cpu_count > 1 ? cpu_count / 2 : 1 ))
export START_PROGRESS_INTERVAL="${START_PROGRESS_INTERVAL:-60}"
export HIVE_HQL_PARALLEL="${HIVE_HQL_PARALLEL:-4}"
export START_CLEANUP_ON_FAILURE="${START_CLEANUP_ON_FAILURE:-1}"
export HIVE_MODE="${HIVE_MODE:-refresh}"
export HIVE_MODULES="${HIVE_MODULES:-all}"
HIVE_SHARED_ID="${HIVE_SHARED_ID:-doris-shared}"
: "${HIVE_BASELINE_VERSION:?HIVE_BASELINE_VERSION must be set in custom_settings.env}"
: "${HIVE_BASELINE_TARBALL_CACHE:?HIVE_BASELINE_TARBALL_CACHE must be set in custom_settings.env}"

if [[ -z "${IP_HOST:-}" ]]; then
    if [[ "${HOST_OS}" == "Darwin" ]]; then
        # macOS has neither `ip` nor `hostname -I`, and its LAN address would be
        # the wrong answer anyway: the "host" the `network_mode: host` services
        # join is the Docker Desktop VM, not this machine. Everything reaches
        # everything else on the VM's loopback, and Docker Desktop forwards the
        # Mac's loopback into it, so 127.0.0.1 is consistent on both sides.
        # (That forwarding is the "host networking" beta -- Settings ->
        # Resources -> Network. With it off, the ports exist only in the VM.)
        export IP_HOST=127.0.0.1
    elif command -v ip >/dev/null 2>&1; then
        export IP_HOST=$(ip -4 addr show scope global | awk '/inet / {print $2}' | cut -d/ -f1 | head -n 1)
    elif command -v hostname >/dev/null 2>&1; then
        export IP_HOST=$(hostname -I 2>/dev/null | awk '{print $1}')
    fi
fi

if [[ "$#" -eq 0 ]]; then
    # default
    COMPONENTS="${DEFAULT_COMPONENTS}"
else
    while (($#)); do
        case "$1" in
        -h|--help)
            HELP=1
            shift
            ;;
        --stop)
            STOP=1
            shift
            ;;
        -c)
            (($# >= 2)) || usage
            COMPONENTS=$2
            shift 2
            ;;
        --reserve-ports)
            NEED_RESERVE_PORTS=1
            shift
            ;;
        --no-load-data)
            export NEED_LOAD_DATA=0
            shift
            ;;
        --load-parallel)
            (($# >= 2)) || usage
            export LOAD_PARALLEL=$2
            shift 2
            ;;
        --hive-mode)
            (($# >= 2)) || usage
            export HIVE_MODE=$2
            shift 2
            ;;
        --hive-modules)
            (($# >= 2)) || usage
            export HIVE_MODULES=$2
            shift 2
            ;;
        --)
            shift
            break
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage
            ;;
        esac
    done
    if [[ "${COMPONENTS}"x == ""x ]]; then
        if [[ "${STOP}" -eq 1 ]]; then
            COMPONENTS="${ALL_COMPONENTS}"
        fi
        if [[ "${NEED_RESERVE_PORTS}" -eq 1 ]]; then
            COMPONENTS="${DEFAULT_COMPONENTS}"
        fi
    fi
fi

if [[ "${HELP}" -eq 1 ]]; then
    usage
fi

if [[ "${COMPONENTS}"x == ""x ]]; then
    echo "Invalid arguments"
    echo ${COMPONENTS}
    usage
fi

if [[ "${CONTAINER_UID}"x == "doris--"x ]]; then
    echo "Must set CONTAINER_UID to a unique name in custom_settings.env"
    exit 1
fi

# A snapshot miss can reach the extraction pool after a volume reset.
if [[ $STOP -ne 1 && ! $LOAD_PARALLEL =~ ^[1-9][0-9]*$ ]]; then
    echo "Invalid --load-parallel '$LOAD_PARALLEL' (expected a positive integer)" >&2
    exit 1
fi

configure_docker_access

if [[ -z "${HIVE_HOST_ALIAS:-}" ]]; then
    export HIVE_HOST_ALIAS=localhost
fi

echo "Components are: ${COMPONENTS}"
echo "Container UID: ${CONTAINER_UID}"
echo "Stop: ${STOP}"
echo "Start progress interval: ${START_PROGRESS_INTERVAL}"
echo "Hive mode: ${HIVE_MODE}"
echo "Hive modules: ${HIVE_MODULES}"
echo "Hive HQL parallel: ${HIVE_HQL_PARALLEL}"
echo "Hive host alias: ${HIVE_HOST_ALIAS}"

if ! [[ "${START_PROGRESS_INTERVAL}" =~ ^[1-9][0-9]*$ ]]; then
    echo "Invalid start progress interval: ${START_PROGRESS_INTERVAL}"
    usage
fi

if ! [[ "${HIVE_HQL_PARALLEL}" =~ ^[1-9][0-9]*$ ]]; then
    echo "Invalid hive HQL parallel: ${HIVE_HQL_PARALLEL}"
    usage
fi

case "${START_CLEANUP_ON_FAILURE}" in
0|1)
    ;;
*)
    echo "Invalid start cleanup on failure: ${START_CLEANUP_ON_FAILURE}"
    usage
    ;;
esac

case "${HIVE_MODE}" in
fast|refresh|rebuild)
    ;;
*)
    echo "Invalid hive mode: ${HIVE_MODE}"
    usage
    ;;
esac

OLD_IFS="${IFS}"
IFS=','
read -r -a COMPONENTS_ARR <<<"${COMPONENTS}"
IFS="${OLD_IFS}"

RUN_MYSQL=0
RUN_PG=0
RUN_ORACLE=0
RUN_SQLSERVER=0
RUN_CLICKHOUSE=0
RUN_HIVE2=0
RUN_HIVE3=0
RUN_ES=0
RUN_ICEBERG=0
RUN_ICEBERG_REST=0
RUN_HUDI=0
RUN_KAFKA=0
RUN_MARIADB=0
RUN_DB2=0
RUN_OCEANBASE=0
RUN_LAKESOUL=0
RUN_KERBEROS=0
RUN_MINIO=0
RUN_RANGER=0
RUN_POLARIS=0
RUN_FLUSS=0
RUN_MONGODB=0

RESERVED_PORTS="65535"

for element in "${COMPONENTS_ARR[@]}"; do
    if [[ "${element}"x == "mysql"x ]]; then
        RUN_MYSQL=1
    elif [[ "${element}"x == "pg"x ]]; then
        RUN_PG=1
    elif [[ "${element}"x == "oracle"x ]]; then
        RUN_ORACLE=1
    elif [[ "${element}"x == "sqlserver"x ]]; then
        RUN_SQLSERVER=1
    elif [[ "${element}"x == "clickhouse"x ]]; then
        RUN_CLICKHOUSE=1
    elif [[ "${element}"x == "es"x ]]; then
        RUN_ES=1
    elif [[ "${element}"x == "hive2"x ]]; then
        RUN_HIVE2=1
        RESERVED_PORTS="${RESERVED_PORTS},50070,50075" # namenode and datanode ports
    elif [[ "${element}"x == "hive3"x ]]; then
        RUN_HIVE3=1
    elif [[ "${element}"x == "mongodb"x ]]; then
        RUN_MONGODB=1
    elif [[ "${element}"x == "kafka"x ]]; then
        RUN_KAFKA=1
    elif [[ "${element}"x == "iceberg"x ]]; then
        RUN_ICEBERG=1
    elif [[ "${element}"x == "iceberg-rest"x ]]; then
        RUN_ICEBERG_REST=1
    elif [[ "${element}"x == "hudi"x ]]; then
        RUN_HUDI=1
        RESERVED_PORTS="${RESERVED_PORTS},19083,19100,19101,18080"
    elif [[ "${element}"x == "mariadb"x ]]; then
        RUN_MARIADB=1
    elif [[ "${element}"x == "db2"x ]]; then
        RUN_DB2=1
    elif [[ "${element}"x == "oceanbase"x ]];then
        RUN_OCEANBASE=1
    elif [[ "${element}"x == "kerberos"x ]]; then
        RUN_KERBEROS=1
    elif [[ "${element}"x == "minio"x ]]; then
        RUN_MINIO=1
    elif [[ "${element}"x == "ranger"x ]]; then
        RUN_RANGER=1
    elif [[ "${element}"x == "polaris"x ]]; then
        RUN_POLARIS=1
    elif [[ "${element}"x == "fluss"x ]]; then
        RUN_FLUSS=1
    else
        echo "Invalid component: ${element}"
        usage
    fi
done

hive_bootstrap_groups_for() {
    local hive_version="$1"
    case "${hive_version}" in
    hive2)
        echo "common,hive2_only"
        ;;
    hive3)
        echo "common,hive3_only"
        ;;
    *)
        echo "Unsupported hive version: ${hive_version}" >&2
        return 1
        ;;
    esac
}

hive_requires_mysql_component() {
    local hive_version="$1"
    local jfs_meta=""
    local settings_env="${ROOT}/docker-compose/hive/hive-${hive_version#hive}x_settings.env"

    # shellcheck disable=SC1090
    . "${settings_env}"
    jfs_meta="${JFS_CLUSTER_META:-}"
    [[ "${jfs_meta}" == mysql://* ]] || return 1
    [[ "${jfs_meta}" == *"@(127.0.0.1:3316)/"* || "${jfs_meta}" == *"@(localhost:3316)/"* ]]
}

# The four Hive volumes use HDFS and PostgreSQL. JuiceFS belongs to the
# consumer, and implicitly starting MySQL would reset its shared data.
if [[ ${HIVE_PREBAKE_BUILD:-0} != 1 ]]; then
    if [[ "${RUN_HIVE2}" -eq 1 ]] && hive_requires_mysql_component "hive2"; then
        RUN_MYSQL=1
    fi
    if [[ "${RUN_HIVE3}" -eq 1 ]] && hive_requires_mysql_component "hive3"; then
        RUN_MYSQL=1
    fi
fi

reserve_ports() {
    if [[ "${NEED_RESERVE_PORTS}" -eq 0 ]]; then
        return
    fi

    echo "--reserve-ports changes host sysctl settings; configure it separately as an operator" >&2
    return 1
}

JFS_META_FORMATTED=0
DORIS_ROOT="${DORIS_ROOT:-$(cd "${ROOT}/../.." &>/dev/null && pwd)}"
JUICEFS_RUNTIME_ROOT="${ROOT}/juicefs"
LOG_ROOT="${ROOT}/logs"

mkdir -p "${LOG_ROOT}"

record_start_failure() {
    # CI retains reviewed event templates and source names, but withholds arbitrary command output.
    # Keep the component/location and status in the filename without copying arguments or credentials.
    printf 'Fixture exited before readiness:\n' >"${LOG_ROOT}/start_${1}_exit_${2}.log" || true
}

record_launcher_failure() {
    local status="$1"
    local location="$2"
    if [[ "${BASHPID}" -eq "$$" && "${status}" -ne 0 ]]; then
        record_start_failure "${location}" "${status}"
    fi
}
trap 'record_launcher_failure "$?" "launcher_line_${LINENO}"' ERR
trap 'record_launcher_failure "$?" launcher' EXIT

JUICEFS_LOCAL_BIN="${JUICEFS_RUNTIME_ROOT}/bin/juicefs"

install_juicefs_cli() {
    . "${ROOT}/docker-compose/hive/scripts/fixture-lib.sh"
    local juicefs_version="$HIVE_JUICEFS_VERSION"
    local cache_dir="${JUICEFS_RUNTIME_ROOT}/bin"
    local archive_name
    local -a download_urls=()
    local tmp_dir
    local extracted_bin

    archive_name=$(juicefs_cli_archive_name "${juicefs_version}")
    mkdir -p "${cache_dir}"
    tmp_dir=$(mktemp -d "${cache_dir}/tmp.XXXXXX")
    if [[ -n "${HIVE_FIXTURE_URL_PREFIX:-}" ]]; then
        JUICEFS_DEFAULT_THIRDPARTY_REPOSITORY_URL="${HIVE_FIXTURE_URL_PREFIX%/}/regression/datalake/thirdparty/juicefs"
    fi
    mapfile -t download_urls < <(juicefs_cli_archive_download_urls "${juicefs_version}")

    if ! hive_download_verified "${tmp_dir}/${archive_name}" \
        eb67a7be5d174b420cb3734d441971b3a462ab522b78ad2a6ed993e7deddcd44 "${download_urls[@]}"; then
        rm -rf "${tmp_dir}"
        echo "ERROR: failed to download JuiceFS CLI ${juicefs_version}" >&2
        return 1
    fi

    if ! tar -xzf "${tmp_dir}/${archive_name}" -C "${tmp_dir}"; then
        rm -rf "${tmp_dir}"
        return 1
    fi
    extracted_bin=$(find "${tmp_dir}" -maxdepth 2 -type f -name juicefs | head -n 1)
    if [[ -z "${extracted_bin}" ]]; then
        rm -rf "${tmp_dir}"
        echo "ERROR: failed to locate extracted JuiceFS CLI in ${archive_name}" >&2
        return 1
    fi

    if ! chmod 0755 "${extracted_bin}" || ! mv -f "${extracted_bin}" "${JUICEFS_LOCAL_BIN}"; then
        rm -rf "${tmp_dir}"
        return 1
    fi
    rm -rf "${tmp_dir}"
}

resolve_juicefs_cli() {
    if command -v juicefs >/dev/null 2>&1; then
        command -v juicefs
        return 0
    fi

    if [[ -x "${JUICEFS_LOCAL_BIN}" ]]; then
        echo "${JUICEFS_LOCAL_BIN}"
        return 0
    fi

    install_juicefs_cli || return 1
    echo "${JUICEFS_LOCAL_BIN}"
}

ensure_juicefs_meta_database() {
    local jfs_meta="$1"
    local meta_db
    local mysql_container
    local pg_container
    local -a pg_candidates

    meta_db="${jfs_meta##*/}"
    meta_db="${meta_db%%\?*}"
    if [[ ! "${meta_db}" =~ ^[A-Za-z0-9_]+$ ]]; then
        echo "WARN: skip JuiceFS metadata database creation for unsafe database name '${meta_db}'." >&2
        return 0
    fi

    if [[ "${jfs_meta}" == mysql://* ]]; then
        if [[ "${jfs_meta}" != *"@(127.0.0.1:3316)/"* && "${jfs_meta}" != *"@(localhost:3316)/"* ]]; then
            return 0
        fi

        mysql_container=$(docker_cli ps --format '{{.Names}}' | grep -E "(^|-)${CONTAINER_UID}mysql_57(-[0-9]+)?$" | head -n 1 || true)
        if [[ -n "${mysql_container}" ]]; then
            if docker_cli exec "${mysql_container}" \
                mysql -uroot -p123456 -e "CREATE DATABASE IF NOT EXISTS \`${meta_db}\`;" >/dev/null 2>&1; then
                return 0
            fi
            echo "WARN: docker mysql ${mysql_container} is unavailable for JuiceFS metadata init." >&2
            return 0
        fi

        echo "WARN: docker mysql_57 is not running; skip eager JuiceFS metadata database creation for ${meta_db}." >&2
        return 0
    fi

    if [[ "${jfs_meta}" == postgres://* || "${jfs_meta}" == postgresql://* ]]; then
        if [[ "${jfs_meta}" != *"@127.0.0.1:"* && "${jfs_meta}" != *"@localhost:"* ]]; then
            return 0
        fi

        pg_candidates=(
            "${CONTAINER_UID}hive3-metastore-postgresql"
            "${CONTAINER_UID}hive2-metastore-postgresql"
            "${CONTAINER_UID}postgres"
            "postgres"
        )

        for pg_container in "${pg_candidates[@]}"; do
            if ! docker_cli ps --format '{{.Names}}' | grep -Fxq "${pg_container}"; then
                continue
            fi

            if docker_cli exec "${pg_container}" \
                psql -U postgres -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='${meta_db}'" | grep -q '^1$'; then
                return 0
            fi

            if docker_cli exec "${pg_container}" \
                psql -U postgres -d postgres -c "CREATE DATABASE \"${meta_db}\";" >/dev/null 2>&1; then
                return 0
            fi

            echo "WARN: docker postgres ${pg_container} is unavailable for JuiceFS metadata init." >&2
            return 0
        done

        echo "WARN: no local postgres container for JuiceFS metadata init; skip eager database creation for ${meta_db}." >&2
        return 0
    fi

    return 0
}

run_juicefs_cli() {
    local juicefs_cli
    if ! juicefs_cli=$(resolve_juicefs_cli); then
        echo "ERROR: JuiceFS CLI is not available (download failed or binary not found)" >&2
        return 1
    fi
    "${juicefs_cli}" "$@"
}

prepare_juicefs_meta_for_hive() {
    local jfs_meta="$1"
    local jfs_cluster_name="${2:-cluster}"
    if [[ -z "${jfs_meta}" ]]; then
        return 0
    fi
    if [[ "${jfs_meta}" != mysql://* && "${jfs_meta}" != postgres://* && "${jfs_meta}" != postgresql://* ]]; then
        return 0
    fi
    if [[ "${JFS_META_FORMATTED}" -eq 1 ]]; then
        return 0
    fi

    # JuiceFS CLI is required; if unavailable (e.g. no network), skip gracefully.
    if ! resolve_juicefs_cli >/dev/null 2>&1; then
        echo "WARN: JuiceFS CLI not available; skipping JuiceFS metadata init for ${jfs_meta}." >&2
        echo "WARN: JuiceFS-dependent tests will fail. Ensure juicefs binary is on PATH or network access to github.com is available." >&2
        return 0
    fi

    local bucket_dir="${JFS_BUCKET_DIR:-/tmp/jfs-bucket}"
    mkdir -p "${bucket_dir}"
    chmod_fixture_dir 777 "${bucket_dir}"

    # For local docker metadata DSNs (mysql/postgresql), ensure metadata database exists.
    ensure_juicefs_meta_database "${jfs_meta}"

    if run_juicefs_cli status "${jfs_meta}" >/dev/null 2>&1; then
        echo "JuiceFS metadata is already formatted."
        JFS_META_FORMATTED=1
        return 0
    fi

    # Clean stale bucket data before formatting. When meta is not formatted,
    # any leftover data in the bucket directory is orphaned from a previous run
    # and will cause "juicefs format" to fail with "Storage ... is not empty".
    if [[ -d "${bucket_dir}" ]]; then
        echo "Cleaning stale JuiceFS bucket directory: ${bucket_dir}"
        reset_data_dirs "${bucket_dir:?}"
        chmod_fixture_dir 777 "${bucket_dir}"
    fi

    if ! run_juicefs_cli \
        format --storage file --bucket "${bucket_dir}" "${jfs_meta}" "${jfs_cluster_name}"; then
        # If format reports conflict on rerun, verify by status and continue.
        run_juicefs_cli status "${jfs_meta}" >/dev/null 2>&1 || true
    fi

    JFS_META_FORMATTED=1
}

compose_cmd() {
    compose_for_project "$1" "$2" "" "${@:3}"
}

compose_for_project() {
    local compose_file="$1" env_file="$2" project_name="$3"
    shift 3
    local -a args=(compose)
    if [[ -n "$project_name" ]]; then args+=(-p "$project_name"); fi
    args+=(-f "$compose_file")
    if [[ -n "$env_file" ]]; then args+=(--env-file "$env_file"); fi

    # Only stacks we actually try to bring up belong to this launch.
    if [[ "$1" == up ]]; then
        register_stack_metadata "$compose_file" "$env_file" "$project_name" || return 1
    fi
    docker_cli "${args[@]}" "$@"
}

compose_down_stack() {
    local compose_file="$1"
    local env_file="$2"
    shift 2

    compose_cmd "${compose_file}" "${env_file}" down "$@"
}

compose_up_stack() {
    local compose_file="$1"
    local env_file="$2"
    shift 2

    compose_cmd "${compose_file}" "${env_file}" up "$@"
}

reset_data_dirs() {
    local data_dir

    for data_dir in "$@"; do
        reset_rootless_data_dir "${data_dir}"
    done
}

declare -A START_PIDS=()
declare -A START_LOGS=()
declare -A START_DONE=()
START_ORDER=()

# Worker-local arrays cannot communicate with the parent. Publish only the
# three Compose selectors, never the environment or command line.
register_stack_metadata() {
    local record="$STACK_DIR/$stack_component"
    printf '%s\0' "$1" "$2" "$3" >"$record.tmp" && mv -f "$record.tmp" "$record"
}

read_stack_metadata() {
    local record="$STACK_DIR/$1"
    [[ -f "$record" ]] || return 1
    {
        IFS= read -r -d '' compose_file &&
            IFS= read -r -d '' env_file &&
            IFS= read -r -d '' project_name
    } <"$record"
}

start_rendered_compose_stack() {
    local template_file="$1"
    local compose_file="$2"
    local env_file="$3"
    shift 3

    local stage="up"
    local -a up_args=()
    local -a reset_dirs=()

    while (($#)); do
        if [[ "$1" == "--" ]]; then
            stage="reset"
            shift
            continue
        fi

        if [[ "${stage}" == "up" ]]; then
            up_args+=("$1")
        else
            reset_dirs+=("$1")
        fi
        shift
    done

    render_uid_template "${template_file}" "${compose_file}"
    compose_down_stack "${compose_file}" "${env_file}" --remove-orphans

    if [[ "${STOP}" -eq 1 ]]; then
        return 0
    fi

    if (( ${#reset_dirs[@]} > 0 )); then
        reset_data_dirs "${reset_dirs[@]}"
    fi

    if (( ${#up_args[@]} == 0 )); then
        up_args=(-d --wait)
    fi

    compose_up_stack "${compose_file}" "${env_file}" "${up_args[@]}"
}

register_job() {
    local component="$1"
    local pid="$2"
    local log_file="$3"

    START_PIDS["${component}"]="${pid}"
    START_LOGS["${component}"]="${log_file}"
    START_DONE["${component}"]=0
    START_ORDER+=("${component}")
}

cleanup_started_stacks() {
    local component compose_file env_file project_name i
    [[ "${START_CLEANUP_ON_FAILURE}" -eq 1 ]] || return 0

    for ((i = ${#START_ORDER[@]} - 1; i >= 0; --i)); do
        component="${START_ORDER[$i]}"
        read_stack_metadata "$component" || continue
        echo "Cleaning component '$component' after startup failure" >&2
        if [[ "$component" == mongodb && -x "$ROOT/docker-compose/mongodb/.ci-venv/bin/python" ]]; then
            "$ROOT/docker-compose/mongodb/.ci-venv/bin/python" \
                "$ROOT/docker-compose/mongodb/ci_fixture.py" \
                --state-dir "${MONGODB_CI_STATE_DIR:-$ROOT/docker-compose/mongodb/.ci-state}" --remove || true
        fi
        compose_for_project "$compose_file" "$env_file" "$project_name" down --remove-orphans >/dev/null 2>&1 || true
    done
}

wait_remaining_jobs_quietly() {
    local component
    local pid

    for component in "${START_ORDER[@]}"; do
        [[ "${START_DONE["${component}"]:-0}" -eq 0 ]] || continue
        pid="${START_PIDS["${component}"]:-}"
        [[ -n "${pid}" ]] || continue
        wait "${pid}" >/dev/null 2>&1 || true
        START_DONE["${component}"]=1
    done
}

handle_start_failure() {
    local component="$1"
    local status="$2"

    record_start_failure "${component}" "${status}"
    dump_start_failure "${component}" "${status}"
}

finish_launcher() {
    local status=$?
    [[ $BASHPID == "$$" ]] || return
    trap - EXIT
    trap '' INT TERM
    if (( status != 0 )); then
        record_launcher_failure "$status" launcher
        kill_running_jobs
        wait_remaining_jobs_quietly
        cleanup_started_stacks
    fi
    rm -rf -- "$STACK_DIR"
}

collect_one_finished_job() {
    local component
    local pid
    local status

    for component in "${START_ORDER[@]}"; do
        [[ "${START_DONE["${component}"]:-0}" -eq 0 ]] || continue
        pid="${START_PIDS["${component}"]:-}"
        [[ -n "${pid}" ]] || continue
        if kill -0 "${pid}" >/dev/null 2>&1; then
            continue
        fi

        status=0
        wait "${pid}" || status=$?
        START_DONE["${component}"]=1
        if [[ "${status}" -ne 0 ]]; then
            handle_start_failure "${component}" "${status}"
            return 1
        fi
        return 0
    done

    return 2
}

launch_component() {
    local stack_component="$1"
    local log_file="$2"
    shift 2

    echo "Launching $stack_component, log => $log_file"
    # Each worker owns a process group. Include foreground CLI children in
    # cancellation and let the worker reap them before the parent runs down.
    set -m
    (set +m; trap 'exit 143' TERM; "$@") >"$log_file" 2>&1 &
    register_job "$stack_component" "$!" "$log_file"
    set +m
}

kill_running_jobs() {
    local component
    local pid

    for component in "${START_ORDER[@]}"; do
        [[ "${START_DONE["${component}"]:-0}" -eq 0 ]] || continue
        pid="${START_PIDS["${component}"]:-}"
        [[ -n "${pid}" ]] || continue
        kill -TERM -- "-${pid}" >/dev/null 2>&1 || true
    done
}

print_wait_progress() {
    local component
    local pid
    local log_file

    echo "Still waiting for docker components:"
    for component in "${START_ORDER[@]}"; do
        [[ "${START_DONE["${component}"]:-0}" -eq 0 ]] || continue
        pid="${START_PIDS["${component}"]:-}"
        [[ -n "${pid}" ]] || continue
        if ! kill -0 "${pid}" >/dev/null 2>&1; then
            continue
        fi

        log_file="${START_LOGS["${component}"]:-}"
        echo "  ${component} (pid=${pid}, log=${log_file})"
        if [[ -n "${log_file}" && -f "${log_file}" ]]; then
            echo "  ----- ${component} log tail -----"
            tail -n 20 "${log_file}" || true
            echo "  ----- end ${component} log tail -----"
        fi
    done
}

dump_start_failure() {
    local component="$1"
    local status="$2"
    local log_file="${START_LOGS["${component}"]}"
    local compose_file env_file project_name

    echo "ERROR: docker component '${component}' failed with exit code ${status}" >&2
    echo "ERROR: start log file: ${log_file}" >&2
    echo "===== ${component} start log (tail -200) =====" >&2
    tail -n 200 "${log_file}" >&2 || true

    if read_stack_metadata "$component"; then
        echo "===== ${component} docker compose ps =====" >&2
        compose_for_project "$compose_file" "$env_file" "$project_name" ps >&2 || true
        echo "===== ${component} docker compose logs (tail -200) =====" >&2
        compose_for_project "$compose_file" "$env_file" "$project_name" logs --no-color --tail 200 >&2 || true
    fi

    echo "===== unhealthy containers =====" >&2
    docker_cli ps -a --filter 'health=unhealthy' --format '{{.Names}} | {{.Image}} | {{.Status}}' >&2 || true
}

print_started_summary() {
    local component
    local compose_file
    local env_file
    local project_name
    local compose_ids
    local container_id

    echo "===== started components summary ====="
    for component in "${START_ORDER[@]}"; do
        echo "component: ${component}"
        echo "  log: ${START_LOGS["${component}"]}"
        read_stack_metadata "$component" || continue
        echo "  compose: ${compose_file}"
        if [[ -n "${env_file}" ]]; then
            echo "  env: ${env_file}"
        fi
        echo "  compose ps:"
        compose_for_project "$compose_file" "$env_file" "$project_name" ps 2>/dev/null || true

        compose_ids="$(compose_for_project "$compose_file" "$env_file" "$project_name" ps -q 2>/dev/null || true)"
        if [[ -n "${compose_ids}" ]]; then
            echo "  containers:"
            while read -r container_id; do
                [[ -n "${container_id}" ]] || continue
                docker_cli inspect --format '{{.Name}} | {{.Config.Image}} | {{.State.Status}} | health={{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "${container_id}" \
                    2>/dev/null || true
            done <<<"${compose_ids}"
        fi
    done
}

wait_for_started_jobs() {
    local until_component="${1:-}"
    local component
    local remaining_count
    local collect_status
    local last_progress_ts
    local now_ts

    last_progress_ts="$(date +%s)"

    while [[ -z "$until_component" || ${START_DONE[$until_component]} -eq 0 ]]; do
        remaining_count=0
        for component in "${START_ORDER[@]}"; do
            if [[ "${START_DONE["${component}"]:-0}" -eq 0 ]]; then
                remaining_count=$((remaining_count + 1))
            fi
        done

        if (( remaining_count == 0 )); then
            return 0
        fi

        collect_status=0
        collect_one_finished_job || collect_status=$?
        if [[ "${collect_status}" -eq 1 ]]; then
            return 1
        fi
        if [[ "${collect_status}" -eq 2 ]]; then
            now_ts="$(date +%s)"
            if (( now_ts - last_progress_ts >= START_PROGRESS_INTERVAL )); then
                print_wait_progress
                last_progress_ts="${now_ts}"
            fi
            sleep 1
        fi
    done
}

start_es() {
    # elasticsearch
    render_uid_template "${ROOT}/docker-compose/elasticsearch/es.yaml.tpl" "${ROOT}/docker-compose/elasticsearch/es.yaml"
    compose_down_stack "${ROOT}/docker-compose/elasticsearch/es.yaml" "${ROOT}/docker-compose/elasticsearch/es.env" --remove-orphans
    if [[ "${STOP}" -ne 1 ]]; then
        local version
        for version in 5 6 7 8; do
            reset_data_dirs \
                "${ROOT}/docker-compose/elasticsearch/data/es${version}" \
                "${ROOT}/docker-compose/elasticsearch/logs/es${version}"
        done
        chmod_fixture_dir 777 "${ROOT}/docker-compose/elasticsearch/data"
        chmod_fixture_dir 777 "${ROOT}/docker-compose/elasticsearch/logs"
        chmod_fixture_dir 777 "${ROOT}/docker-compose/elasticsearch/config"
        compose_cmd "${ROOT}/docker-compose/elasticsearch/es.yaml" "${ROOT}/docker-compose/elasticsearch/es.env" up -d --wait --remove-orphans
    fi
}

start_mysql() {
    # mysql 5.7
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/mysql/mysql-5.7.yaml.tpl" \
        "${ROOT}/docker-compose/mysql/mysql-5.7.yaml" \
        "${ROOT}/docker-compose/mysql/mysql-5.7.env" \
        -d --wait -- \
        "${ROOT}/docker-compose/mysql/data"
}

start_mongodb() {
    local mongodb_dir="${ROOT}/docker-compose/mongodb"
    local fixture_python="${mongodb_dir}/.ci-venv/bin/python"
    local fixture_state="${MONGODB_CI_STATE_DIR:-${mongodb_dir}/.ci-state}"
    local fixture_network="bridge"
    # Pass the selected port through the rendered env file.
    export MONGODB_PORT="${MONGODB_PORT:-27017}"
    envsubst '${MONGODB_PORT}' <"${ROOT}/docker-compose/mongodb/mongodb.env.tpl" \
        >"${ROOT}/docker-compose/mongodb/mongodb.env"
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/mongodb/mongodb.yaml.tpl" \
        "${ROOT}/docker-compose/mongodb/mongodb.yaml" \
        "${ROOT}/docker-compose/mongodb/mongodb.env" \
        -d --wait --
    if [[ "${STOP}" -eq 1 ]]; then
        if [[ -x "${fixture_python}" ]]; then
            exec "${fixture_python}" "${mongodb_dir}/ci_fixture.py" --state-dir "${fixture_state}" --remove
        fi
        return 0
    fi
    if [[ ! -x "${fixture_python}" ]]; then
        # Minimal distro Python can provide venv without ensurepip; bootstrap only inside our venv.
        python3 -m venv --without-pip "${mongodb_dir}/.ci-venv"
    fi
    if ! "${fixture_python}" -m pip --version >/dev/null 2>&1; then
        "${fixture_python}" "${mongodb_dir}/bootstrap_ci_pip.py"
    fi
    "${fixture_python}" -m pip install --disable-pip-version-check -r "${mongodb_dir}/requirements-ci.txt"
    "${fixture_python}" -m unittest discover -s "${mongodb_dir}" -p test_snapshot_fixture.py
    # A bridge member resolves an advertised loopback peer inside its own container.
    # CI's loopback topology therefore needs the shared rootless host network.
    if [[ "${HOST_OS}" == "Darwin" || "${IP_HOST}" == 127.* || "${IP_HOST}" == "localhost" ]]; then
        fixture_network="host"
        require_rootless_host_network
    fi
    # External's enabled split/parameter suites require real secondaries and mongos, not just
    # the standalone fixture above. Exec keeps the controller under the launcher's tracked PID.
    exec "${fixture_python}" "${mongodb_dir}/ci_fixture.py" --state-dir "${fixture_state}" \
        --advertised-host "${IP_HOST}" --base-port "${MONGODB_CI_BASE_PORT:-28100}" \
        --network-mode "${fixture_network}" --image "${MONGODB_CI_IMAGE:-mongo:8.0.20}"
}

start_pg() {
    # pg 14
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/postgresql/postgresql-14.yaml.tpl" \
        "${ROOT}/docker-compose/postgresql/postgresql-14.yaml" \
        "${ROOT}/docker-compose/postgresql/postgresql-14.env" \
        -d --wait -- \
        "${ROOT}/docker-compose/postgresql/data/data"
}

start_oracle() {
    # oracle
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/oracle/oracle-11.yaml.tpl" \
        "${ROOT}/docker-compose/oracle/oracle-11.yaml" \
        "${ROOT}/docker-compose/oracle/oracle-11.env" \
        -d --wait -- \
        "${ROOT}/docker-compose/oracle/data"
}

start_db2() {
    # db2
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/db2/db2.yaml.tpl" \
        "${ROOT}/docker-compose/db2/db2.yaml" \
        "${ROOT}/docker-compose/db2/db2.env" \
        -d --wait -- \
        "${ROOT}/docker-compose/db2/data"
}

start_oceanbase() {
    # oceanbase
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/oceanbase/oceanbase.yaml.tpl" \
        "${ROOT}/docker-compose/oceanbase/oceanbase.yaml" \
        "${ROOT}/docker-compose/oceanbase/oceanbase.env" \
        -d --wait -- \
        "${ROOT}/docker-compose/oceanbase/data"
}

start_sqlserver() {
    # sqlserver
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/sqlserver/sqlserver.yaml.tpl" \
        "${ROOT}/docker-compose/sqlserver/sqlserver.yaml" \
        "${ROOT}/docker-compose/sqlserver/sqlserver.env" \
        -d --wait -- \
        "${ROOT}/docker-compose/sqlserver/data"
}

start_clickhouse() {
    # clickhouse
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/clickhouse/clickhouse.yaml.tpl" \
        "${ROOT}/docker-compose/clickhouse/clickhouse.yaml" \
        "${ROOT}/docker-compose/clickhouse/clickhouse.env" \
        -d --wait -- \
        "${ROOT}/docker-compose/clickhouse/data"
}

start_kafka() {
    # kafka
    KAFKA_CONTAINER_ID="${CONTAINER_UID}kafka"
    render_uid_template "${ROOT}/docker-compose/kafka/kafka.yaml.tpl" "${ROOT}/docker-compose/kafka/kafka.yaml"
    sed -i "s/localhost/${IP_HOST}/g" "${ROOT}/docker-compose/kafka/kafka.yaml"
    compose_down_stack "${ROOT}/docker-compose/kafka/kafka.yaml" "${ROOT}/docker-compose/kafka/kafka.env" --remove-orphans

    create_kafka_topics() {
        local container_id="$1"
        local ip_host="$2"
        local -a topics=("basic_data" "basic_array_data" "basic_data_with_errors" "basic_array_data_with_errors" "basic_data_timezone" "basic_array_data_timezone" "trino_kafka_basic_data")
        local topic

        for topic in "${topics[@]}"; do
            echo "Creating kafka topic '${topic}' for ${container_id}"
            docker_cli exec "${container_id}" bash -c "/opt/bitnami/kafka/bin/kafka-topics.sh --create --bootstrap-server '${ip_host}:19193' --topic '${topic}'"
        done

    }

    wait_for_kafka_ready() {
        local container_id="$1"
        local ip_host="$2"
        local attempt

        for attempt in {1..30}; do
            if docker_cli exec "${container_id}" bash -c "/opt/bitnami/kafka/bin/kafka-topics.sh --list --bootstrap-server '${ip_host}:19193'" >/dev/null 2>&1; then
                return 0
            fi
            sleep 2
        done

        echo "ERROR: kafka container '${container_id}' did not become ready on ${ip_host}:19193" >&2
        return 1
    }

    if [[ "${STOP}" -ne 1 ]]; then
        compose_up_stack "${ROOT}/docker-compose/kafka/kafka.yaml" "${ROOT}/docker-compose/kafka/kafka.env" --build --remove-orphans -d --wait
        wait_for_kafka_ready "${KAFKA_CONTAINER_ID}" "${IP_HOST}"
        create_kafka_topics "${KAFKA_CONTAINER_ID}" "${IP_HOST}"
    fi
}

prepare_hive_data() {
    local groups=()
    if (( RUN_HIVE2 )); then groups+=("$(hive_bootstrap_groups_for hive2)"); fi
    if (( RUN_HIVE3 )); then groups+=("$(hive_bootstrap_groups_for hive3)"); fi
    HIVE_BOOTSTRAP_GROUPS="$(bootstrap_merge_groups "${groups[@]}")" \
        bash "${ROOT}/docker-compose/hive/scripts/prepare-hive-data.sh"
}

launch_hive_jobs() {
    if (( RUN_HIVE2 )); then
        launch_component hive2 "${LOG_ROOT}/start_hive2.log" start_hive_stack hive2
    fi
    if (( RUN_HIVE3 )); then
        launch_component hive3 "${LOG_ROOT}/start_hive3.log" start_hive_stack hive3
    fi
}

hive_volume_prefix_for() {
    local hive_version="$1"
    echo "${HIVE_SHARED_ID}-${hive_version}"
}

HIVE_VOLUME_SUFFIXES=(namenode datanode pgdata state)

log_hive_volumes() {
    local hive_version="$1"
    local prefix="$2"
    echo "[${hive_version}] volume_prefix=${prefix} volumes=$(IFS=,; echo "${HIVE_VOLUME_SUFFIXES[*]}")"
}

ensure_hive_volumes() {
    local prefix="$1"
    local suffix
    for suffix in "${HIVE_VOLUME_SUFFIXES[@]}"; do
        if ! docker_cli volume inspect "${prefix}-${suffix}" >/dev/null 2>&1; then
            docker_cli volume create "${prefix}-${suffix}" >/dev/null || return 1
        fi
    done
}

reset_hive_volumes() {
    local prefix="$1"
    local suffix volumes
    volumes="$(docker_cli volume ls --format '{{.Name}}')" || return 1
    for suffix in "${HIVE_VOLUME_SUFFIXES[@]}"; do
        if grep -Fxq -- "${prefix}-${suffix}" <<<"${volumes}"; then
            docker_cli volume rm "${prefix}-${suffix}" >/dev/null || return 1
        fi
    done
}

maybe_restore_baseline_to_volumes() {
    local prefix="$1"
    local hive_version="${2:-hive3}"
    local extracted_dir="${HIVE_BASELINE_TARBALL_CACHE}/${hive_version}-baseline-${HIVE_BASELINE_VERSION}"
    local mounts=() suffix status start
    for suffix in "${HIVE_VOLUME_SUFFIXES[@]}"; do
        mounts+=(-v "${prefix}-${suffix}:/restore/${suffix}")
    done

    HIVE_BASELINE_RESTORE_RESULT="missing"
    # Refresh always creates new volumes. Fast must never overwrite a partial
    # user stack, even if its NameNode VERSION file is absent.
    if [[ "$HIVE_MODE" == fast ]]; then
        if docker_cli run --rm --network none "${mounts[@]}" alpine sh -ec '
            if [ -s /restore/namenode/current/VERSION ] && [ -s /restore/datanode/current/VERSION ] &&
               [ -s /restore/pgdata/PG_VERSION ]; then exit 0; fi
            for dir in /restore/*; do
                [ -z "$(ls -A "$dir")" ] || { echo "Incomplete Hive volumes, refusing fast restore" >&2; exit 2; }
            done
            exit 3'; then
            HIVE_BASELINE_RESTORE_RESULT="existing"
            echo "[baseline] volumes already populated, skip restore"
            return 0
        else
            status=$?
            [[ $status == 3 ]] || return "$status"
        fi
    fi

    if ! bash "${ROOT}/docker-compose/hive/scripts/prepare-hive-baseline.sh" "$hive_version"; then
        echo "[baseline] missing or invalid $hive_version baseline" >&2
        return 0
    fi

    start=$(date +%s)
    if ! docker_cli run --rm --network none -v "${extracted_dir}:/baseline:ro" "${mounts[@]}" \
        alpine sh -ec 'set -o pipefail; cd /baseline; tar cf - namenode datanode pgdata state | tar xf - -C /restore'; then
        echo "[baseline] restore failed, discarding partially restored volumes" >&2
        reset_hive_volumes "$prefix" || return 1
        ensure_hive_volumes "$prefix" || return 1
        return 0
    fi
    HIVE_BASELINE_RESTORE_RESULT="restored"
    echo "[baseline] restore done took=$(( $(date +%s) - start ))s"
}

hive_compose_file_for() {
    local hive_version="$1"
    echo "${ROOT}/docker-compose/hive/hive-${hive_version#hive}x.yaml"
}

hive_compose_template_for() {
    local hive_version="$1"
    echo "${ROOT}/docker-compose/hive/hive-${hive_version#hive}x.yaml.tpl"
}

hive_env_file_for() {
    local hive_version="$1"
    echo "${ROOT}/docker-compose/hive/hadoop-hive-${hive_version#hive}x.env"
}

hive_env_template_for() {
    local hive_version="$1"
    echo "${ROOT}/docker-compose/hive/hadoop-hive-${hive_version#hive}x.env.tpl"
}

hive_settings_env_for() {
    local hive_version="$1"
    echo "${ROOT}/docker-compose/hive/hive-${hive_version#hive}x_settings.env"
}

ensure_hosts_alias() {
    local alias_name="$1"
    local alias_ip="$2"
    if [[ "${alias_name}" == "localhost" && "${alias_ip}" == "127.0.0.1" ]]; then
        return 0
    fi
    if getent ahostsv4 "${alias_name}" | awk -v ip="${alias_ip}" '$1 == ip { found = 1 } END { exit !found }'; then
        return 0
    fi
    echo "${alias_name} must already resolve to ${alias_ip}; set HIVE_HOST_ALIAS=localhost and IP_HOST=127.0.0.1 for local fixtures" >&2
    return 1
}

render_hive_compose() {
    local hive_version="$1"
    local compose_tpl
    local compose_file
    local env_file
    local env_tpl

    compose_tpl="$(hive_compose_template_for "${hive_version}")"
    compose_file="$(hive_compose_file_for "${hive_version}")"
    env_file="$(hive_env_file_for "${hive_version}")"
    env_tpl="$(hive_env_template_for "${hive_version}")"

    # HMS validates storage itself; keep its Paimon bucket route on the configured Spark/MinIO port.
    local paimon_minio_port
    paimon_minio_port="${MINIO_API_PORT:-$(
        . "${ROOT}/docker-compose/iceberg/iceberg.env"
        printf '%s' "${MINIO_API_PORT}"
    )}"
    export JFS_BUCKET_DIR="${JFS_BUCKET_DIR:-/tmp/jfs-bucket}"
    export PAIMON_HMS_MINIO_ENDPOINT="http://${IP_HOST}:${paimon_minio_port}"

    envsubst <"${compose_tpl}" >"${compose_file}"
    envsubst <"${ROOT}/docker-compose/hive/hadoop-hive.env.tpl" >"${env_file}"
    envsubst <"${env_tpl}" >>"${env_file}"
}

hive_compose_cmd() {
    local hive_version="$1"
    compose_for_project "$(hive_compose_file_for "$hive_version")" "$(hive_env_file_for "$hive_version")" \
        "${CONTAINER_UID}${hive_version}" "${@:2}"
}

exec_hive_script() {
    local hive_version="$1"
    local script_name="$2"

    # stdbuf -oL -eL: line-buffer output so progress reaches the host log in real time.
    hive_compose_cmd "${hive_version}" exec -T \
        -e HIVE_PREBAKE_BUILD="${HIVE_PREBAKE_BUILD:-0}" \
        -e HIVE_BOOTSTRAP_GROUPS="${HIVE_BOOTSTRAP_GROUPS}" \
        -e LOAD_PARALLEL="${LOAD_PARALLEL}" \
        -e HIVE_HQL_PARALLEL="${HIVE_HQL_PARALLEL}" \
        -e HIVE_MODULES="${HIVE_MODULES}" \
        -e HIVE_BASELINE_VERSION="${HIVE_BASELINE_VERSION}" \
        -e HIVE_STATE_DIR="/mnt/state" \
        -e HS_PORT="${HS_PORT}" \
        -e DORIS_HS2_URL="jdbc:hive2://localhost:${HS_PORT}/default" \
        -e HIVE_DEBUG="${HIVE_DEBUG:-0}" \
        hive-metastore \
        stdbuf -oL -eL bash --noprofile --norc "/mnt/scripts/${script_name}"
}

maybe_refresh_hive_data() {
    local hive_version="$1"
    local baseline_restore_result="${2:-missing}"

    if [[ "${NEED_LOAD_DATA}" -eq 0 ]]; then
        echo "Skip Hive data refresh because --no-load-data is set"
        return 0
    fi

    if [[ "${baseline_restore_result}" == "missing" ]]; then
        local _t_baseline
        _t_baseline=$(date +%s)
        echo "[$(date '+%H:%M:%S')] [${hive_version}] init-hive-baseline begin"
        exec_hive_script "${hive_version}" init-hive-baseline.sh || return $?
        echo "[$(date '+%H:%M:%S')] [${hive_version}] init-hive-baseline done took=$(( $(date +%s) - _t_baseline ))s"
    fi

    if [[ "${HIVE_MODE}" == "refresh" || "${HIVE_MODE}" == "rebuild" ]]; then
        local _t_modules
        _t_modules=$(date +%s)
        echo "[$(date '+%H:%M:%S')] [${hive_version}] refresh-hive-modules begin (mode=${HIVE_MODE} modules=${HIVE_MODULES})"
        exec_hive_script "${hive_version}" refresh-hive-modules.sh || return $?
        echo "[$(date '+%H:%M:%S')] [${hive_version}] refresh-hive-modules done took=$(( $(date +%s) - _t_modules ))s"
    fi
}

hive_prebake_enabled() {
    [[ ${THIRD_PARTY_PREBAKE_ENABLED:-0} == 1 && $STOP == 0 && $NEED_LOAD_DATA == 1 &&
       $HIVE_MODULES == all && ( $HIVE_MODE == refresh || $HIVE_MODE == rebuild ) ]]
}

fresh_hive_volumes() {
    local version=$1 prefix=$2
    hive_compose_cmd "$version" down || return 70
    reset_hive_volumes "$prefix" || return 70
    ensure_hive_volumes "$prefix" || return 70
}

# Keep the entire verification inside the attempt. A failed business query
# invalidates the same four volumes as a failed archive or Compose startup.
start_checked_hive() {
    local version=$1 source=$2
    time_prebake_step up_s hive_compose_cmd "$version" up --build --remove-orphans -d --wait || return $?
    if [[ $source != snapshot ]]; then
        maybe_refresh_hive_data "$version" "$source" || return $?
    fi
    time_prebake_step verify_s bash "$ROOT/docker-compose/hive/scripts/verify-fixture.sh" "$version" --mode restore
}

try_hive_snapshot() {
    local version=$1 candidate=$2
    time_prebake_step restore_s bash "$ROOT/docker-compose/hive/prebake.sh" restore "$version" "$candidate" || return $?
    start_checked_hive "$version" snapshot
}

start_prebaked_hive() {
    local version=$1 prefix=$2 status candidate
    case "$version" in
        hive2) candidate=${HIVE2_PREBAKE_CANDIDATE:-} ;;
        hive3) candidate=${HIVE3_PREBAKE_CANDIDATE:-} ;;
    esac
    fresh_hive_volumes "$version" "$prefix" || return 70
    if try_hive_snapshot "$version" "$candidate"; then
        summary_result=hit
        summary_reason=ok
        echo "Hive prebake hit component=$version"
        prebake_summary
        return 0
    else
        status=$?
    fi
    if (( status == 70 || status >= 128 )); then return "$status"; fi
    summary_result=fallback
    summary_reason="snapshot_$status"
    echo "[$version] snapshot failed (exit $status), resetting all four volumes"
    fresh_hive_volumes "$version" "$prefix" || return 70
    bash "$ROOT/docker-compose/hive/scripts/prepare-hive-data.sh" || return $?
    # The legacy baseline has no source hashes for the static HDFS trees.
    # Both full-load modes must copy the current inputs after a snapshot miss.
    start_checked_hive "$version" missing || return $?
    prebake_summary
}

require_fixture_buckets() {
    : "${AWSS3Bucket:?Set AWSS3Bucket for the AWS fixture}"
    : "${aliYunBucket:?Set aliYunBucket for the OSS fixture}"
    : "${hwYunBucket:?Set hwYunBucket for the OBS fixture}"
    : "${COSS3Bucket:?Set COSS3Bucket or txYunBucket for the COS fixture}"
}

start_hive_stack() {
    local hive_version="$1"
    local volume_prefix
    local baseline_restore_result="missing"

    # localhost metadata and host-network services must use loopback on both
    # sides, even when other components advertise the host's LAN address.
    if [[ "${HIVE_HOST_ALIAS}" == "localhost" ]]; then
        export IP_HOST=127.0.0.1
    fi

    export HIVE_BOOTSTRAP_GROUPS="$(hive_bootstrap_groups_for "${hive_version}")"
    echo "${hive_version} selected bootstrap files: ${HIVE_BOOTSTRAP_GROUPS}"

    . "$(hive_settings_env_for "${hive_version}")"
    volume_prefix="$(hive_volume_prefix_for "${hive_version}")"
    export HIVE_VOLUME_PREFIX="${volume_prefix}"
    # Compose down needs a valid mount path, but must never download fixtures.
    export HIVE_RUNTIME_DIR="./cache"
    log_hive_volumes "${hive_version}" "${volume_prefix}"

    if [[ "${STOP}" -eq 1 ]]; then
        render_hive_compose "${hive_version}"
        hive_compose_cmd "${hive_version}" down
        return 0
    fi
    if [[ "${hive_version}" == "hive3" && "${enablePaimonHms:-false}" == "true" ]]; then
        paimon_hms_locations >/dev/null || return
    fi

    # Keep a stable hostname in metastore/HDFS metadata while allowing the
    # backing host IP to change across restarts. Stopping needs no DNS setup.
    require_rootless_host_network
    ensure_hosts_alias "${HIVE_HOST_ALIAS}" "${IP_HOST}"
    start_prebake_summary "$hive_version"
    HIVE_RUNTIME_DIR=$(bash "${ROOT}/docker-compose/hive/scripts/prepare-hive-runtime.sh" "$hive_version")

    if [[ -f "$ROOT/docker-compose/hive/prebake.py" ]]; then
        summary_fp=$(python3 "$ROOT/docker-compose/hive/prebake.py" fingerprint "$hive_version" 2>/dev/null) || summary_fp=""
    fi
    if hive_prebake_enabled; then
        render_hive_compose "$hive_version"
        start_prebaked_hive "$hive_version" "$volume_prefix"
        return
    fi

    # refresh/rebuild: tear down the stack and clear volumes first.
    # fast: keep existing volumes and only restore the baseline when they are empty.
    if [[ "${HIVE_MODE}" == "rebuild" || "${HIVE_MODE}" == "refresh" ]]; then
        render_hive_compose "${hive_version}"
        hive_compose_cmd "${hive_version}" down
        reset_hive_volumes "${volume_prefix}"
    fi

    ensure_hive_volumes "${volume_prefix}"
    if [[ "${HIVE_MODE}" != "rebuild" ]]; then
        maybe_restore_baseline_to_volumes "${volume_prefix}" "${hive_version}"
        baseline_restore_result="${HIVE_BASELINE_RESTORE_RESULT}"
    fi
    if [[ "${HIVE_MODE}" == "fast" && "${baseline_restore_result}" == "missing" ]]; then
        echo "[baseline] ERROR: fast mode requires existing populated volumes or an available baseline tarball" >&2
        return 1
    fi
    render_hive_compose "${hive_version}"

    # fast mode is the only mode that reuses the current stack in place.
    if [[ "${HIVE_MODE}" == "fast" ]] && docker_hive_stack_healthy "${CONTAINER_UID}" "${hive_version}"; then
        echo "${hive_version} stack is already healthy, fast mode skips compose up"
    else
        local _t_up
        _t_up=$(date +%s)
        time_prebake_step up_s hive_compose_cmd "${hive_version}" up --build --remove-orphans -d --wait
        echo "[$(date '+%H:%M:%S')] [${hive_version}] compose up done took=$(( $(date +%s) - _t_up ))s"
    fi

    local _t_data
    _t_data=$(date +%s)
    maybe_refresh_hive_data "${hive_version}" "${baseline_restore_result}"
    echo "[$(date '+%H:%M:%S')] [${hive_version}] data refresh done took=$(( $(date +%s) - _t_data ))s"
    prebake_summary
}

reset_iceberg_stack() {
    local dir="$1"
    compose_down_stack "$dir/iceberg.yaml" "$dir/iceberg.env" --volumes --remove-orphans || return 1
    if [[ -d "$dir/data" ]]; then
        reset_data_dirs "$dir/data" || return 1
        rmdir "$dir/data" || return 1
    fi
}

# Each component runs in its own background shell. Only these fixed fields,
# counters and a validated hash prefix may reach the summary.
prebake_summary() {
    [[ $summary_fp =~ ^[0-9a-f]{64}$ ]] || summary_fp=none
    echo "PREBAKE_SUMMARY component=$summary_component result=$summary_result fp=${summary_fp:0:12} restore_s=$restore_s up_s=$up_s verify_s=$verify_s total_s=$((SECONDS - summary_start)) reason=$summary_reason"
}

start_prebake_summary() {
    summary_component=$1
    summary_fp=""
    summary_start=$SECONDS
    summary_result=cold
    summary_reason=disabled
    restore_s=0
    up_s=0
    verify_s=0
}

# Preserve the command's status even when timing a failed restore or verification.
time_prebake_step() {
    local counter=$1 start=$SECONDS rc=0
    shift
    "$@" || rc=$?
    printf -v "$counter" '%d' "$(( ${!counter} + SECONDS - start ))"
    return "$rc"
}

start_restored_iceberg() {
    local dir="$1"
    summary_reason=restore
    time_prebake_step restore_s bash "$dir/prebake.sh" restore "${ICEBERG_PREBAKE_CANDIDATE:-}" || return $?
    export ICEBERG_PREBAKE_RESTORED=1
    summary_reason=runtime
    bash "$dir/prepare-jars.sh" || return $?
    bash "$dir/prepare-paimon-jars.sh" || return $?
    summary_reason=up
    time_prebake_step up_s compose_up_stack "$dir/iceberg.yaml" "$dir/iceberg.env" -d --wait || return $?
    summary_reason=verify
    time_prebake_step verify_s bash "$dir/scripts/verify-fixture.sh" --mode full
}

start_iceberg() {
    local iceberg_dir="${ROOT}/docker-compose/iceberg"
    local compose_file="${iceberg_dir}/iceberg.yaml"
    local env_file="${iceberg_dir}/iceberg.env"
    local clean_reset="${ICEBERG_CLEAN_RESET:-0}"
    local prebake="${THIRD_PARTY_PREBAKE_ENABLED:-0}" status
    export ICEBERG_PREBAKE_RESTORED=0
    if [[ "$HOST_OS" == Linux ]] && command -v flock >/dev/null; then
        lock_iceberg_dir "$iceberg_dir" || return 1
    fi

    if [[ "${HOST_OS}" == "Darwin" ]]; then
        export ICEBERG_POSTGRES_IMAGE="${ICEBERG_POSTGRES_IMAGE:-postgres:14@sha256:c0e9c0e9bac7e4c1834b698217a03ee5c708de30d313c84a506972de0e24b059}"
    fi
    render_uid_template "${compose_file}.tpl" "${compose_file}"
    render_uid_template "${iceberg_dir}/entrypoint.sh.tpl" "${iceberg_dir}/scripts/entrypoint.sh"

    if [[ "${STOP}" -eq 1 ]]; then
        compose_down_stack "${compose_file}" "${env_file}" --remove-orphans
        return
    fi

    # Compose and reset both use ./data. Only standalone prepare-data.sh
    # supports extraction elsewhere. Normalize an explicit default for restore.
    if [[ -n "${ICEBERG_DATA_DIR:-}" && "${ICEBERG_DATA_DIR%/}" != "$iceberg_dir/data" ]]; then
        echo "ERROR: ICEBERG_DATA_DIR must match the launcher's $iceberg_dir/data" >&2
        return 1
    fi
    unset ICEBERG_DATA_DIR
    start_prebake_summary iceberg
    if [[ -f "$iceberg_dir/prebake.py" ]]; then
        summary_fp=$(python3 "$iceberg_dir/prebake.py" fingerprint 2>/dev/null) || summary_fp=""
    fi
    if [[ "$prebake" == 1 && "$clean_reset" == 0 ]]; then summary_reason=preserve; fi
    if [[ "${clean_reset}" != "0" && "${clean_reset}" != "1" ]]; then
        echo "ERROR: Invalid ICEBERG_CLEAN_RESET='${clean_reset}' (expected 0 or 1)" >&2
        return 1
    fi

    if [[ "$prebake" != 0 && "$prebake" != 1 ]]; then
        echo "ERROR: Invalid THIRD_PARTY_PREBAKE_ENABLED (expected 0 or 1)" >&2
        return 1
    fi
    if [[ "$clean_reset" == 1 ]]; then
        reset_iceberg_stack "$iceberg_dir" || return 1
        if [[ "$prebake" == 1 ]]; then
            if start_restored_iceberg "$iceberg_dir"; then
                summary_result=hit
                summary_reason=ok
                echo "Iceberg prebake hit"
                prebake_summary
                return 0
            else
                status=$?
            fi
            # Never continue from a failed cleanup or an interrupted restore.
            if [[ $status == 70 || $status -ge 128 ]]; then
                echo "Iceberg restore cleanup failed or interrupted (exit $status)" >&2
                return "$status"
            fi
            summary_result=fallback
            summary_reason="${summary_reason}_$status"
            export ICEBERG_PREBAKE_RESTORED=0
            reset_iceberg_stack "$iceberg_dir" || return 1
            echo "Iceberg prebake failed (exit $status), falling back to clean build" >&2
        fi
    fi

    bash "${iceberg_dir}/prepare-data.sh" || return 1
    bash "${iceberg_dir}/prepare-jars.sh" || return 1
    bash "${iceberg_dir}/prepare-paimon-jars.sh" || return 1
    if [[ "${clean_reset}" != "1" ]]; then
        compose_down_stack "${compose_file}" "${env_file}" --remove-orphans || return 1
    fi
    time_prebake_step up_s compose_up_stack "${compose_file}" "${env_file}" -d --wait || return 1
    if [[ "$prebake" == 1 && "$clean_reset" == 1 ]]; then
        time_prebake_step verify_s bash "$iceberg_dir/scripts/verify-fixture.sh" --mode full || return 1
    fi
    prebake_summary
}

start_hudi() {
    HUDI_DIR=${ROOT}/docker-compose/hudi
    export CONTAINER_UID=${CONTAINER_UID}
    export HUDI_BUNDLE_URL="${HUDI_BUNDLE_URL:-${MAVEN_REPOSITORY_URL}/org/apache/hudi/hudi-spark3.5-bundle_2.12/1.0.2/hudi-spark3.5-bundle_2.12-1.0.2.jar}"
    export HADOOP_AWS_URL="${HADOOP_AWS_URL:-${MAVEN_REPOSITORY_URL}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar}"
    export AWS_SDK_BUNDLE_URL="${AWS_SDK_BUNDLE_URL:-${MAVEN_REPOSITORY_URL}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar}"
    export POSTGRESQL_JDBC_URL="${POSTGRESQL_JDBC_URL:-${MAVEN_REPOSITORY_URL}/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar}"
    envsubst <"${HUDI_DIR}"/hudi.env.tpl >"${HUDI_DIR}"/hudi.env
    set -a
    . "${HUDI_DIR}"/hudi.env
    set +a
    envsubst <"${HUDI_DIR}"/hudi.yaml.tpl >"${HUDI_DIR}"/hudi.yaml
    chmod +x "${HUDI_DIR}"/scripts/init.sh
    compose_down_stack "${HUDI_DIR}/hudi.yaml" "${HUDI_DIR}/hudi.env" --remove-orphans
    if [[ "${STOP}" -ne 1 ]]; then
        compose_up_stack "${HUDI_DIR}/hudi.yaml" "${HUDI_DIR}/hudi.env" -d --wait
    fi
}

start_mariadb() {
    # mariadb
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/mariadb/mariadb-10.yaml.tpl" \
        "${ROOT}/docker-compose/mariadb/mariadb-10.yaml" \
        "${ROOT}/docker-compose/mariadb/mariadb-10.env" \
        -d --wait -- \
        "${ROOT}/docker-compose/mariadb/data"
}

reset_fluss_storage() {
    # Scope deletion to this checkout. Never interpret the logical Fluss path
    # as a host directory. An image restore requires an empty destination.
    mkdir -p "$1/data" || return 70
    rootless_fixture_cmd "$1/data" sh -ec '
        cd /fixture
        rm -rf state remote paimon minio-control zookeeper-control receipt.json
        if [ "$1" = cold ]; then
            mkdir -p state/zk-data state/zk-datalog state/tablet state/minio remote paimon
            chown 1000:1000 state/zk-data state/zk-datalog
            chown 9999:9999 state/tablet remote paimon
        fi
    ' sh "$2" || return 70
}

try_fluss_snapshot() {
    local dir=$1
    summary_reason=fingerprint
    summary_fp=$(python3 -B "$dir/prebake.py" fingerprint) || return $?
    reset_fluss_storage "$dir" empty || return 70
    summary_reason=restore
    time_prebake_step restore_s bash "$dir/prebake.sh" restore "${FLUSS_PREBAKE_CANDIDATE:-}" || return $?
    summary_reason=up
    time_prebake_step up_s compose_up_stack "$dir/fluss.yaml" "$dir/fluss.env" \
        -d --wait --wait-timeout 120 "${CONTAINER_UID}fluss-zookeeper" "${CONTAINER_UID}fluss-minio" \
        "${CONTAINER_UID}fluss-coordinator" "${CONTAINER_UID}fluss-tablet-server" || return $?
    summary_reason=verify
    time_prebake_step verify_s bash "$dir/scripts/verify-fixture.sh" --mode restore
}

start_fluss() {
    local fluss_dir="${ROOT}/docker-compose/fluss"
    local fluss_host_ip=""

    if [[ $HOST_OS == Linux ]] && command -v flock >/dev/null; then
        # An export passes the already locked directory to its cold launcher.
        if [[ ! /proc/self/fd/8 -ef $fluss_dir ]]; then exec 8<"$fluss_dir"; fi
        flock -n 8 || { echo "Fluss fixture is busy" >&2; return 70; }
    fi

    if [[ "${STOP}" -ne 1 ]]; then
        . "${fluss_dir}/fluss-network.sh"
        fluss_host_ip="$(resolve_fluss_host_ip)" || return
        if [[ ! $fluss_host_ip =~ ^[][A-Za-z0-9_.:%-]+$ ]]; then
            echo "Invalid FLUSS_HOST_IP" >&2
            return 1
        fi
        export FLUSS_HOST_IP="${fluss_host_ip}"
    fi

    # External mounts its runtime tree at /doris in the container running BE.
    # Native developers normally read the files at their checkout path.
    local portable=/doris/docker/thirdparties/docker-compose/fluss/data/remote
    local remote_default="$fluss_dir/data/remote"
    if [[ ${THIRD_PARTY_PREBAKE_ENABLED:-0} == 1 ]]; then
        remote_default=$portable
    fi
    export FLUSS_REMOTE_DATA_DIR="${FLUSS_REMOTE_DATA_DIR:-$remote_default}"
    export FLUSS_COMPOSE_DIR="${fluss_dir}"
    export FLUSS_ARTIFACT_CACHE="${FLUSS_ARTIFACT_CACHE:-$fluss_dir/cache}"
    if [[ $FLUSS_ARTIFACT_CACHE != /* ]]; then
        FLUSS_ARTIFACT_CACHE="$PWD/$FLUSS_ARTIFACT_CACHE"
    fi
    # envsubst leaves the template's shell default expression intact. Record the
    # address chosen for this launch so an independent verifier sees the same NIC.
    CONTAINER_UID="${CONTAINER_UID}" envsubst <"$fluss_dir/fluss.env.tpl" |
        awk -v host="$fluss_host_ip" 'host != "" && /^FLUSS_HOST_IP=/ { $0 = "FLUSS_HOST_IP=\"" host "\"" } 1' \
        >"$fluss_dir/fluss.env"
    set -a
    # shellcheck source=/dev/null
    . "${fluss_dir}/fluss.env"
    set +a

    render_uid_template "${fluss_dir}/fluss.yaml.tpl" "${fluss_dir}/fluss.yaml"
    compose_down_stack "${fluss_dir}/fluss.yaml" "${fluss_dir}/fluss.env" --volumes --remove-orphans

    if [[ "${STOP}" -eq 1 ]]; then
        return 0
    fi

    # The official fluss server image carries no paimon-s3, and the servers need
    # it to reach the object-store warehouse: fetched once into cache/ and bind
    # mounted into both server containers (fluss.env.tpl says why; the images
    # themselves are pulled by compose).
    start_prebake_summary fluss
    local jar_start=$SECONDS
    bash "${fluss_dir}/fetch-paimon-s3.sh"
    echo "FLUSS_TIMING jar_prepare_s=$((SECONDS - jar_start))"

    if [[ ${THIRD_PARTY_PREBAKE_ENABLED:-0} == 1 && $FLUSS_REMOTE_DATA_DIR == "$portable" ]]; then
        local status
        if try_fluss_snapshot "$fluss_dir"; then
            summary_result=hit
            summary_reason=ok
            prebake_summary
            return 0
        else
            status=$?
        fi
        if (( status == 70 || status >= 128 )); then return "$status"; fi
        summary_result=fallback
        summary_reason="${summary_reason}_$status"
        echo "Fluss snapshot failed ($summary_reason), rebuilding once from empty storage"
        compose_down_stack "$fluss_dir/fluss.yaml" "$fluss_dir/fluss.env" --volumes --remove-orphans || return 70
    elif [[ ${THIRD_PARTY_PREBAKE_ENABLED:-0} == 1 ]]; then
        summary_reason=path
    fi

    reset_fluss_storage "$fluss_dir" cold
    FLUSS_SERVICES_START_EPOCH="$(date +%s)" \
        time_prebake_step up_s compose_up_stack "$fluss_dir/fluss.yaml" "$fluss_dir/fluss.env" -d --wait
    compose_cmd "$fluss_dir/fluss.yaml" "$fluss_dir/fluss.env" logs --no-color --no-log-prefix \
        "${CONTAINER_UID}fluss-sql-client" | awk '/^FLUSS_TIMING /'
    prebake_summary
}

dump_kerberos_container_state() {
    local container="$1"

    echo "===== ${container} state =====" >&2
    docker_cli inspect --format \
        'status={{.State.Status}} running={{.State.Running}} exitCode={{.State.ExitCode}} oomKilled={{.State.OOMKilled}} error={{.State.Error}}' \
        "${container}" >&2 || true
    echo "===== ${container} logs (tail -200) =====" >&2
    docker_cli logs --tail 200 "${container}" >&2 || true
}

cleanup_kerberos_ready_wait() {
    local wait_pid="$1"

    [[ -n "${wait_pid}" ]] || return 0
    kill -TERM -- "-${wait_pid}" >/dev/null 2>&1 || true
    wait "${wait_pid}" >/dev/null 2>&1 || true
}

wait_for_kerberos_ready() {
    local container="$1"
    local wait_pid=""
    local wait_status=0

    echo "Waiting for ${container} readiness event"
    setsid timeout --signal=TERM --kill-after=5s 20m bash -c '
        log_dir=$(mktemp -d)
        mkfifo "${log_dir}/container.log"
        docker logs --follow "$1" >"${log_dir}/container.log" 2>&1 &
        log_pid=$!
        cleanup() {
            kill -KILL "${log_pid}" 2>/dev/null || true
            wait "${log_pid}" 2>/dev/null || true
            rm -rf "${log_dir}"
        }
        trap cleanup EXIT
        while IFS= read -r line; do
            if [[ "${line}" == "DORIS_KERBEROS_READY" ]]; then
                echo "${line}"
                exit 0
            fi
        done <"${log_dir}/container.log"
        exit 1
    ' _ "${container}" &
    wait_pid=$!
    trap 'cleanup_kerberos_ready_wait "${wait_pid}"' EXIT
    trap 'exit 143' TERM
    trap 'exit 130' INT
    if ! wait "${wait_pid}"; then
        wait_status=1
    fi
    wait_pid=""
    trap - EXIT TERM INT
    if [[ "${wait_status}" -ne 0 ]]; then
        echo "ERROR: timed out or container exited before ${container} became ready" >&2
        dump_kerberos_container_state "${container}"
        return 1
    fi
}

cleanup_kerberos_readiness_jobs() {
    local pid

    for pid in "$@"; do
        kill "${pid}" >/dev/null 2>&1 || true
    done
    for pid in "$@"; do
        wait "${pid}" >/dev/null 2>&1 || true
    done
}

validate_kerberos_container() {
    local container="$1"

    echo "Running one-shot readiness validation for ${container}"
    if ! docker_cli exec "${container}" /opt/doris/health.sh; then
        echo "ERROR: one-shot readiness validation failed for ${container}" >&2
        dump_kerberos_container_state "${container}"
        return 1
    fi
}

# Aux jar for the Paimon fixture in the kerberized metastore: the Paimon storage
# handler the metastore loads to derive the fixture table's schema. Same source
# and same skip-if-present caching the Hive3 stack uses in prepare-hive-data.sh.
# (branch-4.0 also stages the jindo/aliyun jars for its ali_db-over-OSS case;
# master has no such case in this metastore.)
download_kerberos_paimon_jars() {
    local auxlib_dir="$1"
    local fixture_url="https://${s3BucketName}.${s3Endpoint}"
    local jars=(
        paimon-hive-connector-3.1-1.3-SNAPSHOT.jar
    )
    local jar

    for jar in "${jars[@]}"; do
        if [[ -s "${auxlib_dir}/${jar}" ]]; then
            echo "Reuse cached kerberos aux jar ${jar}"
            continue
        fi
        echo "Download kerberos aux jar ${jar}"
        install_hive_aux_jar "${fixture_url}" "${jar}" "${auxlib_dir}/${jar}" || return
    done
}

# enablePaimonHms lives in hive-3x_settings.env, which the pipeline already
# patches with the real value. Read it from there instead of duplicating the
# switch into kerberos*_settings.env, where the two copies would drift and one
# stack would silently lose the fixture. Sourced in a subshell so that hive3's
# FS_PORT / HMS_PORT cannot leak into the kerberos settings sourced a few lines
# below.
resolve_kerberos_paimon_env() {
    local hive3_settings="${ROOT}/docker-compose/hive/hive-3x_settings.env"

    enablePaimonHms="$(
        if [[ -f "${hive3_settings}" ]]; then
            . "${hive3_settings}" >/dev/null 2>&1
        fi
        local providers
        if [[ "${enablePaimonHms:-false}" == "true" ]]; then
            providers="$(paimon_hms_providers)" || exit 1
            if [[ $'\n'"${providers}"$'\n' == *$'\nkerberos\n'* ]]; then
                printf '%s\n' true
                exit 0
            fi
        fi
        printf '%s\n' false
    )" || return
    export enablePaimonHms
}

start_kerberos() {
    echo "RUN_KERBEROS"
    local KERBEROS_DIR="${ROOT}/docker-compose/kerberos"
    local -a containers=(
        "doris-${CONTAINER_UID}-kerberos1"
        "doris-${CONTAINER_UID}-kerberos2"
    )
    local -a readiness_pids=()
    local readiness_status=0
    local container
    local pid

    export CONTAINER_UID=${CONTAINER_UID}
    envsubst <"${KERBEROS_DIR}/kerberos.yaml.tpl" >"${KERBEROS_DIR}/kerberos.yaml"
    # auxlib must exist even when the fixture is off: kerberos1 mounts it read-only.
    mkdir -p "${KERBEROS_DIR}/conf/kerberos1" "${KERBEROS_DIR}/conf/kerberos2" \
        "${KERBEROS_DIR}/two-kerberos-hives" "${KERBEROS_DIR}/auxlib"
    if [[ "${STOP}" -ne 1 ]]; then
        resolve_kerberos_paimon_env || return
        if [[ "${enablePaimonHms}" == "true" ]]; then
            download_kerberos_paimon_jars "${KERBEROS_DIR}/auxlib" || return
        fi
    fi
    for i in {1..2}; do
        . "${KERBEROS_DIR}/kerberos${i}_settings.env"
        envsubst <"${KERBEROS_DIR}/hadoop-hive.env.tpl" >"${KERBEROS_DIR}/hadoop-hive-${i}.env"
        for config in kdc.conf krb5.conf core-site.xml hdfs-site.xml hive-site.xml; do
            envsubst <"${KERBEROS_DIR}/conf/${config}.tpl" >"${KERBEROS_DIR}/conf/kerberos${i}/${config}"
        done
    done
    compose_cmd "${KERBEROS_DIR}/kerberos.yaml" "" down --remove-orphans
    if [[ "${STOP}" -ne 1 ]]; then
        require_rootless_host_network
        echo "PREPARE KERBEROS DATA"
        reset_data_dirs "${KERBEROS_DIR}/data" "${KERBEROS_DIR}/two-kerberos-hives"
        compose_cmd "${KERBEROS_DIR}/kerberos.yaml" "" up --build --remove-orphans -d
        trap 'cleanup_kerberos_readiness_jobs "${readiness_pids[@]}"' EXIT
        trap 'exit 143' TERM
        trap 'exit 130' INT
        for container in "${containers[@]}"; do
            wait_for_kerberos_ready "${container}" &
            readiness_pids+=("$!")
        done
        for pid in "${readiness_pids[@]}"; do
            if ! wait "${pid}"; then
                readiness_status=1
            fi
        done
        readiness_pids=()
        trap - EXIT TERM INT
        if [[ "${readiness_status}" -ne 0 ]]; then
            return 1
        fi
        for container in "${containers[@]}"; do
            validate_kerberos_container "${container}"
        done
        sed -e "s/kdc = hadoop-master:/kdc = ${IP_HOST}:/" \
            -e "s/kdc = hadoop-master-2:/kdc = ${IP_HOST}:/" \
            -e "s#FILE:/var/log/#FILE:${KERBEROS_DIR}/two-kerberos-hives/#g" \
            "${KERBEROS_DIR}/common/conf/doris-krb5.conf" \
            >"${KERBEROS_DIR}/two-kerberos-hives/krb5.conf"
        echo "Kerberos client files: ${KERBEROS_DIR}/two-kerberos-hives"
        echo "For host clients: export KRB5_CONFIG=${KERBEROS_DIR}/two-kerberos-hives/krb5.conf"
        sleep 2
    fi
}

start_minio() {
    echo "RUN_MINIO"
    start_rendered_compose_stack \
        "${ROOT}/docker-compose/minio/minio-RELEASE.2024-11-07.yaml.tpl" \
        "${ROOT}/docker-compose/minio/minio-RELEASE.2024-11-07.yaml" \
        "${ROOT}/docker-compose/minio/minio-RELEASE.2024-11-07.env" \
        -d --wait
}

start_polaris() {
    echo "RUN_POLARIS"
    local POLARIS_DIR="${ROOT}/docker-compose/polaris"
    # Render compose with envsubst since settings is a bash export file
    export CONTAINER_UID=${CONTAINER_UID}
    . "${POLARIS_DIR}/polaris_settings.env"
    if command -v envsubst >/dev/null 2>&1; then
        envsubst <"${POLARIS_DIR}/docker-compose.yaml.tpl" >"${POLARIS_DIR}/docker-compose.yaml"
    else
        # Fallback: let docker compose handle variable substitution from current shell env
        cp "${POLARIS_DIR}/docker-compose.yaml.tpl" "${POLARIS_DIR}/docker-compose.yaml"
    fi
    compose_cmd "${POLARIS_DIR}/docker-compose.yaml" "" down --remove-orphans
    if [[ "${STOP}" -ne 1 ]]; then
        compose_cmd "${POLARIS_DIR}/docker-compose.yaml" "" up -d --wait --remove-orphans
    fi
}

# The Doris plugin jars and service definition used to be curl'ed from inside
# ranger-admin, with the bucket patched into the tracked scripts by `sed -i`.
# That both broke on BSD sed and left the working tree dirty, and one flaky
# download killed the container's `set -e` entrypoint. Fetch them here instead,
# into the gitignored cache/ dir that the container bind mounts read-only.
download_ranger_artifacts() {
    local dest="${ROOT}/docker-compose/ranger/cache"
    local url_prefix="https://${s3BucketName}.${s3Endpoint}/regression/docker/ranger-plugins"
    local name

    # --retry-all-errors needs curl >= 7.71; under `set -eo pipefail` an older curl rejects the flag and
    # aborts start_ranger outright, so it is only passed when this curl knows it.
    local retry_all_errors=()
    if curl --help all 2>/dev/null | grep -q -- '--retry-all-errors'; then
        retry_all_errors=(--retry-all-errors)
    fi

    # Downloaded on every start rather than cached like the other two. It is a few KB, and it is the one
    # artifact that changes in place - a new access type, a corrected data mask transformer - under a name that
    # never does. Cached, an updated definition would silently never reach a machine that has run this once,
    # while everything looked fine: install_doris_service_def.sh registers whatever it is given, and the suites
    # would keep testing the old one.
    local always_fetch="ranger-servicedef-doris.json"

    mkdir -p "${dest}"
    for name in "${always_fetch}" \
        mysql-connector-java-8.0.25.jar \
        ranger-doris-plugin-3.0.0-SNAPSHOT.jar; do
        # The jars are cached: tens of megabytes each, and versioned in their names.
        if [[ "${name}" != "${always_fetch}" && -s "${dest}/${name}" ]]; then
            echo "ranger artifact cached: ${name}"
            continue
        fi
        echo "downloading ${url_prefix}/${name}"
        if ! curl -fsSL --retry 10 "${retry_all_errors[@]}" --retry-delay 5 \
            --connect-timeout 30 --speed-limit 1024 --speed-time 120 \
            -o "${dest}/${name}.part" "${url_prefix}/${name}"; then
            rm -f "${dest}/${name}.part"
            # A refresh that fails is not a reason to refuse to start on a machine that already has the
            # artifact: making the definition unconditional turned every `-c ranger` into one that needs the
            # network, including on a laptop that has run this a hundred times. Warn loudly, because the copy
            # being used may be older than the bucket's.
            if [[ -s "${dest}/${name}" ]]; then
                echo "WARNING: could not refresh ${name}; using the cached copy, which may be out of date" >&2
                continue
            fi
            echo "failed to download ${url_prefix}/${name} and there is no cached copy" >&2
            return 1
        fi
        mv "${dest}/${name}.part" "${dest}/${name}"
    done
}

start_ranger() {
    echo "RUN_RANGER"
    export CONTAINER_UID=${CONTAINER_UID}
    . "${ROOT}/docker-compose/ranger/ranger_settings.env"
    envsubst <"${ROOT}"/docker-compose/ranger/ranger.yaml.tpl >"${ROOT}"/docker-compose/ranger/ranger.yaml
    compose_down_stack "${ROOT}/docker-compose/ranger/ranger.yaml" "${ROOT}/docker-compose/ranger/ranger_settings.env" --remove-orphans
    if [[ "${STOP}" -ne 1 ]]; then
        # Inside the start branch: this function also handles `--stop`, and under `set -e` an
        # unreachable bucket turns stopping the stack into minutes of curl retries followed by an
        # exit, with the containers left running.
        download_ranger_artifacts
        compose_up_stack "${ROOT}/docker-compose/ranger/ranger.yaml" "${ROOT}/docker-compose/ranger/ranger_settings.env" -d --wait --remove-orphans
    fi
}

start_iceberg_rest() {
    local compose_profiles=()
    echo "RUN_ICEBERG_REST"
    # iceberg-rest with multiple cloud storage backends
    ICEBERG_REST_DIR=${ROOT}/docker-compose/iceberg-rest
    
    # generate iceberg-rest.yaml
    export CONTAINER_UID=${CONTAINER_UID}
    . "${ROOT}"/docker-compose/iceberg-rest/iceberg-rest_settings.env
    if [[ "${STOP}" -ne 1 ]]; then
        require_fixture_buckets
    fi
    if [[ "${STOP}" -ne 1 && "${enableGCS:-false}" == "true" ]]; then
        : "${GCSS3Bucket:?Set GCSS3Bucket when enableGCS is true}"
        : "${GCSEndpoint:?Set GCSEndpoint when enableGCS is true}"
        : "${GCSAk:?Set GCSAk when enableGCS is true}"
        : "${GCSSk:?Set GCSSk when enableGCS is true}"
        compose_profiles=(--profile gcs)
    fi
    envsubst <"${ICEBERG_REST_DIR}/docker-compose.yaml.tpl" >"${ICEBERG_REST_DIR}/docker-compose.yaml"
    if [[ "${HOST_OS}" != "Darwin" ]]; then
        if [[ "${STOP}" -ne 1 ]]; then
            require_rootless_host_network
        fi
        # A host HDFS client must reach the DataNode address returned by the
        # NameNode. A rootless bridge address is not routable from the host.
        envsubst <"${ICEBERG_REST_DIR}/hdfs-rootless.yaml.tpl" >"${ICEBERG_REST_DIR}/hdfs-rootless.yaml"
        docker_cli compose --profile gcs -f "${ICEBERG_REST_DIR}/docker-compose.yaml" \
            -f "${ICEBERG_REST_DIR}/hdfs-rootless.yaml" config \
            >"${ICEBERG_REST_DIR}/docker-compose.rootless.yaml"
        mv "${ICEBERG_REST_DIR}/docker-compose.rootless.yaml" "${ICEBERG_REST_DIR}/docker-compose.yaml"
    fi
    compose_cmd "${ICEBERG_REST_DIR}/docker-compose.yaml" "" --profile gcs down --remove-orphans
    if [[ "${STOP}" -ne 1 ]]; then
        # Start the REST catalogs and their built-in HDFS.
        compose_cmd "${ICEBERG_REST_DIR}/docker-compose.yaml" "" \
            "${compose_profiles[@]}" up -d --remove-orphans --wait
    fi
}

echo "starting dockers in parallel"

reserve_ports
STACK_DIR=$(mktemp -d "$LOG_ROOT/.stacks.XXXXXXXX")
trap finish_launcher EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ "${RUN_ES}" -eq 1 ]]; then
    launch_component "es" "${LOG_ROOT}/start_es.log" start_es
fi

if [[ "${RUN_MYSQL}" -eq 1 ]]; then
    launch_component "mysql" "${LOG_ROOT}/start_mysql.log" start_mysql
fi

if [[ "${RUN_MONGODB}" -eq 1 ]]; then
    launch_component "mongodb" "${LOG_ROOT}/start_mongodb.log" start_mongodb
fi

if [[ "${RUN_PG}" -eq 1 ]]; then
    launch_component "pg" "${LOG_ROOT}/start_pg.log" start_pg
fi

if [[ "${RUN_ORACLE}" -eq 1 ]]; then
    launch_component "oracle" "${LOG_ROOT}/start_oracle.log" start_oracle
fi

if [[ "${RUN_DB2}" -eq 1 ]]; then
    launch_component "db2" "${LOG_ROOT}/start_db2.log" start_db2
fi

if [[ "${RUN_OCEANBASE}" -eq 1 ]]; then
    launch_component "oceanbase" "${LOG_ROOT}/start_oceanbase.log" start_oceanbase
fi

if [[ "${RUN_SQLSERVER}" -eq 1 ]]; then
    launch_component "sqlserver" "${LOG_ROOT}/start_sqlserver.log" start_sqlserver
fi

if [[ "${RUN_CLICKHOUSE}" -eq 1 ]]; then
    launch_component "clickhouse" "${LOG_ROOT}/start_clickhouse.log" start_clickhouse
fi

if [[ "${RUN_KAFKA}" -eq 1 ]]; then
    launch_component "kafka" "${LOG_ROOT}/start_kafka.log" start_kafka
fi

if [[ "${RUN_ICEBERG}" -eq 1 ]]; then
    launch_component "iceberg" "${LOG_ROOT}/start_iceberg.log" start_iceberg
fi

if [[ "${RUN_ICEBERG_REST}" -eq 1 ]]; then
    launch_component "iceberg-rest" "${LOG_ROOT}/start_iceberg_rest.log" start_iceberg_rest
fi

if [[ "${RUN_HUDI}" -eq 1 ]]; then
    launch_component "hudi" "${LOG_ROOT}/start_hudi.log" start_hudi
fi

if [[ "${RUN_MARIADB}" -eq 1 ]]; then
    launch_component "mariadb" "${LOG_ROOT}/start_mariadb.log" start_mariadb
fi

if [[ "${RUN_FLUSS}" -eq 1 ]]; then
    launch_component "fluss" "${LOG_ROOT}/start_fluss.log" start_fluss
fi

if [[ "${RUN_MINIO}" -eq 1 ]]; then
    launch_component "minio" "${LOG_ROOT}/start_minio.log" start_minio
fi

if [[ "${RUN_POLARIS}" -eq 1 ]]; then
    launch_component "polaris" "${LOG_ROOT}/start_polaris.log" start_polaris
fi

if [[ "${RUN_KERBEROS}" -eq 1 ]]; then
    launch_component "kerberos" "${LOG_ROOT}/start_kerberos.log" start_kerberos
fi

if [[ "${RUN_RANGER}" -eq 1 ]]; then
    launch_component "ranger" "${LOG_ROOT}/start_ranger.log" start_ranger
fi
if (( RUN_HIVE2 || RUN_HIVE3 )); then
    if hive_prebake_enabled; then
        # A worker requests its own source data only on a miss. The data lock
        # serializes extraction and the invocation ID deduplicates shared inputs.
        export HIVE_PREPARE_RUN_ID="$$-$RANDOM-$(date +%s)"
    elif (( !STOP && NEED_LOAD_DATA )) && [[ "$HIVE_MODE" != fast ]]; then
        # Prepare the union once while unrelated components start. Start the
        # Hive jobs only after extraction succeeds, so neither reads partial data.
        launch_component hive-prepare "${LOG_ROOT}/start_hive_prepare.log" prepare_hive_data
        wait_for_started_jobs hive-prepare || exit 1
    fi
    launch_hive_jobs
fi

echo "waiting all dockers starting done"

if ! wait_for_started_jobs; then
    exit 1
fi

if [[ "${STOP}" -ne 1 && ${HIVE_PREBAKE_BUILD:-0} != 1 ]]; then
    if [[ "${RUN_HIVE2}" -eq 1 ]]; then
        . "${ROOT}"/docker-compose/hive/hive-2x_settings.env
        prepare_juicefs_meta_for_hive "${JFS_CLUSTER_META}" "cluster"
    fi
    if [[ "${RUN_HIVE3}" -eq 1 ]]; then
        . "${ROOT}"/docker-compose/hive/hive-3x_settings.env
        prepare_juicefs_meta_for_hive "${JFS_CLUSTER_META}" "cluster"
    fi
fi

if [[ "${STOP}" -ne 1 ]]; then
    echo "docker started"
    print_started_summary
    echo "all requested dockers started successfully"
fi
