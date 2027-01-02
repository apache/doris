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

curdir="$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"

MACHINE_OS=$(uname -s)
if [[ "$(uname -s)" == 'Darwin' ]] && command -v brew &>/dev/null; then
    PATH="$(brew --prefix)/opt/gnu-getopt/bin:${PATH}"
    export PATH
fi

OPTS="$(getopt \
    -n "$0" \
    -o '' \
    -l 'daemon' \
    -l 'console' \
    -l 'version' \
    -l 'benchmark' \
    -l 'benchmark_filter:' \
    -- "$@")"

eval set -- "${OPTS}"

RUN_DAEMON=0
RUN_CONSOLE=0
RUN_VERSION=0
RUN_BENCHMARK=0
BENCHMARK_FILTER=""

while true; do
    case "$1" in
    --daemon)
        RUN_DAEMON=1
        shift
        ;;
    --console)
        RUN_CONSOLE=1
        shift
        ;;
    --version)
        RUN_VERSION=1
        shift
        ;;
    --benchmark)
        RUN_BENCHMARK=1
        shift
        ;;
    --benchmark_filter)
        BENCHMARK_FILTER="$2"
        shift 2
        ;;
    --)
        shift
        break
        ;;
    *)
        echo "Internal error"
        exit 1
        ;;
    esac
done

DORIS_HOME="$(
    cd "${curdir}/.."
    pwd
)"
export DORIS_HOME

# export env variables from be.conf
#
# LOG_DIR
# PID_DIR
export LOG_DIR="${DORIS_HOME}/log"
PID_DIR="$(
    cd "${curdir}"
    pwd
)"
export PID_DIR

# read from be.conf
while read -r line || [[ -n "${line}" ]]; do
    envline="$(echo "${line}" |
        sed 's/[[:blank:]]*=[[:blank:]]*/=/g' |
        sed 's/^[[:blank:]]*//g' |
        grep -E "^[[:upper:]]([[:upper:]]|_|[[:digit:]])*=" ||
        true)"
    envline="$(eval "echo ${envline}")"
    if [[ "${envline}" == *"="* ]]; then
        eval 'export "${envline}"'
    fi
done <"${DORIS_HOME}/conf/be.conf"

STDOUT_LOGGER="${LOG_DIR}/be.out"
log() {
    # same datetime format as in fe.log: 2024-06-03 14:54:41,478
    cur_date=$(date +"%Y-%m-%d %H:%M:%S,$(date +%3N)")
    if [[ "${RUN_CONSOLE}" -eq 1 ]]; then
        echo "StdoutLogger ${cur_date} $1"
    fi
    # always output start time info into be.out file
    echo "StdoutLogger ${cur_date} $1" >>"${STDOUT_LOGGER}"
}

jdk_version() {
    local java_cmd="${1}"
    local result
    local IFS=$'\n'

    if ! command -v "${java_cmd}" >/dev/null; then
        echo "ERROR: invalid java_cmd ${java_cmd}" >>"${STDOUT_LOGGER}"
        result=no_java
        return 1
    else
        echo "INFO: java_cmd ${java_cmd}" >>"${STDOUT_LOGGER}"
        local version
        # remove \r for Cygwin
        version="$("${java_cmd}" -Xms32M -Xmx32M -version 2>&1 | tr '\r' '\n' | grep version | awk '{print $3}')"
        version="${version//\"/}"
        if [[ "${version}" =~ ^1\. ]]; then
            result="$(echo "${version}" | awk -F '.' '{print $2}')"
        else
            result="$(echo "${version}" | awk -F '.' '{print $1}')"
        fi
        echo "INFO: jdk_version ${result}" >>"${STDOUT_LOGGER}"
    fi
    echo "${result}"
    return 0
}

setup_java_env() {
    local java_version

    if [[ -z "${JAVA_HOME}" ]]; then
        return 1
    fi

    local jvm_arch='amd64'
    if [[ "$(uname -m)" == 'aarch64' ]]; then
        jvm_arch='aarch64'
    fi
    java_version="$(
        set -e
        jdk_version "${JAVA_HOME}/bin/java"
    )"
    if [[ "${java_version}" -gt 8 ]]; then
        export LD_LIBRARY_PATH="${JAVA_HOME}/lib/server:${JAVA_HOME}/lib:${LD_LIBRARY_PATH}"
        if [[ "$(uname -s)" == 'Darwin' ]]; then
            export DYLD_LIBRARY_PATH="${JAVA_HOME}/lib/server:${JAVA_HOME}/lib:${DYLD_LIBRARY_PATH}"
        fi
        # JAVA_HOME is jdk
    elif [[ -d "${JAVA_HOME}/jre" ]]; then
        export LD_LIBRARY_PATH="${JAVA_HOME}/jre/lib/${jvm_arch}/server:${JAVA_HOME}/jre/lib/${jvm_arch}:${LD_LIBRARY_PATH}"
        if [[ "$(uname -s)" == 'Darwin' ]]; then
            export DYLD_LIBRARY_PATH="${JAVA_HOME}/jre/lib/server:${JAVA_HOME}/jre/lib:${DYLD_LIBRARY_PATH}"
        fi
        # JAVA_HOME is jre
    else
        export LD_LIBRARY_PATH="${JAVA_HOME}/lib/${jvm_arch}/server:${JAVA_HOME}/lib/${jvm_arch}:${LD_LIBRARY_PATH}"
        if [[ "$(uname -s)" == 'Darwin' ]]; then
            export DYLD_LIBRARY_PATH="${JAVA_HOME}/lib/server:${JAVA_HOME}/lib:${DYLD_LIBRARY_PATH}"
        fi
    fi
}

# prepare jvm if needed
setup_java_env || true

if [[ ! -x "${DORIS_HOME}/lib/doris_be" || ! -r "${DORIS_HOME}/lib/doris_be" ]]; then
    chmod 550 "${DORIS_HOME}/lib/doris_be"
fi

if [[ "${RUN_VERSION}" -eq 1 ]]; then
    "${DORIS_HOME}"/lib/doris_be --version
    exit 0
fi

if [[ "${SKIP_CHECK_ULIMIT:- "false"}" != "true" ]]; then
    if [[ "$(uname -s)" != 'Darwin' ]]; then
        MAX_MAP_COUNT="$(cat /proc/sys/vm/max_map_count)"
        if [[ "${MAX_MAP_COUNT}" -lt 2000000 ]]; then
            echo "Set kernel parameter 'vm.max_map_count' to a value greater than 2000000, example: 'sysctl -w vm.max_map_count=2000000'"
            exit 1
        fi

        if [[ "$(swapon -s | wc -l)" -gt 1 ]]; then
            echo "Disable swap memory before starting be"
            exit 1
        fi
    fi

    MAX_FILE_COUNT="$(ulimit -n)"
    if [[ "${MAX_FILE_COUNT}" -lt 60000 ]]; then
        echo "Set max number of open file descriptors to a value greater than 60000."
        echo "Ask your system manager to modify /etc/security/limits.conf and append content like"
        echo "  * soft nofile 655350"
        echo "  * hard nofile 655350"
        echo "and then run 'ulimit -n 655350' to take effect on current session."
        exit 1
    fi
fi

# Build the ONE classpath the JVM is created from. It used to be assembled twice - once into
# CLASSPATH for hadoop's libhdfs and once into DORIS_CLASSPATH for Doris' own JNI - and the two
# never held the same thing, so which of them the JVM was built from decided what the JVM could
# see. Both are exported from this single list below.

# conf/ comes first so that hadoop libhdfs finds the .xml config files there. Seeding the list
# with it is also what lets every block below append unconditionally: an empty element in a class
# path means the current directory, not nothing, so a list that starts out empty puts the working
# directory on the class path the first time something appends to it.
#
# This classpath serves BE itself and libhdfs, and nothing else: a Java plugin's classloader
# cannot reach it by design, so conf/*.xml here says nothing to the plugins. The hadoop
# configuration files they read live in the directory named by the BE config
# jni_plugin_hadoop_conf_dir (plugins/hadoop_conf by default).
DORIS_CLASSPATH="${DORIS_HOME}/conf/"

# The shared layer: the plugin SPI and the loader that reads plugins/jni. These are the only
# Doris classes a plugin is allowed to share with BE, which is why they are the only ones that
# belong on the system classpath.
if [[ -d "${DORIS_HOME}/lib/jni/spi" ]]; then
    for f in "${DORIS_HOME}/lib/jni/spi"/*.jar; do
        DORIS_CLASSPATH="${DORIS_CLASSPATH}:${f}"
    done
fi

# The hadoop drop C++ libhdfs reads. Every Java table format now carries its own copy of hadoop
# inside its plugin directory, so this one is here for libhdfs alone - which is why it is the only
# thing besides conf and the SPI still on this classpath.
if [[ -d "${DORIS_HOME}/lib/hadoop_hdfs/" ]]; then
    # add hadoop libs
    for f in "${DORIS_HOME}/lib/hadoop_hdfs"/*.jar; do
        DORIS_CLASSPATH="${DORIS_CLASSPATH}:${f}"
    done
    for f in "${DORIS_HOME}/lib/hadoop_hdfs/lib"/*.jar; do
        DORIS_CLASSPATH="${DORIS_CLASSPATH}:${f}"
    done
fi

# The third-party hadoop filesystems - JindoFS for oss-hdfs://, JuiceFS for jfs:// - go on the
# system classpath so the native libhdfs reader can resolve those schemes. They must come after
# lib/hadoop_hdfs or they override its hadoop jars.
#
# The directory they live in is deliberately NOT only for libhdfs: PluginRuntime appends the same
# jars to every Java plugin's own classpath, because a plugin classloader cannot reach this class
# path and would otherwise have no oss:// or jfs:// at all. Two readers, one copy on disk - the
# JuiceFS Hadoop SDK alone is a 180 MB fat jar.
#
# Which directory that is comes from be.conf, not from a path spelled out here. It is BE config
# jni_plugin_fs_dir, the JVM half honours it (JvmLauncher turns it into -Ddoris.jni.fs.dir), and
# an operator who points it at a path shared between deployments has to move BOTH halves - a
# hard-coded path here would move the Java plugins and silently leave the native reader without
# oss-hdfs:// and jfs://, with nothing in the log saying so. Read by hand because the export loop
# at the top of this script only picks up UPPERCASE keys, the same reason set_tcmalloc_heap_limit
# reads mem_limit by hand; `|| true` because the key is normally absent, and the eval expands a
# value written as ${DORIS_HOME}/... exactly as the BE's own config loader does.
jni_fs_dir="$(grep -E '^[[:blank:]]*jni_plugin_fs_dir[[:blank:]]*=' "${DORIS_HOME}/conf/be.conf" | tail -n 1 || true)"
jni_fs_dir="$(echo "${jni_fs_dir#*=}" | sed 's/^[[:blank:]]*//; s/[[:blank:]]*$//')"
if [[ -z "${jni_fs_dir}" ]]; then
    jni_fs_dir="${DORIS_HOME}/plugins/jni_fs"
else
    jni_fs_dir="$(eval echo "${jni_fs_dir}")"
fi

# Every subdirectory holding jars, which is what PluginRuntime.sharedFilesystemJars() takes, so
# that the two readers of this one directory really do see the same jars. Enumerating instead of
# naming jindofs and juicefs is what makes a third filesystem dropped in here reach both.
fs_dirs=()
for fs_dir in "${jni_fs_dir}"/*/; do
    fs_dir="${fs_dir%/}"
    if [[ -d "${fs_dir}" ]] && compgen -G "${fs_dir}/*.jar" > /dev/null; then
        fs_dirs+=("${fs_dir}")
    fi
done

# The two older locations are still read so that an in-place upgrade keeps resolving these schemes
# for libhdfs before the new tree is laid down: lib/<name> is where both FE and BE put them until
# this release, and lib/java_extensions/<name> is where BE alone put them before that. Neither
# reaches the plugins - only the configured directory does - so the WARN is worth acting on. Only
# the two filesystems that ever had those locations, because only they can be there.
#
# The choice is made on jar presence, not directory presence: post-build.sh creates the directory
# before it tries to populate it, so an empty one is reachable (e.g. a --juicefs build with no
# network to fetch the jar from) and must not silently win over a populated older location - that
# would resolve neither, without a warning saying why.
for fs_libs in jindofs juicefs; do
    if compgen -G "${jni_fs_dir}/${fs_libs}/*.jar" > /dev/null; then
        continue
    fi
    for legacy in "lib/${fs_libs}" "lib/java_extensions/${fs_libs}"; do
        if compgen -G "${DORIS_HOME}/${legacy}/*.jar" > /dev/null; then
            fs_dirs+=("${DORIS_HOME}/${legacy}")
            echo "WARN: ${fs_libs} found under the deprecated ${legacy}; the native reader" \
                 "will use it, but Java plugins will NOT - move it to" \
                 "${jni_fs_dir}/${fs_libs}, which is where this build deploys it." >&2
            break
        fi
    done
done

if [[ "${#fs_dirs[@]}" -gt 0 ]]; then
    for fs_dir in "${fs_dirs[@]}"; do
        for f in "${fs_dir}"/*.jar; do
            DORIS_CLASSPATH="${DORIS_CLASSPATH}:${f}"
        done
    done
fi
unset fs_libs fs_dir fs_dirs legacy

# custom_lib and plugins/java_extensions hold user Java function jars, and they are deliberately
# NOT put on this classpath any more: the java-udf plugin reads those two directories itself and
# loads what is in them behind its own contract classloader, so a user function no longer sees
# whatever BE happens to ship. Adding them back here would give user code the hadoop drop above.

# Also for libhdfs alone, for the same reason as conf/ above.
if [[ -n "${HADOOP_CONF_DIR}" ]]; then
    DORIS_CLASSPATH="${DORIS_CLASSPATH}:${HADOOP_CONF_DIR}"
fi

# Anything the operator already had on CLASSPATH keeps working, appended last. Only when it is
# non-empty: an empty element in a classpath means the current directory, not nothing.
if [[ -n "${CLASSPATH}" ]]; then
    DORIS_CLASSPATH="${DORIS_CLASSPATH}:${CLASSPATH}"
fi

# One list, two names. CLASSPATH is what hadoop's libhdfs reads; DORIS_CLASSPATH carries the
# same paths as a ready-made JVM option. BE prefers CLASSPATH and strips the option prefix off
# the other, so whichever it ends up using it builds the same JVM.
export CLASSPATH="${DORIS_CLASSPATH}"
export DORIS_CLASSPATH="-Djava.class.path=${DORIS_CLASSPATH}"

# log ${DORIS_CLASSPATH}

export LD_LIBRARY_PATH="${DORIS_HOME}/lib/hadoop_hdfs/native:${LD_LIBRARY_PATH}"

# set odbc conf path
export ODBCSYSINI="${DORIS_HOME}/conf"

# support utf8 for oracle database
export NLS_LANG='AMERICAN_AMERICA.AL32UTF8'

if [[ -e "${DORIS_HOME}/bin/palo_env.sh" ]]; then
    # shellcheck disable=1091
    source "${DORIS_HOME}/bin/palo_env.sh"
fi

export PPROF_TMPDIR="${LOG_DIR}"

if [[ -z "${JAVA_HOME}" ]]; then
    echo "The JAVA_HOME environment variable is not set correctly"
    echo "This environment variable is required to run this program"
    echo "Note: JAVA_HOME should point to a JDK and not a JRE"
    echo "You can set JAVA_HOME in the be.conf configuration file"
    exit 1
fi

for var in http_proxy HTTP_PROXY https_proxy HTTPS_PROXY; do
    if [[ -n ${!var} ]]; then
        echo "env '${var}' = '${!var}', need unset it using 'unset ${var}'"
        exit 1
    fi
done

if [[ ! -d "${LOG_DIR}" ]]; then
    mkdir -p "${LOG_DIR}"
fi

pidfile="${PID_DIR}/be.pid"

if [[ -f "${pidfile}" && "${RUN_BENCHMARK}" -eq 0 ]]; then
    if kill -0 "$(cat "${pidfile}")" >/dev/null 2>&1; then
        echo "Backend is already running as process $(cat "${pidfile}"), stop it first"
        exit 1
    else
        rm "${pidfile}"
    fi
fi

log "Start time: $(date)"

if [[ ! -f '/bin/limit3' ]]; then
    LIMIT=''
else
    LIMIT="/bin/limit3 -c 0 -n 65536"
fi

export AWS_MAX_ATTEMPTS=2

# filter known leak
export LSAN_OPTIONS="
    report_objects=1
    suppressions='${DORIS_HOME}/conf/lsan_suppr.conf'
    malloc_context_size=50
"
export ASAN_OPTIONS=suppressions=${DORIS_HOME}/conf/asan_suppr.conf
export UBSAN_OPTIONS=suppressions=${DORIS_HOME}/conf/ubsan_suppr.conf

## set asan and ubsan env to generate core file
## detect_container_overflow=0, https://github.com/google/sanitizers/issues/193
export ASAN_OPTIONS=symbolize=1:abort_on_error=1:disable_coredump=0:unmap_shadow_on_exit=1:detect_container_overflow=0:check_malloc_usable_size=0:${ASAN_OPTIONS}
export UBSAN_OPTIONS=print_stacktrace=1:${UBSAN_OPTIONS}
TSAN_SUPPR_OPT=""
if [[ -f "${DORIS_HOME}/conf/tsan_suppr.conf" ]]; then
    TSAN_SUPPR_OPT=":suppressions=${DORIS_HOME}/conf/tsan_suppr.conf"
fi
MSAN_SYM_OPT=""
if ! command -v llvm-symbolizer >/dev/null 2>&1; then
    for _msan_sym in \
        /var/local/ldb-toolchain/bin/llvm-symbolizer \
        /var/local/ldb-toolchain/tmp/gentoo/llvm/bin/llvm-symbolizer \
        /usr/bin/llvm-symbolizer \
        /usr/local/bin/llvm-symbolizer \
        /usr/bin/addr2line; do
        if [[ -x "${_msan_sym}" ]]; then
            MSAN_SYM_OPT=":external_symbolizer_path=${_msan_sym}"
            break
        fi
    done
    unset _msan_sym
fi
export MSAN_OPTIONS="${MSAN_OPTIONS:-halt_on_error=0:exitcode=0:poison_in_dtor=1${MSAN_SYM_OPT}}"
export TSAN_OPTIONS="${TSAN_OPTIONS:-halt_on_error=0:exitcode=0:ignore_noninstrumented_modules=1:flush_memory_ms=10000${TSAN_SUPPR_OPT}}"

## set TCMALLOC_HEAP_LIMIT_MB to limit memory used by tcmalloc
set_tcmalloc_heap_limit() {
    local total_mem_mb
    local mem_limit_str

    if [[ "$(uname -s)" != 'Darwin' ]]; then
        total_mem_mb="$(free -m | grep Mem | awk '{print $2}')"
    else
        total_mem_mb="$(($(sysctl -a hw.memsize | awk '{print $NF}') / 1024))"
    fi
    mem_limit_str=$(grep ^mem_limit "${DORIS_HOME}"/conf/be.conf)
    local digits_unit=${mem_limit_str##*=}
    digits_unit="${digits_unit#"${digits_unit%%[![:space:]]*}"}"
    digits_unit="${digits_unit%"${digits_unit##*[![:space:]]}"}"
    local digits=${digits_unit%%[^[:digit:]]*}
    local unit=${digits_unit##*[[:digit:] ]}

    mem_limit_mb=0
    case ${unit} in
    t | T) mem_limit_mb=$((digits * 1024 * 1024)) ;;
    g | G) mem_limit_mb=$((digits * 1024)) ;;
    m | M) mem_limit_mb=$((digits)) ;;
    k | K) mem_limit_mb=$((digits / 1024)) ;;
    %) mem_limit_mb=$((total_mem_mb * digits / 100)) ;;
    *) mem_limit_mb=$((digits / 1024 / 1024 / 1024)) ;;
    esac

    if [[ "${mem_limit_mb}" -eq 0 ]]; then
        mem_limit_mb=$((total_mem_mb * 90 / 100))
    fi

    if [[ "${mem_limit_mb}" -gt "${total_mem_mb}" ]]; then
        echo "mem_limit is larger than the total memory of the server. ${mem_limit_mb} > ${total_mem_mb}"
        return 1
    fi
    export TCMALLOC_HEAP_LIMIT_MB=${mem_limit_mb}
}

# set_tcmalloc_heap_limit || exit 1


# check java version and choose correct JAVA_OPTS
java_version="$(
    set -e
    jdk_version "${JAVA_HOME}/bin/java"
)"

CUR_DATE=$(date +%Y%m%d-%H%M%S)
LOG_PATH="-DlogPath=${DORIS_HOME}/log/jni.log"
COMMON_OPTS="-Dsun.java.command=DorisBE -XX:-CriticalJNINatives"

if [[ "${java_version}" -ne 21 ]]; then
    echo "ERROR: The jdk_version is ${java_version}, it must be 21." >>"${LOG_DIR}/be.out"
    exit 1
fi

# Keep existing JVM settings when there is no JDK 21-specific configuration.
default_java_opts="-Xmx1024m ${LOG_PATH} -Xlog:gc:${DORIS_HOME}/log/be.gc.log.${CUR_DATE} ${COMMON_OPTS} --add-opens=java.base/java.net=ALL-UNNAMED"
final_java_opt="${JAVA_OPTS_FOR_JDK_21:-${JAVA_OPTS_FOR_JDK_17:-${default_java_opts}}}"

if [[ "${MACHINE_OS}" == "Darwin" ]]; then
    max_fd_limit='-XX:-MaxFDLimit'

    if ! echo "${final_java_opt}" | grep "${max_fd_limit/-/\\-}" >/dev/null; then
        final_java_opt="${final_java_opt} ${max_fd_limit}"
    fi
fi

# Extract the matching key from a Java option for deduplication purposes.
# Different option types have different key extraction rules:
#   --add-opens=java.base/sun.util.calendar=ALL-UNNAMED -> --add-opens=java.base/sun.util.calendar
#   -XX:+HeapDumpOnOutOfMemoryError                     -> -XX:[+-]HeapDumpOnOutOfMemoryError
#   -XX:HeapDumpPath=/path                              -> -XX:HeapDumpPath
#   -Dfile.encoding=UTF-8                               -> -Dfile.encoding
#   -Xmx8192m                                           -> -Xmx
extract_java_opt_key() {
    local param="$1"

    case "${param}" in
        "--add-opens="* | "--add-exports="* | "--add-reads="* | "--add-modules="*)
            # --add-opens=java.base/sun.util.calendar=ALL-UNNAMED
            # Extract module/package path as key: --add-opens=java.base/sun.util.calendar
            echo "${param%=*}"
            ;;
        -XX:+* | -XX:-*)
            # -XX:+HeapDumpOnOutOfMemoryError or -XX:-OmitStackTraceInFastThrow
            # Extract flag name for pattern matching: -XX:[+-]FlagName
            local flag_name="${param#-XX:?}"
            echo "-XX:[+-]${flag_name}"
            ;;
        -XX:*=*)
            # -XX:HeapDumpPath=/path or -XX:OnOutOfMemoryError="cmd"
            # Extract key before '=': -XX:HeapDumpPath
            echo "${param%%=*}"
            ;;
        -D*=*)
            # -Dfile.encoding=UTF-8
            # Extract property name: -Dfile.encoding
            echo "${param%%=*}"
            ;;
        -D*)
            # -Dfoo (boolean property without value)
            echo "${param}"
            ;;
        -Xms* | -Xmx* | -Xmn* | -Xss*)
            # -Xmx8192m, -Xms8192m, -Xmn2g, -Xss512k
            # Extract the prefix: -Xmx, -Xms, -Xmn, -Xss
            echo "${param}" | sed -E 's/^(-Xm[sxn]|-Xss).*/\1/'
            ;;
        -Xlog:*)
            # -Xlog:gc*:file:decorators
            # Use prefix as key
            echo "-Xlog:"
            ;;
        *)
            # For other options, use the full parameter as key
            echo "${param}"
            ;;
    esac
}

# Check if a Java option already exists in the options string.
# Arguments:
#   $1 - The full java options string
#   $2 - The option to check
# Returns: 0 if exists, 1 if not exists
java_opt_exists() {
    local java_opts="$1"
    local param="$2"
    local key
    key="$(extract_java_opt_key "${param}")"

    # For -XX:[+-] boolean flags, use regex matching
    if [[ "${key}" =~ ^\-XX:\[\+\-\](.+)$ ]]; then
        local flag_name="${BASH_REMATCH[1]}"
        # Add spaces around to ensure word boundary matching
        if echo " ${java_opts} " | grep -qE " -XX:[+-]${flag_name}( |$)"; then
            return 0
        fi
    else
        # For other options, use fixed string matching
        # Add spaces around to ensure word boundary matching
        if echo " ${java_opts} " | grep -qF " ${key}"; then
            return 0
        fi
    fi
    return 1
}

# Add a Java option to final_java_opt if it doesn't already exist.
# This function modifies the global variable 'final_java_opt'.
# Arguments:
#   $1 - The option to add
# Usage:
#   add_java_opt_if_missing "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
#   add_java_opt_if_missing "-XX:+HeapDumpOnOutOfMemoryError"
#   add_java_opt_if_missing "-Dfile.encoding=UTF-8"
add_java_opt_if_missing() {
    local param="$1"
    if ! java_opt_exists "${final_java_opt}" "${param}"; then
        final_java_opt="${final_java_opt} ${param}"
        log "Added missing Java option: ${param}"
    fi
}

# Add essential Java options if they are not already present in final_java_opt.
# Users can customize JAVA_OPTS_FOR_JDK_17 in fe.conf, but these options ensure
# basic functionality and compatibility.
add_java_opt_if_missing "-Dhadoop.shell.setsid.enabled=false"
add_java_opt_if_missing "-Darrow.enable_null_check_for_get=false"
add_java_opt_if_missing "-Djol.skipHotspotSAAttach=true"
add_java_opt_if_missing "-Djavax.security.auth.useSubjectCredsOnly=false"
add_java_opt_if_missing "-Dsun.security.krb5.debug=true"
add_java_opt_if_missing "-Dfile.encoding=UTF-8"
# UDF resource checks must not make the JVM replace common-pool workers with innocuous workers,
# which cannot install the context classloaders that JNI scanner plugins require.
add_java_opt_if_missing "-Djava.util.concurrent.ForkJoinPool.common.threadFactory=org.apache.doris.jni.bootstrap.DorisForkJoinWorkerThreadFactory"
add_java_opt_if_missing "--add-opens=java.base/java.lang=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/java.io=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/java.net=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/java.nio=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/java.util=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/sun.security.action=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.management/sun.management=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED"
add_java_opt_if_missing "--add-opens=java.xml/com.sun.org.apache.xerces.internal.jaxp=ALL-UNNAMED"
# Let Doris install the configured UDF permission manager when restrictions are enabled.
add_java_opt_if_missing "-Djava.security.manager=allow"
# Gson can reach Continuation through Thread while binding metadata lock fields.
add_java_opt_if_missing "--add-opens=java.base/jdk.internal.vm=ALL-UNNAMED"

# Where the hadoop on this class path - the one C++ libhdfs uses - sends its logging.
#
# That hadoop drop binds Log4j2 (lib/hadoop_hdfs/lib carries log4j-core and log4j-slf4j2-impl) and
# is the only Log4j2 left on this class path, the Java plugins having moved to java.util.logging
# behind their own classloaders. Nothing configures it any more: the log4j2.properties that used
# to do so shipped inside java-common, which no longer exists. Log4j2 then falls back to its
# DefaultConfiguration - ERROR only, to the console - so hadoop's INFO and WARN vanish and what is
# left lands in be.out, which is where the JVM's crash output goes. Debugging an HDFS problem
# served by the native reader is exactly when those lines are wanted.
#
# Named explicitly rather than dropped on the class path so that an operator can see which file is
# in force and edit it, and so a build cannot silently replace it. Only when the file is actually
# there: a deployment without it keeps Log4j2's own default rather than getting a startup error
# about a configuration that does not exist.
if [[ -f "${DORIS_HOME}/conf/hadoop_log4j2.properties" ]]; then
    add_java_opt_if_missing "-Ddoris.log.dir=${DORIS_HOME}/log"
    add_java_opt_if_missing "-Dlog4j2.configurationFile=file:${DORIS_HOME}/conf/hadoop_log4j2.properties"
else
    # Said out loud rather than passed over in silence, because the deployments that reach this
    # branch are the ones most likely to want the file: an in-place upgrade keeps conf/, so a BE
    # upgraded onto this release has the new lib/ and the old conf/ and gets no hadoop logging at
    # all - which is only noticed while debugging an HDFS problem, at the worst possible moment.
    # A fresh install always has the file, so this is never noise on one.
    echo "WARN: conf/hadoop_log4j2.properties is missing, so hadoop's own INFO and WARN lines" \
         "(the native libhdfs reader) are not written to log/hadoop.log. It ships with this" \
         "release; an in-place upgrade keeps the old conf/ and does not lay it down. Copy it" \
         "from the release package into ${DORIS_HOME}/conf/ to get those lines back." >&2
fi

# set LIBHDFS_OPTS for hadoop libhdfs
export LIBHDFS_OPTS="${final_java_opt}"
export JAVA_OPTS="${final_java_opt}"

# log "CLASSPATH: ${CLASSPATH}"
# log "LD_LIBRARY_PATH: ${LD_LIBRARY_PATH}"
# log "LIBHDFS_OPTS: ${LIBHDFS_OPTS}"

if [[ -z ${JEMALLOC_CONF} ]]; then
    JEMALLOC_CONF="percpu_arena:percpu,background_thread:true,metadata_thp:auto,muzzy_decay_ms:5000,dirty_decay_ms:5000,oversize_threshold:0,prof:true,prof_active:false,lg_prof_interval:-1"
fi

if [[ -z ${JEMALLOC_PROF_PRFIX} ]]; then
    export JEMALLOC_CONF="prof_prefix:,${JEMALLOC_CONF}"
    export MALLOC_CONF="prof_prefix:,${JEMALLOC_CONF}"
else
    JEMALLOC_PROF_PRFIX="${DORIS_HOME}/log/${JEMALLOC_PROF_PRFIX}"
    export JEMALLOC_CONF="${JEMALLOC_CONF},prof_prefix:${JEMALLOC_PROF_PRFIX}"
    export MALLOC_CONF="${JEMALLOC_CONF},prof_prefix:${JEMALLOC_PROF_PRFIX}"
fi

if [[ "${RUN_BENCHMARK}" -eq 1 ]]; then
    BENCHMARK_ARGS=()

    if [[ -n ${BENCHMARK_FILTER} ]]; then
        BENCHMARK_ARGS+=("--benchmark_filter=${BENCHMARK_FILTER}")
    fi

    if [[ "$(uname -s)" == 'Darwin' ]]; then
        env DYLD_LIBRARY_PATH="${DYLD_LIBRARY_PATH}" ${LIMIT:+${LIMIT}} "${DORIS_HOME}/lib/benchmark_test" "${BENCHMARK_ARGS[@]}"
    else
        ${LIMIT:+${LIMIT}} "${DORIS_HOME}/lib/benchmark_test" "${BENCHMARK_ARGS[@]}"
    fi
elif [[ "${RUN_DAEMON}" -eq 1 ]]; then
    if [[ "$(uname -s)" == 'Darwin' ]]; then
        nohup env DYLD_LIBRARY_PATH="${DYLD_LIBRARY_PATH}" ${LIMIT:+${LIMIT}} "${DORIS_HOME}/lib/doris_be" "$@" >>"${LOG_DIR}/be.out" 2>&1 </dev/null &
    else
        nohup ${LIMIT:+${LIMIT}} "${DORIS_HOME}/lib/doris_be" "$@" >>"${LOG_DIR}/be.out" 2>&1 </dev/null &
    fi
elif [[ "${RUN_CONSOLE}" -eq 1 ]]; then
    # stdout outputs console
    # stderr outputs be.out
    export DORIS_LOG_TO_STDERR=1
    ${LIMIT:+${LIMIT}} "${DORIS_HOME}/lib/doris_be" "$@" 2>>"${LOG_DIR}/be.out" </dev/null
else
    ${LIMIT:+${LIMIT}} "${DORIS_HOME}/lib/doris_be" "$@" >>"${LOG_DIR}/be.out" 2>&1 </dev/null
fi
