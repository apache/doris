#!/usr/bin/env bash
# shellcheck disable=SC2034,SC2154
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

# Exercise the image scripts in isolation. The first, passwordless command
# fails like the real client. Only its authenticated retry may succeed.
set -eo pipefail
runtime=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export POD_IP=192.0.2.1 HOME="$work"
unset MYSQL_PWD
printf '[client]\npassword=stale\n' > "$work/.my.cnf"
printf 'node_manager' > "$work/username"
printf '%s' 'test words * ? " $ with spaces' > "$work/password"

timeout() {
    shift
    "$@"
}

mysql() {
    local arg user options
    for arg in "$@"; do
        case "$arg" in
            -uroot)
                [[ -z "${MYSQL_PWD+x}" ]] || echo leaked >> "$work/calls"
                echo 'ERROR 1045 (28000): Access denied' >&2
                return 1 ;;
            --user=*) user=${arg#--user=} ;;
            --defaults-extra-file=*) options=$(cat "${arg#*=}") ;;
            -p*|--password*) echo exposed >> "$work/calls" ;;
        esac
    done
    if [[ "$user" == "$expected_user" && "$options" == "$expected_options" ]]; then
        echo intact >> "$work/calls"
        return 0
    fi
    return 1
}

# The pinned CLI may also return usage text on stdout with status zero.
cat > "$work/dorisctl" <<'CLI'
#!/usr/bin/env bash
for arg in "$@"; do
    case "$arg" in
        node_manager) user_ok=true ;;
        --password=*) [[ "${arg#*=}" == "$(cat "$DORIS_ROOT/password")" ]] && password_ok=true ;;
        --ssl-ca=*) tls=true ;;
    esac
done
[[ "$user_ok" == true && "$password_ok" == true && "${tls:-false}" == "$want_tls" ]] || exit 1
echo "$cli_output"
CLI
chmod +x "$work/dorisctl"

# Keep the helpers next to the entrypoint when sourcing just its functions.
load_entrypoint() {
    local dir helper
    dir=$(dirname "$1")
    for helper in "$dir/"*_registration.sh; do
        if [[ -f $helper ]]; then cp "$helper" "$work/"; fi
    done
    sed '/^fe_addrs=/,$d' "$1" > "$work/functions.sh"
    # shellcheck disable=SC1091
    source "$work/functions.sh"
}

for role in fe be; do
    for script in "$runtime/$role/resource/"*entrypoint.sh; do
        (
            export DORIS_ROOT="$work"
            USER=root
            PASSWD='test words * ? " $ with spaces'
            load_entrypoint "$script"
            AUTH_PATH=$work
            FE_MASTER=fe
            svc=fe
            expected_options="!include $work/.my.cnf"$'\n''[client]'$'\n''password="test words * ? \" $ with spaces"'
            for expected_user in root node_manager; do
                if [[ "$expected_user" != root ]]; then
                    DB_ADMIN_PASSWD=stale
                    resolve_password_from_secret
                fi
                for ENABLE_TLS in true false; do
                    : > "$work/calls"
                    # These functions handle the initial nonzero status themselves.
                    show_frontends fe || exit 1
                    if [[ "$role" == fe ]]; then
                        add_self_follower || exit 1
                        add_self_observer || exit 1
                    else
                        show_backends fe || exit 1
                        if [[ "$ENABLE_TLS" == true ]]; then
                            add_self_as_backend_with_tls fe || exit 1
                        else
                            add_self_as_backend_with_no_tls fe || exit 1
                        fi
                    fi
                    if [[ $(cat "$work/calls") != $'intact\nintact\nintact' ]]; then
                        echo "Credential retry failed in ${script##*/} (TLS=$ENABLE_TLS)" >&2
                        exit 1
                    fi
                    if [[ "$script" == */be_disaggregated_entrypoint.sh && "$expected_user" == node_manager ]]; then
                        MY_HOSTNAME=group-1.group.ns.svc.cluster.local
                        STATEFULSET_NAME=group
                        HOST_TYPE=FQDN
                        export cli_output=group_one want_tls=$ENABLE_TLS
                        get_compute_group_name fe
                        [[ "$COMPUTE_GROUP_NAME" == group_one ]]
                        cli_output='Use "dorisctl api-resources" for a list of resources.'
                        if get_compute_group_name fe; then
                            echo 'Accepted CLI diagnostics as a group name' >&2
                            exit 1
                        fi
                        [[ "$COMPUTE_GROUP_NAME" == group_one ]]
                    fi
                done
            done

            # A follower can temporarily lose its connection to a restarted
            # leader while forwarding SHOW. This is not a credential failure.
            PROBE_INTERVAL=0
            rm -f "$work/retried"
            mysql() {
                if [[ $1 == -uroot ]]; then
                    echo 'ERROR 1045 (28000): Access denied' >&2
                    return 1
                fi
                if [[ ! -e "$work/retried" ]]; then
                    touch "$work/retried"
                    echo 'ERROR 1105 (HY000): forward to master failed' >&2
                    return 1
                fi
                echo 'fe-0'
            }
            [[ $(show_frontends fe) == fe-0 ]]
        )
    done
done

# Without a master, every FE refuses SHOW. An FE that restarts also breaks or
# refuses connections. Starting nodes must wait for the election, but a
# rejected login or an FE that never gets a master must still end the wait.
for role in fe be; do
    for script in "$runtime/$role/resource/"*entrypoint.sh; do
        (
            load_entrypoint "$script"
            # Time passes with each sleep, so the real limits apply at once.
            sleep() { SECONDS=$((SECONDS + $1)); }
            # Each call takes the next reply. The last one is repeated.
            mysql() {
                local reply
                echo call >> "$work/calls"
                reply=$(sed -n "$(($(wc -l < "$work/calls")))p" "$work/replies")
                [[ -n "$reply" ]] || reply=$(tail -n 1 "$work/replies")
                # An FE that looks for its master does not answer before the timeout.
                [[ "$reply" != hanging ]] || return 124
                echo "$reply"
                [[ "$reply" != ERROR* ]]
            }
            # run <function> <reply>... sets output and calls.
            run() {
                local function=$1
                shift
                : > "$work/calls"
                printf '%s\n' "$@" > "$work/replies"
                output=$("$function" fe 2> "$work/log") || output=failed
                calls=$(($(wc -l < "$work/calls")))
                echo "$function in ${script##*/}: '$output' after $calls calls. First reply: $1"
            }
            no_master='ERROR 1105 (HY000): Node catalog is not ready'
            lost='ERROR 2013 (HY000): Lost connection to MySQL server during query'
            refused='ERROR 2003 (HY000): Cannot connect'
            denied='ERROR 1045 (28000): Access denied'
            run show_frontends "$no_master" "$no_master" hanging hanging "$lost" "$refused" "$no_master" fe-0
            [[ "$output" == fe-0 && "$calls" -eq 8 ]]
            run show_frontends "$no_master"
            [[ "$output" == failed && "$calls" -gt 20 ]]
            grep -q 'failed with MySQL error 1105' "$work/log"
            run show_frontends hanging
            [[ "$output" == failed && "$calls" -gt 20 ]]
            grep -q 'got no answer' "$work/log"
            # Only an unreachable first probe can mean that there is no cluster yet.
            run show_frontends "$refused"
            [[ "$output" == '' && "$calls" -eq 1 ]]
            run show_frontends "$no_master" "$refused"
            [[ "$output" == failed && "$calls" -gt 20 ]]
            # Once without a password and once with the management login.
            run show_frontends "$denied"
            [[ "$output" == failed && "$calls" -eq 2 ]]
            # With a password, the first attempt is always rejected.
            run show_frontends "$denied" hanging "$denied" "$no_master" "$denied" fe-0
            [[ "$output" == fe-0 && "$calls" -eq 6 ]]
            [[ "$role" == be ]] || exit 0
            # A container that restarts right after its ADD may not be listed yet.
            # It waits for the list like after an accepted ADD.
            for add in add_self_as_backend_with_tls add_self_as_backend_with_no_tls; do
                run "$add" 'ERROR 1105 (HY000): Same backend already exists[be-0:9050]'
                [[ "$output" == '' ]]
                run "$add" 'ERROR 1105 (HY000): compute node endpoint has been added, registered be node=be-0'
                [[ "$output" == '' ]]
                run "$add" "$no_master"
                [[ "$output" == failed && "$calls" -eq 1 ]]
            done
        )
    done
done

# Use the real no-metadata startup sequence, with immediate discovery timeouts.
# The leader is unreachable for a fresh cluster and reachable with rejected
# credentials when an existing cluster must not be replaced.
for script in "$runtime/fe/resource/"*entrypoint.sh; do
    (
        export DORIS_ROOT="$work/first"
        mkdir -p "$DORIS_ROOT/fe/bin" "$DORIS_ROOT/fe/conf" "$DORIS_ROOT/auth"
        printf '#!/bin/bash\ntouch "$DORIS_ROOT/started"\n' > "$DORIS_ROOT/fe/bin/start_fe.sh"
        chmod +x "$DORIS_ROOT/fe/bin/start_fe.sh"
        printf root > "$DORIS_ROOT/auth/username"
        printf '%s' 'a b * $ " ?' > "$DORIS_ROOT/auth/password"
        export POD_FQDN=fe-0.local USER=root
        hostname() { echo fe-0; }
        mysql() {
            if [[ $reply == election ]]; then
                printf 'Name\tHost\tRole\tIsMaster\tAlive\n1\tfe-1\tFOLLOWER\tfalse\ttrue\n'
                return 0
            fi
            echo "$reply" >&2
            return 1
        }
        export -f hostname mysql timeout
        export reply='ERROR 2003 (HY000): Cannot connect'
        conf="$DORIS_ROOT/fe/conf/fe.conf"
        # Keep the production entrypoint and config-copy code together.
        cp "$runtime/fe/resource/"fe_*.sh "$DORIS_ROOT/"
        sed -e 's|^AUTH_PATH=.*|AUTH_PATH=$DORIS_ROOT/auth|' \
            -e 's/^PROBE_MASTER_POD[0X]_TIMEOUT=.*/PROBE_MASTER_POD0_TIMEOUT=0; PROBE_MASTER_PODX_TIMEOUT=0/' \
            "$script" > "$DORIS_ROOT/run.sh"
        run_first() {
            rm -f "$DORIS_ROOT/started"
            printf 'enable_fqdn_mode = false\nmeta_dir = %s/meta\n%s\n' "$DORIS_ROOT" "$1" > "$conf"
            bash "$DORIS_ROOT/run.sh" fe > "$work/log" 2>&1
        }
        run_first ''
        [[ -e "$DORIS_ROOT/started" ]]
        if ! grep -Fxq 'initial_root_password = *9D6AE17EDC232353B2C178EBCCF7154C72C36D11' "$conf"; then
            echo "Missing initial root hash in ${script##*/}" >&2
            exit 1
        fi
        [[ $(stat -c %a "$conf") == 600 ]]
        ! grep -Fq -f "$DORIS_ROOT/auth/password" "$conf" "$work/log" || exit 1
        ! grep -q '9D6AE17E' "$work/log" || exit 1
        initial='initial_root_password = *A00C34073A26B40AB4307650BFB9309D6BFA6999'
        run_first "$initial"
        [[ $(grep 'initial_root_password' "$conf") == "$initial" ]]
        printf manager > "$DORIS_ROOT/auth/username"
        run_first ''
        ! grep -q initial_root_password "$conf" || exit 1
        printf root > "$DORIS_ROOT/auth/username"
        : > "$DORIS_ROOT/auth/password"
        run_first ''
        [[ -e "$DORIS_ROOT/started" ]]
        ! grep -q initial_root_password "$conf" || exit 1
        printf wrong > "$DORIS_ROOT/auth/password"
        for reply in 'ERROR 1045 (28000)' 'ERROR 1820 (HY000)' 'ERROR 2026 (HY000)' election; do
            if run_first ''; then
                echo "Unexpected cluster initialization after $reply" >&2
                exit 1
            fi
            [[ ! -e "$DORIS_ROOT/started" ]]
            case "$reply" in
                *1045*|*1820*) grep -q 'management credentials' "$work/log" ;;
                *2026*) grep -q 'TLS settings' "$work/log" ;;
                election) grep -q 'no elected master' "$work/log" ;;
            esac
        done
        mkdir -p "$DORIS_ROOT/meta/image"
        touch "$DORIS_ROOT/meta/image/ROLE"
        run_first ''
        [[ -e "$DORIS_ROOT/started" ]]
        ! grep -q initial_root_password "$conf" || exit 1
        rm -f "$DORIS_ROOT/meta/image/ROLE"
    )
done

# SHOW can lag behind a successful ADD, especially in a compute group.
# A second ADD for the same endpoint is rejected by the meta service.
for script in "$runtime/be/resource/"*entrypoint.sh; do
    (
        load_entrypoint "$script"
        MY_HOSTNAME=be-0.local
        MY_SELF=$MY_HOSTNAME
        DB_ADMIN_USER=root
        PROBE_INTERVAL=0
        : > "$work/probes"
        : > "$work/added"
        show_backends() {
            echo probe >> "$work/probes"
            if [[ $(wc -l < "$work/probes") -ge 3 ]]; then echo "$MY_SELF"; fi
        }
        show_frontends() { printf 'Name\tHost\tRole\tIsMaster\tAlive\n1\tfe-0\tFOLLOWER\ttrue\ttrue\n'; }
        create_account() { :; }
        add_self_as_backend() {
            if [[ -s "$work/added" ]]; then echo 'Duplicate ADD BACKEND' >&2; return 1; fi
            echo added >> "$work/added"
        }
        check_and_register fe || exit 1
        [[ -s "$work/added" && $(wc -l < "$work/probes") -eq 3 ]]
        : > "$work/added"
        PROBE_TIMEOUT=0
        show_backends() { :; }
        if check_and_register fe; then
            echo 'An unconfirmed ADD should time out' >&2
            exit 1
        fi
        [[ -s "$work/added" ]]
    )
done
