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

for role in fe be; do
    for script in "$runtime/$role/resource/"*entrypoint.sh; do
        (
            export DORIS_ROOT="$work"
            USER=root
            PASSWD='test words * ? " $ with spaces'
            # shellcheck disable=SC1090
            source <(sed '/^fe_addrs=/,$d' "$script")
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
        )
    done
done
