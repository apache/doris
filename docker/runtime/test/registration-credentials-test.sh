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

# Exercise the Kubernetes scripts without starting a cluster. Each command
# first tries root. The mock records only whether the retry got intact values.
set -eo pipefail
runtime=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
calls=$(mktemp)
trap 'rm -f "$calls"' EXIT
unset MYSQL_PWD

timeout() {
    shift
    "$@"
}

mysql() {
    local arg user
    for arg in "$@"; do
        case "$arg" in
            -uroot)
                [[ -z "${MYSQL_PWD+x}" ]] || echo leaked >> "$calls"
                echo 'ERROR 1045 (28000): Access denied'
                return 0 ;;
            -u*) user=${arg#-u} ;;
            -p*|--password*) echo exposed >> "$calls" ;;
        esac
    done
    if [[ "$user" == "$USER" && "$MYSQL_PWD" == "$PASSWD" ]]; then
        echo intact >> "$calls"
    fi
}

for role in fe be; do
    for script in "$runtime/$role/resource/"*entrypoint.sh; do
        (
            USER='node manager'
            PASSWD='test words * ? [a] $ with spaces'
            source <(sed '/^fe_addrs=/,$d' "$script")
            FE_MASTER=fe
            svc=fe
            for ENABLE_TLS in true false; do
                : > "$calls"
                expected=$'intact\nintact\nintact'
                show_frontends fe
                if [[ "$role" == fe ]]; then
                    add_self_follower
                    add_self_observer
                else
                    show_backends fe
                    if [[ "$ENABLE_TLS" == true ]]; then
                        add_self_as_backend_with_tls fe
                    else
                        add_self_as_backend_with_no_tls fe
                    fi
                fi
                if [[ $(cat "$calls") != "$expected" ]]; then
                    echo "Credential retry failed in ${script##*/} (TLS=$ENABLE_TLS)" >&2
                    exit 1
                fi
            done
        )
    done
done
