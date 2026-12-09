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

set -euo pipefail

runtime=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export DORIS_ROOT="$work/runtime" PATH="$work:$PATH"
mkdir -p "$DORIS_ROOT"
cat > "$work/mysql" <<'CLIENT'
#!/bin/bash
set -eu
case " $* " in
    *' -uroot '*)
        echo 'ERROR 1045 (28000): Access denied' >&2
        exit 1
        ;;
esac
[[ "$MYSQL_PWD" == "$EXPECTED_PASSWORD" && "$*" != *"$MYSQL_PWD"* ]]
[[ "$#" -eq 10 && "$7" == '-uadmin user' && "${10}" == 'show frontends;' ]]
echo "$0"
CLIENT
chmod +x "$work/mysql"
export EXPECTED_PASSWORD=$'space\t$?#*\x27\\'
DB_ADMIN_USER='admin user'
DB_ADMIN_PASSWD=$EXPECTED_PASSWORD
QUERY_PORT=9030
log_stderr() { :; }

entrypoint="$runtime/fe/resource/fe_entrypoint.sh"
source <(sed -n '/^function show_frontends_with_no_tls()/,/^}/p' "$entrypoint")
image_root="$work/image"
mkdir -p "$image_root"

check_dispatch() {
    local expected=$1
    # Point the fixed install directory at the fixture so this test also works
    # on a developer machine that already has a real /opt/apache-doris.
    source <(sed -n '/^sql_client=/,/sql_client=mysql$/p' "$entrypoint" |
        sed "s|/opt/apache-doris|$image_root|g")
    test "$(show_frontends_with_no_tls fe)" = "$expected"
}

check_dispatch "$work/mysql"
cp "$work/mysql" "$image_root/doris-sql"
check_dispatch "$image_root/doris-sql"
cp "$work/mysql" "$DORIS_ROOT/doris-sql"
check_dispatch "$DORIS_ROOT/doris-sql"

# Both clients receive one statement per invocation. Keep the password out of argv.
source <(sed -n '/^account_literal()/,/^}/p; /^create_and_grant_admin()/,/^}/p' "$entrypoint")
sql_client=record
record() {
    [[ "$*" != *"$DB_ADMIN_PASSWD"* ]]
    if [[ "$*" == *' -e '* ]]; then
        printf '%s\n' "${!#}"
    else
        cat
    fi
}
DB_ADMIN_PASSWD="a'b"
test "$(create_and_grant_admin -uroot)" = "CREATE USER 'admin user' IDENTIFIED BY \"a'b\";
GRANT NODE_PRIV ON *.*.* TO 'admin user';"
DB_ADMIN_PASSWD=$'ends-in-backslash\\'
if create_and_grant_admin -uroot; then
    echo 'Expected unrepresentable credentials to fail before sending SQL' >&2
    exit 1
fi
echo 'SQL client dispatch, fallback and account setup passed'
