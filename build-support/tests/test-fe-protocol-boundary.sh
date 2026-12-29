#!/bin/bash
#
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
# Self-test for build-support/check-fe-protocol-boundary.sh.
#
# The gate passes on the real tree, so only a fixture can prove that it catches what it must. The
# fixture starts clean: it has the protocol code and one import for each line of the gate's table
# KNOWN. Then each case below changes it, and changing it back makes it clean again.
#   - new references: a line that the gate must report ends in "// RED <class>"; it must report
#     all of these lines and no other
#   - a known reference that is gone, although a comment still names it
#   - protocol code that is no longer where the gate expects it
#
# Usage:  bash build-support/tests/test-fe-protocol-boundary.sh   # exit 0 = pass, 1 = fail

set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GATE="${SCRIPT_DIR}/../check-fe-protocol-boundary.sh"

FX="$(mktemp -d)"
trap 'rm -rf "${FX}"' EXIT
SRC="${FX}/src/main/java/org/apache/doris"

FAILED=0

# check <case> <exit code> <text of the message> <reported lines>
check() {
    local out code reported
    out="$("${GATE}" "${FX}" 2>&1)" && code=0 || code=$?
    reported="$(grep '^  ' <<< "${out}")"
    if [[ "${code}" != "$2" || "${out}" != *"$3"* || "${reported}" != "$4" ]]; then
        echo "FAIL: $1: expected exit $2, a message with \"$3\" and these lines:"
        echo "$4"
        echo "---- exit ${code}, output:"
        echo "${out}"
        FAILED=1
    fi
}

# ---- the clean fixture ----
KNOWN="$(sed -n "/^KNOWN='\$/,/^'\$/p" "${GATE}" | grep '\.java ')"
while read -r file class; do
    mkdir -p "${SRC}/$(dirname "${file}")"
    echo "import ${class};" >> "${SRC}/${file}"
done << EOF
${KNOWN}
mysql/MysqlServer.java org.apache.doris.mysql.MysqlChannel
qe/MysqlConnectProcessor.java org.apache.doris.mysql.MysqlChannel
arrowflight/DorisFlightSqlService.java org.apache.doris.arrow.DorisArrowTypeMapping
arrow/DorisArrowTypeMapping.java java.util.List
EOF
check "clean fixture" 0 "" ""

# ---- new references ----
cat > "${SRC}/qe/Seeded.java" << 'EOF'
package org.apache.doris.qe;

import org.apache.doris.arrow.DorisArrowTypeMapping; // RED org.apache.doris.arrow.DorisArrowTypeMapping
import org.apache.doris.arrowflight.DorisFlightSqlService; // RED org.apache.doris.arrowflight.DorisFlightSqlService
import org.apache.doris.mysql.authenticate.Authenticator;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.protocol.*; // RED org.apache.doris.mysql.protocol.*
import org.xnio.StreamConnection; // RED org.xnio.StreamConnection

import static org.apache.doris.mysql.MysqlCapability.DEFAULT_CAPABILITY; // RED org.apache.doris.mysql.MysqlCapability
import static org.apache.doris.mysql.privilege.Auth.PrivLevel.GLOBAL;

/**
 * Like {@link org.apache.doris.mysql.MysqlServer} and MysqlConnectProcessor.
 */
public class Seeded {
    // org.apache.doris.mysql.MysqlServer, isn't it?
    MysqlConnectProcessorFactory factory;
    MysqlConnectProcessor processor; // RED org.apache.doris.qe.MysqlConnectProcessor
    org.apache.doris.mysql.MysqlSslContext.Builder ssl; // RED org.apache.doris.mysql.MysqlSslContext
    String text = "\"org.apache.doris.mysql.MysqlServer // \\";
    String block = """
            "org.apache.doris.mysql.MysqlServer" and \"""
            MysqlConnectProcessor""";
    char quote = '"', escaped = '\''; /* org.apache.doris.mysql.MysqlServer "
            org.xnio.XnioWorker // */ org.apache.doris.mysql.MysqlProto proto; // RED org.apache.doris.mysql.MysqlProto
}
EOF
# The packages below org.apache.doris.mysql that are not protocol code.
echo 'import org.apache.doris.mysql.MysqlAuthPacket; // RED org.apache.doris.mysql.MysqlAuthPacket' \
    | tee "${SRC}/mysql/privilege/Seeded.java" > "${SRC}/mysql/authenticate/Seeded.java"
# From one protocol to the other.
echo 'import org.apache.doris.mysql.MysqlChannel; // RED org.apache.doris.mysql.MysqlChannel' \
    > "${SRC}/arrowflight/Seeded.java"
echo 'import org.apache.doris.arrowflight.FlightSeeded; // RED org.apache.doris.arrowflight.FlightSeeded' \
    > "${SRC}/mysql/Seeded.java"
# KNOWN lists pairs, so a file in it cannot take on another class.
read -r FILE CLASS <<< "${KNOWN}"
cp "${SRC}/${FILE}" "${FX}/known"
echo 'import org.apache.doris.mysql.MysqlSeeded; // RED org.apache.doris.mysql.MysqlSeeded' >> "${SRC}/${FILE}"

EXPECTED="$(cd "${SRC}" && grep -rn '// RED ' . | sed -E 's#^\./([^:]+:[0-9]+):.*// RED (.*)$#  \1 \2#' | LC_ALL=C sort)"
check "new references" 1 "add a line with the file and" "${EXPECTED}"

find "${SRC}" -name Seeded.java -exec rm {} +
cp "${FX}/known" "${SRC}/${FILE}"
check "new references removed" 0 "" ""

# ---- a known reference that is gone ----
sed "s#^import ${CLASS};#// ${CLASS}#" "${FX}/known" > "${SRC}/${FILE}"
check "known reference gone" 1 "Delete these lines there" "  ${FILE} ${CLASS}"
cp "${FX}/known" "${SRC}/${FILE}"
check "known reference restored" 0 "" ""

# ---- protocol code that has moved ----
for owned in mysql/MysqlServer.java qe/MysqlConnectProcessor.java \
        arrowflight/DorisFlightSqlService.java arrow/DorisArrowTypeMapping.java; do
    mv "${SRC}/${owned}" "${FX}/moved"
    check "${owned} moved" 2 "not found: ${SRC}/${owned}" ""
    mv "${FX}/moved" "${SRC}/${owned}"
done
check "protocol code restored" 0 "" ""

if [[ "${FAILED}" -eq 0 ]]; then
    echo "PASS: the gate reports each new and each gone reference, and stays silent on comments, literals and the code that is not protocol code."
    exit 0
fi
exit 1
