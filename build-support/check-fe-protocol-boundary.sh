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
# Arch gate: no new references from fe-core to the client protocols.
#
# The two protocols that clients speak to the FE, MySQL and Arrow Flight SQL, are to move out of
# fe-core into two Maven modules, which will depend on fe-core and not on each other. A reference
# from the rest of fe-core back to a protocol is then a cycle, which Maven cannot build. Until the
# move all of this code sits in fe-core, where such a reference compiles, so this gate fails the
# build on it.
#
# Protocol code:
#   MySQL             org.apache.doris.mysql, without its subpackages privilege and authenticate;
#                     org.apache.doris.qe.MysqlConnectProcessor; the XNIO library (org.xnio)
#   Arrow Flight SQL  org.apache.doris.arrowflight; org.apache.doris.arrow
# Nothing else in fe-core may reference protocol code, and neither protocol may reference the other.
# KNOWN below lists the references that are still there.
#
# The gate looks for names in the source text, without comments and literals: imports, qualified
# names, and the bare name MysqlConnectProcessor, which its own package uses without an import. A
# chained call such as context.getMysqlChannel().close() names no protocol class, so the gate does
# not see it.
#
# Self-test: build-support/tests/test-fe-protocol-boundary.sh.
#
# Usage:
#   build-support/check-fe-protocol-boundary.sh                # default root fe/fe-core
#   build-support/check-fe-protocol-boundary.sh <fe-core-dir>  # supplied root
#
# Exit code:
#   0 — the references are exactly the known ones
#   1 — a reference is not in KNOWN, or one in KNOWN is gone
#   2 — protocol code is not where this script expects it

set -euo pipefail
export LC_ALL=C

# The known references: a file below org/apache/doris, and the top-level protocol class it names.
# The list is meant to get shorter. When a change removes a reference, delete its line in the same
# change; when a change adds a line, give the reason in the PR.
KNOWN='
analysis/PassVar.java org.apache.doris.mysql.MysqlPassword
analysis/Queriable.java org.apache.doris.mysql.FieldInfo
arrowflight/DorisFlightSqlProducer.java org.apache.doris.mysql.MysqlCommand
arrowflight/FlightSqlConnectProcessor.java org.apache.doris.mysql.MysqlCommand
arrowflight/FlightSqlQuerySchema.java org.apache.doris.mysql.MysqlCommand
arrowflight/protocol/FlightResultSender.java org.apache.doris.mysql.FieldInfo
catalog/Env.java org.apache.doris.arrowflight.DorisFlightSqlService
load/loadv2/MysqlLoadManager.java org.apache.doris.mysql.MysqlSerializer
mysql/authenticate/AuthenticatorManager.java org.apache.doris.mysql.MysqlAuthPacket
mysql/authenticate/AuthenticatorManager.java org.apache.doris.mysql.MysqlChannel
mysql/authenticate/AuthenticatorManager.java org.apache.doris.mysql.MysqlHandshakePacket
mysql/authenticate/AuthenticatorManager.java org.apache.doris.mysql.MysqlProto
mysql/authenticate/AuthenticatorManager.java org.apache.doris.mysql.MysqlSerializer
mysql/authenticate/MysqlAuthPacketCredentialExtractor.java org.apache.doris.mysql.MysqlAuthPacket
mysql/authenticate/MysqlAuthPacketCredentialExtractor.java org.apache.doris.mysql.MysqlChannel
mysql/authenticate/MysqlAuthPacketCredentialExtractor.java org.apache.doris.mysql.MysqlProto
mysql/authenticate/password/AuthPacketAwarePasswordResolver.java org.apache.doris.mysql.MysqlAuthPacket
mysql/authenticate/password/AuthPacketAwarePasswordResolver.java org.apache.doris.mysql.MysqlChannel
mysql/authenticate/password/AuthPacketAwarePasswordResolver.java org.apache.doris.mysql.MysqlHandshakePacket
mysql/authenticate/password/AuthPacketAwarePasswordResolver.java org.apache.doris.mysql.MysqlSerializer
mysql/authenticate/password/ClearPasswordResolver.java org.apache.doris.mysql.MysqlAuthPacket
mysql/authenticate/password/ClearPasswordResolver.java org.apache.doris.mysql.MysqlAuthSwitchPacket
mysql/authenticate/password/ClearPasswordResolver.java org.apache.doris.mysql.MysqlChannel
mysql/authenticate/password/ClearPasswordResolver.java org.apache.doris.mysql.MysqlClearTextPacket
mysql/authenticate/password/ClearPasswordResolver.java org.apache.doris.mysql.MysqlHandshakePacket
mysql/authenticate/password/ClearPasswordResolver.java org.apache.doris.mysql.MysqlProto
mysql/authenticate/password/ClearPasswordResolver.java org.apache.doris.mysql.MysqlSerializer
mysql/authenticate/password/NativePasswordResolver.java org.apache.doris.mysql.CachingSha2PasswordExchange
mysql/authenticate/password/NativePasswordResolver.java org.apache.doris.mysql.MysqlAuthPacket
mysql/authenticate/password/NativePasswordResolver.java org.apache.doris.mysql.MysqlChannel
mysql/authenticate/password/NativePasswordResolver.java org.apache.doris.mysql.MysqlHandshakePacket
mysql/authenticate/password/NativePasswordResolver.java org.apache.doris.mysql.MysqlPassword
mysql/authenticate/password/NativePasswordResolver.java org.apache.doris.mysql.MysqlProto
mysql/authenticate/password/NativePasswordResolver.java org.apache.doris.mysql.MysqlSerializer
mysql/authenticate/password/PasswordResolver.java org.apache.doris.mysql.MysqlAuthPacket
mysql/authenticate/password/PasswordResolver.java org.apache.doris.mysql.MysqlChannel
mysql/authenticate/password/PasswordResolver.java org.apache.doris.mysql.MysqlHandshakePacket
mysql/authenticate/password/PasswordResolver.java org.apache.doris.mysql.MysqlSerializer
mysql/privilege/Auth.java org.apache.doris.mysql.MysqlPassword
mysql/privilege/UserManager.java org.apache.doris.mysql.MysqlPassword
nereids/NereidsPlanner.java org.apache.doris.mysql.FieldInfo
nereids/SqlCacheContext.java org.apache.doris.mysql.FieldInfo
nereids/StatementContext.java org.apache.doris.mysql.MysqlCommand
nereids/glue/LogicalPlanAdapter.java org.apache.doris.mysql.FieldInfo
nereids/rules/analysis/ExpressionAnalyzer.java org.apache.doris.mysql.MysqlCommand
nereids/rules/rewrite/InferPredicates.java org.apache.doris.mysql.MysqlCommand
nereids/trees/expressions/literal/Literal.java org.apache.doris.mysql.MysqlProto
nereids/trees/plans/commands/PrepareCommand.java org.apache.doris.mysql.MysqlCommand
nereids/trees/plans/logical/LogicalSqlCache.java org.apache.doris.mysql.FieldInfo
nereids/trees/plans/physical/PhysicalSqlCache.java org.apache.doris.mysql.FieldInfo
qe/AuditLogHelper.java org.apache.doris.mysql.MysqlCommand
qe/BootstrapPasswordGuard.java org.apache.doris.mysql.MysqlCommand
qe/ConnectContext.java org.apache.doris.arrowflight.protocol.FlightProtocolAdapter
qe/ConnectContext.java org.apache.doris.arrowflight.results.FlightSqlChannel
qe/ConnectContext.java org.apache.doris.arrowflight.results.FlightSqlEndpointsLocation
qe/ConnectContext.java org.apache.doris.mysql.DummyMysqlChannel
qe/ConnectContext.java org.apache.doris.mysql.MysqlCapability
qe/ConnectContext.java org.apache.doris.mysql.MysqlChannel
qe/ConnectContext.java org.apache.doris.mysql.MysqlCommand
qe/ConnectContext.java org.apache.doris.mysql.MysqlHandshakePacket
qe/ConnectContext.java org.apache.doris.mysql.MysqlSslContext
qe/ConnectContext.java org.apache.doris.mysql.ProxyMysqlChannel
qe/ConnectContext.java org.apache.doris.mysql.protocol.MysqlProtocolAdapter
qe/ConnectContext.java org.xnio.StreamConnection
qe/ConnectProcessor.java org.apache.doris.mysql.MysqlCommand
qe/ConnectProcessor.java org.apache.doris.mysql.MysqlServerStatusFlag
qe/ConnectProcessor.java org.apache.doris.mysql.protocol.MysqlProtocolAdapter
qe/Coordinator.java org.apache.doris.arrowflight.results.FlightSqlEndpointsLocation
qe/CoordinatorContext.java org.apache.doris.mysql.MysqlCommand
qe/FEOpExecutor.java org.apache.doris.mysql.MysqlProto
qe/FEOpExecutor.java org.apache.doris.mysql.MysqlResultSetEndPacket
qe/FEOpExecutor.java org.apache.doris.mysql.MysqlSerializer
qe/FEOpExecutor.java org.apache.doris.mysql.protocol.MysqlProtocolAdapter
qe/PointQueryExecutor.java org.apache.doris.mysql.MysqlCommand
qe/QueryState.java org.apache.doris.mysql.MysqlEofPacket
qe/QueryState.java org.apache.doris.mysql.MysqlErrPacket
qe/QueryState.java org.apache.doris.mysql.MysqlOkPacket
qe/QueryState.java org.apache.doris.mysql.MysqlPacket
qe/StmtExecutor.java org.apache.doris.arrowflight.FlightSqlQueryCancellation
qe/StmtExecutor.java org.apache.doris.mysql.FieldInfo
qe/StmtExecutor.java org.apache.doris.mysql.MysqlCommand
qe/StmtExecutor.java org.apache.doris.mysql.protocol.MysqlProtocolAdapter
qe/protocol/ResultSender.java org.apache.doris.mysql.FieldInfo
service/FrontendServiceImpl.java org.apache.doris.arrowflight.FlightSqlQueryCancellation
service/FrontendServiceImpl.java org.apache.doris.qe.MysqlConnectProcessor
tls/server/OssFeServerStarterProvider.java org.apache.doris.arrowflight.DorisFlightSqlService
tls/server/OssFeServerStarterProvider.java org.apache.doris.mysql.MysqlServer
'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC="${1:-${SCRIPT_DIR}/../fe/fe-core}/src/main/java/org/apache/doris"

# Once protocol code has moved away, the rules for it would pass without checking anything.
for owned in mysql/MysqlServer.java qe/MysqlConnectProcessor.java \
        arrowflight/DorisFlightSqlService.java arrow/DorisArrowTypeMapping.java; do
    if [[ ! -f "${SRC}/${owned}" ]]; then
        echo "check-fe-protocol-boundary: not found: ${SRC}/${owned}" >&2
        echo "If this protocol code was moved or renamed, update the rules and this list of files in" >&2
        echo "build-support/check-fe-protocol-boundary.sh." >&2
        exit 2
    fi
done
cd "${SRC}"

# What a name of protocol code contains. The function protocol below decides.
NAMES='org[.]apache[.]doris[.](mysql|arrowflight|arrow)[.]|org[.]xnio[.]|MysqlConnectProcessor'
FILES=$(grep -rlE --include='*.java' "${NAMES}" . | sed 's#^\./##' | sort)

# Reads KNOWN, then the files. Prints "new <file>:<line> <class>" and "gone <file> <class>".
# shellcheck disable=SC2016,SC2086
REPORT=$(printf '%s\n' "${KNOWN}" | awk -v names="${NAMES}" '
    # The protocol that a class belongs to, or "" for any other code.
    function protocol(class) {
        if (class ~ /^org\.apache\.doris\.mysql\.(privilege|authenticate)(\.|$)/) return ""
        if (class ~ /^org\.(apache\.doris\.mysql|xnio)\./) return "MySQL"
        if (class == "org.apache.doris.qe.MysqlConnectProcessor") return "MySQL"
        if (class ~ /^org\.apache\.doris\.(arrowflight|arrow)\./) return "Arrow Flight SQL"
        return ""
    }

    # The top-level class in a dotted name, which can go on to a nested class or a member.
    function top_level(name,    parts, count, i, class) {
        if (name ~ /(^|\.)MysqlConnectProcessor(\.|$)/) return "org.apache.doris.qe.MysqlConnectProcessor"
        count = split(name, parts, ".")
        class = parts[1]
        for (i = 2; i <= count; i++) {
            class = class "." parts[i]
            if (parts[i] ~ /^[A-Z*]/) break
        }
        return class
    }

    # The line without comments and literals. One that stays open goes on in the next line: closer
    # is the token that ends it.
    function code(line,    kept, token) {
        kept = ""
        while (1) {
            if (closer == "") {
                if (!match(line, "\"\"\"|\"|\047|//|/[*]")) return kept line
                token = substr(line, RSTART, RLENGTH)
                kept = kept substr(line, 1, RSTART - 1) " "
                line = substr(line, RSTART + RLENGTH)
                if (token == "//") return kept
                closer = token == "/*" ? "*/" : token
            } else {
                # In a literal, a backslash and the character after it never end the literal.
                if (!match(line, closer == "*/" ? "[*]/" : "\\\\.|\"\"\"|\"|\047")) return kept
                token = substr(line, RSTART, RLENGTH)
                line = substr(line, RSTART + RLENGTH)
                if (token == closer) closer = ""
            }
        }
    }

    NR == FNR {
        if (NF) known[$1 " " $2] = 1
        next
    }
    FNR == 1 {
        closer = ""
        own = "org/apache/doris/" FILENAME
        sub(/\.java$/, "", own)
        gsub("/", ".", own)
        own = protocol(own)
    }
    {
        text = code($0)
        while (match(text, "[A-Za-z0-9_$.]*(" names ")[A-Za-z0-9_$.*]*")) {
            class = top_level(substr(text, RSTART, RLENGTH))
            text = substr(text, RSTART + RLENGTH)
            if (protocol(class) == "" || protocol(class) == own) continue
            pair = FILENAME " " class
            if (!(pair in known) && !(pair in seen)) print "new " FILENAME ":" FNR " " class
            seen[pair] = 1
        }
    }
    END {
        for (pair in known) if (!(pair in seen)) print "gone " pair
    }
' - ${FILES} | sort)

NEW=$(sed -n 's/^new /  /p' <<< "${REPORT}")
GONE=$(sed -n 's/^gone /  /p' <<< "${REPORT}")

if [[ -n "${NEW}" ]]; then
    echo "NEW references to client protocol code in ${PWD}:" >&2
    echo "${NEW}" >&2
    echo "" >&2
    echo "The MySQL and Arrow Flight SQL code is to move into two modules that depend on fe-core and not on" >&2
    echo "each other. A reference from fe-core back to one of them is then a cycle, which Maven cannot build." >&2
    echo "To fix it, move the code into the protocol's package, call it through an interface that fe-core" >&2
    echo "owns, such as org.apache.doris.qe.protocol.ProtocolAdapter, or move a type that both sides need" >&2
    echo "out of the protocol's package. If the reference has to stay for now, add a line with the file and" >&2
    echo "the class to KNOWN in build-support/check-fe-protocol-boundary.sh and give the reason in the PR." >&2
fi
if [[ -n "${GONE}" ]]; then
    [[ -z "${NEW}" ]] || echo "" >&2
    echo "References to client protocol code that are GONE from ${PWD}:" >&2
    echo "${GONE}" >&2
    echo "" >&2
    echo "KNOWN in build-support/check-fe-protocol-boundary.sh still lists them, so they could come back" >&2
    echo "unnoticed. Delete these lines there, or correct them if the file or the class was renamed." >&2
fi
if [[ -n "${NEW}${GONE}" ]]; then
    exit 1
fi
