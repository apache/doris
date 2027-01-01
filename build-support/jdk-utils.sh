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

# Return the Java specification major for a java launcher.
doris_java_major() {
    local version
    version=$("$1" -XshowSettings:properties -version 2>&1 |
        awk -F'= ' '/java.specification.version =/ {print $2}')
    version=${version%$'\r'}
    version=${version#1.}
    [[ "${version}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${version}"
}

doris_find_jdk() {
    local major=$1 candidate configured="JDK_$1"
    local -a candidates=("${!configured:-}" "${JAVA_HOME:-}")
    if [[ -x /usr/libexec/java_home ]]; then
        candidates+=("$(/usr/libexec/java_home -v "${major}" 2>/dev/null || true)")
    fi
    candidates+=(/usr/lib/jvm/*)
    for candidate in "${candidates[@]}"; do
        if [[ -n "${candidate}" && -x "${candidate}/bin/javac" ]] &&
            [[ "$(doris_java_major "${candidate}/bin/java")" == "${major}" ]]; then
            printf '%s\n' "${candidate}"
            return 0
        fi
    done
    return 1
}

# The FE is compiled with the package's minimum JDK. Takes the path of doris-fe.jar and reads a class
# that this jar has in every release: the entry point DorisFE has moved to doris-fe-server.jar.
doris_packaged_fe_java_major() {
    local class_bytes high low
    class_bytes=$(unzip -p "$1" org/apache/doris/catalog/Env.class |
        od -An -tu1 -v | awk 'NR == 1 {print $7, $8}') || return 1
    read -r high low <<<"${class_bytes}"
    [[ -n "${high}" && -n "${low}" ]] || return 1
    printf '%s\n' "$((high * 256 + low - 44))"
}
