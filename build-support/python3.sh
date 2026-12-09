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

# Build helpers need Python >= 3.6. PYTHON can still name Python 2 in env.sh.
# AlmaLinux 8 provides platform-python even when python3 is absent from PATH.
# Resolve explicit relative paths before callers change directories. Do not
# resolve the executable's symlink: virtualenvs depend on that invocation path.
if [[ "${DORIS_BUILD_PYTHON3:-}" == */* && "${DORIS_BUILD_PYTHON3}" != /* ]]; then
    export DORIS_BUILD_PYTHON3="${PWD}/${DORIS_BUILD_PYTHON3}"
fi

doris_python3() {
    local candidate
    local -a candidates=(python3 python /usr/libexec/platform-python)
    if [[ -n "${DORIS_BUILD_PYTHON3:-}" ]]; then
        candidates=("${DORIS_BUILD_PYTHON3}")
    fi
    for candidate in "${candidates[@]}"; do
        if "${candidate}" -c 'import sys; sys.exit(sys.version_info < (3, 6))' >/dev/null 2>&1; then
            "${candidate}" "$@"
            return $?
        fi
    done
    echo "No Python >= 3.6 found. Install Python 3 or set DORIS_BUILD_PYTHON3 to its executable." >&2
    return 1
}

# CMake commands use the same interpreter selection as sourced shell helpers.
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    doris_python3 "$@"
fi
