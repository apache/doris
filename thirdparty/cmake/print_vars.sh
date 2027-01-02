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

# Print the package layout variables of vars.sh as NAME=VALUE lines, so that
# CMake reads the same source directory names download-thirdparty.sh unpacks
# (vars.sh has per-platform branches, e.g. vectorscan on aarch64, which only
# bash can evaluate). Usage: print_vars.sh <thirdparty dir>
set -eo pipefail
TP_DIR="$1"
export TP_DIR
# shellcheck source=/dev/null
. "${TP_DIR}/vars.sh" >/dev/null
for v in $(compgen -v | grep -E '_(SOURCE|FILE|NAME)$'); do
    printf '%s=%s\n' "${v}" "${!v}"
done
