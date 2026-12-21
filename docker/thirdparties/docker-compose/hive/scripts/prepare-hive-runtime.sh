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
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$here/fixture-lib.sh"

if [[ "${1:-hive3}" == hive3 ]]; then
    # Hive 3.1.2 initializes the Tez session manager even when using MapReduce.
    # TezSessionState loads both TezConfiguration and TezTaskCommunicatorImpl.
    hive_download_verified "$here/../cache/tez/tez-api-0.9.1.jar" \
        00aa5f77caf23ce41c32c1e4fd5d0a1395db94c8d534be66d63e9c1aa6a17875 \
        "${MAVEN_REPOSITORY_URL:-https://repo1.maven.org/maven2}/org/apache/tez/tez-api/0.9.1/tez-api-0.9.1.jar"
    hive_download_verified "$here/../cache/tez/tez-dag-0.9.1.jar" \
        d5202102864e650cba42b6d594df336cd7c7be7999b083995a86b3cc16fba9d8 \
        "${MAVEN_REPOSITORY_URL:-https://repo1.maven.org/maven2}/org/apache/tez/tez-dag/0.9.1/tez-dag-0.9.1.jar"
fi
