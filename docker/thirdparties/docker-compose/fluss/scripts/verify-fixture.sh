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

set -euo pipefail

dir=$(cd "$(dirname "$0")/.." && pwd)
ROOT=$(cd "$dir/../.." && pwd)
HOST_OS=$(uname -s)
. "$ROOT/custom_settings.env"
. "$dir/fluss-network.sh"

# An offline check runs before the tablet server consumes its clean marker.
if [[ ${3:-} != --offline ]]; then
    FLUSS_HOST_IP=$(resolve_fluss_host_ip)
    export FLUSS_HOST_IP
    set -a
    . "$dir/fluss.env"
    set +a
fi
exec python3 -B "$dir/scripts/verify_fixture.py" "$@"
