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

# should have UBSAN_IGNORELIST in it to enable ccache
if [[ -f "$ROOT_WORKSPACE_PATH/custom_env.sh" ]]; then
    cp "$ROOT_WORKSPACE_PATH/custom_env.sh" custom_env.sh
    echo "Copied custom_env.sh"
fi

# Share unpacked third-party sources (read-only during builds) across worktrees. Host tools are not
# shared: thirdparty/build_host is also the CMake build directory, which each checkout reconfigures.
if [[ -d "$ROOT_WORKSPACE_PATH/thirdparty/src" && ! -e thirdparty/src ]]; then
    ln -s "$ROOT_WORKSPACE_PATH/thirdparty/src" thirdparty/src
    echo "Linked thirdparty/src -> $ROOT_WORKSPACE_PATH/thirdparty/src"
fi

touch .worktree_initialized

exit 0
