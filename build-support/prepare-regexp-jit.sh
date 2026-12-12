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

# Source inputs for the BE build scripts on hosts with regexp JIT support.
unset DORIS_RE2_AST_SOURCE regexp_jit_llvm_archive
if [[ "$(uname -s):$(uname -m)" == Linux:x86_64 || "$(uname -s):$(uname -m)" == Linux:aarch64 ]]; then
    # Keep the archive fallback at the same revision as the LLVM gitlink.
    regexp_jit_llvm_archive="https://github.com/llvm/llvm-project/archive/fef02d48c08db859ef83f84232ed78bd9d1c323a.tar.gz"

    # Use the RE2 headers matching the version that thirdparty builds. The
    # installed RE2 headers only forward-declare the AST returned by Regexp().
    DORIS_RE2_AST_SOURCE="$(
        export TP_DIR="$DORIS_HOME/thirdparty"
        . "$TP_DIR/vars.sh" >&2
        if [[ ! -f "$TP_SOURCE_DIR/$RE2_SOURCE/re2/regexp.h" ]]; then
            bash "$TP_DIR/download-thirdparty.sh" re2 >&2
        fi
        printf '%s\n' "$TP_SOURCE_DIR/$RE2_SOURCE"
    )"
    # The AST layout is private to RE2. Check that the selected installed
    # package and the source headers carry the same patched public header.
    if ! cmp -s "$DORIS_RE2_AST_SOURCE/re2/re2.h" "$DORIS_THIRDPARTY/installed/include/re2/re2.h"; then
        echo "The installed RE2 headers do not match the sources required by regexp JIT." >&2
        exit 1
    fi
fi
