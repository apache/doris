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
# Exercise the real option parser, scheduler and build functions without compiling Doris.
set -euo pipefail
root="$(cd "$(dirname "$0")/../.." && pwd)"
fixture="$(mktemp -d)"
trap 'rm -rf "$fixture"' EXIT
cd "$fixture"

# Replace only the final assembly with a barrier assertion. The workers must
# never reach it after a failure or before all requested outputs are ready.
sed '/^# Clean and prepare output dir/,$d' "$root/build.sh" >build.sh
cat >>build.sh <<'EOF'
test -f "$DORIS_HOME/native.done"
test -f "$DORIS_HOME/frontend.done"
touch "$DORIS_HOME/assembled"
EOF
mkdir -p ui fe be cloud gensrc/script thirdparty/installed/{lib/hadoop_hdfs_3_4/native,include/{avro,paimon_rust},lib64,share/mecab-ipadic-2.7.0-20250920}
for file in lib/hadoop_hdfs_3_4/native/libhdfs.a lib64/{liblance_c,libpaimon_c}.a \
    include/paimon_rust/paimon.h lib/libavrocpp_s.a include/avro/Generic.hh; do
    echo ok >"thirdparty/installed/$file"
done
for module in datasketches-cpp apache-orc clucene openblas faiss h3; do
    mkdir -p "contrib/$module"
done
cat >env.sh <<'EOF'
TARGET_SYSTEM=Linux
CMAKE_CMD=cmake
BUILD_SYSTEM=ninja
MVN_CMD=mvn
nproc() { echo 16; }
git() { echo pinned; }
await_file() {
    local i
    for ((i=0; i<300; i++)); do
        if [[ -e "$DORIS_HOME/$1" ]]; then return; fi
        sleep .02
    done
    echo "Timeout waiting for $1" >&2
    exit 70
}
npm() {
    if [[ "$1" == run ]]; then
        if [[ "$CASE" == ui-failure ]]; then return 31; fi
        if [[ "$CASE" == serial ]]; then test -e "$DORIS_HOME/native.done"; fi
        mkdir -p dist
        echo ui >dist/index.html
    fi
}
mvn() {
    if [[ "$1" == clean ]]; then return; fi
    test -s fe-core/src/main/resources/static/index.html
    bash "$DORIS_HOME/gensrc/script/gen_build_version.sh"
    test "$1" = package
    echo "$*" >>"$DORIS_HOME/maven.calls"
    if [[ "$CASE" != serial ]]; then
        echo "$BASHPID" >"$DORIS_HOME/frontend.started"
        await_file native.started
        if [[ "$CASE" == fe-failure ]]; then return 32; fi
        if [[ "$CASE" == be-failure ]]; then await_file never; fi
        if [[ "$CASE" == cancel ]]; then await_file never; fi
        if [[ "$CASE" == native-first || "$CASE" == late-failure ]]; then await_file native.done; fi
        if [[ "$CASE" == late-failure ]]; then return 35; fi
    fi
    touch "$DORIS_HOME/frontend.done"
}
cmake() {
    bash "$DORIS_HOME/gensrc/script/gen_build_version.sh"
    if [[ "$CASE" != serial ]]; then
        test -s "$DORIS_HOME/gensrc/build/gen_cpp/version.h"
        test -s "$DORIS_HOME/gensrc/build/gen_cpp/cloud_version.h"
    fi
}
ninja() {
    if [[ "$PWD" == */be/* && "$1" == -j ]]; then
        test "$2" = 12
        echo "$BASHPID" >"$DORIS_HOME/native.started"
        if [[ "$CASE" != serial ]]; then
            await_file frontend.started
            if [[ "$CASE" == be-failure ]]; then return 33; fi
            if [[ "$CASE" != native-first && "$CASE" != late-failure ]]; then await_file frontend.done; fi
        fi
    elif [[ "$PWD" == */cloud/* && "$1" == install ]]; then
        touch "$DORIS_HOME/native.done"
    fi
}
EOF
# Exercise the real shared generator with a fake JDK that counts actual writes.
cp "$root/gensrc/script/gen_build_version.sh" gensrc/script/
export JAVA_HOME="$fixture/jdk"
mkdir -p "$JAVA_HOME/bin"
cat >"$JAVA_HOME/bin/java" <<'EOF'
#!/bin/sh
echo generated >>"$DORIS_HOME/version.calls"
echo mock-jdk
EOF
chmod +x "$JAVA_HOME/bin/java"
cat >generated-source.sh <<'EOF'
set -e
echo generated >>generation.calls
bash "$DORIS_HOME/gensrc/script/gen_build_version.sh"
EOF

check() {
    local mode="$1" expected="$2" rc=0
    shift 2
    rm -f native.{started,done} frontend.{started,done} assembled generation.calls maven.calls version.calls
    CASE="$mode" "$BASH" build.sh "$@" -j 12 >build.log 2>&1 || rc=$?
    if [[ "$rc" != "$expected" ]]; then
        cat build.log
        echo "$mode: expected $expected, got $rc" >&2
        exit 1
    fi
    if (( rc )); then
        test ! -e assembled
    else
        test -e assembled
        test "$(cat generation.calls)" = generated
        test "$(grep -c '^package ' maven.calls)" = 1
        grep -q 'be-java-extensions/' maven.calls
        if [[ "$mode" == serial ]]; then
            grep -q -- '-T 1C$' maven.calls
        else
            test "$(cat version.calls)" = generated
            grep -q -- '-T 4$' maven.calls
        fi
    fi
    echo "ok $mode"
}
unset FE_MAVEN_THREADS CUSTOM_UI_DIST DORIS_TEST_BINARY_DIR DORIS_BUILD_PROFILE
check serial 0 --fe --be --cloud
check incompatible 1 --fe --parallel-fe
for mode in native-first frontend-first; do
    check "$mode" 0 --fe --be --cloud --parallel-fe
done
check ui-failure 31 --fe --be --cloud --parallel-fe
check fe-failure 1 --fe --be --cloud --parallel-fe
check be-failure 33 --fe --be --cloud --parallel-fe
check late-failure 1 --fe --be --cloud --parallel-fe

rm -f native.started frontend.started assembled
CASE=cancel "$BASH" build.sh --fe --be --cloud --parallel-fe -j 12 >build.log 2>&1 &
controller=$!
for ((i=0; i<300; i++)); do
    if [[ -s native.started && -s frontend.started ]]; then break; fi
    sleep .02
done
kill -TERM "$controller"
status=0
wait "$controller" || status=$?
test "$status" = 143
test ! -e assembled
for file in native.started frontend.started; do
    pid=$(cat "$file")
    for ((i=0; i<100; i++)); do
        if ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep .02
    done
    if kill -0 "$pid" 2>/dev/null; then
        echo "Worker $pid survived cancellation" >&2
        exit 1
    fi
done
echo "ok cancel"
