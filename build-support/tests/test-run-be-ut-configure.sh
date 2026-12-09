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

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
fixture="$(mktemp -d)"
trap 'rm -rf "${fixture}"' EXIT
export FIXTURE="${fixture}"
REAL_GIT="$(command -v git)"
export REAL_GIT
export PATH="${fixture}/bin:${PATH}"
unset USE_AVX2 ENABLE_BE_UT_PCH ENABLE_BE_UT_UNITY
mkdir -p "${fixture}/bin" "${fixture}/repo/build-support"
cp "${root}/run-be-ut.sh" "${fixture}/repo/"
cp "${root}/build-support/prepare-regexp-jit.sh" "${fixture}/repo/build-support/"
thirdparty="${fixture}/repo/thirdparty"
mkdir -p "${thirdparty}/src/re2/re2" "${thirdparty}/installed/include/re2"
touch "${thirdparty}/src/re2/re2/regexp.h" "${thirdparty}/src/re2/re2/re2.h" "${thirdparty}/installed/include/re2/re2.h"
printf '%s\n' 'TP_SOURCE_DIR="${TP_DIR}/src"' 'RE2_SOURCE=re2' >"${thirdparty}/vars.sh"
unset DORIS_THIRDPARTY

cat >"${fixture}/repo/env.sh" <<'EOF'
TARGET_SYSTEM=Linux
GENERATOR=Ninja
BUILD_SYSTEM=ninja
CMAKE_CMD=cmake
DORIS_TOOLCHAIN=clang
BUILD_TYPE_UT=ASAN
CMAKE_BUILD_DIR="${DORIS_HOME}/be/ut_build_ASAN"
EXTRA_BE_MODULES=''
EOF
cat >"${fixture}/repo/build-support/check-build-hygiene.sh" <<'EOF'
echo hygiene >>"${FIXTURE}/events"
test ! -e "${FIXTURE}/fail-hygiene"
EOF
cat >"${fixture}/bin/record" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
mock_arch="${MOCK_ARCH:-x86_64}"
case "${0##*/}" in
    git)
        case "${3:-} ${4:-}" in
            'submodule status')
                if [[ "${mock_arch}" == x86_64 || "${mock_arch}" == aarch64 ]]; then
                    [[ " $* " == *" contrib/llvm-project "* ]]
                else
                    [[ " $* " != *" contrib/llvm-project "* ]]
                fi
                cat "${FIXTURE}/submodules"
                ;;
            'submodule update')
                if [[ "${*: -1}" == contrib/llvm-project ]]; then
                    echo update-llvm >>"${FIXTURE}/events"
                else
                    echo update >>"${FIXTURE}/events"
                fi
                cp "${FIXTURE}/pinned" "${FIXTURE}/submodules"
                ;;
            *) exec "${REAL_GIT}" "$@" ;;
        esac
        ;;
    uname)
        case "${1:-}" in
            -s) echo Linux ;;
            -m) echo "${mock_arch}" ;;
            *) exit 1 ;;
        esac
        ;;
    cmake)
        echo configure >>"${FIXTURE}/events"
        printf '%s\n' "$@" >"${FIXTURE}/configure-args"
        test ! -e "${FIXTURE}/fail-configure"
        printf '%s\n' 'ENABLE_BUILD_HYGIENE:BOOL=ON' "USE_AVX2:BOOL=${USE_AVX2:-ON}" >CMakeCache.txt
        touch build.ninja
        mkdir -p CMakeFiles
        printf '%s\n' 'rule RERUN_CMAKE' >CMakeFiles/rules.ninja
        ;;
    make)
        echo gensrc >>"${FIXTURE}/events"
        test ! -e "${FIXTURE}/fail-gensrc"
        ;;
    ninja) echo build >>"${FIXTURE}/events" ;;
esac
EOF
chmod +x "${fixture}/bin/record"
for command in git uname cmake make ninja; do
    ln -s record "${fixture}/bin/${command}"
done
printf '%s\n' ' 1234567 contrib/apache-orc' >"${fixture}/pinned"

check_run() {
    local label="$1" expected_status="$2" expected_events="$3" status=0 actual_events
    shift 3
    : >"${fixture}/events"
    "$@" bash "${fixture}/repo/run-be-ut.sh" -j 6 >"${fixture}/run.log" 2>&1 || status=$?
    actual_events="$(paste -sd ' ' "${fixture}/events")"
    if [[ "${status}" != "${expected_status}" || "${actual_events}" != "${expected_events}" ]]; then
        cat "${fixture}/run.log"
        printf '%s: expected %s and [%s], got %s and [%s]\n' \
            "${label}" "${expected_status}" "${expected_events}" "${status}" "${actual_events}" >&2
        exit 1
    fi
    printf '  ok   %s\n' "${label}"
}

check_configure_arg() {
    if ! grep -Fxq -- "$1" "${fixture}/configure-args"; then
        printf 'CMake did not receive %s\n' "$1" >&2
        exit 1
    fi
    printf '  ok   CMake receives %s\n' "$1"
}

normal='update update update update update update update-llvm configure build'
warm='hygiene gensrc build'
check_run 'first invocation configures' 0 "${normal}" env
check_configure_arg "-DDORIS_RE2_AST_SOURCE:PATH=${thirdparty}/src/re2"
check_configure_arg '-DENABLE_BE_UT_UNITY=ON'
check_configure_arg '-DENABLE_BE_UT_PCH=OFF'
check_run 'new cache is read once before reuse' 0 "${normal}" env
check_run 'warm invocation keeps checks and builds' 0 "${warm}" env
mv "${thirdparty}/src/re2" "${thirdparty}/src/re2-next"
printf '%s\n' 'RE2_SOURCE=re2-next' >>"${thirdparty}/vars.sh"
check_run 'changed RE2 source reconfigures' 0 "${normal}" env
check_configure_arg "-DDORIS_RE2_AST_SOURCE:PATH=${thirdparty}/src/re2-next"
printf '%s\n' '+7654321 contrib/llvm-project' >>"${fixture}/submodules"
check_run 'LLVM submodule drift reconfigures' 0 "${normal}" env
check_run 'changed option reconfigures' 0 "${normal}" env USE_AVX2=OFF
check_run 'changed cache is read once before reuse' 0 "${normal}" env USE_AVX2=OFF
check_run 'unchanged override reuses configuration' 0 "${warm}" env USE_AVX2=OFF
check_run 'restoring the default reconfigures' 0 "${normal}" env
check_run 'restored cache is read once before reuse' 0 "${normal}" env
printf '%s\n' '+7654321 contrib/apache-orc/nested' >>"${fixture}/submodules"
check_run 'nested submodule drift forces an update and configure' 0 "${normal}" env
cache="${fixture}/repo/be/ut_build_ASAN/CMakeCache.txt"
printf '%s\n' 'OTHER_SETTING:BOOL=ON' >>"${cache}"
check_run 'external cache edit reconfigures' 0 "${normal}" env
check_run 'external cache edit is reconciled before reuse' 0 "${normal}" env
rules="${fixture}/repo/be/ut_build_ASAN/CMakeFiles/rules.ninja"
: >"${rules}"
check_run 'missing native regeneration falls back to configure' 0 "${normal}" env
touch "${fixture}/fail-hygiene"
check_run 'hygiene failure stops a warm build' 1 'hygiene' env
rm "${fixture}/fail-hygiene"
touch "${fixture}/fail-gensrc"
check_run 'generation failure stops a warm build' 1 'hygiene gensrc' env
rm "${fixture}/fail-gensrc"
touch "${fixture}/fail-configure"
check_run 'failed configure stops the build' 1 "${normal% build}" env USE_AVX2=OFF
rm "${fixture}/fail-configure"
check_run 'failed configure cannot leave a valid stamp' 0 "${normal}" env
check_run 'disabling test unity reconfigures' 0 "${normal}" env ENABLE_BE_UT_UNITY=OFF
check_configure_arg '-DENABLE_BE_UT_UNITY=OFF'
check_run 'AArch64 configures with LLVM' 0 "${normal}" env MOCK_ARCH=aarch64
check_run 'AArch64 warm invocation keeps checks and builds' 0 "${warm}" env MOCK_ARCH=aarch64
check_run 'unsupported architecture skips LLVM' 0 "${normal/ update-llvm/}" env MOCK_ARCH=s390x
if grep -q -- '-DDORIS_RE2_AST_SOURCE' "${fixture}/configure-args"; then
    echo 'Unexpected RE2 argument on unsupported architecture' >&2
    exit 1
fi
