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

# lance-core embeds a Rust JNI library with its own zstd. Rebuild the pinned SDK
# with the patched Cargo.lock and Doris's static zstd; replacing zstd-jni alone
# cannot update this native copy. Keep the SDK version in sync with fe/pom.xml.
LANCE_JNI_VERSION="12.0.0"
LANCE_JNI_SOURCE="lance-cbeec97cb893a66ad6b3db87f25a57ab0093f358.tar.gz"
LANCE_JNI_SOURCE_URL="https://codeload.github.com/lance-format/lance/tar.gz/cbeec97cb893a66ad6b3db87f25a57ab0093f358"
LANCE_JNI_SOURCE_SHA256="b6f212f4199a337b74102dac5f6fb2c04482a6e62d5898e82be4c832af0aa91e"

# Arrow C Data JNI is needed by Dataset.getSchema(). Build its small standalone JNI wrapper with
# the Doris toolchain and static C++ runtimes, rather than ship its newer upstream libstdc++ dependency.
# Keep this version in sync with arrow.version in fe/pom.xml. Release builds targeting glibc 2.17
# must use the same glibc 2.17 build environment as the rest of Doris.
LANCE_ARROW_VERSION="19.0.0"
LANCE_ARROW_SOURCE_ASSET="arrow-java-${LANCE_ARROW_VERSION}.tar.gz"
LANCE_ARROW_SOURCE_URL="https://codeload.github.com/apache/arrow-java/legacy.tar.gz/refs/tags/v${LANCE_ARROW_VERSION}"
LANCE_ARROW_SOURCE_SHA256="97911185dca02df15010b67737125a925417439dbc2dbf84a83c605d21d733ea"

lance_native_download() (
    set -eo pipefail
    local cache_dir="$1"
    local asset="$2"
    local download_url="$3"
    local checksum="$4"
    local archive="${cache_dir}/${asset}"
    local work_dir url digest
    local -a urls=()

    mkdir -p "${cache_dir}"
    if [[ -f "${archive}" ]]; then
        digest=$(sha256sum "${archive}" | awk '{print $1}')
        if [[ "${digest}" == "${checksum}" ]]; then
            printf '%s\n' "${archive}"
            exit 0
        fi
        echo "Lance native dependency cache checksum mismatch; downloading again: ${archive}" >&2
    fi

    work_dir=$(mktemp -d "${cache_dir}/.lance-jni-download.XXXXXX")
    trap 'rm -rf -- "${work_dir}"' EXIT
    if [[ -n "${REPOSITORY_URL:-}" ]]; then
        urls+=("${REPOSITORY_URL%/}/${asset}")
    fi
    urls+=("${download_url}")
    for url in "${urls[@]}"; do
        echo "Downloading ${asset} from ${url}" >&2
        if ! curl -fL --retry 3 --retry-delay 2 --connect-timeout 10 \
            -o "${work_dir}/library.gz" "${url}"; then
            continue
        fi
        digest=$(sha256sum "${work_dir}/library.gz" | awk '{print $1}')
        if [[ "${digest}" != "${checksum}" ]]; then
            echo "ERROR: ${asset} SHA256 mismatch from ${url}: expected ${checksum}, got ${digest}" >&2
            continue
        fi
        # Concurrent builds only publish complete, verified cache files.
        mv -f "${work_dir}/library.gz" "${archive}"
        printf '%s\n' "${archive}"
        exit 0
    done
    echo "ERROR: failed to download and verify ${asset}" >&2
    exit 1
)

# Serialize builds and publication in a shared prebuilt directory. Cargo's own lock
# does not cover source extraction or the copy of the completed shared library.
lance_jni_build() (
    local cache_dir="$1/installed/lance-jni"
    mkdir -p "${cache_dir}"
    python3 - "${cache_dir}/build.lock" "${BASH_SOURCE[0]}" "$@" <<'PYTHON'
import fcntl
import subprocess
import sys
with open(sys.argv[1], "w") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    result = subprocess.run(["bash", "-c", '. "$1"; lance_jni_build_locked "$2" "$3" "$4"',
                             "bash", *sys.argv[2:]], pass_fds=(lock.fileno(),))
    sys.exit(result.returncode)
PYTHON
)

# Print the library path on stdout; Cargo diagnostics go to stderr.
lance_jni_build_locked() (
    set -eo pipefail
    local thirdparty_dir="$1" target_system="$2" target_arch="$3"
    local doris_home
    doris_home="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
    local patch_file="${doris_home}/thirdparty/patches/lance-jni-zstd-1.6.0.patch"
    local cache_dir="${thirdparty_dir}/installed/lance-jni"
    local target library target_option
    local -a cargo_command=(cargo build)
    case "${target_system}/${target_arch}" in
        Linux/x86_64|Linux/aarch64)
            # Preserve the existing glibc 2.17 floor. A host-linked .so would silently raise it.
            target="${target_arch}-unknown-linux-gnu"
            target_option="${target}.2.17"
            library="liblance_jni.so"
            cargo_command=(cargo zigbuild)
            if [[ "$(cargo-zigbuild --version)" != "cargo-zigbuild 0.23.4" ||
                  "$(zig version)" != "0.15.2" ]]; then
                echo "Lance JNI requires cargo-zigbuild 0.23.4 and Zig 0.15.2." >&2
                exit 1
            fi
            ;;
        Darwin/arm64|Darwin/aarch64)
            target="aarch64-apple-darwin"; target_option="${target}"; library="liblance_jni.dylib" ;;
        Darwin/x86_64)
            target="x86_64-apple-darwin"; target_option="${target}"; library="liblance_jni.dylib" ;;
        *) echo "Unsupported Lance JNI target: ${target_system}/${target_arch}" >&2; exit 1 ;;
    esac
    local fingerprint build_dir source_dir archive
    fingerprint=$({
        printf '%s\n' "${LANCE_JNI_SOURCE_SHA256}" "${target_option}"
        rustc --version
        printf '%s\n' "${RUSTFLAGS:-}" "${CARGO_ENCODED_RUSTFLAGS:-}" "${CFLAGS:-}" "${CXXFLAGS:-}"
        sha256sum "${patch_file}" "${BASH_SOURCE[0]}" "${doris_home}/thirdparty/rust-zstd.sh" \
            "${thirdparty_dir}/installed/lib64/libzstd.a"
    } | sha256sum | awk '{print $1}')
    build_dir="${cache_dir}/build-${fingerprint}"
    source_dir="${build_dir}/source"
    if [[ ! -f "${build_dir}/complete" ]]; then
        archive=$(lance_native_download "${cache_dir}" "${LANCE_JNI_SOURCE}" \
            "${LANCE_JNI_SOURCE_URL}" "${LANCE_JNI_SOURCE_SHA256}")
        rm -rf "${source_dir}"
        mkdir -p "${source_dir}"
        tar xzf "${archive}" --strip-components=1 -C "${source_dir}"
        (cd "${source_dir}" && patch --batch --fuzz=0 -p1 < "${patch_file}") >&2
        . "${doris_home}/thirdparty/rust-zstd.sh"
        export PROTOC="${thirdparty_dir}/installed/bin/protoc"
        export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-${PARALLEL:-8}}"
        cd "${source_dir}/java/lance-jni"
        with_rust_zstd "${thirdparty_dir}/installed" "${build_dir}" \
            "${cargo_command[@]}" --release --locked --target "${target_option}" \
            --target-dir "${cache_dir}/target-${target}" >&2
        cp "${cache_dir}/target-${target}/${target}/release/${library}" "${build_dir}/${library}"
        if [[ "${target_system}" == Linux ]]; then
            local newest_glibc
            newest_glibc=$(objdump -T "${build_dir}/${library}" \
                | grep -o 'GLIBC_[0-9.]*' | sort -Vu | tail -1)
            if [[ "$(printf '%s\n' GLIBC_2.17 "${newest_glibc}" | sort -V | tail -1)" != GLIBC_2.17 ]]; then
                echo "Lance JNI exceeds the glibc 2.17 floor: ${newest_glibc}" >&2
                exit 1
            fi
        fi
        touch "${build_dir}/complete"
    fi
    printf '%s\n' "${build_dir}/${library}"
)

# Replace the deployed jar's JNI library for this build target. Remove the other
# embedded platforms too: they retain the old zstd and are not used by this distribution.
lance_jni_replace() (
    set -eo pipefail
    local plugin_lib_dir="$1"
    local thirdparty_dir="$2"
    local target_system="$3"
    local target_arch="$4"
    local entry
    case "${target_system}/${target_arch}" in
        Linux/x86_64) entry="nativelib/linux-x86-64/liblance_jni.so" ;;
        Linux/aarch64) entry="nativelib/linux-aarch64/liblance_jni.so" ;;
        Darwin/arm64|Darwin/aarch64) entry="nativelib/darwin-aarch64/liblance_jni.dylib" ;;
        Darwin/x86_64) entry="nativelib/darwin-x86-64/liblance_jni.dylib" ;;
        *) echo "Unsupported Lance JNI target: ${target_system}/${target_arch}" >&2; exit 1 ;;
    esac
    local target_jar="${plugin_lib_dir}/lance-core-${LANCE_JNI_VERSION}.jar"
    local library work_dir source_hash packaged_hash
    local -a lance_jars
    shopt -s nullglob
    lance_jars=("${plugin_lib_dir}/"lance-core-*.jar)
    if [[ ${#lance_jars[@]} -ne 1 || "${lance_jars[0]}" != "${target_jar}" ]]; then
        echo "ERROR: expected exactly one lance-core-${LANCE_JNI_VERSION}.jar in ${plugin_lib_dir}" >&2
        exit 1
    fi
    library=$(lance_jni_build "${thirdparty_dir}" "${target_system}" "${target_arch}")
    work_dir=$(mktemp -d "${plugin_lib_dir}/.lance-jni.XXXXXX")
    trap 'rm -rf -- "${work_dir}"' EXIT
    mkdir -p "${work_dir}/$(dirname "${entry}")"
    cp "${library}" "${work_dir}/${entry}"
    source_hash=$(sha256sum "${library}" | awk '{print $1}')
    # Only replace the deployed jar after the repacked entry is verified.
    cp -p "${target_jar}" "${work_dir}/lance-core.jar"
    (
        cd "${work_dir}"
        zip -qd lance-core.jar 'nativelib/*/liblance_jni.*'
        zip -q lance-core.jar "${entry}"
    )
    packaged_hash=$(unzip -p "${work_dir}/lance-core.jar" "${entry}" | sha256sum | awk '{print $1}')
    if [[ "${source_hash}" != "${packaged_hash}" ]]; then
        echo "ERROR: JNI checksum mismatch in ${target_jar}" >&2
        exit 1
    fi
    mv -f "${work_dir}/lance-core.jar" "${target_jar}"
    echo "Replaced ${target_jar}!/${entry} (SHA256: ${packaged_hash})"

    lance_arrow_cdata_jni_replace "${plugin_lib_dir}" "${thirdparty_dir}" "${target_system}" "${target_arch}"
)

# Kept separate so packaging checks can compile and exercise the same JNI sources on the build host.
lance_arrow_cdata_jni_build() (
    set -eo pipefail
    local source_dir="$1" target_jar="$2" build_dir="$3" target_system="$4" destination="$5"
    local jdk_home="${JAVA_HOME:-}"
    if [[ -z "${jdk_home}" ]]; then
        # env.sh also accepts a JDK on PATH without setting JAVA_HOME. Ask the selected JVM,
        # rather than resolving its launcher path (which may be a symlink or a platform shim).
        jdk_home=$("${JAVA:-java}" -XshowSettings:properties -version 2>&1 | \
            sed -n 's/^[[:space:]]*java.home = //p')
    fi
    local jni_platform="linux"
    local -a runtime_flags=(-static-libstdc++ -static-libgcc '-Wl,--exclude-libs,ALL')
    if [[ "${target_system}" == "Darwin" ]]; then
        jni_platform="darwin"
        runtime_flags=()
    fi
    mkdir -p "${build_dir}/headers" "${build_dir}/classes"
    "${jdk_home}/bin/javac" -cp "${target_jar}" -h "${build_dir}/headers" -d "${build_dir}/classes" \
        "${source_dir}/c/src/main/java/org/apache/arrow/c/jni/JniWrapper.java" || exit 1
    "${CXX:-g++}" -std=c++17 -O2 -shared -fPIC "${runtime_flags[@]}" \
        -I"${jdk_home}/include" -I"${jdk_home}/include/${jni_platform}" -I"${build_dir}/headers" \
        "${source_dir}/c/src/main/cpp/jni_wrapper.cc" -o "${destination}"
)

lance_arrow_cdata_jni_replace() (
    set -eo pipefail
    local plugin_lib_dir="$1" thirdparty_dir="$2" target_system="$3" target_arch="$4"
    if [[ "${target_system}" != "Linux" || "${target_arch}" != "x86_64" ]]; then
        exit 0
    fi
    local target_jar="${plugin_lib_dir}/arrow-c-data-${LANCE_ARROW_VERSION}.jar"
    local entry="arrow_cdata_jni/x86_64/libarrow_cdata_jni.so"
    local archive work_dir digest packaged_hash
    local -a arrow_jars
    shopt -s nullglob
    arrow_jars=("${plugin_lib_dir}/"arrow-c-data-*.jar)
    if [[ ${#arrow_jars[@]} -ne 1 || "${arrow_jars[0]}" != "${target_jar}" ]]; then
        echo "ERROR: expected exactly one arrow-c-data-${LANCE_ARROW_VERSION}.jar in ${plugin_lib_dir}" >&2
        exit 1
    fi
    if ! unzip -Z1 "${target_jar}" | grep -Fx "${entry}" >/dev/null; then
        echo "ERROR: missing JNI entry ${entry} in ${target_jar}" >&2
        exit 1
    fi
    archive=$(lance_native_download "${thirdparty_dir}/installed/lance-jni" "${LANCE_ARROW_SOURCE_ASSET}" \
        "${LANCE_ARROW_SOURCE_URL}" "${LANCE_ARROW_SOURCE_SHA256}") || exit 1
    work_dir=$(mktemp -d "${plugin_lib_dir}/.arrow-cdata-jni.XXXXXX")
    trap 'rm -rf -- "${work_dir}"' EXIT
    mkdir -p "${work_dir}/source" "${work_dir}/$(dirname "${entry}")"
    tar -xzf "${archive}" -C "${work_dir}/source" --strip-components=1 || exit 1
    lance_arrow_cdata_jni_build "${work_dir}/source" "${target_jar}" "${work_dir}/build" \
        "${target_system}" "${work_dir}/${entry}" || exit 1
    # Static C++ runtimes keep the supported host's system libstdc++ out of this library's dependencies.
    readelf -d "${work_dir}/${entry}" > "${work_dir}/dynamic.txt" || exit 1
    if grep -Eq 'NEEDED.*lib(stdc\+\+|gcc_s)' "${work_dir}/dynamic.txt"; then
        echo "ERROR: rebuilt Arrow C Data JNI still depends on a shared C++ runtime" >&2
        exit 1
    fi
    digest=$(sha256sum "${work_dir}/${entry}" | awk '{print $1}')
    cp -p "${target_jar}" "${work_dir}/arrow-c-data.jar"
    (cd "${work_dir}" && zip -q arrow-c-data.jar "${entry}")
    packaged_hash=$(unzip -p "${work_dir}/arrow-c-data.jar" "${entry}" | sha256sum | awk '{print $1}')
    if [[ "${digest}" != "${packaged_hash}" ]]; then
        echo "ERROR: Arrow C Data JNI checksum mismatch in ${target_jar}" >&2
        exit 1
    fi
    mv -f "${work_dir}/arrow-c-data.jar" "${target_jar}"
    echo "Replaced ${target_jar}!/${entry} (SHA256: ${packaged_hash})"
)
