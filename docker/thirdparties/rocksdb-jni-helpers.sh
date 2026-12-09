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

# Fluss 1.0.0 embeds frocksdbjni 6.20.3-ververica-2.0. Its Java API is unchanged;
# this source revision matches all 186 Java files in that artifact's sources.jar.
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lance-jni-helpers.sh"
. "$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/build-support/python3.sh"

rocksdb_jni_build_with_lock() {
    doris_python3 - "$@" <<'PYTHON'
import fcntl
import subprocess
import sys
with open(sys.argv[1], "w") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    result = subprocess.run(["bash", "-c", '. "$1"; shift; "$@"',
                             "bash", *sys.argv[2:]], pass_fds=(lock.fileno(),))
    sys.exit(result.returncode)
PYTHON
}

# Publish only after verifying the replacement; failed ZIP operations preserve the deployed jar.
rocksdb_jni_replace_archive() (
    set -eo pipefail
    local target_jar="$1" library="$2" entry="$3" pattern="$4"
    local work_dir source_hash packaged_hash
    work_dir=$(mktemp -d "$(dirname "${target_jar}")/.native-jni.XXXXXX") || exit 1
    trap 'rm -rf -- "${work_dir}"' EXIT
    mkdir -p "${work_dir}/$(dirname "${entry}")"
    cp "${library}" "${work_dir}/${entry}" || exit 1
    source_hash=$(sha256sum "${library}" | awk '{print $1}')
    # Only replace the deployed jar after the repacked entry is verified.
    cp -p "${target_jar}" "${work_dir}/repacked.jar" || exit 1
    (
        cd "${work_dir}"
        zip -qd repacked.jar "${pattern}" || exit 1
        zip -q repacked.jar "${entry}" || exit 1
    ) || exit 1
    packaged_hash=$(unzip -p "${work_dir}/repacked.jar" "${entry}" | sha256sum | awk '{print $1}')
    if [[ "${source_hash}" != "${packaged_hash}" ]]; then
        echo "ERROR: JNI checksum mismatch in ${target_jar}" >&2
        exit 1
    fi
    mv -f "${work_dir}/repacked.jar" "${target_jar}" || exit 1
    echo "Replaced ${target_jar}!/${entry} (SHA256: ${packaged_hash})"
)

FROCKSDB_REVISION="ebed4b1326ca4c5c684b46813bdcb1164a669da1"
FROCKSDB_SHA256="ddc8156ac63cd0c9ba19d1b64f41a86281e6f6a4d41fbb070a13f59c12b94970"

# Use a pinned Linux compiler and sysroot. Static C++ runtimes alone do not
# prevent the host libc from adding symbols newer than the glibc 2.17 baseline.
rocksdb_jni_toolchain_hash() {
    case "$1" in
    x86_64) echo 09d4a300a5d55302582f8291a7309474627ecdec3648ee9f9c912244b2d4472e ;;
    aarch64) echo 242d5afd3f170757ac413c3b73d7a89d30a0680c3d7929bbcc554e8e2f06acf0 ;;
    *)
        echo "Unsupported RocksDB JNI Linux architecture: $1" >&2
        return 1
        ;;
    esac
}

rocksdb_jni_prepare_linux_toolchain() {
    local cache_dir="$1" arch="$2" installer hash toolchain archive
    hash=$(rocksdb_jni_toolchain_hash "${arch}") || return 1
    mkdir -p "${cache_dir}"
    cache_dir=$(cd "${cache_dir}" && pwd -P)
    toolchain="${cache_dir}/ldb-0.25-${arch}"
    installer=ldb_toolchain_gen.sh
    if [[ "${arch}" == aarch64 ]]; then
        installer=ldb_toolchain_gen_aarch64.sh
    fi
    # Copied build caches need a fresh toolchain because LDB embeds its prefix.
    if [[ ! -f "${toolchain}/.complete" ]] || [[ "$(cat "${toolchain}/.complete")" != "${toolchain}" ]]; then
        archive=$(lance_native_download "${cache_dir}" "${installer}" \
            "https://github.com/amosbird/ldb_toolchain_gen/releases/download/v0.25/${installer}" "${hash}") || return 1
        # LDB records absolute paths. Install at its final location while the
        # RocksDB build lock is held; publish the marker only after success.
        rm -rf "${toolchain}"
        if ! bash "${archive}" "${toolchain}" >&2; then
            rm -rf "${toolchain}"
            return 1
        fi
        printf '%s\n' "${toolchain}" >"${toolchain}/.complete"
    fi
    export CC="${toolchain}/bin/clang" CXX="${toolchain}/bin/clang++"
}

rocksdb_jni_entry() {
    case "$1/$2" in
    Linux/x86_64) echo librocksdbjni-linux64.so ;;
    Linux/aarch64) echo librocksdbjni-linux-aarch64.so ;;
    Darwin/x86_64) echo librocksdbjni-osx-x86_64.jnilib ;;
    Darwin/arm64 | Darwin/aarch64) echo librocksdbjni-osx-arm64.jnilib ;;
    *)
        echo "Unsupported RocksDB JNI target: $1/$2" >&2
        return 1
        ;;
    esac
}

rocksdb_jni_build() (
    # An SDK can be shared read-only. Keep downloads, the toolchain and the lock
    # in the writable Doris checkout, beside its other build caches.
    local cache_dir
    cache_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/.cache/rocksdb-jni"
    mkdir -p "${cache_dir}"
    rocksdb_jni_build_with_lock "${cache_dir}/build.lock" "${BASH_SOURCE[0]}" rocksdb_jni_build_locked "$@" "${PARALLEL:-8}" "${cache_dir}"
)

rocksdb_jni_build_locked() (
    set -eo pipefail
    local thirdparty_dir="$1" target_system="$2" target_arch="$3" jobs="$4" cache_dir="$5"
    local doris_home install_dir patch_file entry fingerprint build_dir archive library
    doris_home="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
    install_dir="${thirdparty_dir}/installed"
    patch_file="${doris_home}/thirdparty/patches/frocksdb-jni-production.patch"
    entry=$(rocksdb_jni_entry "${target_system}" "${target_arch}")
    local -a compressions=()
    local compression
    for compression in z bz2 snappy lz4 zstd; do
        compressions+=("${install_dir}/lib64/lib${compression}.a")
    done
    fingerprint=$({
        printf '%s\n' "${FROCKSDB_SHA256}" "${entry}" "${CXX:-g++}" "${CXXFLAGS:-}" "${LDFLAGS:-}"
        if [[ "${target_system}" == Linux ]]; then
            rocksdb_jni_toolchain_hash "${target_arch}"
        else
            "${CXX:-g++}" --version
        fi
        sha256sum "${patch_file}" "${BASH_SOURCE[0]}" "${compressions[@]}"
    } | sha256sum | awk '{print $1}')
    build_dir="${cache_dir}/build-${fingerprint}"
    library="${build_dir}/${entry}"
    if [[ ! -s "${build_dir}/complete" ]] ||
        ! (cd "${build_dir}" && sha256sum --check --status complete); then
        archive=$(lance_native_download "${cache_dir}" "frocksdb-${FROCKSDB_REVISION}.tar.gz" \
            "https://codeload.github.com/ververica/frocksdb/tar.gz/${FROCKSDB_REVISION}" "${FROCKSDB_SHA256}")
        rm -rf "${build_dir}"
        mkdir -p "${build_dir}/source"
        tar xzf "${archive}" --strip-components=1 -C "${build_dir}/source"
        cd "${build_dir}/source"
        patch --batch --fuzz=0 -p1 <"${patch_file}" >&2
        if [[ "${target_system}" == Linux ]]; then
            rocksdb_jni_prepare_linux_toolchain "${cache_dir}/tools" "${target_arch}"
        fi
        # Disable host compression detection. These flags and archives supply all five codecs.
        export ROCKSDB_DISABLE_SNAPPY=1 ROCKSDB_DISABLE_ZLIB=1 ROCKSDB_DISABLE_BZIP=1
        export ROCKSDB_DISABLE_LZ4=1 ROCKSDB_DISABLE_ZSTD=1
        export ROCKSDB_DISABLE_NUMA=1 ROCKSDB_DISABLE_TBB=1 ROCKSDB_DISABLE_MEMKIND=1
        export ROCKSDB_DISABLE_JEMALLOC=1 ROCKSDB_DISABLE_TCMALLOC=1 ROCKSDB_NO_FBCODE=1
        unset ROCKSDB_USE_IO_URING ROCKSDB_USE_LIBRADOS
        local jdk_home="${JAVA_HOME:-}"
        if [[ -z "${jdk_home}" ]]; then
            jdk_home=$("${JAVA:-java}" -XshowSettings:properties -version 2>&1 |
                sed -n 's/^[[:space:]]*java.home = //p')
        fi
        export JAVA_HOME="${jdk_home}" PATH="${jdk_home}/bin:${PATH}"
        local link_flags="-pthread"
        if [[ "${target_system}" == Linux ]]; then
            link_flags="-pthread -ldl -static-libstdc++ -static-libgcc"
        fi
        local -a make_args=(PORTABLE=1 USE_RTTI=1 DEBUG_LEVEL=0 DISABLE_WARNING_AS_ERROR=1
            "EXTRA_CXXFLAGS=-fPIC ${CXXFLAGS:-}" "ROCKSDBJNILIB=${entry}"
            "JAVA_STATIC_INCLUDES=-I${install_dir}/include -I${install_dir}/include/lz4"
            "JAVA_COMPRESSIONS=${compressions[*]}" "JAVA_STATIC_LDFLAGS=${link_flags}")
        make -j "${jobs}" "${make_args[@]}" rocksdbjavastatic_libobjects >&2
        make -j "${jobs}" "${make_args[@]}" rocksdbjavastatic_javalib >&2
        cp "java/target/${entry}" "${library}"
        if [[ "${target_system}" == Linux ]]; then
            local newest_glibc
            newest_glibc=$(objdump -T "${library}" | grep -o 'GLIBC_[0-9.]*' | sort -Vu | tail -1)
            if [[ "$(printf '%s\n' GLIBC_2.17 "${newest_glibc}" | sort -V | tail -1)" != GLIBC_2.17 ]]; then
                echo "RocksDB JNI exceeds glibc 2.17: ${newest_glibc}; use the Doris compilation image." >&2
                exit 1
            fi
        fi
        rocksdb_jni_check_library "${library}"
        # The build lock protects this directory. Publish only a complete checksum.
        (cd "${build_dir}" && sha256sum "${entry}" >complete.tmp && mv -f complete.tmp complete)
    fi
    printf '%s\n' "${library}"
)

rocksdb_jni_check_library() {
    doris_python3 - "$1" <<'PYTHON'
import ctypes
import sys
library = ctypes.CDLL(sys.argv[1])
library.ZSTD_versionString.restype = ctypes.c_char_p
version = library.ZSTD_versionString()
if version != b"1.6.0":
    sys.exit("RocksDB JNI contains unexpected zstd: " + repr(version))
PYTHON
}

# A native-only build retains the deployed plugin. Validate that copy without
# consulting a build cache, downloading sources, or changing the JAR bytes.
rocksdb_jni_verify() (
    set -eo pipefail
    local plugin_dir="$1" target_system="$2" target_arch="$3"
    local entry jar entries natives work_dir found=0
    entry=$(rocksdb_jni_entry "${target_system}" "${target_arch}")
    work_dir=$(mktemp -d)
    trap 'rm -rf -- "${work_dir}"' EXIT
    while IFS= read -r jar; do
        entries=$(unzip -Z1 "${jar}") || exit 1
        natives=$(printf '%s\n' "${entries}" | grep '^librocksdbjni' || true)
        if [[ -n "${natives}" ]]; then
            found=1
            if [[ "${natives}" != "${entry}" ]]; then
                echo "Unexpected RocksDB JNI entries in ${jar}; expected only ${entry}. Rebuild BE Java extensions." >&2
                exit 1
            fi
            unzip -p "${jar}" "${entry}" >"${work_dir}/${entry}" || exit 1
            if ! rocksdb_jni_check_library "${work_dir}/${entry}"; then
                echo "Invalid retained RocksDB JNI in ${jar}. Rebuild BE Java extensions." >&2
                exit 1
            fi
        fi
    done < <(find "${plugin_dir}" -name '*.jar' -type f)
    if [[ "${found}" -eq 0 ]]; then
        echo "No RocksDB JNI found in ${plugin_dir}. Rebuild BE Java extensions." >&2
        exit 1
    fi
)

# Both the client and server repacks can carry this native library. Replace every
# copy in the managed Fluss plugin, and remove unused platforms that embed old zstd.
rocksdb_jni_replace() (
    set -eo pipefail
    local plugin_dir="$1" thirdparty_dir="$2" target_system="$3" target_arch="$4"
    local entry library jar
    local -a jars=()
    entry=$(rocksdb_jni_entry "${target_system}" "${target_arch}")
    while IFS= read -r jar; do
        if unzip -Z1 "${jar}" | grep '^librocksdbjni' >/dev/null; then
            jars+=("${jar}")
        fi
    done < <(find "${plugin_dir}" -name '*.jar' -type f)
    if [[ ${#jars[@]} -eq 0 ]]; then
        echo "No RocksDB JNI found in the managed Fluss plugin: ${plugin_dir}" >&2
        exit 1
    fi
    library=$(rocksdb_jni_build "${thirdparty_dir}" "${target_system}" "${target_arch}")
    for jar in "${jars[@]}"; do
        rocksdb_jni_replace_archive "${jar}" "${library}" "${entry}" 'librocksdbjni*' || exit 1
    done
)
