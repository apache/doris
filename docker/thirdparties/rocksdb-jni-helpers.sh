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
FROCKSDB_REVISION="ebed4b1326ca4c5c684b46813bdcb1164a669da1"
FROCKSDB_SHA256="ddc8156ac63cd0c9ba19d1b64f41a86281e6f6a4d41fbb070a13f59c12b94970"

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
    local cache_dir="$1/installed/rocksdb-jni"
    mkdir -p "${cache_dir}"
    native_build_with_lock "${cache_dir}/build.lock" "${BASH_SOURCE[0]}" rocksdb_jni_build_locked "$@"
)

rocksdb_jni_build_locked() (
    set -eo pipefail
    local thirdparty_dir="$1" target_system="$2" target_arch="$3"
    local doris_home install_dir cache_dir patch_file entry fingerprint build_dir archive library
    doris_home="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
    install_dir="${thirdparty_dir}/installed"
    cache_dir="${install_dir}/rocksdb-jni"
    patch_file="${doris_home}/thirdparty/patches/frocksdb-jni-production.patch"
    entry=$(rocksdb_jni_entry "${target_system}" "${target_arch}")
    local -a compressions=()
    local compression
    for compression in z bz2 snappy lz4 zstd; do
        compressions+=("${install_dir}/lib64/lib${compression}.a")
    done
    fingerprint=$({
        printf '%s\n' "${FROCKSDB_SHA256}" "${entry}" "${CXX:-g++}" "${CXXFLAGS:-}" "${LDFLAGS:-}"
        "${CXX:-g++}" --version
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
        make -j "${PARALLEL:-8}" "${make_args[@]}" rocksdbjavastatic_libobjects >&2
        make -j "${PARALLEL:-8}" "${make_args[@]}" rocksdbjavastatic_javalib >&2
        cp "java/target/${entry}" "${library}"
        if [[ "${target_system}" == Linux ]]; then
            local newest_glibc
            newest_glibc=$(objdump -T "${library}" | grep -o 'GLIBC_[0-9.]*' | sort -Vu | tail -1)
            if [[ "$(printf '%s\n' GLIBC_2.17 "${newest_glibc}" | sort -V | tail -1)" != GLIBC_2.17 ]]; then
                echo "RocksDB JNI exceeds glibc 2.17: ${newest_glibc}; use the Doris compilation image." >&2
                exit 1
            fi
        fi
        doris_python3 - "${library}" <<'PYTHON'
import ctypes
import sys
library = ctypes.CDLL(sys.argv[1])
library.ZSTD_versionString.restype = ctypes.c_char_p
version = library.ZSTD_versionString()
if version != b"1.6.0":
    sys.exit("RocksDB JNI contains unexpected zstd: " + repr(version))
PYTHON
        # The build lock protects this directory. Publish only a complete checksum.
        (cd "${build_dir}" && sha256sum "${entry}" >complete.tmp && mv -f complete.tmp complete)
    fi
    printf '%s\n' "${library}"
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
        native_jar_replace "${jar}" "${library}" "${entry}" 'librocksdbjni*' || exit 1
    done
)
