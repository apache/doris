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

# MongoDB C Driver 2.5.8 (libbson2 + libmongoc2) matching build_mongo_c_driver
# in build-thirdparty.sh:
#   ENABLE_STATIC=ON, ENABLE_SHARED=OFF, ENABLE_SSL=OPENSSL, ENABLE_SASL=CYRUS,
#   ENABLE_SRV=ON, ENABLE_SNAPPY=ON, ENABLE_ZSTD=ON, ENABLE_ZLIB=SYSTEM,
#   USE_BUNDLED_UTF8PROC=ON, ENABLE_CLIENT_SIDE_ENCRYPTION=OFF,
#   ENABLE_MONGODB_AWS_AUTH=OFF, ENABLE_SHM_COUNTERS=OFF.
#
# Targets: bson2   (libbson2.a;   alias: bson::static)
#          mongoc2 (libmongoc2.a; alias: mongoc::static)
# Headers: ${TP_INCLUDE_DIR}/bson-2.0/bson/*.h
#          ${TP_INCLUDE_DIR}/mongoc-2.0/mongoc/*.h

tp_require_source(MONGO_C_DRIVER)
find_package(Threads REQUIRED)

set(_mongo_dir "${TP_MONGO_C_DRIVER_DIR}")
set(_mongo_gen_dir "${CMAKE_CURRENT_BINARY_DIR}/mongo_c_driver")
file(MAKE_DIRECTORY
    "${_mongo_gen_dir}/common"
    "${_mongo_gen_dir}/bson/bson"
    "${_mongo_gen_dir}/mongoc/mongoc"
)

# Scope unprefixed @VAR@ template substitutions inside a function so they do not
# leak into the shared thirdparty directory scope.
function(_mongo_generate_headers _src_dir _gen_dir)
    set(MONGOC_ENABLE_DEBUG_ASSERTIONS 0)
    configure_file(
        "${_src_dir}/src/common/src/common-config.h.in"
        "${_gen_dir}/common/common-config.h"
        @ONLY
    )

    set(libbson_VERSION_MAJOR 2)
    set(libbson_VERSION_MINOR 5)
    set(libbson_VERSION_PATCH 8)
    set(libbson_VERSION_PRERELEASE "")
    set(libbson_VERSION_FULL "2.5.8")
    configure_file(
        "${_src_dir}/src/libbson/src/bson/version.h.in"
        "${_gen_dir}/bson/bson/version.h"
        @ONLY
    )

    set(BSON_BYTE_ORDER 1234)
    set(BSON_OS 1)
    set(BSON_HAVE_STDBOOL_H 1)
    set(BSON_HAVE_CLOCK_GETTIME 1)
    set(BSON_HAVE_STRINGS_H 1)
    set(BSON_HAVE_STRNLEN 1)
    set(BSON_HAVE_SNPRINTF 1)
    set(BSON_HAVE_GMTIME_R 1)
    set(BSON_HAVE_TIMESPEC 1)
    set(BSON_HAVE_RAND_R 1)
    # aligned_alloc is GLIBC_2.16 on Linux and macOS 10.15+ (arm64 >= 11.0).
    set(BSON_HAVE_ALIGNED_ALLOC 1)
    if (OS_MACOSX)
        set(BSON_HAVE_STRLCPY 1)
    else()
        # strlcpy entered glibc in 2.38; disable on Linux to keep glibc <= 2.17.
        set(BSON_HAVE_STRLCPY 0)
    endif()
    configure_file(
        "${_src_dir}/src/libbson/src/bson/config.h.in"
        "${_gen_dir}/bson/bson/config.h"
        @ONLY
    )

    set(libmongoc_VERSION_MAJOR 2)
    set(libmongoc_VERSION_MINOR 5)
    set(libmongoc_VERSION_PATCH 8)
    set(libmongoc_VERSION_PRERELEASE "")
    set(libmongoc_VERSION_FULL "2.5.8")
    configure_file(
        "${_src_dir}/src/libmongoc/src/mongoc/mongoc-version.h.in"
        "${_gen_dir}/mongoc/mongoc/mongoc-version.h"
        @ONLY
    )

    set(MONGOC_CXX_COMPILER_ID "${CMAKE_CXX_COMPILER_ID}")
    set(MONGOC_CXX_COMPILER_VERSION "${CMAKE_CXX_COMPILER_VERSION}")
    configure_file(
        "${_src_dir}/src/libmongoc/src/mongoc/mongoc-config-private.h.in"
        "${_gen_dir}/mongoc/mongoc/mongoc-config-private.h"
        @ONLY
    )

    set(MONGOC_USER_SET_CFLAGS "")
    set(MONGOC_USER_SET_LDFLAGS "")
    set(MONGOC_CC "${CMAKE_C_COMPILER_ID}")
    set(MONGOC_ENABLE_SSL_SECURE_CHANNEL 0)
    set(MONGOC_ENABLE_CRYPTO_CNG 0)
    set(MONGOC_HAVE_BCRYPT_PBKDF2 0)
    set(MONGOC_ENABLE_SSL_SECURE_TRANSPORT 0)
    set(MONGOC_ENABLE_CRYPTO_COMMON_CRYPTO 0)
    set(MONGOC_ENABLE_SSL_OPENSSL 1)
    set(MONGOC_ENABLE_CRYPTO_LIBCRYPTO 1)
    set(MONGOC_ENABLE_SSL 1)
    set(MONGOC_ENABLE_CRYPTO 1)
    set(MONGOC_ENABLE_CRYPTO_SYSTEM_PROFILE 0)
    set(MONGOC_HAVE_ASN1_STRING_GET0_DATA 1)
    set(MONGOC_ENABLE_SASL 1)
    set(MONGOC_ENABLE_SASL_CYRUS 1)
    set(MONGOC_ENABLE_SASL_SSPI 0)
    set(MONGOC_HAVE_SASL_CLIENT_DONE 1)
    set(MONGOC_HAVE_SOCKLEN 1)
    set(MONGOC_ENABLE_SRV 1)
    set(MONGOC_HAVE_DNSAPI 0)
    set(MONGOC_HAVE_RES_NSEARCH 1)
    set(MONGOC_HAVE_RES_SEARCH 0)
    if (OS_MACOSX)
        set(MONGOC_HAVE_RES_NDESTROY 1)
        set(MONGOC_HAVE_RES_NCLOSE 0)
        set(MONGOC_HAVE_SCHED_GETCPU 0)
    else()
        set(MONGOC_HAVE_RES_NDESTROY 0)
        set(MONGOC_HAVE_RES_NCLOSE 1)
        set(MONGOC_HAVE_SCHED_GETCPU 1)
    endif()
    set(MONGOC_SOCKET_ARG2 "struct sockaddr")
    set(MONGOC_SOCKET_ARG3 "socklen_t")
    set(MONGOC_ENABLE_COMPRESSION 1)
    set(MONGOC_ENABLE_COMPRESSION_SNAPPY 1)
    set(MONGOC_ENABLE_COMPRESSION_ZLIB 1)
    set(MONGOC_ENABLE_COMPRESSION_ZSTD 1)
    set(MONGOC_ENABLE_SHM_COUNTERS 0)
    set(MONGOC_ENABLE_RDTSCP 0)
    set(MONGOC_TRACE 0)
    set(MONGOC_ENABLE_CLIENT_SIDE_ENCRYPTION 0)
    set(MONGOC_HAVE_SS_FAMILY 1)
    set(MONGOC_ENABLE_MONGODB_AWS_AUTH 0)
    configure_file(
        "${_src_dir}/src/libmongoc/src/mongoc/mongoc-config.h.in"
        "${_gen_dir}/mongoc/mongoc/mongoc-config.h"
        @ONLY
    )
endfunction()

_mongo_generate_headers("${_mongo_dir}" "${_mongo_gen_dir}")

set(_mongo_common_defs
    _XOPEN_SOURCE=700
    _BSD_SOURCE
    _DEFAULT_SOURCE
    "_MLIB_BUILD_CONFIG=${CMAKE_BUILD_TYPE}"
)
if (OS_MACOSX)
    list(APPEND _mongo_common_defs _DARWIN_C_SOURCE)
endif()

# --- bson2 (libbson2.a) ------------------------------------------------------
file(GLOB _mongo_common_srcs "${_mongo_dir}/src/common/src/*.c")
file(GLOB_RECURSE _mongo_bson_srcs "${_mongo_dir}/src/libbson/src/*.c")

add_library(bson2 STATIC ${_mongo_bson_srcs} ${_mongo_common_srcs})
set_target_properties(bson2 PROPERTIES
    OUTPUT_NAME "bson2"
    C_VISIBILITY_PRESET hidden
)
target_include_directories(bson2 BEFORE PRIVATE
    "${_mongo_gen_dir}/bson"
    "${_mongo_gen_dir}/common"
    "${_mongo_dir}/src/libbson/src"
    "${_mongo_dir}/src/common/src"
)
target_include_directories(bson2 SYSTEM PUBLIC "${TP_INCLUDE_DIR}/bson-2.0")
target_compile_definitions(bson2
    PRIVATE
        ${_mongo_common_defs}
        BSON_COMPILATION
        JSONSL_PARSE_NAN
        MCOMMON_NAME_PREFIX=_bson_mcommon
    PUBLIC
        BSON_STATIC
)
target_link_libraries(bson2 PUBLIC Threads::Threads)
if (OS_LINUX)
    target_link_libraries(bson2 PUBLIC m rt)
endif()

file(GLOB _mongo_bson_pub_hdrs "${_mongo_dir}/src/libbson/src/bson/*.h")
list(FILTER _mongo_bson_pub_hdrs EXCLUDE REGEX "-private\\.h$")
tp_stage_files(bson-2.0/bson
    ${_mongo_bson_pub_hdrs}
    "${_mongo_gen_dir}/bson/bson/config.h"
    "${_mongo_gen_dir}/bson/bson/version.h"
)
tp_alias(bson::static bson2)

# --- mongoc2 (libmongoc2.a) --------------------------------------------------
set(_mongo_mongoc_srcs
    "${_mongo_dir}/src/libmongoc/src/mongoc/mcd-azure.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mcd-nsinfo.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mcd-rpc.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-aggregate.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-apm.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-array.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-async.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-async-cmd.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-buffer.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-bulk-operation.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-bulkwrite.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-change-stream.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-client.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-client-pool.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-client-session.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-client-side-encryption.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cluster.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cluster-aws.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cluster-cyrus.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cluster-oidc.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cluster-sasl.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cmd.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-collection.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-compression.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-counters.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-crypt.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-crypto.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-crypto-cng.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-crypto-common-crypto.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-crypto-openssl.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cursor.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cursor-array.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cursor-change-stream.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cursor-cmd.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cursor-find.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cyrus.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-database.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-deprioritized-servers.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-error.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-find-and-modify.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-flags.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-generation-map.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs-bucket.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs-bucket-file.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs-file.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs-file-list.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs-file-page.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-handshake.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-host-list.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-http.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-init.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-interrupt.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-jitter-source.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-linux-distro-scanner.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-list.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-log.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-log-and-monitor-private.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-memcmp.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-ocsp-cache.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-oidc-cache.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-oidc-callback.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-oidc-env.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-opcode.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-openssl.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-optional.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-opts.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-opts-helpers.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-queue.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-rand-cng.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-rand-common-crypto.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-rand-openssl.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-read-concern.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-read-prefs.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-retry-backoff-generator.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-retryable-cmd.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-rpc.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-sasl.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-scram.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-secure-channel.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-secure-transport.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-server-api.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-server-description.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-server-monitor.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-server-stream.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-set.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-shared.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-socket.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-ssl.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-buffered.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-file.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-gridfs.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-gridfs-download.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-gridfs-upload.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-socket.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-tls.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-tls-openssl.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-tls-openssl-bio.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-tls-secure-channel.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-tls-secure-transport.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-structured-log.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-timeout.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-topology.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-topology-background-monitoring.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-topology-description.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-topology-description-apm.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-topology-scanner.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-ts-pool.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-uri.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-util.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-version-functions.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-write-command.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-write-concern.c"
    "${_mongo_dir}/src/libmongoc/src/mongoc/service-gcp.c"
    # Bundled utf8proc (USE_BUNDLED_UTF8PROC=ON)
    "${_mongo_dir}/src/utf8proc-2.11.3/utf8proc.c"
    ${_mongo_common_srcs}
)

add_library(mongoc2 STATIC ${_mongo_mongoc_srcs})
set_target_properties(mongoc2 PROPERTIES
    OUTPUT_NAME "mongoc2"
    C_VISIBILITY_PRESET hidden
)
target_include_directories(mongoc2 BEFORE PRIVATE
    "${_mongo_gen_dir}/mongoc"
    "${_mongo_gen_dir}/bson"
    "${_mongo_gen_dir}/common"
    "${_mongo_dir}/src/libmongoc/src"
    "${_mongo_dir}/src/libbson/src"
    "${_mongo_dir}/src/common/src"
    "${_mongo_dir}/src/utf8proc-2.11.3"
    "${_mongo_dir}/src/uthash"
)
target_include_directories(mongoc2 SYSTEM PUBLIC "${TP_INCLUDE_DIR}/mongoc-2.0")
target_compile_definitions(mongoc2
    PRIVATE
        ${_mongo_common_defs}
        MONGOC_COMPILATION
        MCOMMON_NAME_PREFIX=_mongoc_mcommon
        UTF8PROC_STATIC
        HAVE_UNISTD_H
        HAVE_STDARG_H
    PUBLIC
        MONGOC_STATIC
)
target_link_libraries(mongoc2 PUBLIC
    bson2
    snappy
    zstd
    libz
    cyrus-sasl
    gssapi_krb5
    krb5
    k5crypto
    com_err
    krb5support
    openssl
    crypto
    Threads::Threads
    ${CMAKE_DL_LIBS}
    resolv
)
if (OS_LINUX)
    target_link_libraries(mongoc2 PUBLIC m rt)
endif()

set(_mongo_mongoc_pub_hdrs
    "${_mongo_gen_dir}/mongoc/mongoc/mongoc-config.h"
    "${_mongo_gen_dir}/mongoc/mongoc/mongoc-version.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-apm.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-bulk-operation.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-bulkwrite.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-change-stream.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-client.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-client-pool.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-client-session.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-client-side-encryption.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-collection.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-cursor.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-database.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-error.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-find-and-modify.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-flags.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs-bucket.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs-file.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs-file-list.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-gridfs-file-page.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-handshake.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-host-list.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-init.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-iovec.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-log.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-macros.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-oidc-callback.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-opcode.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-optional.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-prelude.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-rand.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-read-concern.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-read-prefs.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-server-api.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-server-description.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-sleep.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-socket.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-ssl.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-buffered.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-file.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-gridfs.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-socket.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-tls.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-stream-tls-openssl.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-structured-log.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-topology-description.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-uri.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-version-functions.h"
    "${_mongo_dir}/src/libmongoc/src/mongoc/mongoc-write-concern.h"
)
tp_stage_files(mongoc-2.0/mongoc ${_mongo_mongoc_pub_hdrs})
tp_alias(mongoc::static mongoc2)
