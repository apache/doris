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

# Redirect find_package(OpenSSL) calls from upstream CMake projects to the
# in-graph openssl (libssl.a) and crypto (libcrypto.a) targets.

if (TARGET openssl AND TARGET crypto)
    set(OpenSSL_FOUND TRUE)
    set(OPENSSL_FOUND TRUE)
    set(OPENSSL_VERSION "1.1.1s")
    set(OPENSSL_VERSION_MAJOR 1)
    set(OPENSSL_VERSION_MINOR 1)
    set(OPENSSL_VERSION_FIX 1)

    set(_openssl_inc "${TP_INCLUDE_DIR}")
    if (NOT _openssl_inc)
        get_target_property(_openssl_inc crypto INTERFACE_INCLUDE_DIRECTORIES)
    endif()
    set(OPENSSL_INCLUDE_DIR "${_openssl_inc}")
    set(OPENSSL_INCLUDE_DIRS "${_openssl_inc}")

    set(OPENSSL_CRYPTO_LIBRARY crypto)
    set(OPENSSL_CRYPTO_LIBRARIES crypto)
    set(OPENSSL_SSL_LIBRARY openssl)
    set(OPENSSL_SSL_LIBRARIES openssl)
    set(OPENSSL_LIBRARIES openssl crypto)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(OpenSSL
        REQUIRED_VARS OPENSSL_CRYPTO_LIBRARY OPENSSL_SSL_LIBRARY OPENSSL_INCLUDE_DIR
        VERSION_VAR OPENSSL_VERSION)
endif()
