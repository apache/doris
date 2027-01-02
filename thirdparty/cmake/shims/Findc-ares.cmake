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

# Redirect find_package(c-ares) calls from upstream CMake projects (Arrow,
# gRPC, google-cloud-cpp) to the in-graph cares (c-ares::cares) target.

if (TARGET cares)
    set(_cares_shim_inc "${TP_INCLUDE_DIR}")
    if (NOT _cares_shim_inc)
        get_target_property(_cares_shim_inc cares INTERFACE_INCLUDE_DIRECTORIES)
    endif()

    set(c-ares_FOUND TRUE)
    set(CARES_FOUND TRUE)
    set(c-ares_VERSION "1.19.1")

    set(c-ares_INCLUDE_DIR "${_cares_shim_inc}")
    set(c-ares_INCLUDE_DIRS "${_cares_shim_inc}")
    set(c-ares_LIBRARY c-ares::cares)
    set(c-ares_LIBRARIES c-ares::cares)
    set(c-ares_STATIC_LIBRARY c-ares::cares_static)

    set(CARES_INCLUDE_DIR "${_cares_shim_inc}")
    set(CARES_LIBRARY c-ares::cares)
    set(CARES_LIBRARIES c-ares::cares)
    unset(_cares_shim_inc)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(c-ares
        REQUIRED_VARS c-ares_LIBRARY c-ares_INCLUDE_DIR
        VERSION_VAR c-ares_VERSION)
endif()
