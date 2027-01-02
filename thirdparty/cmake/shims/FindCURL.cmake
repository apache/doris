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

# Redirect find_package(CURL) calls from upstream CMake projects (aws-sdk,
# azure-sdk, google-cloud-cpp, ali-sdk, oss-sdk, librdkafka) to the in-graph
# curl (libcurl.a) target.

if (TARGET curl)
    set(CURL_FOUND TRUE)
    set(CURL_VERSION "8.2.1")
    set(CURL_VERSION_STRING "8.2.1")

    set(_curl_inc "${TP_INCLUDE_DIR}")
    if (NOT _curl_inc)
        get_target_property(_curl_inc curl INTERFACE_INCLUDE_DIRECTORIES)
    endif()
    set(CURL_INCLUDE_DIR "${_curl_inc}")
    set(CURL_INCLUDE_DIRS "${_curl_inc}")
    set(CURL_LIBRARY curl)
    set(CURL_LIBRARIES curl)

    if (NOT TARGET CURL::libcurl)
        add_library(CURL::libcurl ALIAS curl)
    endif()

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(CURL
        REQUIRED_VARS CURL_LIBRARY CURL_INCLUDE_DIR
        VERSION_VAR CURL_VERSION_STRING)
endif()
