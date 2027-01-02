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

# Redirect find_package(LibXml2) calls from upstream CMake projects (azure-sdk,
# etc.) to the in-graph xml2 (libxml2.a) target.

if (TARGET xml2)
    set(LibXml2_FOUND TRUE)
    set(LIBXML2_FOUND TRUE)
    set(LIBXML2_VERSION_STRING "2.9.10")

    set(_libxml2_inc "${TP_INCLUDE_DIR}/libxml2")
    set(LIBXML2_INCLUDE_DIR "${_libxml2_inc}")
    set(LIBXML2_INCLUDE_DIRS "${_libxml2_inc}")
    set(LIBXML2_LIBRARY xml2)
    set(LIBXML2_LIBRARIES xml2)
    set(LIBXML2_DEFINITIONS "-DLIBXML_STATIC")

    if (NOT TARGET LibXml2::LibXml2)
        add_library(LibXml2::LibXml2 ALIAS xml2)
    endif()

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(LibXml2
        REQUIRED_VARS LIBXML2_LIBRARY LIBXML2_INCLUDE_DIR
        VERSION_VAR LIBXML2_VERSION_STRING)
endif()
