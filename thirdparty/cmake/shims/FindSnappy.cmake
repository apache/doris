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

# Redirect find_package(Snappy) calls (such as Arrow's FindSnappyAlt.cmake) to
# the in-graph Snappy::snappy-static target from thirdparty/snappy-cmake/CMakeLists.txt.

if (TARGET snappy)
    set(Snappy_FOUND TRUE)
    set(SNAPPY_FOUND TRUE)
    set(Snappy_VERSION "1.2.1")
    set(SNAPPY_VERSION "1.2.1")

    set(Snappy_INCLUDE_DIR "${TP_INCLUDE_DIR}")
    set(Snappy_INCLUDE_DIRS "${TP_INCLUDE_DIR}")
    set(SNAPPY_INCLUDE_DIR "${TP_INCLUDE_DIR}" CACHE PATH "" FORCE)
    set(SNAPPY_INCLUDE_DIRS "${TP_INCLUDE_DIR}")

    set(Snappy_LIBRARY Snappy::snappy-static)
    set(Snappy_LIBRARIES Snappy::snappy-static)
    set(SNAPPY_LIBRARY Snappy::snappy-static CACHE STRING "" FORCE)
    set(SNAPPY_LIBRARIES Snappy::snappy-static)
    set(SNAPPY_STATIC_LIB Snappy::snappy-static CACHE STRING "" FORCE)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(Snappy
        REQUIRED_VARS Snappy_LIBRARY Snappy_INCLUDE_DIR
        VERSION_VAR Snappy_VERSION)
endif()
