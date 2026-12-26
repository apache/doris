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

# Redirect find_package(Boost) calls (including Boost_NO_BOOST_CMAKE=ON in
# Thrift, Arrow, Hyperscan, CLucene, libhdfs3) to the in-graph Boost targets.

if (TARGET Boost::headers)
    set(Boost_FOUND TRUE)
    set(BOOST_FOUND TRUE)
    set(Boost_VERSION "1.81.0")
    set(Boost_VERSION_STRING "1.81.0")
    set(Boost_VERSION_MACRO 108100)
    set(Boost_LIB_VERSION "1_81")
    set(Boost_MAJOR_VERSION 1)
    set(Boost_MINOR_VERSION 81)
    set(Boost_SUBMINOR_VERSION 0)

    set(_boost_inc "${TP_INCLUDE_DIR}")
    if (NOT _boost_inc)
        get_target_property(_boost_inc boost_headers INTERFACE_INCLUDE_DIRECTORIES)
    endif()
    set(Boost_INCLUDE_DIR "${_boost_inc}" CACHE PATH "" FORCE)
    set(Boost_INCLUDE_DIRS "${_boost_inc}")
    set(Boost_LIBRARY_DIRS "${CMAKE_BINARY_DIR}")

    set(Boost_LIBRARIES "")
    foreach (_boost_comp IN LISTS Boost_FIND_COMPONENTS)
        string(TOUPPER "${_boost_comp}" _boost_comp_uc)
        if (TARGET Boost::${_boost_comp})
            set(Boost_${_boost_comp}_FOUND TRUE)
            set(Boost_${_boost_comp_uc}_FOUND TRUE)
            set(Boost_${_boost_comp_uc}_LIBRARY Boost::${_boost_comp})
            set(Boost_${_boost_comp_uc}_LIBRARIES Boost::${_boost_comp})
            list(APPEND Boost_LIBRARIES Boost::${_boost_comp})
        else()
            set(Boost_${_boost_comp}_FOUND FALSE)
            set(Boost_${_boost_comp_uc}_FOUND FALSE)
        endif()
    endforeach()

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(Boost
        REQUIRED_VARS Boost_INCLUDE_DIR
        VERSION_VAR Boost_VERSION_STRING
        HANDLE_COMPONENTS)
endif()
