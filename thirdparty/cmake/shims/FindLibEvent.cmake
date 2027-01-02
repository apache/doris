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

# Redirect find_package(LibEvent) calls from upstream CMake projects to the
# in-graph libevent targets defined by thirdparty/libevent-cmake/CMakeLists.txt.

if (TARGET libevent)
    set(_libevent_shim_inc "${TP_INCLUDE_DIR}")
    if (NOT _libevent_shim_inc)
        get_target_property(_libevent_shim_inc libevent INTERFACE_INCLUDE_DIRECTORIES)
    endif()

    set(LibEvent_FOUND TRUE)
    set(Libevent_FOUND TRUE)
    set(LIBEVENT_FOUND TRUE)
    set(LibEvent_VERSION "2.1.12")
    set(Libevent_VERSION "2.1.12")
    set(LIBEVENT_VERSION "2.1.12")

    set(LibEvent_INCLUDE_DIR "${_libevent_shim_inc}")
    set(LibEvent_INCLUDE_DIRS "${_libevent_shim_inc}")
    set(LIBEVENT_INCLUDE_DIR "${_libevent_shim_inc}")
    set(LIBEVENT_INCLUDE_DIRS "${_libevent_shim_inc}")

    set(_libevent_shim_libs "")
    if (LibEvent_FIND_COMPONENTS)
        foreach (_le_comp IN LISTS LibEvent_FIND_COMPONENTS)
            if (TARGET libevent::${_le_comp})
                set(LibEvent_${_le_comp}_FOUND TRUE)
                set(Libevent_${_le_comp}_FOUND TRUE)
                set(LIBEVENT_${_le_comp}_FOUND TRUE)
                list(APPEND _libevent_shim_libs libevent::${_le_comp})
            else()
                set(LibEvent_${_le_comp}_FOUND FALSE)
                set(Libevent_${_le_comp}_FOUND FALSE)
                set(LIBEVENT_${_le_comp}_FOUND FALSE)
            endif()
        endforeach()
    else()
        set(_libevent_shim_libs libevent)
    endif()

    set(LibEvent_LIBRARY ${_libevent_shim_libs})
    set(LibEvent_LIBRARIES ${_libevent_shim_libs})
    set(LIBEVENT_LIBRARY ${_libevent_shim_libs})
    set(LIBEVENT_LIBRARIES ${_libevent_shim_libs})
    set(LIBEVENT_STATIC_LIB libevent)

    unset(_libevent_shim_inc)
    unset(_libevent_shim_libs)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(LibEvent
        REQUIRED_VARS LIBEVENT_LIBRARY LIBEVENT_INCLUDE_DIR
        VERSION_VAR LIBEVENT_VERSION
        HANDLE_COMPONENTS)
endif()
