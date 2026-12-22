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

# Redirect find_package(ICU) calls from upstream CMake projects to the
# in-graph icui18n, icuuc, icudata, and icuio targets.

if (TARGET icuuc AND TARGET icui18n AND TARGET icudata)
    set(ICU_FOUND TRUE)
    set(ICU_VERSION "69.1")
    set(ICU_MAJOR_VERSION 69)
    set(ICU_MINOR_VERSION 1)

    set(_icu_inc "${TP_INCLUDE_DIR}")
    if (NOT _icu_inc)
        get_target_property(_icu_inc icuuc INTERFACE_INCLUDE_DIRECTORIES)
    endif()
    set(ICU_INCLUDE_DIR "${_icu_inc}")
    set(ICU_INCLUDE_DIRS "${_icu_inc}")

    set(ICU_DATA_FOUND TRUE)
    set(ICU_UC_FOUND TRUE)
    set(ICU_I18N_FOUND TRUE)
    set(ICU_DATA_LIBRARY icudata)
    set(ICU_DATA_LIBRARIES icudata)
    set(ICU_UC_LIBRARY icuuc)
    set(ICU_UC_LIBRARIES icuuc)
    set(ICU_I18N_LIBRARY icui18n)
    set(ICU_I18N_LIBRARIES icui18n)

    if (TARGET icuio)
        set(ICU_IO_FOUND TRUE)
        set(ICU_IO_LIBRARY icuio)
        set(ICU_IO_LIBRARIES icuio)
    endif()

    set(ICU_LIBRARIES "")
    if (ICU_FIND_COMPONENTS)
        foreach (_icu_c IN LISTS ICU_FIND_COMPONENTS)
            string(TOUPPER "${_icu_c}" _icu_uc_name)
            if (TARGET ICU::${_icu_c})
                set(ICU_${_icu_c}_FOUND TRUE)
                set(ICU_${_icu_uc_name}_FOUND TRUE)
                list(APPEND ICU_LIBRARIES ICU::${_icu_c})
            endif()
        endforeach()
    else()
        set(ICU_LIBRARIES icui18n icuuc icudata)
    endif()

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(ICU
        REQUIRED_VARS ICU_INCLUDE_DIRS ICU_LIBRARIES
        VERSION_VAR ICU_VERSION
        HANDLE_COMPONENTS)
endif()
