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

# Redirect find_package(OpenMP) to our in-graph LLVM OpenMP runtime (doris_omp,
# plus LLVM Archer doris_omp_archer under TSAN) whenever openmp.cmake built it
# (MSAN and TSAN on Linux). Otherwise forward to CMake's built-in FindOpenMP so
# RELEASE, DEBUG, ASAN, LSAN, UBSAN, and macOS builds keep toolchain OpenMP.

if (TARGET doris_omp)
    if (DEFINED TP_INCLUDE_DIR AND TP_INCLUDE_DIR)
        set(_omp_shim_inc "${TP_INCLUDE_DIR}")
    else()
        set(_omp_shim_inc "${THIRDPARTY_DIR}/include")
    endif()

    set(OpenMP_FOUND TRUE)
    foreach (_omp_lang IN ITEMS C CXX)
        set(OpenMP_${_omp_lang}_FOUND TRUE)
        set(OpenMP_${_omp_lang}_FLAGS "-fopenmp" CACHE STRING "" FORCE)
        set(OpenMP_${_omp_lang}_INCLUDE_DIRS "${_omp_shim_inc}")
        set(OpenMP_${_omp_lang}_LIB_NAMES "doris_omp" CACHE STRING "" FORCE)
        set(OpenMP_${_omp_lang}_LIBRARIES doris_omp)
        set(OpenMP_${_omp_lang}_VERSION "5.0")
        set(OpenMP_${_omp_lang}_VERSION_MAJOR 5)
        set(OpenMP_${_omp_lang}_VERSION_MINOR 0)
        set(OpenMP_${_omp_lang}_SPEC_DATE "201611")

        if (NOT TARGET OpenMP::OpenMP_${_omp_lang})
            add_library(OpenMP::OpenMP_${_omp_lang} INTERFACE IMPORTED)
            set_target_properties(OpenMP::OpenMP_${_omp_lang} PROPERTIES
                INTERFACE_COMPILE_OPTIONS "-fopenmp"
                INTERFACE_INCLUDE_DIRECTORIES "${_omp_shim_inc}")
            if (TARGET doris_omp_archer)
                # Force-pull strong ompt_start_tool from libdoris_omp_archer.a
                # once so libomp's weak ompt_start_tool resolves to Archer in-process.
                set_target_properties(OpenMP::OpenMP_${_omp_lang} PROPERTIES
                    INTERFACE_LINK_LIBRARIES "doris_omp_archer;doris_omp;pthread;dl;m"
                    INTERFACE_LINK_OPTIONS "LINKER:-u,ompt_start_tool")
            else()
                set_target_properties(OpenMP::OpenMP_${_omp_lang} PROPERTIES
                    INTERFACE_LINK_LIBRARIES "doris_omp;pthread;dl;m")
            endif()
        endif()
    endforeach()
    set(OpenMP_doris_omp_LIBRARY doris_omp CACHE STRING "" FORCE)
    unset(_omp_shim_inc)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(OpenMP
        REQUIRED_VARS OpenMP_C_FLAGS OpenMP_CXX_FLAGS
        VERSION_VAR OpenMP_CXX_VERSION
        HANDLE_COMPONENTS)
else()
    # Forget the values that the branch above cached before a change of the build mode.
    if (OpenMP_doris_omp_LIBRARY)
        foreach (_omp_lang IN ITEMS C CXX)
            unset(OpenMP_${_omp_lang}_FLAGS CACHE)
            unset(OpenMP_${_omp_lang}_LIB_NAMES CACHE)
        endforeach()
        unset(OpenMP_doris_omp_LIBRARY CACHE)
    endif()
    include("${CMAKE_ROOT}/Modules/FindOpenMP.cmake")
endif()
