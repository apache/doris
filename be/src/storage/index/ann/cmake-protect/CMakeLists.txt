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

# Make sure compile check in doris will not break compilation of faiss and openblas
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -w")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -w")
find_package(OpenMP)
if (DORIS_SANITIZER_DYNAMIC_GLIBC)
    # Run FindOpenMP above before appending `-l:libc.so.6`, then pass it so
    # OpenBLAS's configure-time `getarch` binary binds dynamic getauxval@GLIBC_2.16.
    string(APPEND CMAKE_EXE_LINKER_FLAGS " -Wl,--no-as-needed,-l:libc.so.6,-l:libm.so.6")
endif()

set(BUILD_WITHOUT_LAPACK OFF CACHE BOOL "Disable LAPACK support in OpenBLAS")
set(NO_SHARED TRUE CACHE BOOL "Disable shared library in OpenBLAS")
set(C_LAPACK TRUE CACHE BOOL "Enable C interface for LAPACK in OpenBLAS")
set(USE_OPENMP TRUE CACHE BOOL "Enable OpenMP in OpenBLAS")
set(NOFORTRAN ON CACHE BOOL "Disable Fortran in OpenBLAS")
set(BUILD_STATIC_LIBS ON CACHE BOOL "Build static libraries in OpenBLAS")
set(BUILD_TESTING OFF CACHE BOOL "Build shared libraries in OpenBLAS")
set(BUILD_RELAPACK ON CACHE BOOL "Build relapack in OpenBLAS")
set(BUILD_BENCHMARKS OFF CACHE BOOL "Build benchmarks in OpenBLAS")
set(NO_LAPACK OFF CACHE BOOL "Disable LAPACK in OpenBLAS")
set(NO_CBLAS ON CACHE BOOL "Disable CBLAS in OpenBLAS")
set(NO_AVX512 ON CACHE BOOL "Disable AVX512 in OpenBLAS")

# Allow overriding DYNAMIC_ARCH from build.sh via ENABLE_DYNAMIC_ARCH variable.
# Under MSAN, force TARGET=GENERIC pure-C kernels so OpenBLAS never runs
# uninstrumented hand-written assembly that would leave output shadow poisoned.
if (CMAKE_BUILD_TYPE STREQUAL "MSAN")
    set(DYNAMIC_ARCH OFF CACHE BOOL "Disable runtime CPU detection in OpenBLAS under MSAN" FORCE)
    set(TARGET "GENERIC" CACHE STRING "Use pure-C OpenBLAS kernels under MSAN" FORCE)
elseif (OS_LINUX AND ARCH_AARCH64 AND NOT DEFINED TARGET AND NOT "${ARM_MARCH}" MATCHES "\\+sve")
    # Without DYNAMIC_ARCH, OpenBLAS's getarch picks SVE targets (e.g. NEOVERSEN2 /
    # NEOVERSEV1) on SVE-capable ARM64 hosts, which fails to compile under baseline
    # ARM_MARCH=armv8-a+crc and would emit non-portable SVE instructions.
    set(TARGET "ARMV8" CACHE STRING "Baseline ARMv8-A OpenBLAS target matching ARM_MARCH" FORCE)
elseif (DEFINED ENABLE_DYNAMIC_ARCH)
    if (NOT CMAKE_SYSTEM_NAME MATCHES "Darwin" AND NOT CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|arm64|ARM64")
        set(DYNAMIC_ARCH "${ENABLE_DYNAMIC_ARCH}" CACHE BOOL "Enable runtime CPU detection in OpenBLAS")
    endif ()
else()
    if (NOT CMAKE_SYSTEM_NAME MATCHES "Darwin" AND NOT CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|arm64|ARM64")
        set(DYNAMIC_ARCH ON CACHE BOOL "Enable runtime CPU detection in OpenBLAS")
    endif ()
endif ()
# Set FAISS_ENABLE_GPU OFF before including FAISS to prevent CUDA language detection
set(FAISS_ENABLE_GPU OFF CACHE BOOL "Enable GPU support in FAISS")
# EXCLUDE_FROM_ALL so that binary in openblas is not installed.
add_subdirectory(${PROJECT_SOURCE_DIR}/../contrib/openblas ${PROJECT_BINARY_DIR}/openblas EXCLUDE_FROM_ALL)

set(OPENBLAS_LIBRARY "${PROJECT_BINARY_DIR}/openblas/lib/libopenblas.a" CACHE PATH "Path to OpenBLAS build directory")
set(FAISS_ENABLE_MKL OFF CACHE BOOL "Disable MKL support in FAISS")
set(FAISS_ENABLE_PYTHON OFF CACHE BOOL "Disable Python support in FAISS")
set(FAISS_ENABLE_EXTRAS OFF CACHE BOOL "Disable FAISS extras")
set(BUILD_TESTING OFF CACHE BOOL "Disable FAISS testing")
if ((DEFINED USE_AVX2 AND NOT USE_AVX2) OR NOT ARCH_AMD64)
    set(FAISS_OPT_LEVEL "generic" CACHE STRING "FAISS CPU dispatch level" FORCE)
    set(NO_AVX2 ON CACHE BOOL "Disable AVX2 support in OpenBLAS" FORCE)
    set(NO_AVX ON CACHE BOOL "Disable AVX support in OpenBLAS" FORCE)
else()
    set(FAISS_OPT_LEVEL "avx2" CACHE STRING "FAISS CPU dispatch level" FORCE)
    set(NO_AVX OFF CACHE BOOL "Disable AVX support in OpenBLAS" FORCE)
    set(NO_AVX2 OFF CACHE BOOL "Disable AVX2 support in OpenBLAS" FORCE)
endif()

# EXCLUDE_FROM_ALL so that binary in faiss is not installed.
add_subdirectory(${PROJECT_SOURCE_DIR}/../contrib/faiss ${PROJECT_BINARY_DIR}/faiss EXCLUDE_FROM_ALL)
