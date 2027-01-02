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

# Isolated directory scope for adbc_driver_jni.
#
# libadbc_driver_jni.{so,dylib} is dlopened inside FE's uninstrumented Java JVM
# process, never inside BE. When CMAKE_BUILD_TYPE is ASAN/TSAN/MSAN, keeping
# sanitizer flags or DORIS_LIBCXX_CXX_FLAGS (-nostdinc++ + instrumented libc++)
# would leave unresolved __asan_*/__msan_*/__tsan_*/std::__1::* symbols at
# dlopen time in java. Stripping those flags in this child directory scope
# keeps the parent thirdparty scope untouched.

if (DORIS_LIBCXX_CXX_FLAGS)
    string(REPLACE "${DORIS_LIBCXX_CXX_FLAGS}" "" CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
endif()
if (TP_MODE_SANITIZE_FLAGS)
    string(REPLACE "${TP_MODE_SANITIZE_FLAGS}" "" CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
    string(REPLACE "${TP_MODE_SANITIZE_FLAGS}" "" CMAKE_C_FLAGS "${CMAKE_C_FLAGS}")
endif()

if (OS_MACOSX)
    set(_arrow_adbc_jni_md_dir "darwin")
else()
    set(_arrow_adbc_jni_md_dir "linux")
endif()

add_library(adbc_driver_jni SHARED
    "${_arrow_adbc_dir}/java/driver/jni/src/main/cpp/jni_wrapper.cc"
    ${_arrow_adbc_mgr_srcs})
set_target_properties(adbc_driver_jni PROPERTIES
    OUTPUT_NAME adbc_driver_jni
    LIBRARY_OUTPUT_DIRECTORY "${_arrow_adbc_lib64_dir}")
target_include_directories(adbc_driver_jni BEFORE PRIVATE
    "${_arrow_adbc_java_home}/include"
    "${_arrow_adbc_java_home}/include/${_arrow_adbc_jni_md_dir}"
    "${_arrow_adbc_dir}/java/driver/jni/doris_generated"
    "${_arrow_adbc_dir}/c"
    "${_arrow_adbc_dir}/c/include"
    "${_arrow_adbc_dir}/c/vendor"
    "${_arrow_adbc_dir}/c/driver")
target_compile_definitions(adbc_driver_jni PRIVATE
    ADBC_EXPORTING
    ADBC_CONDA_BUILD=0)
target_compile_options(adbc_driver_jni PRIVATE -fno-sanitize=all)
target_link_options(adbc_driver_jni PRIVATE -fno-sanitize=all)
if (OS_LINUX)
    # Match build-thirdparty.sh: link libstdc++/libgcc statically so the JNI
    # bridge does not depend on host GLIBCXX_3.4.31+ at runtime.
    target_link_options(adbc_driver_jni PRIVATE -static-libstdc++ -static-libgcc)
endif()
target_link_libraries(adbc_driver_jni PRIVATE ${CMAKE_DL_LIBS})
