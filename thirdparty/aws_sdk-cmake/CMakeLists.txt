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

# AWS SDK for C++ 1.11.221 + AWS CRT C/C++ + s2n-tls static build matching
# build_aws_sdk in build-thirdparty.sh:
#   BUILD_ONLY="core;s3;s3-crt;transfer;identity-management;sts;kinesis"
#   (plus cognito-identity required by aws-cpp-sdk-identity-management).
#
# Hand-written instead of tp_add_subdirectory because upstream
# aws-cpp-sdk-core/CMakeLists.txt writes VersionConfig.h and SDKConfig.h into
# CMAKE_CURRENT_SOURCE_DIR (mutating thirdparty/src), s2n runs configure-time
# try_compile probes linked against -lcrypto before our in-graph crypto target
# is built, and platform/linux.cmake runs C++ link checks that fail before
# instrumented libc++ exists under MSAN/TSAN.
#
# Targets:
#   CRT C:  aws-c-common, aws-c-sdkutils, aws-c-cal, aws-c-io,
#           aws-c-compression, aws-c-http, aws-c-auth, aws-c-mqtt,
#           aws-checksums, aws-c-event-stream, aws-c-s3
#   TLS:    s2n (on NOT OS_MACOSX; aliases: aws-s2n, AWS::s2n)
#   CRT++:  aws-crt-cpp
#   SDK++:  aws-cpp-sdk-core, aws-cpp-sdk-s3, aws-cpp-sdk-s3-crt,
#           aws-cpp-sdk-transfer, aws-cpp-sdk-sts,
#           aws-cpp-sdk-cognito-identity, aws-cpp-sdk-identity-management,
#           aws-cpp-sdk-kinesis
# Headers: <aws/**>, <smithy/**>, and (on NOT OS_MACOSX) <s2n.h>, <s2n/**>.

tp_require_source(AWS_SDK)
find_package(Threads REQUIRED)

set(_aws_dir "${TP_AWS_SDK_DIR}")
set(_aws_crt_cpp_dir "${_aws_dir}/crt/aws-crt-cpp")
set(_aws_crt_dir "${_aws_crt_cpp_dir}/crt")
set(_aws_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/aws_sdk")
set(_aws_gen_inc "${_aws_bin_dir}/gen/include")
set(_aws_unity_dir "${_aws_bin_dir}/unity")

file(MAKE_DIRECTORY
    "${_aws_gen_inc}/aws/common"
    "${_aws_gen_inc}/aws/crt"
    "${_aws_gen_inc}/aws/core"
    "${_aws_unity_dir}"
)

if (NOT EXISTS "${_aws_crt_cpp_dir}/CMakeLists.txt")
    message(FATAL_ERROR
        "AWS CRT sources are missing under ${_aws_crt_cpp_dir}.\n"
        "Run: bash thirdparty/download-thirdparty.sh AWS_SDK")
endif()

# Batch large generated service SDKs (s3, s3-crt, sts, kinesis, cognito-identity)
# into build-tree unity files, keeping *Client*.cpp separate just as upstream
# cmake/utilities.cmake enable_unity_build() does, so parallel builds finish in
# seconds without mutating thirdparty/src.
function(_aws_batch_unity _name _batch_size _in_var _out_var)
    set(_client_srcs "")
    set(_other_srcs "")
    foreach (_src IN LISTS ${_in_var})
        if (_src MATCHES "/source/.*Client([0-9]+)?\\.cpp$")
            list(APPEND _client_srcs "${_src}")
        else()
            list(APPEND _other_srcs "${_src}")
        endif()
    endforeach()

    set(_result ${_client_srcs})
    set(_idx 0)
    set(_batch_idx 0)
    set(_chunk "")
    foreach (_src IN LISTS _other_srcs)
        string(APPEND _chunk "#include \"${_src}\"\n")
        math(EXPR _idx "${_idx} + 1")
        if (_idx EQUAL _batch_size)
            set(_ub_file "${_aws_unity_dir}/ub_${_name}_${_batch_idx}.cpp")
            file(CONFIGURE OUTPUT "${_ub_file}" CONTENT "${_chunk}")
            list(APPEND _result "${_ub_file}")
            set(_chunk "")
            set(_idx 0)
            math(EXPR _batch_idx "${_batch_idx} + 1")
        endif()
    endforeach()
    if (NOT _chunk STREQUAL "")
        set(_ub_file "${_aws_unity_dir}/ub_${_name}_${_batch_idx}.cpp")
        file(CONFIGURE OUTPUT "${_ub_file}" CONTENT "${_chunk}")
        list(APPEND _result "${_ub_file}")
    endif()
    set(${_out_var} "${_result}" PARENT_SCOPE)
endfunction()

# --- Generated public headers (never written into thirdparty/src) ------------
function(_aws_generate_headers)
    set(AWS_HAVE_GCC_OVERFLOW_MATH_EXTENSIONS 1)
    if (CMAKE_BUILD_TYPE STREQUAL "MSAN")
        set(AWS_HAVE_GCC_INLINE_ASM 0)
    else()
        set(AWS_HAVE_GCC_INLINE_ASM 1)
    endif()
    set(AWS_HAVE_MSVC_INTRINSICS_X64 0)
    set(AWS_HAVE_POSIX_LARGE_FILE_SUPPORT 1)
    set(AWS_HAVE_EXECINFO 1)
    set(AWS_HAVE_WINAPI_DESKTOP 0)
    if (OS_LINUX)
        set(AWS_HAVE_LINUX_IF_LINK_H 1)
    else()
        set(AWS_HAVE_LINUX_IF_LINK_H 0)
    endif()
    configure_file(
        "${_aws_crt_dir}/aws-c-common/include/aws/common/config.h.in"
        "${_aws_gen_inc}/aws/common/config.h"
    )

    file(READ "${_aws_crt_cpp_dir}/VERSION" _crt_ver)
    string(STRIP "${_crt_ver}" _crt_ver)
    string(REPLACE "." ";" _crt_ver_parts "${_crt_ver}")
    list(GET _crt_ver_parts 0 PROJECT_VERSION_MAJOR)
    list(GET _crt_ver_parts 1 PROJECT_VERSION_MINOR)
    list(GET _crt_ver_parts 2 PROJECT_VERSION_PATCH)
    set(FULL_VERSION "${_crt_ver}")
    set(GIT_HASH "")
    configure_file(
        "${_aws_crt_cpp_dir}/include/aws/crt/Config.h.in"
        "${_aws_gen_inc}/aws/crt/Config.h"
        @ONLY
    )

    set(USE_AWS_MEMORY_MANAGEMENT OFF)
    configure_file(
        "${_aws_dir}/src/aws-cpp-sdk-core/include/aws/core/SDKConfig.h.in"
        "${_aws_gen_inc}/aws/core/SDKConfig.h"
    )
endfunction()

_aws_generate_headers()

set(_aws_crt_c_defs
    INTEL_NO_ITTNOTIFY_API
    HAVE_SYSCONF
)

# =============================================================================
# 1. aws-c-common
# =============================================================================
set(_aws_common_dir "${_aws_crt_dir}/aws-c-common")
file(GLOB _aws_common_srcs
    "${_aws_common_dir}/source/*.c"
    "${_aws_common_dir}/source/external/*.c"
    "${_aws_common_dir}/source/posix/*.c"
)
if (OS_LINUX)
    file(GLOB _aws_common_os_srcs "${_aws_common_dir}/source/linux/*.c")
elseif (OS_MACOSX)
    file(GLOB _aws_common_os_srcs "${_aws_common_dir}/source/darwin/*.c")
    list(APPEND _aws_common_os_srcs
        "${_aws_common_dir}/source/platform_fallback_stubs/system_info.c")
endif()
list(APPEND _aws_common_srcs ${_aws_common_os_srcs})

if (ARCH_AMD64 AND NOT CMAKE_BUILD_TYPE STREQUAL "MSAN")
    list(APPEND _aws_common_srcs
        "${_aws_common_dir}/source/arch/intel/cpuid.c"
        "${_aws_common_dir}/source/arch/intel/asm/cpuid.c"
    )
    if (USE_AVX2)
        list(APPEND _aws_common_srcs
            "${_aws_common_dir}/source/arch/intel/encoding_avx2.c")
        set_source_files_properties(
            "${_aws_common_dir}/source/arch/intel/encoding_avx2.c"
            PROPERTIES COMPILE_OPTIONS "-mavx;-mavx2"
        )
    endif()
elseif (ARCH_AARCH64 AND OS_LINUX)
    list(APPEND _aws_common_srcs
        "${_aws_common_dir}/source/arch/arm/asm/cpuid.c")
else()
    list(APPEND _aws_common_srcs
        "${_aws_common_dir}/source/arch/generic/cpuid.c")
endif()

add_library(aws-c-common STATIC ${_aws_common_srcs})
set_target_properties(aws-c-common PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-common BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_common_dir}/include"
)
target_include_directories(aws-c-common SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(aws-c-common PRIVATE
    ${_aws_crt_c_defs}
    CJSON_HIDE_SYMBOLS
)
if (ARCH_AMD64 AND USE_AVX2 AND NOT CMAKE_BUILD_TYPE STREQUAL "MSAN")
    target_compile_definitions(aws-c-common PRIVATE
        HAVE_AVX2_INTRINSICS
        HAVE_MM256_EXTRACT_EPI64
        USE_SIMD_ENCODING
    )
endif()
if (OS_LINUX)
    target_compile_definitions(aws-c-common PRIVATE
        _POSIX_C_SOURCE=200809L
        _XOPEN_SOURCE=500
        AWS_AFFINITY_METHOD=AWS_AFFINITY_METHOD_PTHREAD_ATTR
        AWS_PTHREAD_SETNAME_TAKES_2ARGS
        AWS_PTHREAD_GETNAME_TAKES_3ARGS
    )
    target_link_libraries(aws-c-common PUBLIC
        Threads::Threads ${CMAKE_DL_LIBS} m rt)
elseif (OS_MACOSX)
    target_compile_definitions(aws-c-common PRIVATE
        AWS_AFFINITY_METHOD=AWS_AFFINITY_METHOD_NONE
        AWS_PTHREAD_GETNAME_TAKES_3ARGS
    )
    target_link_libraries(aws-c-common PUBLIC
        Threads::Threads ${CMAKE_DL_LIBS} "-framework CoreFoundation")
endif()

file(GLOB _aws_common_hdrs
    "${_aws_common_dir}/include/aws/common/*.h"
    "${_aws_common_dir}/include/aws/common/*.inl"
)
file(GLOB _aws_common_posix_hdrs
    "${_aws_common_dir}/include/aws/common/posix/*.h"
    "${_aws_common_dir}/include/aws/common/posix/*.inl"
)
file(GLOB _aws_common_test_hdrs
    "${_aws_common_dir}/include/aws/testing/*.h"
)
tp_stage_files(aws/common ${_aws_common_hdrs} "${_aws_gen_inc}/aws/common/config.h")
tp_stage_files(aws/common/posix ${_aws_common_posix_hdrs})
tp_stage_files(aws/common/external "${_aws_common_dir}/include/aws/common/external/ittnotify.h")
tp_stage_files(aws/testing ${_aws_common_test_hdrs})
tp_alias(AWS::aws-c-common aws-c-common)

# =============================================================================
# 2. s2n (Linux / non-macOS; macOS uses Security.framework in aws-c-io/aws-c-cal)
# =============================================================================
if (NOT OS_MACOSX)
    set(_aws_s2n_dir "${_aws_crt_dir}/s2n")
    file(GLOB _aws_s2n_srcs
        "${_aws_s2n_dir}/crypto/*.c"
        "${_aws_s2n_dir}/error/*.c"
        "${_aws_s2n_dir}/pq-crypto/*.c"
        "${_aws_s2n_dir}/pq-crypto/kyber_r3/*.c"
        "${_aws_s2n_dir}/stuffer/*.c"
        "${_aws_s2n_dir}/utils/*.c"
    )
    file(GLOB_RECURSE _aws_s2n_tls_srcs "${_aws_s2n_dir}/tls/*.c")
    list(APPEND _aws_s2n_srcs ${_aws_s2n_tls_srcs})

    # Disable uninstrumented Kyber AVX2/BMI2 raw .S assembly under MSAN.
    set(_aws_s2n_kyber_asm OFF)
    if (ARCH_AMD64 AND NOT CMAKE_BUILD_TYPE STREQUAL "MSAN")
        set(_aws_s2n_kyber_asm ON)
        file(GLOB _aws_s2n_kyber_asm_srcs
            "${_aws_s2n_dir}/pq-crypto/kyber_r3/*_avx2.S")
        list(APPEND _aws_s2n_srcs ${_aws_s2n_kyber_asm_srcs})
        file(GLOB _aws_s2n_kyber_avx2_c_srcs
            "${_aws_s2n_dir}/pq-crypto/kyber_r3/*_avx2.c")
        set_source_files_properties(${_aws_s2n_kyber_avx2_c_srcs}
            PROPERTIES COMPILE_OPTIONS "-mavx2;-mavx;-mbmi2")
    endif()

    add_library(s2n STATIC ${_aws_s2n_srcs})
    target_include_directories(s2n BEFORE PRIVATE
        "${_aws_s2n_dir}"
        "${_aws_s2n_dir}/api"
    )
    target_compile_options(s2n PRIVATE
        $<$<COMPILE_LANGUAGE:C>:-std=gnu99>
        -fvisibility=hidden
        -Wa,--noexecstack
    )
    # Feature set matching OpenSSL 1.1.1s on glibc >= 2.17 Linux without
    # running configure-time try_compile link probes against host libcrypto.
    target_compile_definitions(s2n PRIVATE
        _POSIX_C_SOURCE=200809L
        S2N_EXPORTS
        S2N_ATOMIC_SUPPORTED
        S2N_CLOEXEC_SUPPORTED
        S2N_CLOEXEC_XOPEN_SUPPORTED
        S2N_CLONE_SUPPORTED
        S2N_DIAGNOSTICS_POP_SUPPORTED
        S2N_DIAGNOSTICS_PUSH_SUPPORTED
        S2N_EXECINFO_AVAILABLE
        S2N_STACKTRACE
        S2N_FALL_THROUGH_SUPPORTED
        S2N_FEATURES_AVAILABLE
        S2N_LIBCRYPTO_SUPPORTS_EVP_MD5_SHA1_HASH
        S2N_LIBCRYPTO_SUPPORTS_EVP_MD_CTX_SET_PKEY_CTX
        S2N_LIBCRYPTO_SUPPORTS_EVP_RC4
        S2N_LIBCRYPTO_SUPPORTS_FLAG_NO_CHECK_TIME
        S2N_LINUX_SENDFILE
        S2N_MADVISE_SUPPORTED
        S2N___RESTRICT__SUPPORTED
    )
    if (ARCH_AMD64)
        target_compile_definitions(s2n PRIVATE S2N_CPUID_AVAILABLE)
    endif()
    if (_aws_s2n_kyber_asm)
        target_compile_definitions(s2n PRIVATE S2N_KYBER512R3_AVX2_BMI2)
    endif()
    target_link_libraries(s2n PUBLIC
        crypto Threads::Threads ${CMAKE_DL_LIBS} rt m)

    file(GLOB _aws_s2n_unstable_hdrs "${_aws_s2n_dir}/api/unstable/*.h")
    tp_stage_files(. "${_aws_s2n_dir}/api/s2n.h")
    tp_stage_files(s2n/unstable ${_aws_s2n_unstable_hdrs})
    tp_alias(aws-s2n s2n)
    tp_alias(AWS::s2n s2n)
endif()

# =============================================================================
# 3. aws-c-sdkutils
# =============================================================================
set(_aws_sdkutils_dir "${_aws_crt_dir}/aws-c-sdkutils")
file(GLOB _aws_sdkutils_srcs "${_aws_sdkutils_dir}/source/*.c")
add_library(aws-c-sdkutils STATIC ${_aws_sdkutils_srcs})
set_target_properties(aws-c-sdkutils PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-sdkutils BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_sdkutils_dir}/include"
)
target_compile_definitions(aws-c-sdkutils PRIVATE ${_aws_crt_c_defs})
target_link_libraries(aws-c-sdkutils PUBLIC aws-c-common)
file(GLOB _aws_sdkutils_hdrs "${_aws_sdkutils_dir}/include/aws/sdkutils/*.h")
tp_stage_files(aws/sdkutils ${_aws_sdkutils_hdrs})
tp_alias(AWS::aws-c-sdkutils aws-c-sdkutils)

# =============================================================================
# 4. aws-c-cal
# =============================================================================
set(_aws_cal_dir "${_aws_crt_dir}/aws-c-cal")
file(GLOB _aws_cal_srcs "${_aws_cal_dir}/source/*.c")
if (OS_MACOSX)
    file(GLOB _aws_cal_os_srcs "${_aws_cal_dir}/source/darwin/*.c")
else()
    file(GLOB _aws_cal_os_srcs "${_aws_cal_dir}/source/unix/*.c")
endif()
list(APPEND _aws_cal_srcs ${_aws_cal_os_srcs})

add_library(aws-c-cal STATIC ${_aws_cal_srcs})
set_target_properties(aws-c-cal PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-cal BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_cal_dir}/include"
)
target_compile_definitions(aws-c-cal PRIVATE ${_aws_crt_c_defs})
if (OS_MACOSX)
    target_link_libraries(aws-c-cal PUBLIC aws-c-common "-framework Security")
else()
    target_link_libraries(aws-c-cal PUBLIC aws-c-common crypto Threads::Threads)
endif()
file(GLOB _aws_cal_hdrs "${_aws_cal_dir}/include/aws/cal/*.h")
tp_stage_files(aws/cal ${_aws_cal_hdrs})
tp_alias(AWS::aws-c-cal aws-c-cal)

# =============================================================================
# 5. aws-c-io
# =============================================================================
set(_aws_io_dir "${_aws_crt_dir}/aws-c-io")
file(GLOB _aws_io_srcs
    "${_aws_io_dir}/source/*.c"
    "${_aws_io_dir}/source/posix/*.c"
)
if (OS_MACOSX)
    file(GLOB _aws_io_os_srcs
        "${_aws_io_dir}/source/bsd/*.c"
        "${_aws_io_dir}/source/darwin/*.c"
    )
else()
    file(GLOB _aws_io_os_srcs
        "${_aws_io_dir}/source/linux/*.c"
        "${_aws_io_dir}/source/s2n/*.c"
    )
endif()
list(APPEND _aws_io_srcs ${_aws_io_os_srcs})

add_library(aws-c-io STATIC ${_aws_io_srcs})
set_target_properties(aws-c-io PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-io BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_io_dir}/include"
)
target_compile_definitions(aws-c-io PRIVATE ${_aws_crt_c_defs})
if (OS_MACOSX)
    target_compile_definitions(aws-c-io PUBLIC AWS_USE_KQUEUE)
    target_link_libraries(aws-c-io PUBLIC
        aws-c-common aws-c-cal "-framework Security")
else()
    target_compile_definitions(aws-c-io
        PRIVATE USE_S2N
        PUBLIC AWS_USE_EPOLL
    )
    target_link_libraries(aws-c-io PUBLIC aws-c-common aws-c-cal s2n)
endif()
file(GLOB _aws_io_hdrs "${_aws_io_dir}/include/aws/io/*.h")
file(GLOB _aws_io_test_hdrs "${_aws_io_dir}/include/aws/testing/*.h")
tp_stage_files(aws/io ${_aws_io_hdrs})
tp_stage_files(aws/testing ${_aws_io_test_hdrs})
tp_alias(AWS::aws-c-io aws-c-io)

# =============================================================================
# 6. aws-c-compression
# =============================================================================
set(_aws_comp_dir "${_aws_crt_dir}/aws-c-compression")
file(GLOB _aws_comp_srcs "${_aws_comp_dir}/source/*.c")
add_library(aws-c-compression STATIC ${_aws_comp_srcs})
set_target_properties(aws-c-compression PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-compression BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_comp_dir}/include"
)
target_compile_definitions(aws-c-compression PRIVATE ${_aws_crt_c_defs})
target_link_libraries(aws-c-compression PUBLIC aws-c-common)
file(GLOB _aws_comp_hdrs "${_aws_comp_dir}/include/aws/compression/*.h")
tp_stage_files(aws/compression ${_aws_comp_hdrs})
tp_alias(AWS::aws-c-compression aws-c-compression)

# =============================================================================
# 7. aws-c-http
# =============================================================================
set(_aws_http_dir "${_aws_crt_dir}/aws-c-http")
file(GLOB _aws_http_srcs "${_aws_http_dir}/source/*.c")
add_library(aws-c-http STATIC ${_aws_http_srcs})
set_target_properties(aws-c-http PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-http BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_http_dir}/include"
)
target_compile_definitions(aws-c-http PRIVATE ${_aws_crt_c_defs})
target_link_libraries(aws-c-http PUBLIC aws-c-io aws-c-compression)
file(GLOB _aws_http_hdrs "${_aws_http_dir}/include/aws/http/*.h")
tp_stage_files(aws/http ${_aws_http_hdrs})
tp_alias(AWS::aws-c-http aws-c-http)

# =============================================================================
# 8. aws-c-auth
# =============================================================================
set(_aws_auth_dir "${_aws_crt_dir}/aws-c-auth")
file(GLOB _aws_auth_srcs "${_aws_auth_dir}/source/*.c")
add_library(aws-c-auth STATIC ${_aws_auth_srcs})
set_target_properties(aws-c-auth PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-auth BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_auth_dir}/include"
)
target_compile_definitions(aws-c-auth PRIVATE
    ${_aws_crt_c_defs}
    CJSON_HIDE_SYMBOLS
)
target_link_libraries(aws-c-auth PUBLIC aws-c-sdkutils aws-c-cal aws-c-http)
file(GLOB _aws_auth_hdrs "${_aws_auth_dir}/include/aws/auth/*.h")
tp_stage_files(aws/auth ${_aws_auth_hdrs})
tp_alias(AWS::aws-c-auth aws-c-auth)

# =============================================================================
# 9. aws-c-mqtt
# =============================================================================
set(_aws_mqtt_dir "${_aws_crt_dir}/aws-c-mqtt")
file(GLOB _aws_mqtt_srcs
    "${_aws_mqtt_dir}/source/*.c"
    "${_aws_mqtt_dir}/source/v5/*.c"
)
add_library(aws-c-mqtt STATIC ${_aws_mqtt_srcs})
set_target_properties(aws-c-mqtt PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-mqtt BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_mqtt_dir}/include"
)
target_compile_definitions(aws-c-mqtt PRIVATE ${_aws_crt_c_defs})
target_link_libraries(aws-c-mqtt PUBLIC aws-c-http)
file(GLOB _aws_mqtt_hdrs "${_aws_mqtt_dir}/include/aws/mqtt/*.h")
file(GLOB _aws_mqtt5_hdrs "${_aws_mqtt_dir}/include/aws/mqtt/v5/*.h")
tp_stage_files(aws/mqtt ${_aws_mqtt_hdrs})
tp_stage_files(aws/mqtt/v5 ${_aws_mqtt5_hdrs})
tp_stage_files(aws/mqtt/private
    "${_aws_mqtt_dir}/include/aws/mqtt/private/mqtt_client_test_helper.h")
tp_alias(AWS::aws-c-mqtt aws-c-mqtt)

# =============================================================================
# 10. aws-checksums
# =============================================================================
set(_aws_checksums_dir "${_aws_crt_dir}/aws-checksums")
file(GLOB _aws_checksums_srcs "${_aws_checksums_dir}/source/*.c")
if (ARCH_AMD64 AND NOT CMAKE_BUILD_TYPE STREQUAL "MSAN")
    list(APPEND _aws_checksums_srcs
        "${_aws_checksums_dir}/source/intel/asm/crc32c_sse42_asm.c")
elseif (ARCH_AARCH64)
    list(APPEND _aws_checksums_srcs
        "${_aws_checksums_dir}/source/arm/crc32c_arm.c")
    set_source_files_properties(
        "${_aws_checksums_dir}/source/arm/crc32c_arm.c"
        PROPERTIES COMPILE_OPTIONS "-march=armv8-a+crc"
    )
else()
    list(APPEND _aws_checksums_srcs
        "${_aws_checksums_dir}/source/generic/crc32c_null.c")
endif()

add_library(aws-checksums STATIC ${_aws_checksums_srcs})
set_target_properties(aws-checksums PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-checksums BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_checksums_dir}/include"
)
target_compile_definitions(aws-checksums PRIVATE ${_aws_crt_c_defs})
target_link_libraries(aws-checksums PUBLIC aws-c-common)
file(GLOB _aws_checksums_hdrs "${_aws_checksums_dir}/include/aws/checksums/*.h")
tp_stage_files(aws/checksums ${_aws_checksums_hdrs})
tp_alias(AWS::aws-checksums aws-checksums)

# =============================================================================
# 11. aws-c-event-stream
# =============================================================================
set(_aws_evstream_dir "${_aws_crt_dir}/aws-c-event-stream")
file(GLOB _aws_evstream_srcs "${_aws_evstream_dir}/source/*.c")
add_library(aws-c-event-stream STATIC ${_aws_evstream_srcs})
set_target_properties(aws-c-event-stream PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-event-stream BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_evstream_dir}/include"
)
target_compile_definitions(aws-c-event-stream PRIVATE ${_aws_crt_c_defs})
target_link_libraries(aws-c-event-stream PUBLIC
    aws-c-io aws-c-common aws-checksums)
file(GLOB _aws_evstream_hdrs "${_aws_evstream_dir}/include/aws/event-stream/*.h")
tp_stage_files(aws/event-stream ${_aws_evstream_hdrs})
tp_alias(AWS::aws-c-event-stream aws-c-event-stream)

# =============================================================================
# 12. aws-c-s3
# =============================================================================
set(_aws_cs3_dir "${_aws_crt_dir}/aws-c-s3")
file(GLOB _aws_cs3_srcs "${_aws_cs3_dir}/source/*.c")
add_library(aws-c-s3 STATIC ${_aws_cs3_srcs})
set_target_properties(aws-c-s3 PROPERTIES C_STANDARD 99 C_STANDARD_REQUIRED ON)
target_include_directories(aws-c-s3 BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_cs3_dir}/include"
)
target_compile_definitions(aws-c-s3 PRIVATE
    ${_aws_crt_c_defs}
    CJSON_HIDE_SYMBOLS
)
target_link_libraries(aws-c-s3 PUBLIC aws-c-auth aws-checksums)
file(GLOB _aws_cs3_hdrs "${_aws_cs3_dir}/include/aws/s3/*.h")
tp_stage_files(aws/s3 ${_aws_cs3_hdrs})
tp_alias(AWS::aws-c-s3 aws-c-s3)

# =============================================================================
# 13. aws-crt-cpp
# =============================================================================
file(GLOB _aws_crt_cpp_srcs
    "${_aws_crt_cpp_dir}/source/*.cpp"
    "${_aws_crt_cpp_dir}/source/auth/*.cpp"
    "${_aws_crt_cpp_dir}/source/crypto/*.cpp"
    "${_aws_crt_cpp_dir}/source/endpoints/*.cpp"
    "${_aws_crt_cpp_dir}/source/external/*.cpp"
    "${_aws_crt_cpp_dir}/source/http/*.cpp"
    "${_aws_crt_cpp_dir}/source/io/*.cpp"
    "${_aws_crt_cpp_dir}/source/iot/*.cpp"
    "${_aws_crt_cpp_dir}/source/mqtt/*.cpp"
)
add_library(aws-crt-cpp STATIC ${_aws_crt_cpp_srcs})
target_include_directories(aws-crt-cpp BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_crt_cpp_dir}/include"
)
target_compile_definitions(aws-crt-cpp PRIVATE CJSON_HIDE_SYMBOLS)
target_link_libraries(aws-crt-cpp PUBLIC
    aws-c-http
    aws-c-mqtt
    aws-c-cal
    aws-c-auth
    aws-c-common
    aws-c-io
    aws-checksums
    aws-c-event-stream
    aws-c-s3
)

foreach (_aws_crt_sub IN ITEMS crt crt/auth crt/crypto crt/endpoints crt/http crt/io crt/mqtt iot)
    file(GLOB _aws_sub_hdrs "${_aws_crt_cpp_dir}/include/aws/${_aws_crt_sub}/*.h")
    tp_stage_files("aws/${_aws_crt_sub}" ${_aws_sub_hdrs})
endforeach()
tp_stage_files(aws/crt "${_aws_gen_inc}/aws/crt/Config.h")
tp_alias(AWS::aws-crt-cpp aws-crt-cpp)

# =============================================================================
# 14. aws-cpp-sdk-core + service SDKs
# =============================================================================
set(_aws_sdk_common_defs
    ENFORCE_TLS_V1_2
    ENABLED_ZLIB_REQUEST_COMPRESSION
    ENABLED_REQUEST_COMPRESSION
    AWS_TEST_REGION=US_EAST_1
    HAS_PATHCONF
    HAS_UMASK
    ENABLE_CURL_CLIENT
)
if (OS_MACOSX)
    list(APPEND _aws_sdk_common_defs PLATFORM_APPLE ENABLE_COMMONCRYPTO_ENCRYPTION)
else()
    list(APPEND _aws_sdk_common_defs PLATFORM_LINUX ENABLE_OPENSSL_ENCRYPTION)
endif()

set(_aws_core_dir "${_aws_dir}/src/aws-cpp-sdk-core")
file(GLOB _aws_core_srcs
    "${_aws_core_dir}/source/*.cpp"
    "${_aws_core_dir}/source/auth/*.cpp"
    "${_aws_core_dir}/source/auth/bearer-token-provider/*.cpp"
    "${_aws_core_dir}/source/auth/signer/*.cpp"
    "${_aws_core_dir}/source/auth/signer-provider/*.cpp"
    "${_aws_core_dir}/source/client/*.cpp"
    "${_aws_core_dir}/source/config/*.cpp"
    "${_aws_core_dir}/source/config/defaults/*.cpp"
    "${_aws_core_dir}/source/endpoint/*.cpp"
    "${_aws_core_dir}/source/endpoint/internal/*.cpp"
    "${_aws_core_dir}/source/external/cjson/*.cpp"
    "${_aws_core_dir}/source/external/tinyxml2/*.cpp"
    "${_aws_core_dir}/source/http/*.cpp"
    "${_aws_core_dir}/source/http/curl/*.cpp"
    "${_aws_core_dir}/source/http/standard/*.cpp"
    "${_aws_core_dir}/source/internal/*.cpp"
    "${_aws_core_dir}/source/monitoring/*.cpp"
    "${_aws_core_dir}/source/net/linux-shared/*.cpp"
    "${_aws_core_dir}/source/platform/linux-shared/*.cpp"
    "${_aws_core_dir}/source/smithy/*.cpp"
    "${_aws_core_dir}/source/smithy/tracing/*.cpp"
    "${_aws_core_dir}/source/utils/*.cpp"
    "${_aws_core_dir}/source/utils/base64/*.cpp"
    "${_aws_core_dir}/source/utils/component-registry/*.cpp"
    "${_aws_core_dir}/source/utils/crypto/*.cpp"
    "${_aws_core_dir}/source/utils/crypto/factory/*.cpp"
    "${_aws_core_dir}/source/utils/event/*.cpp"
    "${_aws_core_dir}/source/utils/json/*.cpp"
    "${_aws_core_dir}/source/utils/logging/*.cpp"
    "${_aws_core_dir}/source/utils/memory/*.cpp"
    "${_aws_core_dir}/source/utils/memory/stl/*.cpp"
    "${_aws_core_dir}/source/utils/stream/*.cpp"
    "${_aws_core_dir}/source/utils/threading/*.cpp"
    "${_aws_core_dir}/source/utils/xml/*.cpp"
)
if (OS_MACOSX)
    file(GLOB _aws_core_crypto_srcs
        "${_aws_core_dir}/source/utils/crypto/commoncrypto/*.cpp")
else()
    file(GLOB _aws_core_crypto_srcs
        "${_aws_core_dir}/source/utils/crypto/openssl/*.cpp")
endif()
list(APPEND _aws_core_srcs ${_aws_core_crypto_srcs})

add_library(aws-cpp-sdk-core STATIC ${_aws_core_srcs})
target_include_directories(aws-cpp-sdk-core BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_core_dir}/include"
    "${_aws_core_dir}/include/aws/core/platform/refs"
)
target_compile_options(aws-cpp-sdk-core PRIVATE
    $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>
)
target_compile_definitions(aws-cpp-sdk-core
    PRIVATE
        ${_aws_sdk_common_defs}
        ENABLE_CURL_LOGGING
        CURL_HAS_TLS_PROXY
    PUBLIC
        AWS_SDK_VERSION_MAJOR=1
        AWS_SDK_VERSION_MINOR=11
        AWS_SDK_VERSION_PATCH=221
)
target_link_libraries(aws-cpp-sdk-core PUBLIC
    aws-crt-cpp
    curl
    libz
    Threads::Threads
)
if (NOT OS_MACOSX)
    target_link_libraries(aws-cpp-sdk-core PUBLIC openssl crypto)
endif()

foreach (_aws_core_sub IN ITEMS
        core
        core/auth
        core/auth/bearer-token-provider
        core/auth/signer
        core/auth/signer-provider
        core/client
        core/config
        core/config/defaults
        core/endpoint
        core/endpoint/internal
        core/external/cjson
        core/external/tinyxml2
        core/http
        core/http/curl
        core/http/standard
        core/internal
        core/monitoring
        core/net
        core/platform
        core/utils
        core/utils/base64
        core/utils/component-registry
        core/utils/crypto
        core/utils/event
        core/utils/json
        core/utils/logging
        core/utils/memory
        core/utils/memory/stl
        core/utils/ratelimiter
        core/utils/stream
        core/utils/threading
        core/utils/xml)
    file(GLOB _aws_sub_hdrs "${_aws_core_dir}/include/aws/${_aws_core_sub}/*.h")
    tp_stage_files("aws/${_aws_core_sub}" ${_aws_sub_hdrs})
endforeach()
if (OS_MACOSX)
    file(GLOB _aws_core_crypto_hdrs
        "${_aws_core_dir}/include/aws/core/utils/crypto/commoncrypto/*.h")
    tp_stage_files(aws/core/utils/crypto/commoncrypto ${_aws_core_crypto_hdrs})
else()
    file(GLOB _aws_core_crypto_hdrs
        "${_aws_core_dir}/include/aws/core/utils/crypto/openssl/*.h")
    tp_stage_files(aws/core/utils/crypto/openssl ${_aws_core_crypto_hdrs})
endif()
tp_stage_files(aws/core "${_aws_gen_inc}/aws/core/SDKConfig.h")

file(GLOB _aws_smithy_hdrs "${_aws_core_dir}/include/smithy/*.h")
file(GLOB _aws_smithy_tracing_hdrs "${_aws_core_dir}/include/smithy/tracing/*.h")
tp_stage_files(smithy ${_aws_smithy_hdrs})
tp_stage_files(smithy/tracing ${_aws_smithy_tracing_hdrs})
tp_alias(AWS::aws-cpp-sdk-core aws-cpp-sdk-core)

# Helper for generated service SDKs under generated/src/aws-cpp-sdk-<svc>.
# Only source/model/*.cpp (~350 small generated files) are unity-batched; top-level
# source/*.cpp files stay separate TUs for fine-grained archive member extraction.
function(_aws_add_generated_sdk _svc _batch_size)
    set(_svc_dir "${_aws_dir}/generated/src/aws-cpp-sdk-${_svc}")
    file(GLOB _svc_top_srcs "${_svc_dir}/source/*.cpp")
    file(GLOB _svc_model_srcs "${_svc_dir}/source/model/*.cpp")
    list(SORT _svc_top_srcs)
    list(SORT _svc_model_srcs)
    _aws_batch_unity("${_svc}" "${_batch_size}" _svc_model_srcs _svc_batched_models)
    set(_svc_srcs ${_svc_top_srcs} ${_svc_batched_models})

    add_library("aws-cpp-sdk-${_svc}" STATIC ${_svc_srcs})
    target_include_directories("aws-cpp-sdk-${_svc}" BEFORE PRIVATE
        "${_aws_gen_inc}"
        "${_svc_dir}/include"
        "${_aws_core_dir}/include"
    )
    target_compile_options("aws-cpp-sdk-${_svc}" PRIVATE
        $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>
    )
    target_compile_definitions("aws-cpp-sdk-${_svc}" PRIVATE ${_aws_sdk_common_defs})
    target_link_libraries("aws-cpp-sdk-${_svc}" PUBLIC aws-cpp-sdk-core)

    file(GLOB _svc_hdrs "${_svc_dir}/include/aws/${_svc}/*.h")
    file(GLOB _svc_model_hdrs "${_svc_dir}/include/aws/${_svc}/model/*.h")
    tp_stage_files("aws/${_svc}" ${_svc_hdrs})
    tp_stage_files("aws/${_svc}/model" ${_svc_model_hdrs})
    tp_alias("AWS::aws-cpp-sdk-${_svc}" "aws-cpp-sdk-${_svc}")
endfunction()

_aws_add_generated_sdk(s3 24)
_aws_add_generated_sdk(s3-crt 24)
# Upstream generated non-const pointer globals (`const char *FOO = ...`) in
# both aws-cpp-sdk-s3 and aws-cpp-sdk-s3-crt without `static`; namespace s3-crt's
# file-local copies so linking both clients in one binary never collides.
set_source_files_properties(
    "${_aws_dir}/generated/src/aws-cpp-sdk-s3-crt/source/S3ExpressSigner.cpp"
    "${_aws_dir}/generated/src/aws-cpp-sdk-s3-crt/source/S3ExpressSignerProvider.cpp"
    PROPERTIES COMPILE_DEFINITIONS
        "S3_EXPRESS_SIGNER_NAME=S3CRT_EXPRESS_SIGNER_NAME;S3_EXPRESS_HEADER=S3CRT_EXPRESS_HEADER;S3_EXPRESS_QUERY_PARAM=S3CRT_EXPRESS_QUERY_PARAM;S3_EXPRESS_SERVICE_NAME=S3CRT_EXPRESS_SERVICE_NAME;CLASS_TAG=S3CRT_EXPRESS_CLASS_TAG"
)
_aws_add_generated_sdk(sts 24)
_aws_add_generated_sdk(kinesis 24)
_aws_add_generated_sdk(cognito-identity 24)

# --- aws-cpp-sdk-transfer ----------------------------------------------------
set(_aws_transfer_dir "${_aws_dir}/src/aws-cpp-sdk-transfer")
file(GLOB _aws_transfer_srcs "${_aws_transfer_dir}/source/transfer/*.cpp")
add_library(aws-cpp-sdk-transfer STATIC ${_aws_transfer_srcs})
target_include_directories(aws-cpp-sdk-transfer BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_transfer_dir}/include"
    "${_aws_dir}/generated/src/aws-cpp-sdk-s3/include"
    "${_aws_core_dir}/include"
)
target_compile_options(aws-cpp-sdk-transfer PRIVATE
    $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>
)
target_compile_definitions(aws-cpp-sdk-transfer PRIVATE ${_aws_sdk_common_defs})
target_link_libraries(aws-cpp-sdk-transfer PUBLIC
    aws-cpp-sdk-s3
    aws-cpp-sdk-core
)
file(GLOB _aws_transfer_hdrs "${_aws_transfer_dir}/include/aws/transfer/*.h")
tp_stage_files(aws/transfer ${_aws_transfer_hdrs})
tp_alias(AWS::aws-cpp-sdk-transfer aws-cpp-sdk-transfer)

# --- aws-cpp-sdk-identity-management -----------------------------------------
set(_aws_idmgmt_dir "${_aws_dir}/src/aws-cpp-sdk-identity-management")
file(GLOB _aws_idmgmt_srcs "${_aws_idmgmt_dir}/source/auth/*.cpp")
add_library(aws-cpp-sdk-identity-management STATIC ${_aws_idmgmt_srcs})
target_include_directories(aws-cpp-sdk-identity-management BEFORE PRIVATE
    "${_aws_gen_inc}"
    "${_aws_idmgmt_dir}/include"
    "${_aws_dir}/generated/src/aws-cpp-sdk-cognito-identity/include"
    "${_aws_dir}/generated/src/aws-cpp-sdk-sts/include"
    "${_aws_core_dir}/include"
)
target_compile_options(aws-cpp-sdk-identity-management PRIVATE
    $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>
)
target_compile_definitions(aws-cpp-sdk-identity-management PRIVATE ${_aws_sdk_common_defs})
target_link_libraries(aws-cpp-sdk-identity-management PUBLIC
    aws-cpp-sdk-cognito-identity
    aws-cpp-sdk-sts
    aws-cpp-sdk-core
)
file(GLOB _aws_idmgmt_hdrs "${_aws_idmgmt_dir}/include/aws/identity-management/*.h")
file(GLOB _aws_idmgmt_auth_hdrs "${_aws_idmgmt_dir}/include/aws/identity-management/auth/*.h")
tp_stage_files(aws/identity-management ${_aws_idmgmt_hdrs})
tp_stage_files(aws/identity-management/auth ${_aws_idmgmt_auth_hdrs})
tp_alias(AWS::aws-cpp-sdk-identity-management aws-cpp-sdk-identity-management)
