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

# Apache Thrift 0.24.0 C++ runtime libraries (thrift, thriftnb, thriftz).
# The uninstrumented thrift IDL compiler is built separately in host_tools.cmake
# as tp_thrift. Source membership follows lib/cpp/Makefile.am (matching
# build-thirdparty.sh's autotools build, which keeps TNonblockingServerSocket
# and TNonblockingSSLServerSocket in libthrift.a).

tp_require_source(THRIFT)
find_package(Threads REQUIRED)

set(_thrift_dir "${TP_THRIFT_DIR}")
set(_thrift_cpp_dir "${_thrift_dir}/lib/cpp/src")

function(_thrift_configure src_dir inc_dir)
    set(PACKAGE "thrift")
    set(PACKAGE_BUGREPORT "")
    set(PACKAGE_NAME "thrift")
    set(PACKAGE_TARNAME "thrift")
    set(PACKAGE_URL "")
    set(PACKAGE_VERSION "0.24.0")
    set(PACKAGE_STRING "thrift 0.24.0")

    set(HAVE_ARPA_INET_H 1)
    set(HAVE_FCNTL_H 1)
    set(HAVE_INTTYPES_H 1)
    set(HAVE_NETDB_H 1)
    set(HAVE_NETINET_IN_H 1)
    set(HAVE_SIGNAL_H 1)
    set(HAVE_STDINT_H 1)
    set(HAVE_UNISTD_H 1)
    set(HAVE_PTHREAD_H 1)
    set(HAVE_SYS_IOCTL_H 1)
    set(HAVE_SYS_PARAM_H 1)
    set(HAVE_SYS_RESOURCE_H 1)
    set(HAVE_SYS_SOCKET_H 1)
    set(HAVE_SYS_STAT_H 1)
    set(HAVE_SYS_UN_H 1)
    set(HAVE_POLL_H 1)
    set(HAVE_SYS_POLL_H 1)
    set(HAVE_SYS_SELECT_H 1)
    set(HAVE_SYS_TIME_H 1)
    set(HAVE_SCHED_H 1)
    set(HAVE_STRINGS_H 1)

    set(HAVE_GETHOSTBYNAME 1)
    set(HAVE_STRERROR_R 1)
    set(HAVE_SCHED_GET_PRIORITY_MAX 1)
    set(HAVE_SCHED_GET_PRIORITY_MIN 1)

    if (OS_LINUX)
        # Under _GNU_SOURCE on glibc, strerror_r returns char*; on macOS it is
        # XSI-compliant and returns int.
        set(STRERROR_R_CHAR_P 1)
        set(HAVE_GETHOSTBYNAME_R 1)
    endif()

    file(MAKE_DIRECTORY "${inc_dir}/thrift")
    configure_file(
        "${src_dir}/build/cmake/config.h.in"
        "${inc_dir}/thrift/config.h"
        NEWLINE_STYLE UNIX)
endfunction()

_thrift_configure("${_thrift_dir}" "${TP_INCLUDE_DIR}")

# Stage public headers matching the autotools install layout (all headers under
# lib/cpp/src/thrift except windows/).
file(GLOB _thrift_top_hdrs "${_thrift_cpp_dir}/thrift/*.h")
tp_stage_files(thrift ${_thrift_top_hdrs})
foreach (_thrift_sub IN ITEMS async concurrency processor protocol qt server transport)
    tp_stage_tree(
        "${_thrift_cpp_dir}/thrift/${_thrift_sub}"
        "thrift/${_thrift_sub}"
        PATTERNS "*.h" "*.tcc")
endforeach()

add_library(thrift STATIC
    "${_thrift_cpp_dir}/thrift/TApplicationException.cpp"
    "${_thrift_cpp_dir}/thrift/TOutput.cpp"
    "${_thrift_cpp_dir}/thrift/TUuid.cpp"
    "${_thrift_cpp_dir}/thrift/VirtualProfiling.cpp"
    "${_thrift_cpp_dir}/thrift/async/TAsyncChannel.cpp"
    "${_thrift_cpp_dir}/thrift/async/TAsyncProtocolProcessor.cpp"
    "${_thrift_cpp_dir}/thrift/async/TConcurrentClientSyncInfo.cpp"
    "${_thrift_cpp_dir}/thrift/concurrency/ThreadManager.cpp"
    "${_thrift_cpp_dir}/thrift/concurrency/TimerManager.cpp"
    "${_thrift_cpp_dir}/thrift/processor/PeekProcessor.cpp"
    "${_thrift_cpp_dir}/thrift/protocol/TDebugProtocol.cpp"
    "${_thrift_cpp_dir}/thrift/protocol/TJSONProtocol.cpp"
    "${_thrift_cpp_dir}/thrift/protocol/TBase64Utils.cpp"
    "${_thrift_cpp_dir}/thrift/protocol/TMultiplexedProtocol.cpp"
    "${_thrift_cpp_dir}/thrift/protocol/TProtocol.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TTransportException.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TFDTransport.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TFileTransport.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TSimpleFileTransport.cpp"
    "${_thrift_cpp_dir}/thrift/transport/THttpTransport.cpp"
    "${_thrift_cpp_dir}/thrift/transport/THttpClient.cpp"
    "${_thrift_cpp_dir}/thrift/transport/THttpServer.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TSocket.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TPipe.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TPipeServer.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TSSLSocket.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TSocketPool.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TServerSocket.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TSSLServerSocket.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TNonblockingServerSocket.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TNonblockingSSLServerSocket.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TTransportUtils.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TBufferTransports.cpp"
    "${_thrift_cpp_dir}/thrift/transport/TWebSocketServer.cpp"
    "${_thrift_cpp_dir}/thrift/transport/SocketCommon.cpp"
    "${_thrift_cpp_dir}/thrift/server/TConnectedClient.cpp"
    "${_thrift_cpp_dir}/thrift/server/TServer.cpp"
    "${_thrift_cpp_dir}/thrift/server/TServerFramework.cpp"
    "${_thrift_cpp_dir}/thrift/server/TSimpleServer.cpp"
    "${_thrift_cpp_dir}/thrift/server/TThreadPoolServer.cpp"
    "${_thrift_cpp_dir}/thrift/server/TThreadedServer.cpp"
    "${_thrift_cpp_dir}/thrift/concurrency/Mutex.cpp"
    "${_thrift_cpp_dir}/thrift/concurrency/ThreadFactory.cpp"
    "${_thrift_cpp_dir}/thrift/concurrency/Thread.cpp"
    "${_thrift_cpp_dir}/thrift/concurrency/Monitor.cpp")
target_include_directories(thrift BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_thrift_cpp_dir}")
target_include_directories(thrift SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(thrift
    PUBLIC THRIFT_STATIC_DEFINE
    PRIVATE __STDC_FORMAT_MACROS __STDC_LIMIT_MACROS)
target_link_libraries(thrift PUBLIC
    openssl
    crypto
    Boost::headers
    Threads::Threads)

add_library(thriftnb STATIC
    "${_thrift_cpp_dir}/thrift/server/TNonblockingServer.cpp"
    "${_thrift_cpp_dir}/thrift/async/TEvhttpServer.cpp"
    "${_thrift_cpp_dir}/thrift/async/TEvhttpClientChannel.cpp")
target_include_directories(thriftnb BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_thrift_cpp_dir}")
target_include_directories(thriftnb SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(thriftnb
    PUBLIC THRIFT_STATIC_DEFINE
    PRIVATE __STDC_FORMAT_MACROS __STDC_LIMIT_MACROS)
target_link_libraries(thriftnb PUBLIC thrift libevent)

add_library(thriftz STATIC
    "${_thrift_cpp_dir}/thrift/transport/TZlibTransport.cpp"
    "${_thrift_cpp_dir}/thrift/transport/THeaderTransport.cpp"
    "${_thrift_cpp_dir}/thrift/protocol/THeaderProtocol.cpp")
target_include_directories(thriftz BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_thrift_cpp_dir}")
target_include_directories(thriftz SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(thriftz
    PUBLIC THRIFT_STATIC_DEFINE
    PRIVATE __STDC_FORMAT_MACROS __STDC_LIMIT_MACROS)
target_link_libraries(thriftz PUBLIC thrift libz)

tp_alias(thrift::thrift thrift)
tp_alias(Thrift::thrift thrift)
tp_alias(thrift_static thrift)
tp_alias(thriftnb::thriftnb thriftnb)
tp_alias(thriftnb_static thriftnb)
tp_alias(thriftz::thriftz thriftz)
tp_alias(thriftz_static thriftz)

# Config stub for find_package(Thrift CONFIG) (complementing shims/FindThrift.cmake
# for module-mode find_package(Thrift) in Arrow's FindThriftAlt.cmake).
# Note: Do NOT define target thrift::compiler here because Arrow 24's
# FindThriftAlt.cmake unconditionally calls add_executable(thrift::compiler IMPORTED)
# when Thrift_FOUND is TRUE.
set(_thrift_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/thrift")
file(CONFIGURE OUTPUT "${_thrift_cmake_dir}/ThriftConfig.cmake" CONTENT [[
set(Thrift_FOUND TRUE)
set(THRIFT_FOUND TRUE)
set(Thrift_VERSION "0.24.0")
set(THRIFT_VERSION "0.24.0")
set(Thrift_INCLUDE_DIR "@TP_INCLUDE_DIR@")
set(Thrift_INCLUDE_DIRS "@TP_INCLUDE_DIR@")
set(THRIFT_INCLUDE_DIR "@TP_INCLUDE_DIR@")
set(THRIFT_INCLUDE_DIRS "@TP_INCLUDE_DIR@")
set(Thrift_LIBRARIES thrift::thrift)
set(THRIFT_LIBRARIES thrift::thrift)
set(THRIFT_LIBRARY thrift::thrift)
if (TARGET tp_thrift)
    get_target_property(THRIFT_COMPILER tp_thrift IMPORTED_LOCATION)
else()
    set(THRIFT_COMPILER "@TP_THRIFT_EXECUTABLE@")
endif()
set(Thrift_COMPILER "${THRIFT_COMPILER}")
set(Thrift_COMPILER_FOUND TRUE)
]] @ONLY)
file(CONFIGURE OUTPUT "${_thrift_cmake_dir}/ThriftConfigVersion.cmake" CONTENT [[
set(PACKAGE_VERSION "0.24.0")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(Thrift_DIR "${_thrift_cmake_dir}" CACHE PATH "" FORCE)

unset(_thrift_dir)
unset(_thrift_cpp_dir)
unset(_thrift_top_hdrs)
unset(_thrift_sub)
unset(_thrift_cmake_dir)
