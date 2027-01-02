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

# libevent 2.1.12 (doris-thirdparty-libevent-2.1.12.1).
# Hand-written targets keep Linux binaries compatible with the GLIBC_2.17
# baseline: upstream CMake probes the build host and enables getrandom()
# (<sys/random.h>, GLIBC_2.25) and arc4random() (GLIBC_2.36) on modern Linux.

tp_require_source(LIBEVENT)
find_package(Threads REQUIRED)

set(_libevent_dir "${TP_LIBEVENT_DIR}")
set(_libevent_priv_dir "${CMAKE_CURRENT_BINARY_DIR}/libevent")

function(_libevent_configure src_dir priv_dir inc_dir)
    set(EVENT_NUMERIC_VERSION "0x02010c00")
    set(EVENT_PACKAGE_VERSION "2.1.12")
    set(EVENT_VERSION_MAJOR 2)
    set(EVENT_VERSION_MINOR 1)
    set(EVENT_VERSION_PATCH 12)
    set(EVENT_VERSION "2.1.12-stable")

    set(EVENT__DNS_USE_CPU_CLOCK_FOR_ID 1)
    set(EVENT__HAVE_ARPA_INET_H 1)
    set(EVENT__HAVE_CLOCK_GETTIME 1)
    set(EVENT__HAVE_NETDB_H 1)
    set(EVENT__HAVE_FD_MASK 1)
    set(EVENT__HAVE_TAILQFOREACH 1)
    set(EVENT__HAVE_DLFCN_H 1)
    set(EVENT__HAVE_ERRNO_H 1)
    set(EVENT__HAVE_FCNTL 1)
    set(EVENT__HAVE_FCNTL_H 1)
    set(EVENT__HAVE_GETADDRINFO 1)
    set(EVENT__HAVE_GETEGID 1)
    set(EVENT__HAVE_GETEUID 1)
    set(EVENT__HAVE_GETIFADDRS 1)
    set(EVENT__HAVE_GETNAMEINFO 1)
    set(EVENT__HAVE_GETPROTOBYNUMBER 1)
    set(EVENT__HAVE_GETSERVBYNAME 1)
    set(EVENT__HAVE_GETTIMEOFDAY 1)
    set(EVENT__HAVE_IFADDRS_H 1)
    set(EVENT__HAVE_INET_NTOP 1)
    set(EVENT__HAVE_INET_PTON 1)
    set(EVENT__HAVE_INTTYPES_H 1)
    set(EVENT__HAVE_MEMORY_H 1)
    set(EVENT__HAVE_MMAP 1)
    set(EVENT__HAVE_NANOSLEEP 1)
    set(EVENT__HAVE_USLEEP 1)
    set(EVENT__HAVE_NETINET_IN_H 1)
    set(EVENT__HAVE_NETINET_TCP_H 1)
    set(EVENT__HAVE_SYS_UN_H 1)
    set(EVENT__HAVE_OPENSSL 1)
    set(EVENT__HAVE_PIPE 1)
    set(EVENT__HAVE_POLL 1)
    set(EVENT__HAVE_POLL_H 1)
    set(EVENT__HAVE_PTHREADS 1)
    set(EVENT__HAVE_PUTENV 1)
    set(EVENT__HAVE_SA_FAMILY_T 1)
    set(EVENT__HAVE_SELECT 1)
    set(EVENT__HAVE_SETENV 1)
    set(EVENT__HAVE_SETFD 1)
    set(EVENT__HAVE_SETRLIMIT 1)
    set(EVENT__HAVE_SENDFILE 1)
    set(EVENT__HAVE_SIGACTION 1)
    set(EVENT__HAVE_SIGNAL 1)
    set(EVENT__HAVE_STDARG_H 1)
    set(EVENT__HAVE_STDDEF_H 1)
    set(EVENT__HAVE_STDINT_H 1)
    set(EVENT__HAVE_STDLIB_H 1)
    set(EVENT__HAVE_STRING_H 1)
    set(EVENT__HAVE_STRSEP 1)
    set(EVENT__HAVE_STRTOK_R 1)
    set(EVENT__HAVE_STRTOLL 1)
    set(EVENT__HAVE_STRUCT_ADDRINFO 1)
    set(EVENT__HAVE_STRUCT_IN6_ADDR 1)
    set(EVENT__HAVE_STRUCT_SOCKADDR_IN6 1)
    set(EVENT__HAVE_STRUCT_SOCKADDR_UN 1)
    set(EVENT__HAVE_STRUCT_SOCKADDR_STORAGE 1)
    set(EVENT__HAVE_STRUCT_SOCKADDR_STORAGE_SS_FAMILY 1)
    set(EVENT__HAVE_STRUCT_LINGER 1)
    set(EVENT__HAVE_SYS_IOCTL_H 1)
    set(EVENT__HAVE_SYS_MMAN_H 1)
    set(EVENT__HAVE_SYS_PARAM_H 1)
    set(EVENT__HAVE_SYS_QUEUE_H 1)
    set(EVENT__HAVE_SYS_RESOURCE_H 1)
    set(EVENT__HAVE_SYS_SELECT_H 1)
    set(EVENT__HAVE_SYS_SOCKET_H 1)
    set(EVENT__HAVE_SYS_STAT_H 1)
    set(EVENT__HAVE_SYS_TIME_H 1)
    set(EVENT__HAVE_SYS_TYPES_H 1)
    set(EVENT__HAVE_SYS_UIO_H 1)
    set(EVENT__HAVE_SYS_WAIT_H 1)
    set(EVENT__HAVE_TIMERADD 1)
    set(EVENT__HAVE_TIMERCLEAR 1)
    set(EVENT__HAVE_TIMERCMP 1)
    set(EVENT__HAVE_TIMERISSET 1)
    set(EVENT__HAVE_UINT8_T 1)
    set(EVENT__HAVE_UINT16_T 1)
    set(EVENT__HAVE_UINT32_T 1)
    set(EVENT__HAVE_UINT64_T 1)
    set(EVENT__HAVE_UINTPTR_T 1)
    set(EVENT__HAVE_UMASK 1)
    set(EVENT__HAVE_UNISTD_H 1)
    set(EVENT__HAVE_UNSETENV 1)
    set(EVENT__HAVE_VASPRINTF 1)
    set(EVENT__HAVE___func__ 1)
    set(EVENT__HAVE___FUNCTION__ 1)

    set(EVENT__SIZEOF_PTHREAD_T 8)
    set(EVENT__SIZEOF_INT 4)
    set(EVENT__SIZEOF_LONG 8)
    set(EVENT__SIZEOF_LONG_LONG 8)
    set(EVENT__SIZEOF_OFF_T 8)
    set(EVENT__SIZEOF_SSIZE_T 8)
    set(EVENT__SIZEOF_SHORT 2)
    set(EVENT__SIZEOF_SIZE_T 8)
    set(EVENT__SIZEOF_SOCKLEN_T 4)
    set(EVENT__SIZEOF_VOID_P 8)

    set(EVENT__inline "inline")
    set(EVENT__size_t "size_t")
    set(EVENT__socklen_t "socklen_t")
    set(EVENT__ssize_t "ssize_t")

    if (OS_LINUX)
        set(_GNU_SOURCE 1)
        set(EVENT__HAVE_ACCEPT4 1)
        set(EVENT__HAVE_DECL_CTL_KERN 1)
        set(EVENT__HAVE_DECL_KERN_ARND 0)
        set(EVENT__HAVE_EPOLL 1)
        set(EVENT__HAVE_EPOLL_CREATE1 1)
        set(EVENT__HAVE_EPOLL_CTL 1)
        set(EVENT__HAVE_EVENTFD 1)
        set(EVENT__HAVE_GETHOSTBYNAME_R 1)
        set(EVENT__HAVE_GETHOSTBYNAME_R_6_ARG 1)
        set(EVENT__HAVE_PIPE2 1)
        set(EVENT__HAVE_SPLICE 1)
        set(EVENT__HAVE_STRUCT_IN6_ADDR_S6_ADDR16 1)
        set(EVENT__HAVE_STRUCT_IN6_ADDR_S6_ADDR32 1)
        set(EVENT__HAVE_SYS_EPOLL_H 1)
        set(EVENT__HAVE_SYS_EVENTFD_H 1)
        set(EVENT__HAVE_SYS_SENDFILE_H 1)
        set(EVENT__HAVE_SYS_TIMERFD_H 1)
        set(EVENT__HAVE_TIMERFD_CREATE 1)
        # Do NOT define EVENT__HAVE_GETRANDOM, EVENT__HAVE_SYS_RANDOM_H,
        # EVENT__HAVE_ARC4RANDOM*, or EVENT__HAVE_STRLCPY on Linux: they pull in
        # GLIBC_2.25 / GLIBC_2.36 / GLIBC_2.38 symbols above Doris's GLIBC_2.17
        # baseline. arc4random.c falls back to /dev/urandom cleanly.
    elseif (OS_MACOSX)
        set(EVENT__HAVE_ARC4RANDOM 1)
        set(EVENT__HAVE_ARC4RANDOM_BUF 1)
        set(EVENT__HAVE_ARC4RANDOM_ADDRANDOM 1)
        set(EVENT__HAVE_DECL_CTL_KERN 1)
        set(EVENT__HAVE_DECL_KERN_ARND 0)
        set(EVENT__HAVE_ISSETUGID 1)
        set(EVENT__HAVE_KQUEUE 1)
        set(EVENT__HAVE_WORKING_KQUEUE 1)
        set(EVENT__HAVE_MACH_ABSOLUTE_TIME 1)
        set(EVENT__HAVE_MACH_MACH_TIME_H 1)
        set(EVENT__HAVE_MACH_MACH_H 1)
        set(EVENT__HAVE_STRLCPY 1)
        set(EVENT__HAVE_STRUCT_SOCKADDR_IN6_SIN6_LEN 1)
        set(EVENT__HAVE_STRUCT_SOCKADDR_IN_SIN_LEN 1)
        set(EVENT__HAVE_SYSCTL 1)
        set(EVENT__HAVE_SYS_EVENT_H 1)
        set(EVENT__HAVE_SYS_SYSCTL_H 1)
    endif()

    file(MAKE_DIRECTORY "${priv_dir}" "${inc_dir}/event2")
    configure_file(
        "${src_dir}/event-config.h.cmake"
        "${inc_dir}/event2/event-config.h"
        NEWLINE_STYLE UNIX)
    configure_file(
        "${src_dir}/evconfig-private.h.cmake"
        "${priv_dir}/evconfig-private.h"
        NEWLINE_STYLE UNIX)
endfunction()

_libevent_configure("${_libevent_dir}" "${_libevent_priv_dir}" "${TP_INCLUDE_DIR}")

tp_stage_files(.
    "${_libevent_dir}/include/evdns.h"
    "${_libevent_dir}/include/event.h"
    "${_libevent_dir}/include/evhttp.h"
    "${_libevent_dir}/include/evrpc.h"
    "${_libevent_dir}/include/evutil.h")
tp_stage_tree("${_libevent_dir}/include/event2" event2 PATTERNS "*.h")

set(_libevent_core_srcs
    "${_libevent_dir}/buffer.c"
    "${_libevent_dir}/bufferevent.c"
    "${_libevent_dir}/bufferevent_filter.c"
    "${_libevent_dir}/bufferevent_pair.c"
    "${_libevent_dir}/bufferevent_ratelim.c"
    "${_libevent_dir}/bufferevent_sock.c"
    "${_libevent_dir}/event.c"
    "${_libevent_dir}/evmap.c"
    "${_libevent_dir}/evthread.c"
    "${_libevent_dir}/evutil.c"
    "${_libevent_dir}/evutil_rand.c"
    "${_libevent_dir}/evutil_time.c"
    "${_libevent_dir}/listener.c"
    "${_libevent_dir}/log.c"
    "${_libevent_dir}/signal.c"
    "${_libevent_dir}/select.c"
    "${_libevent_dir}/poll.c")
if (OS_LINUX)
    list(APPEND _libevent_core_srcs
        "${_libevent_dir}/strlcpy.c"
        "${_libevent_dir}/epoll.c")
elseif (OS_MACOSX)
    list(APPEND _libevent_core_srcs
        "${_libevent_dir}/kqueue.c")
endif()

set(_libevent_extra_srcs
    "${_libevent_dir}/event_tagging.c"
    "${_libevent_dir}/http.c"
    "${_libevent_dir}/evdns.c"
    "${_libevent_dir}/evrpc.c")

set(_libevent_priv_incs
    "${_libevent_priv_dir}"
    "${TP_INCLUDE_DIR}"
    "${_libevent_dir}"
    "${_libevent_dir}/compat"
    "${_libevent_dir}/include")

# Compile core and extra objects once and pack them into both the split
# archives (libevent_core.a, libevent_extra.a) and the combined libevent.a.
add_library(_libevent_core_obj OBJECT ${_libevent_core_srcs})
target_include_directories(_libevent_core_obj BEFORE PRIVATE ${_libevent_priv_incs})
target_compile_definitions(_libevent_core_obj PRIVATE HAVE_CONFIG_H)

add_library(_libevent_extra_obj OBJECT ${_libevent_extra_srcs})
target_include_directories(_libevent_extra_obj BEFORE PRIVATE ${_libevent_priv_incs})
target_compile_definitions(_libevent_extra_obj PRIVATE HAVE_CONFIG_H)

add_library(libevent_core STATIC $<TARGET_OBJECTS:_libevent_core_obj>)
set_target_properties(libevent_core PROPERTIES OUTPUT_NAME event_core)
target_include_directories(libevent_core SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(libevent_core PUBLIC Threads::Threads)

add_library(libevent_extra STATIC $<TARGET_OBJECTS:_libevent_extra_obj>)
set_target_properties(libevent_extra PROPERTIES OUTPUT_NAME event_extra)
target_include_directories(libevent_extra SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(libevent_extra PUBLIC libevent_core)

add_library(libevent STATIC
    $<TARGET_OBJECTS:_libevent_core_obj>
    $<TARGET_OBJECTS:_libevent_extra_obj>)
set_target_properties(libevent PROPERTIES OUTPUT_NAME event)
target_include_directories(libevent SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(libevent PUBLIC Threads::Threads)

add_library(libevent_pthreads STATIC "${_libevent_dir}/evthread_pthread.c")
set_target_properties(libevent_pthreads PROPERTIES OUTPUT_NAME event_pthreads)
target_include_directories(libevent_pthreads BEFORE PRIVATE ${_libevent_priv_incs})
target_include_directories(libevent_pthreads SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(libevent_pthreads PRIVATE HAVE_CONFIG_H)
target_link_libraries(libevent_pthreads PUBLIC libevent_core Threads::Threads)

add_library(libevent_openssl STATIC "${_libevent_dir}/bufferevent_openssl.c")
set_target_properties(libevent_openssl PROPERTIES OUTPUT_NAME event_openssl)
target_include_directories(libevent_openssl BEFORE PRIVATE ${_libevent_priv_incs})
target_include_directories(libevent_openssl SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(libevent_openssl PRIVATE HAVE_CONFIG_H)
target_link_libraries(libevent_openssl PUBLIC libevent_core openssl crypto)

tp_alias(event libevent)
tp_alias(event_core libevent_core)
tp_alias(event_extra libevent_extra)
tp_alias(event_pthreads libevent_pthreads)
tp_alias(event_openssl libevent_openssl)
tp_alias(event_static libevent)
tp_alias(event_core_static libevent_core)
tp_alias(event_extra_static libevent_extra)
tp_alias(event_pthreads_static libevent_pthreads)
tp_alias(event_openssl_static libevent_openssl)
tp_alias(libevent::core libevent_core)
tp_alias(libevent::extra libevent_extra)
tp_alias(libevent::pthreads libevent_pthreads)
tp_alias(libevent::openssl libevent_openssl)

# Satisfy find_package(Libevent CONFIG) on case-sensitive filesystems where
# shims/FindLibEvent.cmake handles find_package(LibEvent).
set(_libevent_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/libevent")
file(CONFIGURE OUTPUT "${_libevent_cmake_dir}/LibeventConfig.cmake" CONTENT [[
set(Libevent_FOUND TRUE)
set(LIBEVENT_FOUND TRUE)
set(LibEvent_FOUND TRUE)
set(LIBEVENT_VERSION "2.1.12")
set(Libevent_VERSION "2.1.12")
set(LIBEVENT_INCLUDE_DIR "@TP_INCLUDE_DIR@")
set(LIBEVENT_INCLUDE_DIRS "@TP_INCLUDE_DIR@")
set(LIBEVENT_LIBRARIES "")
if (Libevent_FIND_COMPONENTS)
    foreach (_le_comp IN LISTS Libevent_FIND_COMPONENTS)
        if (TARGET libevent::${_le_comp})
            set(Libevent_${_le_comp}_FOUND TRUE)
            set(LIBEVENT_${_le_comp}_FOUND TRUE)
            list(APPEND LIBEVENT_LIBRARIES libevent::${_le_comp})
        else()
            set(Libevent_${_le_comp}_FOUND FALSE)
            set(LIBEVENT_${_le_comp}_FOUND FALSE)
        endif()
    endforeach()
else()
    set(LIBEVENT_LIBRARIES libevent::core libevent::extra libevent::pthreads libevent::openssl)
endif()
set(LIBEVENT_LIBRARY ${LIBEVENT_LIBRARIES})
]] @ONLY)
file(CONFIGURE OUTPUT "${_libevent_cmake_dir}/LibeventConfigVersion.cmake" CONTENT [[
set(PACKAGE_VERSION "2.1.12")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(Libevent_DIR "${_libevent_cmake_dir}" CACHE PATH "" FORCE)

unset(_libevent_dir)
unset(_libevent_priv_dir)
unset(_libevent_core_srcs)
unset(_libevent_extra_srcs)
unset(_libevent_priv_incs)
unset(_libevent_cmake_dir)
