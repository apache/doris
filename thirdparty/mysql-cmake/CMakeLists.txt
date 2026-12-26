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

# MySQL 5.7.18 client headers. Doris BE speaks the MySQL wire protocol directly and only
# consumes type/constant declarations from <mysql/*>. The metadata checker of Cloud
# (BUILD_CHECK_META=ON) calls the C API, so the target mysqlclient exists for it only.
tp_require_source(MYSQL)

function(_mysql_stage_headers _src_dir)
    tp_stage_tree("${_src_dir}/include" mysql)
    tp_stage_files(mysql "${_src_dir}/libbinlogevents/export/binary_log_types.h")

    # 1. mysql_version.h from include/mysql_version.h.in
    set(PROTOCOL_VERSION 10)
    set(VERSION "5.7.18")
    set(MYSQL_BASE_VERSION "5.7")
    set(MYSQL_SERVER_SUFFIX "")
    set(DOT_FRM_VERSION 6)
    set(MYSQL_VERSION_ID 50718)
    set(MYSQL_TCP_PORT 3306)
    set(MYSQL_TCP_PORT_DEFAULT 0)
    set(MYSQL_UNIX_ADDR "/tmp/mysql.sock")
    set(COMPILATION_COMMENT "Source distribution")
    set(SYS_SCHEMA_VERSION "1.5.1")
    configure_file("${_src_dir}/include/mysql_version.h.in"
                   "${TP_INCLUDE_DIR}/mysql/mysql_version.h" @ONLY)

    # 2. my_config.h (and config.h) from config.h.cmake without running MySQL's CMake.
    set(MAJOR_VERSION 5)
    set(MINOR_VERSION 7)
    set(PATCH_VERSION 18)
    set(EXTRA_VERSION "")
    set(_LARGEFILE_SOURCE 1)
    set(HAVE_LIBM 1)
    set(HAVE_LIBDL 1)
    set(HAVE_ALLOCA_H 1)
    set(HAVE_ARPA_INET_H 1)
    set(HAVE_DLFCN_H 1)
    set(HAVE_EXECINFO_H 1)
    set(HAVE_GRP_H 1)
    set(HAVE_LANGINFO_H 1)
    set(HAVE_NETINET_IN_H 1)
    set(HAVE_POLL_H 1)
    set(HAVE_PWD_H 1)
    set(HAVE_STRINGS_H 1)
    set(HAVE_SYS_CDEFS_H 1)
    set(HAVE_SYS_IOCTL_H 1)
    set(HAVE_SYS_MMAN_H 1)
    set(HAVE_SYS_RESOURCE_H 1)
    set(HAVE_SYS_SELECT_H 1)
    set(HAVE_SYS_SOCKET_H 1)
    set(HAVE_TERMIOS_H 1)
    set(HAVE_UNISTD_H 1)
    set(HAVE_SYS_WAIT_H 1)
    set(HAVE_SYS_PARAM_H 1)
    set(HAVE_FNMATCH_H 1)
    set(HAVE_SYS_UN_H 1)
    set(HAVE_TAILQFOREACH 1)
    set(HAVE_BACKTRACE 1)
    set(HAVE_INDEX 1)
    set(HAVE_CLOCK_GETTIME 1)
    set(HAVE_FTRUNCATE 1)
    set(HAVE_COMPRESS 1)
    set(HAVE_DLOPEN 1)
    set(HAVE_FCHMOD 1)
    set(HAVE_FCNTL 1)
    set(HAVE_FDATASYNC 1)
    set(HAVE_FSEEKO 1)
    set(HAVE_FSYNC 1)
    set(HAVE_GETNAMEINFO 1)
    set(HAVE_GETPASS 1)
    set(HAVE_GETPWNAM 1)
    set(HAVE_GETPWUID 1)
    set(HAVE_GETRLIMIT 1)
    set(HAVE_GETRUSAGE 1)
    set(HAVE_INITGROUPS 1)
    set(HAVE_GETUID 1)
    set(HAVE_GETEUID 1)
    set(HAVE_GETGID 1)
    set(HAVE_GETEGID 1)
    set(HAVE_LSTAT 1)
    set(HAVE_MADVISE 1)
    set(HAVE_MLOCK 1)
    set(HAVE_MLOCKALL 1)
    set(HAVE_POLL 1)
    set(HAVE_POSIX_MEMALIGN 1)
    set(HAVE_PREAD 1)
    set(HAVE_PTHREAD_SIGMASK 1)
    set(HAVE_READLINK 1)
    set(HAVE_REALPATH 1)
    set(HAVE_SIGACTION 1)
    set(HAVE_SLEEP 1)
    set(HAVE_STPCPY 1)
    set(HAVE_STPNCPY 1)
    set(HAVE_STRNLEN 1)
    set(HAVE_STRSIGNAL 1)
    set(HAVE_STRSEP 1)
    set(HAVE_VASPRINTF 1)
    set(HAVE_NL_LANGINFO 1)
    set(HAVE_INET_NTOP 1)
    set(HAVE_TIMERADD 1)
    set(HAVE_TIMERCLEAR 1)
    set(HAVE_TIMERCMP 1)
    set(HAVE_TIMERISSET 1)
    set(HAVE_SYS_TIME_H 1)
    set(HAVE_SYS_TIMES_H 1)
    set(HAVE_TIMES 1)
    set(HAVE_GETTIMEOFDAY 1)
    set(HAVE_LRAND48 1)
    set(GWINSZ_IN_SYS_IOCTL 1)
    set(FIONREAD_IN_SYS_IOCTL 1)
    set(HAVE_LOG2 1)
    set(HAVE_ISINF 1)
    set(SIZEOF_VOIDP 8)
    set(SIZEOF_CHARP 8)
    set(SIZEOF_LONG 8)
    set(SIZEOF_SHORT 2)
    set(SIZEOF_INT 4)
    set(SIZEOF_LONG_LONG 8)
    set(SIZEOF_OFF_T 8)
    set(SIZEOF_TIME_T 8)
    set(HAVE_UINT 1)
    set(HAVE_ULONG 1)
    set(HAVE_U_INT32_T 1)
    set(HAVE_STRUCT_TIMESPEC 1)
    set(HAVE_VISIBILITY_HIDDEN 1)
    set(STACK_DIRECTION 1)
    set(TIME_WITH_SYS_TIME 1)
    set(HAVE_BUILTIN_UNREACHABLE 1)
    set(HAVE_BUILTIN_EXPECT 1)
    set(HAVE_BUILTIN_STPCPY 1)
    set(HAVE_GCC_ATOMIC_BUILTINS 1)
    set(HAVE_GCC_SYNC_BUILTINS 1)
    set(HAVE_STRUCT_SOCKADDR_IN6 1)
    set(HAVE_STRUCT_IN6_ADDR 1)
    set(HAVE_IPV6 1)
    set(MAX_INDEXES "64U")
    set(ENABLED_PROFILING 1)
    set(OPTIMIZER_TRACE 1)
    set(_mysql_prefix "${THIRDPARTY_DIR}/mysql")
    set(DEFAULT_MYSQL_HOME "${_mysql_prefix}")
    set(SHAREDIR "${_mysql_prefix}/share")
    set(DEFAULT_BASEDIR "${_mysql_prefix}")
    set(MYSQL_DATADIR "${_mysql_prefix}/data")
    set(MYSQL_KEYRINGDIR "${_mysql_prefix}/keyring")
    set(DEFAULT_CHARSET_HOME "${_mysql_prefix}")
    set(PLUGINDIR "${_mysql_prefix}/lib/plugin")
    set(DEFAULT_SYSCONFDIR "${_mysql_prefix}/etc")
    set(DEFAULT_TMPDIR "P_tmpdir")
    set(default_prefix "/usr/local/mysql")
    set(INSTALL_SBINDIR "bin")
    set(INSTALL_BINDIR "bin")
    set(INSTALL_MYSQLSHAREDIR "share")
    set(INSTALL_SHAREDIR "share")
    set(INSTALL_PLUGINDIR "lib/plugin")
    set(INSTALL_INCLUDEDIR "include")
    set(INSTALL_SCRIPTDIR "scripts")
    set(INSTALL_MYSQLDATADIR "data")
    set(INSTALL_MYSQLKEYRINGDIR "keyring")
    set(INSTALL_INFODIR "docs")
    set(INSTALL_MYSQLTESTDIR "mysql-test")
    set(INSTALL_DOCREADMEDIR ".")
    set(INSTALL_DOCDIR "docs")
    set(INSTALL_MANDIR "man")
    set(INSTALL_SUPPORTFILESDIR "support-files")
    set(INSTALL_LIBDIR "lib")
    set(MYSQL_DEFAULT_CHARSET_NAME "latin1")
    set(MYSQL_DEFAULT_COLLATION_NAME "latin1_swedish_ci")
    foreach (_cs
            armscii8 ascii big5 cp1250 cp1251 cp1256 cp1257 cp850 cp852 cp866
            cp932 dec8 eucjpms euckr gb2312 gbk gb18030 geostd8 greek hebrew
            hp8 keybcs2 koi8r koi8u latin1 latin2 latin5 latin7 macce macroman
            sjis swe7 tis620 ucs2 ujis utf8mb4 utf8 utf16 utf32)
        set(HAVE_CHARSET_${_cs} 1)
    endforeach()
    set(HAVE_UCA_COLLATIONS 1)
    set(HAVE_PTHREAD_SETNAME_NP 1)
    set(CPU_LEVEL1_DCACHE_LINESIZE 64)
    set(HAVE_CHOWN 1)
    set(DEFAULT_SECURE_FILE_PRIV_DIR "\"NULL\"")
    set(DEFAULT_SECURE_FILE_PRIV_EMBEDDED_DIR "\"NULL\"")

    if (ARCH_AMD64)
        set(MYSQL_MACHINE_TYPE "x86_64")
        set(HAVE_PAUSE_INSTRUCTION 1)
    elseif (ARCH_AARCH64)
        if (OS_MACOSX)
            set(MYSQL_MACHINE_TYPE "arm64")
        else()
            set(MYSQL_MACHINE_TYPE "aarch64")
        endif()
    endif()

    if (OS_LINUX)
        set(SYSTEM_TYPE "Linux")
        set(HAVE_LIBCRYPT 1)
        if (ARCH_AMD64)
            set(HAVE_FPU_CONTROL_H 1)
        endif()
        set(HAVE_MALLOC_H 1)
        set(HAVE_TERMIO_H 1)
        set(HAVE_SYS_EPOLL_H 1)
        set(HAVE_EPOLL 1)
        set(HAVE_CUSERID 1)
        set(HAVE_CRYPT 1)
        set(HAVE_DECL_FDATASYNC 1)
        set(HAVE_FEDISABLEEXCEPT 1)
        set(HAVE_GETHOSTBYADDR_R 1)
        set(HAVE_MALLOC_INFO 1)
        set(HAVE_MEMRCHR 1)
        set(HAVE_MMAP64 1)
        set(HAVE_POSIX_FALLOCATE 1)
        set(HAVE_PTHREAD_CONDATTR_SETCLOCK 1)
        set(HAVE_MEMALIGN 1)
        set(DNS_USE_CPU_CLOCK_FOR_ID 1)
        set(HAVE_SIGEV_THREAD_ID 1)
        set(HAVE_POSIX_TIMERS 1)
        set(HAVE_LINUX_LARGE_PAGES 1)
        set(HAVE_SYS_GETTID 1)
        set(HAVE_INTEGER_PTHREAD_SELF 1)
    elseif (OS_MACOSX)
        set(SYSTEM_TYPE "osx")
        set(HAVE_LLVM_LIBCPP 1)
        set(HAVE_ISSETUGID 1)
        set(HAVE_STRLCPY 1)
        set(HAVE_STRLCAT 1)
        set(HAVE_FGETLN 1)
        set(HAVE_WORKING_KQUEUE 1)
        set(HAVE_KQUEUE_TIMERS 1)
        set(HAVE_SOCKADDR_IN_SIN_LEN 1)
        set(HAVE_SOCKADDR_IN6_SIN6_LEN 1)
        set(FN_NO_CASE_SENSE 1)
        set(HAVE_SYS_THREAD_SELFID 1)
    endif()

    if (USE_LIBCPP)
        set(HAVE_LLVM_LIBCPP 1)
    endif()

    configure_file("${_src_dir}/config.h.cmake" "${TP_INCLUDE_DIR}/mysql/my_config.h")
    configure_file("${_src_dir}/config.h.cmake" "${TP_INCLUDE_DIR}/mysql/config.h")

    # 3. mysqld_error.h, mysqld_ername.h and sql_state.h from sql/share/errmsg-utf8.txt
    #    (replaces building and running extra/comp_err).
    file(STRINGS "${_src_dir}/sql/share/errmsg-utf8.txt" _err_lines
         REGEX "^(start-error-number [0-9]+|(ER|WARN)_[A-Z0-9_]*([, \t].*)?|[ \t]+eng \".*\")$")
    set(_sec_starts "")
    set(_sec_sizes "")
    set(_cur_start 0)
    set(_cur_code 0)
    set(_err_defines "")
    set(_sql_states "")
    set(_ernames "")
    set(_last_sym "")
    set(_last_code 0)

    foreach (_line IN LISTS _err_lines)
        if (_line MATCHES "^start-error-number ([0-9]+)")
            set(_next_start "${CMAKE_MATCH_1}")
            if (_cur_code GREATER 0)
                math(EXPR _sz "${_cur_code} - ${_cur_start}")
                list(APPEND _sec_sizes "${_sz}")
            endif()
            set(_cur_start "${_next_start}")
            set(_cur_code "${_next_start}")
            list(APPEND _sec_starts "${_cur_start}")
        elseif (_line MATCHES "^[ \t]+eng \"(.*)\"$")
            set(_msg "${CMAKE_MATCH_1}")
            string(REPLACE "'" "\\'" _msg "${_msg}")
            string(APPEND _ernames "{ \"${_last_sym}\", ${_last_code}, \"${_msg}\" },\n")
        elseif (_line MATCHES "^((ER|WARN)_[A-Z0-9_]*)[, \t]*([A-Za-z0-9]*)[, \t]*([A-Za-z0-9]*)[, \t]*$")
            set(_sym "${CMAKE_MATCH_1}")
            set(_st1 "${CMAKE_MATCH_3}")
            set(_st2 "${CMAKE_MATCH_4}")
            string(APPEND _err_defines "#define ${_sym} ${_cur_code}\n")
            if (NOT _st1 STREQUAL "")
                string(APPEND _sql_states "{ ${_sym}, \"${_st1}\", \"${_st2}\" },\n")
            endif()
            set(_last_sym "${_sym}")
            set(_last_code "${_cur_code}")
            math(EXPR _cur_code "${_cur_code} + 1")
        endif()
    endforeach()
    if (_cur_code GREATER 0)
        math(EXPR _sz "${_cur_code} - ${_cur_start}")
        list(APPEND _sec_sizes "${_sz}")
    endif()
    list(JOIN _sec_starts ", " _sec_starts_str)
    list(JOIN _sec_sizes ", " _sec_sizes_str)

    tp_write_header(mysql/mysqld_error.h
"/* Autogenerated file, please don't edit */

#ifndef MYSQLD_ERROR_INCLUDED
#define MYSQLD_ERROR_INCLUDED

static const int errmsg_section_start[] = { ${_sec_starts_str} };
static const int errmsg_section_size[] = { ${_sec_sizes_str} };

${_err_defines}#endif
")
    # English error messages contain '@' (e.g. "'%s'@'%s'"), so avoid tp_write_header's @ONLY.
    file(MAKE_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/mysql")
    file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/mysql/mysqld_ername.h"
"/* Autogenerated file, please don't edit */

${_ernames}")
    tp_stage_files(mysql "${CMAKE_CURRENT_BINARY_DIR}/mysql/mysqld_ername.h")
    tp_write_header(mysql/sql_state.h
"/* Autogenerated file, please don't edit */

${_sql_states}")
endfunction()

_mysql_stage_headers("${TP_MYSQL_DIR}")
add_library(mysql INTERFACE)

if (BUILD_CHECK_META)
    if (CMAKE_CROSSCOMPILING)
        message(FATAL_ERROR "BUILD_CHECK_META=ON is not supported in a cross build: MySQL runs tools that it builds")
    endif()
    # The library exports a C API and does not use the C++ standard library, so MySQL's own build
    # does with plain flags. Its helper tools are linked statically to run on the build host.
    include(ExternalProject)
    set(_mysql_client_dir "${CMAKE_CURRENT_BINARY_DIR}/mysqlclient")
    set(_mysql_client_lib "${_mysql_client_dir}/libmysql/libmysqlclient.a")
    set(_mysql_exe_flags "")
    if (OS_LINUX)
        set(_mysql_exe_flags "-static -pthread")
    endif()
    ExternalProject_Add(mysqlclient_build
        SOURCE_DIR "${TP_MYSQL_DIR}"
        BINARY_DIR "${_mysql_client_dir}"
        CMAKE_ARGS
            -DCMAKE_POLICY_VERSION_MINIMUM=3.5
            "-DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}"
            "-DCMAKE_CXX_COMPILER=${CMAKE_CXX_COMPILER}"
            "-DCMAKE_C_FLAGS=-std=gnu89 -w -fPIC"
            "-DCMAKE_CXX_FLAGS=-std=gnu++11 -w -fPIC"
            "-DCMAKE_EXE_LINKER_FLAGS=${_mysql_exe_flags}"
            "-DWITH_BOOST=${TP_BOOST_DIR}"
            -DWITHOUT_SERVER=1 -DWITH_UNIT_TESTS=OFF -DWITH_ZLIB=bundled -DWITH_SSL=bundled
            -DDISABLE_SHARED=1 -DENABLE_DTRACE=0
        BUILD_COMMAND "${CMAKE_COMMAND}" --build "${_mysql_client_dir}" --target mysqlclient
        BUILD_BYPRODUCTS "${_mysql_client_lib}"
        INSTALL_COMMAND ""
        EXCLUDE_FROM_ALL ON)
    add_library(mysqlclient STATIC IMPORTED GLOBAL)
    set_target_properties(mysqlclient PROPERTIES IMPORTED_LOCATION "${_mysql_client_lib}")
    add_dependencies(mysqlclient mysqlclient_build)
endif()
