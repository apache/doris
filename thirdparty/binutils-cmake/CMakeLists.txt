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

# GNU binutils 2.39 static libiberty and libbfd for macOS stack trace
# symbolization (be/cmake/thirdparty.cmake links bfd + iberty only on OS_MACOSX).
#
# Targets (OS_MACOSX only): iberty (libiberty.a), bfd (libbfd.a)
# Headers (OS_MACOSX only): <bfd.h> <ansidecl.h> <symcat.h> <bfdlink.h>
#                           <diagnostics.h> <libiberty/*.h>

if (NOT OS_MACOSX)
    return()
endif()

tp_require_source(BINUTILS)

set(_binutils_dir "${TP_BINUTILS_DIR}")
set(_binutils_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/binutils")
file(MAKE_DIRECTORY
    "${_binutils_bin_dir}/libiberty"
    "${_binutils_bin_dir}/bfd")

# Transform an autoheader config.in into config.h without mutating TP_BINUTILS_DIR.
function(_binutils_generate_config in_file out_file)
    file(READ "${in_file}" _cfg)
    foreach (_entry IN LISTS ARGN)
        if (_entry MATCHES "^([A-Za-z0-9_]+)=(.*)$")
            set(_key "${CMAKE_MATCH_1}")
            set(_val "${CMAKE_MATCH_2}")
            string(REGEX REPLACE
                "(^|\n)([ \t]*)#[ \t]*undef[ \t]+${_key}([ \t\r\n]|$)"
                "\\1\\2#define ${_key} ${_val}\\3"
                _cfg "${_cfg}")
        endif()
    endforeach()
    file(CONFIGURE OUTPUT "${out_file}" CONTENT "@_cfg@" @ONLY)
endfunction()

# --- libiberty (libiberty.a) -------------------------------------------------
_binutils_generate_config(
    "${_binutils_dir}/libiberty/config.in"
    "${_binutils_bin_dir}/libiberty/config.h"
    "HAVE_ALLOCA_H=1"
    "HAVE_ASPRINTF=1"
    "HAVE_ATEXIT=1"
    "HAVE_BASENAME=1"
    "HAVE_BCMP=1"
    "HAVE_BCOPY=1"
    "HAVE_BSEARCH=1"
    "HAVE_BZERO=1"
    "HAVE_CALLOC=1"
    "HAVE_CLOCK=1"
    "HAVE_DECL_ASPRINTF=1"
    "HAVE_DECL_BASENAME=0"
    "HAVE_DECL_CALLOC=1"
    "HAVE_DECL_FFS=1"
    "HAVE_DECL_GETENV=1"
    "HAVE_DECL_GETOPT=1"
    "HAVE_DECL_MALLOC=1"
    "HAVE_DECL_REALLOC=1"
    "HAVE_DECL_SBRK=1"
    "HAVE_DECL_SNPRINTF=1"
    "HAVE_DECL_STRNLEN=1"
    "HAVE_DECL_STRTOL=1"
    "HAVE_DECL_STRTOLL=1"
    "HAVE_DECL_STRTOUL=1"
    "HAVE_DECL_STRTOULL=1"
    "HAVE_DECL_STRVERSCMP=0"
    "HAVE_DECL_VASPRINTF=1"
    "HAVE_DECL_VSNPRINTF=1"
    "HAVE_FCNTL_H=1"
    "HAVE_FFS=1"
    "HAVE_FORK=1"
    "HAVE_GETCWD=1"
    "HAVE_GETPAGESIZE=1"
    "HAVE_GETRLIMIT=1"
    "HAVE_GETRUSAGE=1"
    "HAVE_GETTIMEOFDAY=1"
    "HAVE_INDEX=1"
    "HAVE_INSQUE=1"
    "HAVE_INTPTR_T=1"
    "HAVE_INTTYPES_H=1"
    "HAVE_LIMITS_H=1"
    "HAVE_LONG_LONG=1"
    "HAVE_MEMCHR=1"
    "HAVE_MEMCMP=1"
    "HAVE_MEMCPY=1"
    "HAVE_MEMMEM=1"
    "HAVE_MEMMOVE=1"
    "HAVE_MEMORY_H=1"
    "HAVE_MEMSET=1"
    "HAVE_MKSTEMPS=1"
    "HAVE_MMAP=1"
    "HAVE_PSIGNAL=1"
    "HAVE_PUTENV=1"
    "HAVE_RANDOM=1"
    "HAVE_REALPATH=1"
    "HAVE_RENAME=1"
    "HAVE_RINDEX=1"
    "HAVE_SBRK=1"
    "HAVE_SETENV=1"
    "HAVE_SETRLIMIT=1"
    "HAVE_SIGSETMASK=1"
    "HAVE_SNPRINTF=1"
    "HAVE_STDINT_H=1"
    "HAVE_STDLIB_H=1"
    "HAVE_STPCPY=1"
    "HAVE_STPNCPY=1"
    "HAVE_STRCASECMP=1"
    "HAVE_STRCHR=1"
    "HAVE_STRDUP=1"
    "HAVE_STRERROR=1"
    "HAVE_STRINGS_H=1"
    "HAVE_STRING_H=1"
    "HAVE_STRNCASECMP=1"
    "HAVE_STRNDUP=1"
    "HAVE_STRNLEN=1"
    "HAVE_STRRCHR=1"
    "HAVE_STRSIGNAL=1"
    "HAVE_STRSTR=1"
    "HAVE_STRTOD=1"
    "HAVE_STRTOL=1"
    "HAVE_STRTOLL=1"
    "HAVE_STRTOUL=1"
    "HAVE_STRTOULL=1"
    "HAVE_SYSCONF=1"
    "HAVE_SYSCTL=1"
    "HAVE_SYS_ERRLIST=1"
    "HAVE_SYS_FILE_H=1"
    "HAVE_SYS_MMAN_H=1"
    "HAVE_SYS_NERR=1"
    "HAVE_SYS_PARAM_H=1"
    "HAVE_SYS_RESOURCE_H=1"
    "HAVE_SYS_SIGLIST=1"
    "HAVE_SYS_STAT_H=1"
    "HAVE_SYS_SYSCTL_H=1"
    "HAVE_SYS_TIME_H=1"
    "HAVE_SYS_TYPES_H=1"
    "HAVE_SYS_WAIT_H=1"
    "HAVE_TIMES=1"
    "HAVE_TIME_H=1"
    "HAVE_TMPNAM=1"
    "HAVE_UINTPTR_T=1"
    "HAVE_UNISTD_H=1"
    "HAVE_VASPRINTF=1"
    "HAVE_VFORK=1"
    "HAVE_VFPRINTF=1"
    "HAVE_VPRINTF=1"
    "HAVE_VSPRINTF=1"
    "HAVE_WAIT3=1"
    "HAVE_WAIT4=1"
    "HAVE_WAITPID=1"
    "HAVE_WORKING_FORK=1"
    "HAVE_WORKING_VFORK=1"
    "SIZEOF_INT=4"
    "SIZEOF_LONG=8"
    "SIZEOF_LONG_LONG=8"
    "SIZEOF_SIZE_T=8"
    "STACK_DIRECTION=-1"
    "STDC_HEADERS=1"
    "TIME_WITH_SYS_TIME=1"
    "UNSIGNED_64BIT_TYPE=uint64_t")

set(_iberty_src_dir "${_binutils_dir}/libiberty")
set(_iberty_srcs
    "${_iberty_src_dir}/regex.c"
    "${_iberty_src_dir}/cplus-dem.c"
    "${_iberty_src_dir}/cp-demangle.c"
    "${_iberty_src_dir}/md5.c"
    "${_iberty_src_dir}/sha1.c"
    "${_iberty_src_dir}/alloca.c"
    "${_iberty_src_dir}/argv.c"
    "${_iberty_src_dir}/bsearch_r.c"
    "${_iberty_src_dir}/choose-temp.c"
    "${_iberty_src_dir}/concat.c"
    "${_iberty_src_dir}/cp-demint.c"
    "${_iberty_src_dir}/crc32.c"
    "${_iberty_src_dir}/d-demangle.c"
    "${_iberty_src_dir}/dwarfnames.c"
    "${_iberty_src_dir}/dyn-string.c"
    "${_iberty_src_dir}/fdmatch.c"
    "${_iberty_src_dir}/fibheap.c"
    "${_iberty_src_dir}/filedescriptor.c"
    "${_iberty_src_dir}/filename_cmp.c"
    "${_iberty_src_dir}/floatformat.c"
    "${_iberty_src_dir}/fnmatch.c"
    "${_iberty_src_dir}/fopen_unlocked.c"
    "${_iberty_src_dir}/getopt.c"
    "${_iberty_src_dir}/getopt1.c"
    "${_iberty_src_dir}/getpwd.c"
    "${_iberty_src_dir}/getruntime.c"
    "${_iberty_src_dir}/hashtab.c"
    "${_iberty_src_dir}/hex.c"
    "${_iberty_src_dir}/lbasename.c"
    "${_iberty_src_dir}/lrealpath.c"
    "${_iberty_src_dir}/make-relative-prefix.c"
    "${_iberty_src_dir}/make-temp-file.c"
    "${_iberty_src_dir}/objalloc.c"
    "${_iberty_src_dir}/obstack.c"
    "${_iberty_src_dir}/partition.c"
    "${_iberty_src_dir}/pexecute.c"
    "${_iberty_src_dir}/physmem.c"
    "${_iberty_src_dir}/pex-common.c"
    "${_iberty_src_dir}/pex-one.c"
    "${_iberty_src_dir}/pex-unix.c"
    "${_iberty_src_dir}/vprintf-support.c"
    "${_iberty_src_dir}/rust-demangle.c"
    "${_iberty_src_dir}/safe-ctype.c"
    "${_iberty_src_dir}/simple-object.c"
    "${_iberty_src_dir}/simple-object-coff.c"
    "${_iberty_src_dir}/simple-object-elf.c"
    "${_iberty_src_dir}/simple-object-mach-o.c"
    "${_iberty_src_dir}/simple-object-xcoff.c"
    "${_iberty_src_dir}/sort.c"
    "${_iberty_src_dir}/spaces.c"
    "${_iberty_src_dir}/splay-tree.c"
    "${_iberty_src_dir}/stack-limit.c"
    "${_iberty_src_dir}/strerror.c"
    "${_iberty_src_dir}/strsignal.c"
    "${_iberty_src_dir}/timeval-utils.c"
    "${_iberty_src_dir}/unlink-if-ordinary.c"
    "${_iberty_src_dir}/xasprintf.c"
    "${_iberty_src_dir}/xatexit.c"
    "${_iberty_src_dir}/xexit.c"
    "${_iberty_src_dir}/xmalloc.c"
    "${_iberty_src_dir}/xmemdup.c"
    "${_iberty_src_dir}/xstrdup.c"
    "${_iberty_src_dir}/xstrerror.c"
    "${_iberty_src_dir}/xstrndup.c"
    "${_iberty_src_dir}/xvasprintf.c"
    # Darwin CONFIGURED_OFILES (functions absent from macOS libSystem):
    "${_iberty_src_dir}/mempcpy.c"
    "${_iberty_src_dir}/setproctitle.c"
    "${_iberty_src_dir}/strncmp.c"
    "${_iberty_src_dir}/strverscmp.c")

add_library(iberty STATIC ${_iberty_srcs})
target_include_directories(iberty BEFORE PRIVATE
    "${_binutils_bin_dir}/libiberty"
    "${_binutils_dir}/include"
    "${_iberty_src_dir}")
target_compile_definitions(iberty PRIVATE HAVE_CONFIG_H)

tp_stage_files(libiberty
    "${_binutils_dir}/include/ansidecl.h"
    "${_binutils_dir}/include/demangle.h"
    "${_binutils_dir}/include/dyn-string.h"
    "${_binutils_dir}/include/fibheap.h"
    "${_binutils_dir}/include/floatformat.h"
    "${_binutils_dir}/include/hashtab.h"
    "${_binutils_dir}/include/libiberty.h"
    "${_binutils_dir}/include/objalloc.h"
    "${_binutils_dir}/include/partition.h"
    "${_binutils_dir}/include/safe-ctype.h"
    "${_binutils_dir}/include/sort.h"
    "${_binutils_dir}/include/splay-tree.h"
    "${_binutils_dir}/include/timeval-utils.h")

# --- libbfd (libbfd.a, 64-bit Mach-O) ----------------------------------------
_binutils_generate_config(
    "${_binutils_dir}/bfd/config.in"
    "${_binutils_bin_dir}/bfd/config.h"
    "HAVE_DECL_ASPRINTF=1"
    "HAVE_DECL_BASENAME=0"
    "HAVE_DECL_FFS=1"
    "HAVE_DECL_FOPEN64=0"
    "HAVE_DECL_FSEEKO=1"
    "HAVE_DECL_FSEEKO64=0"
    "HAVE_DECL_FTELLO=1"
    "HAVE_DECL_FTELLO64=0"
    "HAVE_DECL_STPCPY=1"
    "HAVE_DECL_STRNLEN=1"
    "HAVE_DECL_VASPRINTF=1"
    "HAVE_DLFCN_H=1"
    "HAVE_FCNTL=1"
    "HAVE_FCNTL_H=1"
    "HAVE_FDOPEN=1"
    "HAVE_FILENO=1"
    "HAVE_FLS=1"
    "HAVE_FSEEKO=1"
    "HAVE_FTELLO=1"
    "HAVE_GETGID=1"
    "HAVE_GETPAGESIZE=1"
    "HAVE_GETRLIMIT=1"
    "HAVE_GETUID=1"
    "HAVE_HIDDEN=1"
    "HAVE_INTTYPES_H=1"
    "HAVE_MADVISE=1"
    "HAVE_MEMORY_H=1"
    "HAVE_MMAP=1"
    "HAVE_MPROTECT=1"
    "HAVE_STDINT_H=1"
    "HAVE_STDLIB_H=1"
    "HAVE_STRINGS_H=1"
    "HAVE_STRING_H=1"
    "HAVE_SYSCONF=1"
    "HAVE_SYS_FILE_H=1"
    "HAVE_SYS_PARAM_H=1"
    "HAVE_SYS_RESOURCE_H=1"
    "HAVE_SYS_STAT_H=1"
    "HAVE_SYS_TYPES_H=1"
    "HAVE_UNISTD_H=1"
    "PACKAGE=\"bfd\""
    "PACKAGE_BUGREPORT=\"\""
    "PACKAGE_NAME=\"bfd\""
    "PACKAGE_STRING=\"bfd 2.39\""
    "PACKAGE_TARNAME=\"bfd\""
    "PACKAGE_URL=\"\""
    "PACKAGE_VERSION=\"2.39\""
    "SIZEOF_INT=4"
    "SIZEOF_LONG=8"
    "SIZEOF_LONG_LONG=8"
    "SIZEOF_OFF_T=8"
    "SIZEOF_VOID_P=8"
    "STDC_HEADERS=1"
    "USE_MMAP=1"
    "VERSION=\"2.39\"")

# Generate bfd.h from bfd-in2.h and bfdver.h from version.h inside a function
# so template placeholder variables never leak into parent scope.
function(_binutils_generate_bfd_headers bfd_src_dir bfd_bin_dir)
    set(supports_plugins 1)
    set(wordsize 64)
    set(bfd_default_target_size 64)
    set(BFD_INT64_FMT "\"ll\"")
    set(bfd_file_ptr "int64_t")
    set(bfd_ufile_ptr "uint64_t")
    configure_file("${bfd_src_dir}/bfd-in2.h" "${bfd_bin_dir}/bfd.h" @ONLY)

    set(bfd_version "239000000")
    set(bfd_version_package "\"(GNU Binutils) \"")
    set(bfd_version_string "\"2.39\"")
    set(report_bugs_to "\"<https://www.sourceware.org/bugzilla/>\"")
    configure_file("${bfd_src_dir}/version.h" "${bfd_bin_dir}/bfdver.h" @ONLY)

    file(CONFIGURE OUTPUT "${bfd_bin_dir}/targmatch.h" CONTENT [=[
#ifdef BFD64
#if !defined (SELECT_VECS) || defined (HAVE_aarch64_mach_o_vec)
{ "aarch64-*-darwin*", &aarch64_mach_o_vec },
#endif
#if !defined (SELECT_VECS) || defined (HAVE_x86_64_mach_o_vec)
{ "x86_64-*-darwin*", &x86_64_mach_o_vec },
#endif
#endif
#if !defined (SELECT_VECS) || defined (HAVE_arm_mach_o_vec)
{ "arm-*-darwin*", &arm_mach_o_vec },
#endif
#if !defined (SELECT_VECS) || defined (HAVE_i386_mach_o_vec)
{ "i[3-7]86-*-darwin*", &i386_mach_o_vec },
#endif
]=] @ONLY)
endfunction()

set(_bfd_src_dir "${_binutils_dir}/bfd")
_binutils_generate_bfd_headers("${_bfd_src_dir}" "${_binutils_bin_dir}/bfd")

set(_bfd_srcs
    "${_bfd_src_dir}/archive.c"
    "${_bfd_src_dir}/archive64.c"
    "${_bfd_src_dir}/archures.c"
    "${_bfd_src_dir}/bfd.c"
    "${_bfd_src_dir}/bfdio.c"
    "${_bfd_src_dir}/bfdwin.c"
    "${_bfd_src_dir}/binary.c"
    "${_bfd_src_dir}/cache.c"
    "${_bfd_src_dir}/coff-bfd.c"
    "${_bfd_src_dir}/compress.c"
    "${_bfd_src_dir}/corefile.c"
    "${_bfd_src_dir}/dwarf2.c"
    "${_bfd_src_dir}/elf-properties.c"
    "${_bfd_src_dir}/format.c"
    "${_bfd_src_dir}/hash.c"
    "${_bfd_src_dir}/ihex.c"
    "${_bfd_src_dir}/init.c"
    "${_bfd_src_dir}/libbfd.c"
    "${_bfd_src_dir}/linker.c"
    "${_bfd_src_dir}/mach-o.c"
    "${_bfd_src_dir}/merge.c"
    "${_bfd_src_dir}/opncls.c"
    "${_bfd_src_dir}/plugin.c"
    "${_bfd_src_dir}/reloc.c"
    "${_bfd_src_dir}/section.c"
    "${_bfd_src_dir}/simple.c"
    "${_bfd_src_dir}/srec.c"
    "${_bfd_src_dir}/stab-syms.c"
    "${_bfd_src_dir}/stabs.c"
    "${_bfd_src_dir}/syms.c"
    "${_bfd_src_dir}/targets.c"
    "${_bfd_src_dir}/tekhex.c"
    "${_bfd_src_dir}/verilog.c")

if (ARCH_AARCH64)
    list(APPEND _bfd_srcs
        "${_bfd_src_dir}/mach-o-aarch64.c"
        "${_bfd_src_dir}/mach-o-arm.c"
        "${_bfd_src_dir}/cpu-aarch64.c"
        "${_bfd_src_dir}/cpu-arm.c"
        "${_bfd_src_dir}/cpu-i386.c"
        "${_bfd_src_dir}/cpu-powerpc.c"
        "${_bfd_src_dir}/cpu-rs6000.c")
    set(_bfd_tdefaults
        "DEFAULT_VECTOR=aarch64_mach_o_vec"
        "SELECT_VECS=&aarch64_mach_o_vec,&arm_mach_o_vec,&mach_o_le_vec,&mach_o_be_vec,&mach_o_fat_vec"
        "SELECT_ARCHITECTURES=&bfd_aarch64_arch,&bfd_arm_arch,&bfd_i386_arch,&bfd_powerpc_arch,&bfd_rs6000_arch"
        "HAVE_aarch64_mach_o_vec"
        "HAVE_arm_mach_o_vec"
        "HAVE_mach_o_le_vec"
        "HAVE_mach_o_be_vec"
        "HAVE_mach_o_fat_vec")
else()
    list(APPEND _bfd_srcs
        "${_bfd_src_dir}/mach-o-x86-64.c"
        "${_bfd_src_dir}/mach-o-i386.c"
        "${_bfd_src_dir}/pef.c"
        "${_bfd_src_dir}/xsym.c"
        "${_bfd_src_dir}/cpu-i386.c"
        "${_bfd_src_dir}/cpu-powerpc.c"
        "${_bfd_src_dir}/cpu-rs6000.c")
    set(_bfd_tdefaults
        "DEFAULT_VECTOR=x86_64_mach_o_vec"
        "SELECT_VECS=&x86_64_mach_o_vec,&i386_mach_o_vec,&mach_o_le_vec,&mach_o_be_vec,&mach_o_fat_vec,&pef_vec,&pef_xlib_vec,&sym_vec"
        "SELECT_ARCHITECTURES=&bfd_i386_arch,&bfd_powerpc_arch,&bfd_rs6000_arch"
        "HAVE_x86_64_mach_o_vec"
        "HAVE_i386_mach_o_vec"
        "HAVE_mach_o_le_vec"
        "HAVE_mach_o_be_vec"
        "HAVE_mach_o_fat_vec"
        "HAVE_pef_vec"
        "HAVE_pef_xlib_vec"
        "HAVE_sym_vec")
endif()

set_source_files_properties(
    "${_bfd_src_dir}/targets.c"
    "${_bfd_src_dir}/archures.c"
    PROPERTIES COMPILE_DEFINITIONS "${_bfd_tdefaults}")
set_source_files_properties(
    "${_bfd_src_dir}/dwarf2.c"
    PROPERTIES COMPILE_DEFINITIONS "DEBUGDIR=\"/usr/lib/debug\"")
set_source_files_properties(
    "${_bfd_src_dir}/plugin.c"
    PROPERTIES COMPILE_DEFINITIONS "BINDIR=\"/usr/bin\";LIBDIR=\"/usr/lib\"")

add_library(bfd STATIC ${_bfd_srcs})
target_include_directories(bfd BEFORE PRIVATE
    "${_binutils_bin_dir}/bfd"
    "${_binutils_dir}/include"
    "${_bfd_src_dir}")
target_compile_definitions(bfd PRIVATE HAVE_CONFIG_H)
target_link_libraries(bfd PUBLIC iberty libz ${CMAKE_DL_LIBS})

tp_stage_files(.
    "${_binutils_bin_dir}/bfd/bfd.h"
    "${_binutils_dir}/include/ansidecl.h"
    "${_binutils_dir}/include/bfdlink.h"
    "${_binutils_dir}/include/diagnostics.h"
    "${_binutils_dir}/include/symcat.h")
