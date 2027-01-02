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

# GNU gettext 0.21 runtime libintl for macOS (be/cmake/thirdparty.cmake links
# intl only on OS_MACOSX; Linux provides gettext in glibc).
#
# Target (OS_MACOSX only): intl (libintl.a)
# Header (OS_MACOSX only): <libintl.h>

if (NOT OS_MACOSX)
    return()
endif()

tp_require_source(GETTEXT)
find_package(Threads REQUIRED)

set(_gettext_rt_dir "${TP_GETTEXT_DIR}/gettext-runtime")
set(_gettext_intl_dir "${_gettext_rt_dir}/intl")
set(_gettext_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/gettext")
file(MAKE_DIRECTORY "${_gettext_bin_dir}")

# Generate config.h, libgnuintl.h, libintl.h and localename-table.h from the
# upstream templates without touching TP_GETTEXT_DIR.
function(_gettext_generate_headers rt_dir intl_dir bin_dir)
    file(READ "${rt_dir}/config.h.in" _cfg)
    set(_defs
        "ENABLE_NLS=1"
        "ENABLE_RELOCATABLE=1"
        "FLEXIBLE_ARRAY_MEMBER=/**/"
        "HAVE_ALLOCA=1"
        "HAVE_ALLOCA_H=1"
        "HAVE_ASPRINTF=1"
        "HAVE_BUILTIN_EXPECT=1"
        "HAVE_CFLOCALECOPYPREFERREDLANGUAGES=1"
        "HAVE_CFPREFERENCESCOPYAPPVALUE=1"
        "HAVE_DECL_FEOF_UNLOCKED=1"
        "HAVE_DECL_FGETS_UNLOCKED=0"
        "HAVE_DECL__SNPRINTF=0"
        "HAVE_DECL__SNWPRINTF=0"
        "HAVE_FWPRINTF=1"
        "HAVE_GETCWD=1"
        "HAVE_GETEGID=1"
        "HAVE_GETEUID=1"
        "HAVE_GETGID=1"
        "HAVE_GETUID=1"
        "HAVE_GOOD_USELOCALE=1"
        "HAVE_ICONV=1"
        "HAVE_INTMAX_T=1"
        "HAVE_INTTYPES_H=1"
        "HAVE_INTTYPES_H_WITH_UINTMAX=1"
        "HAVE_LANGINFO_CODESET=1"
        "HAVE_LANGINFO_H=1"
        "HAVE_LC_MESSAGES=1"
        "HAVE_LIMITS_H=1"
        "HAVE_LONG_LONG_INT=1"
        "HAVE_MBRTOWC=1"
        "HAVE_MMAP=1"
        "HAVE_MUNMAP=1"
        "HAVE_NEWLOCALE=1"
        "HAVE_NL_LANGINFO=1"
        "HAVE_POSIX_PRINTF=1"
        "HAVE_PTHREAD_API=1"
        "HAVE_PTHREAD_MUTEX_RECURSIVE=1"
        "HAVE_PTHREAD_RWLOCK=1"
        "HAVE_SNPRINTF=1"
        "HAVE_SNPRINTF_RETVAL_C99=1"
        "HAVE_STDINT_H=1"
        "HAVE_STDINT_H_WITH_UINTMAX=1"
        "HAVE_STDLIB_H=1"
        "HAVE_STPCPY=1"
        "HAVE_STRCASECMP=1"
        "HAVE_STRDUP=1"
        "HAVE_STRINGS_H=1"
        "HAVE_STRING_H=1"
        "HAVE_STRNLEN=1"
        "HAVE_STRTOUL=1"
        "HAVE_SYS_PARAM_H=1"
        "HAVE_SYS_STAT_H=1"
        "HAVE_SYS_TYPES_H=1"
        "HAVE_TSEARCH=1"
        "HAVE_UINTMAX_T=1"
        "HAVE_UNISTD_H=1"
        "HAVE_UNSIGNED_LONG_LONG_INT=1"
        "HAVE_USELOCALE=1"
        "HAVE_VISIBILITY=1"
        "HAVE_WCHAR_H=1"
        "HAVE_WCHAR_T=1"
        "HAVE_WCRTOMB=1"
        "HAVE_WCSLEN=1"
        "HAVE_WCSNLEN=1"
        "HAVE_WINT_T=1"
        "HAVE_WORKING_USELOCALE=1"
        "HAVE_WPRINTF=1"
        "ICONV_CONST="
        "PACKAGE=\"gettext-runtime\""
        "PACKAGE_VERSION=\"0.21\""
        "SETLOCALE_NULL_ALL_MTSAFE=1"
        "SETLOCALE_NULL_ONE_MTSAFE=1"
        "SIZEOF_INT=4"
        "SIZEOF_LONG=8"
        "SIZEOF_VOID_P=8"
        "STDC_HEADERS=1"
        "USER_LABEL_PREFIX=_"
        "USE_POSIX_THREADS=1"
        "VERSION=\"0.21\"")
    foreach (_entry IN LISTS _defs)
        if (_entry MATCHES "^([A-Za-z0-9_]+)=(.*)$")
            set(_key "${CMAKE_MATCH_1}")
            set(_val "${CMAKE_MATCH_2}")
            string(REGEX REPLACE
                "(^|\n)([ \t]*)#[ \t]*undef[ \t]+${_key}([ \t\r\n]|$)"
                "\\1\\2#define ${_key} ${_val}\\3"
                _cfg "${_cfg}")
        endif()
    endforeach()
    file(CONFIGURE OUTPUT "${bin_dir}/config.h" CONTENT "@_cfg@" @ONLY)

    file(READ "${intl_dir}/export.h" _export_h)
    string(REPLACE "@HAVE_VISIBILITY@" "1" _export_h "${_export_h}")

    file(READ "${intl_dir}/libgnuintl.in.h" _libintl)
    string(REGEX REPLACE "[^\n]*IN_LIBGLOCALE[^\n]*\n" "" _libintl "${_libintl}")
    string(REPLACE "@HAVE_POSIX_PRINTF@" "1" _libintl "${_libintl}")
    string(REPLACE "@HAVE_ASPRINTF@" "1" _libintl "${_libintl}")
    string(REPLACE "@HAVE_SNPRINTF@" "1" _libintl "${_libintl}")
    string(REPLACE "@HAVE_WPRINTF@" "1" _libintl "${_libintl}")
    string(REPLACE "@HAVE_NAMELESS_LOCALES@" "0" _libintl "${_libintl}")
    string(REPLACE "@HAVE_NEWLOCALE@" "1" _libintl "${_libintl}")
    file(CONFIGURE OUTPUT "${bin_dir}/libintl.h" CONTENT "@_libintl@" @ONLY)

    set(_libgnuintl "${_libintl}")
    string(REGEX REPLACE "extern ([^\"])" "extern LIBINTL_DLL_EXPORTED \\1" _libgnuintl "${_libgnuintl}")
    string(REPLACE "#define _LIBINTL_H 1" "#define _LIBINTL_H 1\n${_export_h}" _libgnuintl "${_libgnuintl}")
    file(CONFIGURE OUTPUT "${bin_dir}/libgnuintl.h" CONTENT "@_libgnuintl@" @ONLY)

    file(READ "${intl_dir}/localename-table.in.h" _lntable)
    string(REGEX REPLACE "extern ([^\"])" "extern LIBINTL_DLL_EXPORTED \\1" _lntable "${_lntable}")
    string(REPLACE "extern," "extern LIBINTL_DLL_EXPORTED," _lntable "${_lntable}")
    string(REPLACE "#if HAVE_WORKING_USELOCALE" "#if HAVE_WORKING_USELOCALE\n${_export_h}" _lntable "${_lntable}")
    file(CONFIGURE OUTPUT "${bin_dir}/localename-table.h" CONTENT "@_lntable@" @ONLY)
endfunction()

_gettext_generate_headers("${_gettext_rt_dir}" "${_gettext_intl_dir}" "${_gettext_bin_dir}")

set(_intl_srcs
    "${_gettext_intl_dir}/bindtextdom.c"
    "${_gettext_intl_dir}/dcgettext.c"
    "${_gettext_intl_dir}/dgettext.c"
    "${_gettext_intl_dir}/gettext.c"
    "${_gettext_intl_dir}/finddomain.c"
    "${_gettext_intl_dir}/hash-string.c"
    "${_gettext_intl_dir}/loadmsgcat.c"
    "${_gettext_intl_dir}/localealias.c"
    "${_gettext_intl_dir}/textdomain.c"
    "${_gettext_intl_dir}/l10nflist.c"
    "${_gettext_intl_dir}/explodename.c"
    "${_gettext_intl_dir}/dcigettext.c"
    "${_gettext_intl_dir}/dcngettext.c"
    "${_gettext_intl_dir}/dngettext.c"
    "${_gettext_intl_dir}/ngettext.c"
    "${_gettext_intl_dir}/plural.c"
    "${_gettext_intl_dir}/plural-exp.c"
    "${_gettext_intl_dir}/localcharset.c"
    "${_gettext_intl_dir}/threadlib.c"
    "${_gettext_intl_dir}/lock.c"
    "${_gettext_intl_dir}/relocatable.c"
    "${_gettext_intl_dir}/langprefs.c"
    "${_gettext_intl_dir}/localename.c"
    "${_gettext_intl_dir}/localename-table.c"
    "${_gettext_intl_dir}/log.c"
    "${_gettext_intl_dir}/printf.c"
    "${_gettext_intl_dir}/setlocale.c"
    "${_gettext_intl_dir}/setlocale-lock.c"
    "${_gettext_intl_dir}/setlocale_null.c"
    "${_gettext_intl_dir}/version.c"
    "${_gettext_intl_dir}/xsize.c"
    "${_gettext_intl_dir}/osdep.c"
    "${_gettext_intl_dir}/intl-compat.c")

add_library(intl STATIC ${_intl_srcs})
target_include_directories(intl BEFORE PRIVATE
    "${_gettext_bin_dir}"
    "${_gettext_intl_dir}"
    "${_gettext_rt_dir}")
target_compile_definitions(intl PRIVATE
    HAVE_CONFIG_H
    LOCALEDIR="/usr/local/share/locale"
    LOCALE_ALIAS_PATH="/usr/local/share/locale"
    LIBDIR="/usr/local/lib"
    INSTALLDIR="/usr/local/lib"
    BUILDING_LIBINTL
    IN_LIBINTL
    ENABLE_RELOCATABLE=1
    IN_LIBRARY
    NO_XMALLOC
    set_relocation_prefix=libintl_set_relocation_prefix
    relocate=libintl_relocate
    relocate2=libintl_relocate2
    DEPENDS_ON_LIBICONV=1)

target_link_libraries(intl PUBLIC
    iconv
    "-framework CoreFoundation"
    Threads::Threads)

tp_stage_files(. "${_gettext_bin_dir}/libintl.h")
