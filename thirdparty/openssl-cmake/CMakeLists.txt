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

# OpenSSL 3.5.x ClickHouse-style static build without running perl Configure.
# Matches build-thirdparty.sh build_openssl:
#   ./Configure --libdir=lib --with-rand-seed=devrandom no-shared no-module no-tests -fPIC
#     linux-x86_64 | linux-aarch64 | darwin64-arm64-cc | no-asm (under MSAN)
#
# Targets: crypto  (libcrypto.a; alias: OpenSSL::Crypto)
#          openssl (libssl.a;    aliases: OpenSSL::SSL, ssl)
# Headers: <openssl/*.h>
#
# When bumping OPENSSL in thirdparty/vars.sh:
#   Patch releases (e.g. 3.5.10 -> 3.5.11) automatically pick up VERSION.dat and
#   .h.in/.c.in templates; if upstream adds/removes .c or perlasm files, run:
#     python3 thirdparty/openssl-cmake/generate_sources.py

tp_require_source(OPENSSL)
find_package(Threads REQUIRED)
find_package(Perl REQUIRED)

set(_openssl_dir "${TP_OPENSSL_DIR}")
set(_openssl_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/openssl")
set(_openssl_gen_dir "${_openssl_bin_dir}/gen")
set(_openssl_asm_dir "${_openssl_bin_dir}/asm")
file(MAKE_DIRECTORY
    "${_openssl_gen_dir}/include/openssl"
    "${_openssl_gen_dir}/include/crypto"
    "${_openssl_gen_dir}/include/internal"
    "${_openssl_gen_dir}/crypto"
    "${_openssl_gen_dir}/providers/common/der"
    "${_openssl_gen_dir}/providers/common/include/prov"
    "${_openssl_asm_dir}")

include("${CMAKE_CURRENT_LIST_DIR}/sources.cmake")

# --- Parse VERSION.dat dynamically so patch upgrades work automatically -------
set(_openssl_version_dat "${_openssl_dir}/VERSION.dat")
if (NOT EXISTS "${_openssl_version_dat}")
    message(FATAL_ERROR "Missing ${_openssl_version_dat}; OpenSSL >= 3.0 is required.")
endif()
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${_openssl_version_dat}")

file(STRINGS "${_openssl_version_dat}" _openssl_ver_lines)
set(_openssl_ver_MAJOR "")
set(_openssl_ver_MINOR "")
set(_openssl_ver_PATCH "")
set(_openssl_ver_PRE_RELEASE_TAG "")
set(_openssl_ver_BUILD_METADATA "")
set(_openssl_ver_RELEASE_DATE "")
set(_openssl_ver_SHLIB_VERSION "")
foreach (_vline IN LISTS _openssl_ver_lines)
    if (_vline MATCHES "^([A-Z_]+)=(.*)$")
        set(_vk "${CMAKE_MATCH_1}")
        set(_vv "${CMAKE_MATCH_2}")
        string(REGEX REPLACE "^\"(.*)\"$" "\\1" _vv "${_vv}")
        set(_openssl_ver_${_vk} "${_vv}")
    endif()
endforeach()

set(_openssl_version "${_openssl_ver_MAJOR}.${_openssl_ver_MINOR}.${_openssl_ver_PATCH}")
set(_openssl_full_version "${_openssl_version}")
if (NOT "${_openssl_ver_PRE_RELEASE_TAG}" STREQUAL "")
    string(APPEND _openssl_full_version "-${_openssl_ver_PRE_RELEASE_TAG}")
endif()
if (NOT "${_openssl_ver_BUILD_METADATA}" STREQUAL "")
    string(APPEND _openssl_full_version "+${_openssl_ver_BUILD_METADATA}")
endif()
math(EXPR _openssl_configured_api "${_openssl_ver_MAJOR} * 10000 + ${_openssl_ver_MINOR} * 100")

# MSan cannot track shadow-memory writes performed inside OpenSSL's raw
# assembly routines; fall back to the pure-C implementation only under MSAN.
if ((ARCH_AMD64 OR ARCH_AARCH64) AND NOT CMAKE_BUILD_TYPE STREQUAL "MSAN")
    set(_openssl_use_asm ON)
else()
    set(_openssl_use_asm OFF)
endif()

if (OS_MACOSX)
    set(_openssl_conf_sys_macros
"# ifndef OPENSSL_SYS_MACOSX
#  define OPENSSL_SYS_MACOSX 1
# endif
")
    set(_openssl_conf_afalg
"# ifndef OPENSSL_NO_AFALGENG
#  define OPENSSL_NO_AFALGENG
# endif
")
    set(_openssl_dso_ext ".dylib")
    if (ARCH_AARCH64)
        set(_openssl_platform "darwin64-arm64-cc")
    else()
        set(_openssl_platform "darwin64-x86_64-cc")
    endif()
else()
    set(_openssl_conf_sys_macros "")
    set(_openssl_conf_afalg "")
    set(_openssl_dso_ext ".so")
    if (ARCH_AARCH64)
        set(_openssl_platform "linux-aarch64")
    else()
        set(_openssl_platform "linux-x86_64")
    endif()
endif()

if (_openssl_use_asm)
    set(_openssl_conf_no_asm "")
else()
    set(_openssl_conf_no_asm
"# ifndef OPENSSL_NO_ASM
#  define OPENSSL_NO_ASM
# endif
")
endif()

# linux-aarch64 uses unsigned char for RC4_INT; x86_64 and darwin64-arm64-cc use unsigned int.
if (OS_LINUX AND ARCH_AARCH64)
    set(_openssl_rc4_int "unsigned char")
else()
    set(_openssl_rc4_int "unsigned int")
endif()

# Read the default non-compliant FIPS placeholder value from upstream Configure
# (SHA-256 of 'holy hand grenade of antioch') without embedding a hex literal.
string(SHA256 _openssl_fips_placeholder "holy hand grenade of antioch")
if (EXISTS "${_openssl_dir}/Configure")
    file(READ "${_openssl_dir}/Configure" _openssl_configure_text)
    if (_openssl_configure_text MATCHES "\\$config\\{FIPSKEY\\}[ \t\r\n]*=[ \t\r\n]*'([0-9a-fA-F]+)'")
        set(_openssl_fips_placeholder "${CMAKE_MATCH_1}")
    endif()
    unset(_openssl_configure_text)
endif()

# --- Render OpenSSL 3 .h.in / .c.in templates in one fast Perl pass ----------
set(_openssl_configdata_pm_tpl [=[
package configdata;
use strict;
use warnings;
use Exporter;
our @ISA = qw(Exporter);
our @EXPORT = qw(%config %target %disabled %withargs %unified_info);
our %config = (
    target => "@_openssl_platform@",
    sourcedir => "@_openssl_dir@",
    builddir => "@_openssl_gen_dir@",
    major => "@_openssl_ver_MAJOR@",
    minor => "@_openssl_ver_MINOR@",
    patch => "@_openssl_ver_PATCH@",
    prerelease => "@_openssl_ver_PRE_RELEASE_TAG@",
    build_metadata => "@_openssl_ver_BUILD_METADATA@",
    shlib_version => "@_openssl_ver_SHLIB_VERSION@",
    version => "@_openssl_version@",
    full_version => "@_openssl_full_version@",
    release_date => "@_openssl_ver_RELEASE_DATE@",
    FIPSKEY => "@_openssl_fips_placeholder@",
    FIPS_VENDOR => "OpenSSL non-compliant FIPS Provider",
    b64l => 1,
    b64 => 0,
    b32 => 0,
    bn_ll => 0,
    rc4_int => "@_openssl_rc4_int@",
);
our %target = (
    dso_scheme => "dlfcn",
    shared_extension => "@_openssl_dso_ext@",
);
our %disabled = ();
our %withargs = ();
our %unified_info = ();
1;
]=])
file(CONFIGURE OUTPUT "${_openssl_gen_dir}/configdata.pm"
    CONTENT "${_openssl_configdata_pm_tpl}" @ONLY)

set(_openssl_dofile_manifest "")
set(_openssl_gen_pub_hdrs "")
foreach (_tpl_pair IN LISTS _openssl_dofile_templates)
    string(REPLACE ":" ";" _tpl_parts "${_tpl_pair}")
    list(GET _tpl_parts 0 _tpl_out_rel)
    list(GET _tpl_parts 1 _tpl_in_rel)
    string(APPEND _openssl_dofile_manifest "${_openssl_gen_dir}/${_tpl_out_rel}\t${_openssl_dir}/${_tpl_in_rel}\n")
    if (_tpl_out_rel MATCHES "^include/openssl/[^/]+\\.h$")
        list(APPEND _openssl_gen_pub_hdrs "${_openssl_gen_dir}/${_tpl_out_rel}")
    endif()
endforeach()
file(CONFIGURE OUTPUT "${_openssl_gen_dir}/dofile_manifest.tsv" CONTENT "${_openssl_dofile_manifest}" @ONLY)

# Preload Perl modules once, then fork per template so oids_to_c / OpenSSL::safe
# package globals never leak across .in files.
set(_openssl_render_pl_tpl [=[
use strict;
use warnings;
use File::Basename qw(dirname);
use File::Path qw(make_path);
use OpenSSL::fallback "@_openssl_dir@/external/perl/MODULES.txt";
use configdata;
use OpenSSL::Template;
use OpenSSL::paramnames;
use oids_to_c;

my ($manifest_path, $src_dir, $gen_dir) = @ARGV;
open my $mf, '<', $manifest_path or die "Cannot open $manifest_path: $!";
my $prepend = <<"EOF";
use File::Spec::Functions;
use lib '$src_dir/Configurations';
use lib '$gen_dir';
use platform;
EOF

while (my $line = <$mf>) {
    chomp $line;
    next if $line eq '';
    my ($out_path, $in_path) = split /\t/, $line, 2;
    make_path(dirname($out_path));
    my $pid = fork();
    die "fork failed for $in_path: $!" if !defined $pid;
    if ($pid == 0) {
        my @autowarntext = ("WARNING: do not edit!", "Generated by Doris thirdparty/openssl-cmake");
        my $tmpl = OpenSSL::Template->new(TYPE => 'FILE', SOURCE => $in_path, FILENAME => $in_path)
            or die "Template init failed for $in_path";
        my $failed = 0;
        my $res = $tmpl->fill_in(
            FILENAME => $in_path,
            HASH => {
                config => \%config,
                target => \%target,
                disabled => \%disabled,
                withargs => \%withargs,
                unified_info => \%unified_info,
                autowarntext => \@autowarntext,
            },
            BROKEN => sub { my %a = @_; warn $a{error}; $failed = 1; return undef; },
            PREPEND => $prepend,
            PACKAGE => 'OpenSSL::safe',
        );
        die "Template fill_in failed for $in_path" if $failed;
        open my $of, '>', $out_path or die "Cannot write $out_path: $!";
        print $of $res;
        close $of or die "Cannot close $out_path: $!";
        exit 0;
    }
    waitpid($pid, 0);
    die "Template child failed for $in_path (status=$?)" if $? != 0;
}
close $mf;
]=])
file(CONFIGURE OUTPUT "${_openssl_gen_dir}/render_templates.pl"
    CONTENT "${_openssl_render_pl_tpl}" @ONLY)

string(SHA256 _openssl_dofile_key
    "${_openssl_dir}|${_openssl_full_version}|${_openssl_ver_RELEASE_DATE}|${_openssl_rc4_int}|${_openssl_dofile_manifest}|${_openssl_configdata_pm_tpl}|${_openssl_render_pl_tpl}")
set(_openssl_dofile_stamp "${_openssl_gen_dir}/.dofile.stamp")
set(_openssl_need_dofile TRUE)
if (EXISTS "${_openssl_dofile_stamp}" AND EXISTS "${_openssl_gen_dir}/crypto/params_idx.c")
    file(READ "${_openssl_dofile_stamp}" _openssl_old_stamp)
    string(STRIP "${_openssl_old_stamp}" _openssl_old_stamp)
    if ("${_openssl_old_stamp}" STREQUAL "${_openssl_dofile_key}")
        set(_openssl_need_dofile FALSE)
    endif()
endif()

if (_openssl_need_dofile)
    execute_process(
        COMMAND "${PERL_EXECUTABLE}"
                "-I${_openssl_gen_dir}"
                "-I${_openssl_dir}/util/perl"
                "-I${_openssl_dir}/providers/common/der"
                "${_openssl_gen_dir}/render_templates.pl"
                "${_openssl_gen_dir}/dofile_manifest.tsv"
                "${_openssl_dir}"
                "${_openssl_gen_dir}"
        RESULT_VARIABLE _openssl_dofile_rc
        ERROR_VARIABLE _openssl_dofile_err)
    if (NOT _openssl_dofile_rc EQUAL 0)
        message(FATAL_ERROR
            "Failed to generate OpenSSL ${_openssl_full_version} template files (rc=${_openssl_dofile_rc}):\n"
            "${_openssl_dofile_err}")
    endif()
    file(WRITE "${_openssl_dofile_stamp}" "${_openssl_dofile_key}\n")
endif()

# --- Public & private generated configuration headers -------------------------
# OPENSSL_RAND_SEED_DEVRANDOM matches --with-rand-seed=devrandom so libcrypto
# reads /dev/urandom directly without pulling glibc >= 2.25 getrandom/getentropy.
set(_openssl_configuration_h_content [=[
/* Generated by Doris thirdparty/openssl-cmake */
#ifndef OPENSSL_CONFIGURATION_H
#define OPENSSL_CONFIGURATION_H
#pragma once

#ifdef __cplusplus
extern "C" {
#endif

#ifdef OPENSSL_ALGORITHM_DEFINES
#error OPENSSL_ALGORITHM_DEFINES no longer supported
#endif

@_openssl_conf_sys_macros@# define OPENSSL_CONFIGURED_API @_openssl_configured_api@
# ifndef OPENSSL_RAND_SEED_DEVRANDOM
#  define OPENSSL_RAND_SEED_DEVRANDOM
# endif
# ifndef OPENSSL_THREADS
#  define OPENSSL_THREADS
# endif
# ifndef OPENSSL_NO_ACVP_TESTS
#  define OPENSSL_NO_ACVP_TESTS
# endif
@_openssl_conf_afalg@# ifndef OPENSSL_NO_ASAN
#  define OPENSSL_NO_ASAN
# endif
@_openssl_conf_no_asm@# ifndef OPENSSL_NO_BROTLI
#  define OPENSSL_NO_BROTLI
# endif
# ifndef OPENSSL_NO_BROTLI_DYNAMIC
#  define OPENSSL_NO_BROTLI_DYNAMIC
# endif
# ifndef OPENSSL_NO_CRYPTO_MDEBUG
#  define OPENSSL_NO_CRYPTO_MDEBUG
# endif
# ifndef OPENSSL_NO_CRYPTO_MDEBUG_BACKTRACE
#  define OPENSSL_NO_CRYPTO_MDEBUG_BACKTRACE
# endif
# ifndef OPENSSL_NO_DEMOS
#  define OPENSSL_NO_DEMOS
# endif
# ifndef OPENSSL_NO_DEVCRYPTOENG
#  define OPENSSL_NO_DEVCRYPTOENG
# endif
# ifndef OPENSSL_NO_EC_NISTP_64_GCC_128
#  define OPENSSL_NO_EC_NISTP_64_GCC_128
# endif
# ifndef OPENSSL_NO_EGD
#  define OPENSSL_NO_EGD
# endif
# ifndef OPENSSL_NO_EXTERNAL_TESTS
#  define OPENSSL_NO_EXTERNAL_TESTS
# endif
# ifndef OPENSSL_NO_FIPS_JITTER
#  define OPENSSL_NO_FIPS_JITTER
# endif
# ifndef OPENSSL_NO_FIPS_POST
#  define OPENSSL_NO_FIPS_POST
# endif
# ifndef OPENSSL_NO_FIPS_SECURITYCHECKS
#  define OPENSSL_NO_FIPS_SECURITYCHECKS
# endif
# ifndef OPENSSL_NO_FUZZ_AFL
#  define OPENSSL_NO_FUZZ_AFL
# endif
# ifndef OPENSSL_NO_FUZZ_LIBFUZZER
#  define OPENSSL_NO_FUZZ_LIBFUZZER
# endif
# ifndef OPENSSL_NO_H3DEMO
#  define OPENSSL_NO_H3DEMO
# endif
# ifndef OPENSSL_NO_HQINTEROP
#  define OPENSSL_NO_HQINTEROP
# endif
# ifndef OPENSSL_NO_JITTER
#  define OPENSSL_NO_JITTER
# endif
# ifndef OPENSSL_NO_KTLS
#  define OPENSSL_NO_KTLS
# endif
# ifndef OPENSSL_NO_LOADERENG
#  define OPENSSL_NO_LOADERENG
# endif
# ifndef OPENSSL_NO_MD2
#  define OPENSSL_NO_MD2
# endif
# ifndef OPENSSL_NO_MSAN
#  define OPENSSL_NO_MSAN
# endif
# ifndef OPENSSL_NO_PIE
#  define OPENSSL_NO_PIE
# endif
# ifndef OPENSSL_NO_RC5
#  define OPENSSL_NO_RC5
# endif
# ifndef OPENSSL_NO_SCTP
#  define OPENSSL_NO_SCTP
# endif
# ifndef OPENSSL_NO_SSL3
#  define OPENSSL_NO_SSL3
# endif
# ifndef OPENSSL_NO_SSL3_METHOD
#  define OPENSSL_NO_SSL3_METHOD
# endif
# ifndef OPENSSL_NO_SSLKEYLOG
#  define OPENSSL_NO_SSLKEYLOG
# endif
# ifndef OPENSSL_NO_TESTS
#  define OPENSSL_NO_TESTS
# endif
# ifndef OPENSSL_NO_TFO
#  define OPENSSL_NO_TFO
# endif
# ifndef OPENSSL_NO_TRACE
#  define OPENSSL_NO_TRACE
# endif
# ifndef OPENSSL_NO_UBSAN
#  define OPENSSL_NO_UBSAN
# endif
# ifndef OPENSSL_NO_UNIT_TEST
#  define OPENSSL_NO_UNIT_TEST
# endif
# ifndef OPENSSL_NO_UPLINK
#  define OPENSSL_NO_UPLINK
# endif
# ifndef OPENSSL_NO_WEAK_SSL_CIPHERS
#  define OPENSSL_NO_WEAK_SSL_CIPHERS
# endif
# ifndef OPENSSL_NO_WINSTORE
#  define OPENSSL_NO_WINSTORE
# endif
# ifndef OPENSSL_NO_ZLIB
#  define OPENSSL_NO_ZLIB
# endif
# ifndef OPENSSL_NO_ZLIB_DYNAMIC
#  define OPENSSL_NO_ZLIB_DYNAMIC
# endif
# ifndef OPENSSL_NO_ZSTD
#  define OPENSSL_NO_ZSTD
# endif
# ifndef OPENSSL_NO_ZSTD_DYNAMIC
#  define OPENSSL_NO_ZSTD_DYNAMIC
# endif
# ifndef OPENSSL_NO_DYNAMIC_ENGINE
#  define OPENSSL_NO_DYNAMIC_ENGINE
# endif

# undef I386_ONLY

#if !defined(OPENSSL_SYS_UEFI)
#  undef BN_LLONG
#  define SIXTY_FOUR_BIT_LONG
#  undef SIXTY_FOUR_BIT
#  undef THIRTY_TWO_BIT
#endif

# define RC4_INT @_openssl_rc4_int@

#if defined(OPENSSL_NO_COMP) || (defined(OPENSSL_NO_BROTLI) && defined(OPENSSL_NO_ZSTD) && defined(OPENSSL_NO_ZLIB))
#define OPENSSL_NO_COMP_ALG
#else
#undef OPENSSL_NO_COMP_ALG
#endif

#ifdef __cplusplus
}
#endif

#endif /* OPENSSL_CONFIGURATION_H */
]=])

file(CONFIGURE OUTPUT "${_openssl_gen_dir}/include/openssl/configuration.h"
    CONTENT "${_openssl_configuration_h_content}" @ONLY)

# Purge stale OpenSSL 1.1 headers from warm build directories before staging 3.x.
if (EXISTS "${TP_INCLUDE_DIR}/openssl/opensslv.h" AND NOT EXISTS "${TP_INCLUDE_DIR}/openssl/configuration.h")
    file(REMOVE_RECURSE "${TP_INCLUDE_DIR}/openssl")
endif()

file(GLOB _openssl_static_pub_hdrs "${_openssl_dir}/include/openssl/*.h")
tp_stage_files(openssl
    ${_openssl_static_pub_hdrs}
    ${_openssl_gen_pub_hdrs}
    "${_openssl_gen_dir}/include/openssl/configuration.h")

file(CONFIGURE OUTPUT "${_openssl_gen_dir}/include/crypto/bn_conf.h" CONTENT [=[
#ifndef OSSL_CRYPTO_BN_CONF_H
# define OSSL_CRYPTO_BN_CONF_H
# pragma once
# define SIXTY_FOUR_BIT_LONG
# undef SIXTY_FOUR_BIT
# undef THIRTY_TWO_BIT
#endif
]=] @ONLY)

file(CONFIGURE OUTPUT "${_openssl_gen_dir}/include/crypto/dso_conf.h" CONTENT [=[
#ifndef OSSL_CRYPTO_DSO_CONF_H
# define OSSL_CRYPTO_DSO_CONF_H
# pragma once
# define DSO_DLFCN
# define HAVE_DLFCN_H
# define DSO_EXTENSION "@_openssl_dso_ext@"
#endif
]=] @ONLY)

file(CONFIGURE OUTPUT "${_openssl_gen_dir}/crypto/buildinf.h" CONTENT [=[
#define PLATFORM "platform: @_openssl_platform@"
#define DATE "built on: Doris CMake source build"
static const char compiler_flags[] = {
    'c','o','m','p','i','l','e','r',':',' ','c','l','a','n','g',' ','-','f','P','I','C','\0'
};
]=] @ONLY)

# --- Platform & perlasm source selection -------------------------------------
set(_openssl_crypto_srcs
    ${_openssl_crypto_common_srcs}
    ${_openssl_gen_c_srcs})
if (OS_LINUX)
    list(APPEND _openssl_crypto_srcs ${_openssl_crypto_linux_srcs})
endif()

set(_openssl_common_defs
    OPENSSL_BUILDING_OPENSSL
    OPENSSL_PIC
    "OPENSSLDIR=\"/etc/pki/tls\""
    "ENGINESDIR=\"/usr/lib64/engines-3\""
    "MODULESDIR=\"/usr/lib64/ossl-modules\"")
if (NOT (OS_LINUX AND ARCH_AARCH64))
    list(APPEND _openssl_common_defs L_ENDIAN)
endif()
if (OS_LINUX)
    list(APPEND _openssl_common_defs OPENSSL_USE_NODELETE)
elseif (OS_MACOSX)
    list(APPEND _openssl_common_defs _REENTRANT)
endif()

set(_openssl_crypto_defs STATIC_LEGACY)
set(_openssl_ssl_defs "")
if (_openssl_use_asm)
    file(GLOB _openssl_perlasm_helpers
        "${_openssl_dir}/crypto/perlasm/*.pl"
        "${_openssl_dir}/providers/common/der/*.pm")

    if (ARCH_AMD64)
        if (OS_MACOSX)
            set(_openssl_perlasm_scheme "macosx")
        else()
            set(_openssl_perlasm_scheme "elf")
        endif()
        set(_openssl_perlasm_list ${_openssl_x86_64_perlasm})
        list(APPEND _openssl_crypto_srcs ${_openssl_crypto_x86_64_asm_c_srcs})
        list(APPEND _openssl_crypto_defs ${_openssl_x86_64_asm_defs})
        list(APPEND _openssl_ssl_defs ${_openssl_ssl_x86_64_asm_defs})
    elseif (ARCH_AARCH64)
        if (OS_MACOSX)
            set(_openssl_perlasm_scheme "ios64")
            list(APPEND _openssl_crypto_srcs ${_openssl_crypto_arm64_darwin_asm_c_srcs})
        else()
            set(_openssl_perlasm_scheme "linux64")
            list(APPEND _openssl_crypto_srcs ${_openssl_crypto_arm64_linux_asm_c_srcs})
        endif()
        set(_openssl_perlasm_list ${_openssl_arm64_perlasm})
        list(APPEND _openssl_crypto_srcs ${_openssl_crypto_arm64_asm_c_srcs})
        list(APPEND _openssl_crypto_defs ${_openssl_arm64_asm_defs})
        list(APPEND _openssl_ssl_defs ${_openssl_ssl_arm64_asm_defs})
    endif()

    set(_openssl_perlasm_cflags "")
    foreach (_asm_def IN LISTS _openssl_common_defs _openssl_crypto_defs)
        list(APPEND _openssl_perlasm_cflags "-D${_asm_def}")
    endforeach()

    # Export CC into the perlasm environment: scripts probe $ENV{CC} at
    # generation time to enable AVX/AVX2/AVX512/ARMv8 extensions.
    foreach (_openssl_pair IN LISTS _openssl_perlasm_list)
        string(REPLACE ":" ";" _openssl_parts "${_openssl_pair}")
        list(GET _openssl_parts 0 _openssl_asm_rel)
        list(GET _openssl_parts 1 _openssl_pl_rel)
        set(_openssl_asm_out "${_openssl_asm_dir}/${_openssl_asm_rel}")
        set(_openssl_pl_in "${_openssl_dir}/${_openssl_pl_rel}")
        get_filename_component(_openssl_asm_out_dir "${_openssl_asm_out}" DIRECTORY)
        file(MAKE_DIRECTORY "${_openssl_asm_out_dir}")
        add_custom_command(
            OUTPUT "${_openssl_asm_out}"
            COMMAND "${CMAKE_COMMAND}" -E env "CC=${CMAKE_C_COMPILER}"
                    "${PERL_EXECUTABLE}" "${_openssl_pl_in}"
                    "${_openssl_perlasm_scheme}"
                    "-I${_openssl_gen_dir}/include"
                    "-I${_openssl_dir}/include"
                    "-I${_openssl_dir}/crypto"
                    ${_openssl_perlasm_cflags}
                    "${_openssl_asm_out}"
            DEPENDS "${_openssl_pl_in}" ${_openssl_perlasm_helpers}
            VERBATIM)
        list(APPEND _openssl_crypto_srcs "${_openssl_asm_out}")
    endforeach()
else()
    list(APPEND _openssl_crypto_srcs ${_openssl_crypto_no_asm_c_srcs})
    list(APPEND _openssl_crypto_defs OPENSSL_NO_ASM)
    list(APPEND _openssl_ssl_defs OPENSSL_NO_ASM)
endif()

# --- Targets: crypto (libcrypto.a) and openssl (libssl.a) --------------------
add_library(crypto STATIC ${_openssl_crypto_srcs})
set_target_properties(crypto PROPERTIES OUTPUT_NAME crypto)
target_include_directories(crypto BEFORE PRIVATE
    "${_openssl_gen_dir}"
    "${_openssl_gen_dir}/include"
    "${_openssl_gen_dir}/crypto"
    "${_openssl_gen_dir}/providers/common/include"
    "${_openssl_gen_dir}/providers/common/include/prov"
    "${_openssl_dir}"
    "${_openssl_dir}/include"
    "${_openssl_dir}/crypto"
    "${_openssl_dir}/crypto/modes"
    "${_openssl_dir}/crypto/ec/curve448"
    "${_openssl_dir}/crypto/ec/curve448/arch_32"
    "${_openssl_dir}/crypto/ec/curve448/arch_64"
    "${_openssl_dir}/providers/common/include"
    "${_openssl_dir}/providers/fips/include"
    "${_openssl_dir}/providers/implementations/include")
target_include_directories(crypto SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(crypto PRIVATE ${_openssl_common_defs} ${_openssl_crypto_defs})
if (OS_LINUX)
    target_compile_options(crypto PRIVATE -Wa,--noexecstack)
endif()
target_link_libraries(crypto PUBLIC Threads::Threads ${CMAKE_DL_LIBS})
tp_alias(OpenSSL::Crypto crypto)

add_library(openssl STATIC ${_openssl_ssl_srcs})
set_target_properties(openssl PROPERTIES OUTPUT_NAME ssl)
target_include_directories(openssl BEFORE PRIVATE
    "${_openssl_gen_dir}"
    "${_openssl_gen_dir}/include"
    "${_openssl_dir}"
    "${_openssl_dir}/include")
target_include_directories(openssl SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(openssl PRIVATE ${_openssl_common_defs} ${_openssl_ssl_defs})
target_link_libraries(openssl PUBLIC crypto)
tp_alias(OpenSSL::SSL openssl)
tp_alias(ssl openssl)
