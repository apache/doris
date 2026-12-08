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

# Paimon's old zstd-safe calls ZSTD_copyCCtx, which zstd 1.6.0 removed.
# Resolving it from Lance pulls in a second zstd_compress.o and causes duplicate
# definitions. Keep each Rust library's bundled codec private without changing
# its version or modifying the installed SDK. Every BE/UT consumer uses these targets.
function(isolate_rust_zstd target)
    get_target_property(source_archive ${target} IMPORTED_LOCATION)
    set(private_archive "${CMAKE_BINARY_DIR}/private-zstd/lib${target}.a")
    set(helper "${BASE_DIR}/../build-support/isolate-zstd.py")
    set(python_launcher "${BASE_DIR}/../build-support/python3.sh")
    set(objcopy "${CMAKE_OBJCOPY}")
    if(APPLE)
        # Apple's tools do not provide objcopy. The LLVM tool supports Mach-O archives.
        get_filename_component(compiler_dir "${CMAKE_CXX_COMPILER}" DIRECTORY)
        find_program(DORIS_ZSTD_OBJCOPY NAMES llvm-objcopy HINTS "${compiler_dir}" REQUIRED)
        set(objcopy "${DORIS_ZSTD_OBJCOPY}")
    endif()
    add_custom_command(OUTPUT "${private_archive}"
        COMMAND bash "${python_launcher}" "${helper}"
            --nm "${CMAKE_NM}" --objcopy "${objcopy}" --prefix "doris_${target}_"
            --input "${source_archive}" --output "${private_archive}"
        DEPENDS "${source_archive}" "${helper}" "${python_launcher}"
            "${CMAKE_NM}" "${objcopy}"
        COMMENT "Isolating the bundled zstd symbols in ${target}"
        VERBATIM)
    add_custom_target(${target}_private_zstd DEPENDS "${private_archive}")
    add_dependencies(${target} ${target}_private_zstd)
    set_target_properties(${target} PROPERTIES IMPORTED_LOCATION "${private_archive}")
endfunction()
