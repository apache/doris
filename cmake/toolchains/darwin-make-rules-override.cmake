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

# Loaded after CMake's Platform/Darwin.cmake when cross-compiling to Darwin with
# LLVM binutils (llvm-ar / llvm-ranlib), overriding Apple cctools-only ranlib
# flag `-no_warning_for_no_symbols` which llvm-ranlib rejects.

if (CMAKE_RANLIB MATCHES "llvm-ranlib")
    foreach (_doris_lang C CXX ASM)
        set(CMAKE_${_doris_lang}_ARCHIVE_CREATE "<CMAKE_AR> qc <TARGET> <LINK_FLAGS> <OBJECTS>")
        set(CMAKE_${_doris_lang}_ARCHIVE_APPEND "<CMAKE_AR> q <TARGET> <LINK_FLAGS> <OBJECTS>")
        set(CMAKE_${_doris_lang}_ARCHIVE_FINISH "<CMAKE_RANLIB> <TARGET>")
    endforeach()
endif()
