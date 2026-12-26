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

# MeCab IPADIC dictionary data files (mecab-ipadic-2.7.0-20250920).
# Symlinked into ${THIRDPARTY_DIR}/share/${TP_MECAB_IPADIC_SOURCE} so
# be/CMakeLists.txt's install rule finds it at the prebuilt path unchanged.
#
# Target: mecab_ipadic (INTERFACE)

tp_require_source(MECAB_IPADIC)

file(MAKE_DIRECTORY "${THIRDPARTY_DIR}/share")
set(_mecab_ipadic_dst "${THIRDPARTY_DIR}/share/${TP_MECAB_IPADIC_SOURCE}")
if (IS_SYMLINK "${_mecab_ipadic_dst}" OR EXISTS "${_mecab_ipadic_dst}")
    file(REMOVE_RECURSE "${_mecab_ipadic_dst}")
endif()
file(CREATE_LINK "${TP_MECAB_IPADIC_DIR}" "${_mecab_ipadic_dst}" SYMBOLIC)

add_library(mecab_ipadic INTERFACE)

unset(_mecab_ipadic_dst)
