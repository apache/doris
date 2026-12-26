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

# dragonbox (1.1.3). Provides both the header-only dragonbox target and the
# optional dragonbox_to_chars static target (DRAGONBOX_INSTALL_TO_CHARS=ON).
# Targets: dragonbox, dragonbox::dragonbox, dragonbox_to_chars,
#          dragonbox::dragonbox_to_chars.
# Headers: <dragonbox/dragonbox.h> <dragonbox/dragonbox_to_chars.h>
tp_require_source(DRAGONBOX)
set(_dragonbox_dir "${TP_DRAGONBOX_DIR}")

add_library(dragonbox INTERFACE)
tp_alias(dragonbox::dragonbox dragonbox)

add_library(dragonbox_to_chars STATIC
    "${_dragonbox_dir}/source/dragonbox_to_chars.cpp")
target_include_directories(dragonbox_to_chars BEFORE PRIVATE
    "${_dragonbox_dir}/include")
tp_alias(dragonbox::dragonbox_to_chars dragonbox_to_chars)

tp_stage_dir("${_dragonbox_dir}/include/dragonbox" dragonbox)
