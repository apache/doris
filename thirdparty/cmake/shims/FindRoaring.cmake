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

# Redirect find_package(Roaring) to the in-graph roaring target.
if (DEFINED TP_INCLUDE_DIR AND TP_INCLUDE_DIR)
    set(_roaring_shim_inc "${TP_INCLUDE_DIR}")
else()
    set(_roaring_shim_inc "${THIRDPARTY_DIR}/include")
endif()
set(Roaring_FOUND TRUE)
set(ROARING_FOUND TRUE)
set(Roaring_INCLUDE_DIR "${_roaring_shim_inc}" CACHE PATH "" FORCE)
set(Roaring_LIBRARY roaring CACHE STRING "" FORCE)
unset(_roaring_shim_inc)
