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

tp_require_source(RAGEL)
set(_ragel_cfg_dir "${CMAKE_CURRENT_BINARY_DIR}/ragel_gen")
file(MAKE_DIRECTORY "${_ragel_cfg_dir}")
file(CONFIGURE OUTPUT "${_ragel_cfg_dir}/config.h" CONTENT
"/* Generated for Doris ragel build. */
#define PACKAGE \"ragel\"
#define PACKAGE_BUGREPORT \"\"
#define PACKAGE_NAME \"ragel\"
#define PACKAGE_STRING \"ragel 6.10\"
#define PACKAGE_TARNAME \"ragel\"
#define PACKAGE_URL \"\"
#define PACKAGE_VERSION \"6.10\"
#define VERSION \"6.10\"
")
set(_rg "${TP_RAGEL_DIR}/ragel")
add_executable(ragel
    "${TP_CMAKE_DIR}/disable_lsan.c"
    "${_rg}/main.cpp"
    "${_rg}/parsetree.cpp"
    "${_rg}/parsedata.cpp"
    "${_rg}/fsmstate.cpp"
    "${_rg}/fsmbase.cpp"
    "${_rg}/fsmattach.cpp"
    "${_rg}/fsmmin.cpp"
    "${_rg}/fsmgraph.cpp"
    "${_rg}/fsmap.cpp"
    "${_rg}/rlscan.cpp"
    "${_rg}/rlparse.cpp"
    "${_rg}/inputdata.cpp"
    "${_rg}/common.cpp"
    "${_rg}/redfsm.cpp"
    "${_rg}/gendata.cpp"
    "${_rg}/cdcodegen.cpp"
    "${_rg}/cdtable.cpp"
    "${_rg}/cdftable.cpp"
    "${_rg}/cdflat.cpp"
    "${_rg}/cdfflat.cpp"
    "${_rg}/cdgoto.cpp"
    "${_rg}/cdfgoto.cpp"
    "${_rg}/cdipgoto.cpp"
    "${_rg}/cdsplit.cpp"
    "${_rg}/javacodegen.cpp"
    "${_rg}/rubycodegen.cpp"
    "${_rg}/rubytable.cpp"
    "${_rg}/rubyftable.cpp"
    "${_rg}/rubyflat.cpp"
    "${_rg}/rubyfflat.cpp"
    "${_rg}/rbxgoto.cpp"
    "${_rg}/cscodegen.cpp"
    "${_rg}/cstable.cpp"
    "${_rg}/csftable.cpp"
    "${_rg}/csflat.cpp"
    "${_rg}/csfflat.cpp"
    "${_rg}/csgoto.cpp"
    "${_rg}/csfgoto.cpp"
    "${_rg}/csipgoto.cpp"
    "${_rg}/cssplit.cpp"
    "${_rg}/dotcodegen.cpp"
    "${_rg}/xmlcodegen.cpp"
    "${_rg}/gocodegen.cpp"
    "${_rg}/gotable.cpp"
    "${_rg}/goftable.cpp"
    "${_rg}/goflat.cpp"
    "${_rg}/gofflat.cpp"
    "${_rg}/gogoto.cpp"
    "${_rg}/gofgoto.cpp"
    "${_rg}/goipgoto.cpp"
    "${_rg}/gotablish.cpp"
    "${_rg}/mlcodegen.cpp"
    "${_rg}/mltable.cpp"
    "${_rg}/mlftable.cpp"
    "${_rg}/mlflat.cpp"
    "${_rg}/mlfflat.cpp"
    "${_rg}/mlgoto.cpp"
    "${_rg}/mlfgoto.cpp")
target_include_directories(ragel BEFORE PRIVATE
    "${_ragel_cfg_dir}"
    "${_rg}"
    "${TP_RAGEL_DIR}/aapl")
set_target_properties(ragel PROPERTIES CXX_STANDARD 17)
target_link_libraries(ragel PRIVATE ${DORIS_LIBCXX_LINK_LIBS})
