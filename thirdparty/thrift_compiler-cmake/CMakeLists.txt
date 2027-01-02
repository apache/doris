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

# The compiler can be built without the Thrift runtime and its SSL/Boost dependencies.
tp_require_source(THRIFT)
# Uses the pre-generated bison/flex sources (thrifty.cc, thrifty.hh, thriftl.cc)
# shipped in the release tarball so host bison/flex versions cannot drift.
set(_tc "${TP_THRIFT_DIR}/compiler/cpp/src/thrift")

add_executable(thrift_compiler
    "${TP_CMAKE_DIR}/disable_lsan.c"
    "${_tc}/thrifty.cc"
    "${_tc}/thriftl.cc"
    "${_tc}/audit/t_audit.cpp"
    "${_tc}/common.cc"
    "${_tc}/main.cc"
    "${_tc}/parse/parse.cc"
    "${_tc}/parse/t_typedef.cc"
    "${_tc}/generate/t_generator.cc"
    "${_tc}/generate/validator_parser.cc"
    "${_tc}/generate/go_validator_generator.cc"
    "${_tc}/generate/t_c_glib_generator.cc"
    "${_tc}/generate/t_cl_generator.cc"
    "${_tc}/generate/t_cpp_generator.cc"
    "${_tc}/generate/t_d_generator.cc"
    "${_tc}/generate/t_dart_generator.cc"
    "${_tc}/generate/t_delphi_generator.cc"
    "${_tc}/generate/t_erl_generator.cc"
    "${_tc}/generate/t_go_generator.cc"
    "${_tc}/generate/t_gv_generator.cc"
    "${_tc}/generate/t_haxe_generator.cc"
    "${_tc}/generate/t_html_generator.cc"
    "${_tc}/generate/t_java_generator.cc"
    "${_tc}/generate/t_javame_generator.cc"
    "${_tc}/generate/t_js_generator.cc"
    "${_tc}/generate/t_json_generator.cc"
    "${_tc}/generate/t_kotlin_generator.cc"
    "${_tc}/generate/t_lua_generator.cc"
    "${_tc}/generate/t_markdown_generator.cc"
    "${_tc}/generate/t_mmd_generator.cc"
    "${_tc}/generate/t_netstd_generator.cc"
    "${_tc}/generate/t_ocaml_generator.cc"
    "${_tc}/generate/t_perl_generator.cc"
    "${_tc}/generate/t_php_generator.cc"
    "${_tc}/generate/t_py_generator.cc"
    "${_tc}/generate/t_rb_generator.cc"
    "${_tc}/generate/t_rs_generator.cc"
    "${_tc}/generate/t_st_generator.cc"
    "${_tc}/generate/t_xml_generator.cc"
    "${_tc}/generate/t_xsd_generator.cc")
target_include_directories(thrift_compiler PRIVATE "${TP_THRIFT_DIR}/compiler/cpp/src")
set_target_properties(thrift_compiler PROPERTIES OUTPUT_NAME thrift CXX_STANDARD 17)
target_link_libraries(thrift_compiler PRIVATE ${DORIS_LIBCXX_LINK_LIBS})
