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

# lzo 2.10.
# Target: lzo2.
# Headers: <lzo/*.h>
tp_require_source(LZO2)
set(_lzo2_dir "${TP_LZO2_DIR}")

# Leave LZO_HAVE_CONFIG_H undefined so lzoconf.h/lzodefs.h derive types,
# alignment and endianness directly from compiler builtins on all 64-bit targets.
add_library(lzo2 STATIC
    "${_lzo2_dir}/src/lzo1.c"
    "${_lzo2_dir}/src/lzo1_99.c"
    "${_lzo2_dir}/src/lzo1a.c"
    "${_lzo2_dir}/src/lzo1a_99.c"
    "${_lzo2_dir}/src/lzo1b_1.c"
    "${_lzo2_dir}/src/lzo1b_2.c"
    "${_lzo2_dir}/src/lzo1b_3.c"
    "${_lzo2_dir}/src/lzo1b_4.c"
    "${_lzo2_dir}/src/lzo1b_5.c"
    "${_lzo2_dir}/src/lzo1b_6.c"
    "${_lzo2_dir}/src/lzo1b_7.c"
    "${_lzo2_dir}/src/lzo1b_8.c"
    "${_lzo2_dir}/src/lzo1b_9.c"
    "${_lzo2_dir}/src/lzo1b_99.c"
    "${_lzo2_dir}/src/lzo1b_9x.c"
    "${_lzo2_dir}/src/lzo1b_cc.c"
    "${_lzo2_dir}/src/lzo1b_d1.c"
    "${_lzo2_dir}/src/lzo1b_d2.c"
    "${_lzo2_dir}/src/lzo1b_rr.c"
    "${_lzo2_dir}/src/lzo1b_xx.c"
    "${_lzo2_dir}/src/lzo1c_1.c"
    "${_lzo2_dir}/src/lzo1c_2.c"
    "${_lzo2_dir}/src/lzo1c_3.c"
    "${_lzo2_dir}/src/lzo1c_4.c"
    "${_lzo2_dir}/src/lzo1c_5.c"
    "${_lzo2_dir}/src/lzo1c_6.c"
    "${_lzo2_dir}/src/lzo1c_7.c"
    "${_lzo2_dir}/src/lzo1c_8.c"
    "${_lzo2_dir}/src/lzo1c_9.c"
    "${_lzo2_dir}/src/lzo1c_99.c"
    "${_lzo2_dir}/src/lzo1c_9x.c"
    "${_lzo2_dir}/src/lzo1c_cc.c"
    "${_lzo2_dir}/src/lzo1c_d1.c"
    "${_lzo2_dir}/src/lzo1c_d2.c"
    "${_lzo2_dir}/src/lzo1c_rr.c"
    "${_lzo2_dir}/src/lzo1c_xx.c"
    "${_lzo2_dir}/src/lzo1f_1.c"
    "${_lzo2_dir}/src/lzo1f_9x.c"
    "${_lzo2_dir}/src/lzo1f_d1.c"
    "${_lzo2_dir}/src/lzo1f_d2.c"
    "${_lzo2_dir}/src/lzo1x_1.c"
    "${_lzo2_dir}/src/lzo1x_1k.c"
    "${_lzo2_dir}/src/lzo1x_1l.c"
    "${_lzo2_dir}/src/lzo1x_1o.c"
    "${_lzo2_dir}/src/lzo1x_9x.c"
    "${_lzo2_dir}/src/lzo1x_d1.c"
    "${_lzo2_dir}/src/lzo1x_d2.c"
    "${_lzo2_dir}/src/lzo1x_d3.c"
    "${_lzo2_dir}/src/lzo1x_o.c"
    "${_lzo2_dir}/src/lzo1y_1.c"
    "${_lzo2_dir}/src/lzo1y_9x.c"
    "${_lzo2_dir}/src/lzo1y_d1.c"
    "${_lzo2_dir}/src/lzo1y_d2.c"
    "${_lzo2_dir}/src/lzo1y_d3.c"
    "${_lzo2_dir}/src/lzo1y_o.c"
    "${_lzo2_dir}/src/lzo1z_9x.c"
    "${_lzo2_dir}/src/lzo1z_d1.c"
    "${_lzo2_dir}/src/lzo1z_d2.c"
    "${_lzo2_dir}/src/lzo1z_d3.c"
    "${_lzo2_dir}/src/lzo2a_9x.c"
    "${_lzo2_dir}/src/lzo2a_d1.c"
    "${_lzo2_dir}/src/lzo2a_d2.c"
    "${_lzo2_dir}/src/lzo_crc.c"
    "${_lzo2_dir}/src/lzo_init.c"
    "${_lzo2_dir}/src/lzo_ptr.c"
    "${_lzo2_dir}/src/lzo_str.c"
    "${_lzo2_dir}/src/lzo_util.c")
target_include_directories(lzo2 BEFORE PRIVATE
    "${_lzo2_dir}/include"
    "${_lzo2_dir}/src")

tp_stage_dir("${_lzo2_dir}/include/lzo" lzo)
