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

# pugixml (1.15) - written directly so `pugixml` is the real static target
# rather than upstream's INTERFACE wrapper around pugixml-static.
# Targets: pugixml, pugixml::pugixml, pugixml::static.
# Headers: <pugixml.hpp> <pugiconfig.hpp>
tp_require_source(PUGIXML)
set(_pugixml_dir "${TP_PUGIXML_DIR}")

add_library(pugixml STATIC "${_pugixml_dir}/src/pugixml.cpp")
target_include_directories(pugixml BEFORE PRIVATE "${_pugixml_dir}/src")

tp_stage_files(.
    "${_pugixml_dir}/src/pugixml.hpp"
    "${_pugixml_dir}/src/pugiconfig.hpp")
tp_alias(pugixml::pugixml pugixml)
tp_alias(pugixml::static pugixml)
