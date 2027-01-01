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

# This file used to compile all thrift files.
SRC_DIR := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
BUILD_DIR := $(abspath $(CURDIR)/../build)
ifneq ($(SRC_DIR),$(CURDIR))
BUILD_DIR := $(abspath $(CURDIR)/..)
endif
override THRIFT := $(abspath $(CURDIR)/../../thirdparty/installed/bin/thrift)

SOURCES := $(wildcard $(SRC_DIR)/*.thrift)
OBJECTS = $(patsubst ${SRC_DIR}/%.thrift, ${BUILD_DIR}/gen_cpp/%_types.cpp, ${SOURCES})

all: ${OBJECTS}
.PHONY: all
.DELETE_ON_ERROR:

THRIFT_CPP_ARGS = -I ${SRC_DIR} -I ${BUILD_DIR}/thrift/ --gen cpp:moveable_types,no_skeleton -out ${BUILD_DIR}/gen_cpp --allow-64bit-consts -strict

${BUILD_DIR}/gen_cpp:
	mkdir -p $@
# handwrite thrift
${BUILD_DIR}/gen_cpp/PlanNodes_types.cpp: ${SRC_DIR}/PlanNodes.thrift ${SRC_DIR}/../script/redact_file_encryption.py ${THRIFT} | ${BUILD_DIR}/gen_cpp
	${THRIFT} ${THRIFT_CPP_ARGS} $<
	python3 ${SRC_DIR}/../script/redact_file_encryption.py --cpp $@

${BUILD_DIR}/gen_cpp/%_types.cpp: ${SRC_DIR}/%.thrift ${THRIFT} | ${BUILD_DIR}/gen_cpp
	${THRIFT} ${THRIFT_CPP_ARGS} $<
