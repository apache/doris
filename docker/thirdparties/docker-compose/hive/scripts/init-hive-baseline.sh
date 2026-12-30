#!/bin/bash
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

set -e
if [[ "${HIVE_DEBUG:-0}" == "1" ]]; then
    set -x
fi

. /mnt/scripts/hive-module-lib.sh

if [[ ${HIVE_PREBAKE_BUILD:-0} == 1 ]]; then
    touch "$HIVE_STATE_DIR/source-hashes-v1"
fi

hadoop fs -mkdir -p /user/doris/
hadoop fs -mkdir -p /user/doris/suites/

copy_to_hdfs_if_selected "tpch1.db"
copy_to_hdfs_if_selected "paimon1"
copy_to_hdfs_if_selected "tvf_data"
copy_to_hdfs_if_selected "preinstalled_data"

# Go through the module framework rather than calling the HQL directly: this
# script only runs on the full-init path, while a baseline restore reaches the
# Paimon tables through refresh-hive-modules.sh. Recording the module state
# here also keeps the follow-up refresh pass from running the same HQL twice.
if paimon_hms_enabled; then
    refresh_module paimon_hms
fi
