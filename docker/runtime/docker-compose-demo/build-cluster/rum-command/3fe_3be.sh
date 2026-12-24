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

# The docker run form of ../docker-compose/3fe_3be/docker-compose.yaml: three FEs
# and three BEs on a user-defined network, every node addressed by its container
# name, which is also its host name, so the cluster runs in FQDN mode and no IP
# is pinned. See ../../README.md.

set -eo pipefail

FE_IMAGE="${DORIS_FE_IMAGE:-doris.fe:4.1.5}"
BE_IMAGE="${DORIS_BE_IMAGE:-doris.be:4.1.5}"
FE_SERVERS="fe1:fe-1:9010,fe2:fe-2:9010,fe3:fe-3:9010"

docker network create doris-network

for id in 1 2 3; do
    ports=()
    if [[ "${id}" == 1 ]]; then
        ports=(-p 8030:8030 -p 9030:9030)
    fi
    docker run -d \
        --name "fe-${id}" \
        --hostname "fe-${id}" \
        --network doris-network \
        --env FE_SERVERS="${FE_SERVERS}" \
        --env FE_ID="${id}" \
        --env FE_HEAP=1g \
        "${ports[@]}" \
        -v "fe-${id}-meta:/opt/apache-doris/fe/doris-meta" \
        "${FE_IMAGE}"
done

# A BE registers with the cluster on its first start, so start the BEs once fe-1 is ready
until docker exec fe-1 curl -fsS -o /dev/null http://127.0.0.1:8030/api/health; do
    sleep 5
done

for id in 1 2 3; do
    docker run -d \
        --name "be-${id}" \
        --hostname "be-${id}" \
        --network doris-network \
        --env FE_SERVERS="${FE_SERVERS}" \
        --env BE_ADDR="be-${id}:9050" \
        --env BE_CONFIG_EXTRA="mem_limit = 20%" \
        -p "804${id}:8040" \
        -v "be-${id}-storage:/opt/apache-doris/be/storage" \
        "${BE_IMAGE}"
done
