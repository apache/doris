#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#


services:
  namenode:
    image: bde2020/hadoop-namenode:2.0.0-hadoop2.7.4-java8@sha256:54a9482c51d4e701e530f15ef2e01ca2d3a15545760c42ea6ad0e65e8196c335
    restart: always
    hostname: ${HIVE_HOST_ALIAS}
    environment:
      - CLUSTER_NAME=test
    env_file:
      - ./hadoop-hive-2x.env
    container_name: ${CONTAINER_UID}hadoop2-namenode
    expose:
      - "50070"
      - "${FS_PORT}"
    healthcheck:
      test: [ "CMD", "curl", "http://localhost:50070/" ]
      interval: 5s
      timeout: 120s
      retries: 120
    extra_hosts:
      - "${HIVE_HOST_ALIAS}:${IP_HOST}"
    volumes:
      - ${HIVE_VOLUME_PREFIX}-namenode:/hadoop/dfs/name
    network_mode: "host"

  datanode:
    image: bde2020/hadoop-datanode:2.0.0-hadoop2.7.4-java8@sha256:5623fca5e36d890983cdc6cfd29744d1d65476528117975b3af6a80d99b3c62f
    restart: always
    hostname: ${HIVE_HOST_ALIAS}
    env_file:
      - ./hadoop-hive-2x.env
    environment:
      SERVICE_PRECONDITION: "${IP_HOST}:50070"
    container_name: ${CONTAINER_UID}hadoop2-datanode
    expose:
      - "50075"
    healthcheck:
      test: [ "CMD", "curl", "http://localhost:50075" ]
      interval: 5s
      timeout: 60s
      retries: 120
    extra_hosts:
      - "${HIVE_HOST_ALIAS}:${IP_HOST}"
    volumes:
      - ${HIVE_VOLUME_PREFIX}-datanode:/hadoop/dfs/data
    network_mode: "host"

  hive-server:
    image: bde2020/hive:2.3.2-postgresql-metastore@sha256:620267768985bb57e52a86db9263a354e92d0202319d835678852539b21e0895
    hostname: ${HIVE_HOST_ALIAS}
    env_file:
      - ./hadoop-hive-2x.env
    command: /bin/bash /mnt/scripts/start-hive-server.sh
    environment:
      HIVE_CORE_CONF_javax_jdo_option_ConnectionURL: "jdbc:postgresql://${IP_HOST}:${PG_PORT}/metastore"
      SERVICE_PRECONDITION: "${IP_HOST}:${HMS_PORT}"
    container_name: ${CONTAINER_UID}hive2-server
    expose:
      - "${HS_PORT}"
    extra_hosts:
      - "${HIVE_HOST_ALIAS}:${IP_HOST}"
    volumes:
      - ./scripts:/mnt/scripts
      - ${HIVE_RUNTIME_DIR}:/mnt/hive-auxlib:ro
    depends_on:
      datanode:
        condition: service_healthy
      namenode:
        condition: service_healthy
    healthcheck:
      test: beeline -u "jdbc:hive2://127.0.0.1:${HS_PORT}/default" -n health_check -e "show databases;"
      interval: 10s
      timeout: 120s
      retries: 120
    network_mode: "host"


  hive-metastore:
    image: bde2020/hive:2.3.2-postgresql-metastore@sha256:620267768985bb57e52a86db9263a354e92d0202319d835678852539b21e0895
    hostname: ${HIVE_HOST_ALIAS}
    env_file:
      - ./hadoop-hive-2x.env
    command: /bin/bash /mnt/scripts/start-hive-metastore.sh
    environment:
      SERVICE_PRECONDITION: "${IP_HOST}:50070 ${IP_HOST}:50075 ${IP_HOST}:${PG_PORT}"
      HMS_PORT: "${HMS_PORT}"
    container_name: ${CONTAINER_UID}hive2-metastore
    expose:
      - "${HMS_PORT}"
    extra_hosts:
      - "${HIVE_HOST_ALIAS}:${IP_HOST}"
    volumes:
      - ./scripts:/mnt/scripts
      - ${HIVE_RUNTIME_DIR}:/mnt/hive-auxlib:ro
      - ${HIVE_VOLUME_PREFIX}-state:/mnt/state
      - ./fixture-archives.manifest:/mnt/fixture-archives.manifest:ro
    depends_on:
      hive-metastore-postgresql:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "sh", "-c", "/mnt/scripts/healthy_check.sh"]
      interval: 20s
      timeout: 60s
      retries: 120
    network_mode: "host"

  hive-metastore-postgresql:
    image: bde2020/hive-metastore-postgresql:2.3.0@sha256:9ab91699d15131b874829e6572006cd9d9f1cca413f438b6f21c65b412152bf1
    container_name: ${CONTAINER_UID}hive2-metastore-postgresql
    ports:
      - "${PG_PORT}:5432"
    volumes:
      - ${HIVE_VOLUME_PREFIX}-pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 60s
      retries: 120

volumes:
  ${HIVE_VOLUME_PREFIX}-namenode:
    external: true
  ${HIVE_VOLUME_PREFIX}-datanode:
    external: true
  ${HIVE_VOLUME_PREFIX}-pgdata:
    external: true
  ${HIVE_VOLUME_PREFIX}-state:
    external: true
