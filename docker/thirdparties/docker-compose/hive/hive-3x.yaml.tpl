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
    image: bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8
    restart: always
    hostname: ${HIVE_HOST_ALIAS}
    environment:
      - CLUSTER_NAME=test
    env_file:
      - ./hadoop-hive-3x.env
    container_name: ${CONTAINER_UID}hadoop3-namenode
    expose:
      - "9870"
      - "${FS_PORT}"
    healthcheck:
      test: [ "CMD", "curl", "http://localhost:9870/" ]
      interval: 5s
      timeout: 120s
      retries: 120
    extra_hosts:
      - "${HIVE_HOST_ALIAS}:${IP_HOST}"
    volumes:
      - ${HIVE_VOLUME_PREFIX}-namenode:/hadoop/dfs/name
    network_mode: "host"

  datanode:
    image: bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
    restart: always
    hostname: ${HIVE_HOST_ALIAS}
    env_file:
      - ./hadoop-hive-3x.env
    environment:
      SERVICE_PRECONDITION: "${IP_HOST}:9870"
    container_name: ${CONTAINER_UID}hadoop3-datanode
    expose:
      - "9864"
    healthcheck:
      test: [ "CMD", "curl", "http://localhost:9864" ]
      interval: 5s
      timeout: 60s
      retries: 120
    extra_hosts:
      - "${HIVE_HOST_ALIAS}:${IP_HOST}"
    volumes:
      - ${HIVE_VOLUME_PREFIX}-datanode:/hadoop/dfs/data
    network_mode: "host"

  hive-server:
    image: doristhirdpartydocker/hive:3.1.2-postgresql-metastore
    restart: always
    hostname: ${HIVE_HOST_ALIAS}
    env_file:
      - ./hadoop-hive-3x.env
    command: /bin/bash /mnt/scripts/start-hive-server.sh
    environment:
      HIVE_CORE_CONF_javax_jdo_option_ConnectionURL: "jdbc:postgresql://${IP_HOST}:${PG_PORT}/metastore"
      SERVICE_PRECONDITION: "${IP_HOST}:${HMS_PORT}"
      JVM_OPTS: -Xmx2g
    container_name: ${CONTAINER_UID}hive3-server
    expose:
      - "${HS_PORT}"
    extra_hosts:
      - "${HIVE_HOST_ALIAS}:${IP_HOST}"
    volumes:
      - ./scripts:/mnt/scripts
      - ${HIVE_RUNTIME_DIR}:/mnt/hive-auxlib:ro
      - ./cache/tez/tez-api-0.9.1.jar:/opt/hive/lib/tez-api-0.9.1.jar:ro
      - ./cache/tez/tez-dag-0.9.1.jar:/opt/hive/lib/tez-dag-0.9.1.jar:ro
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
    image: doristhirdpartydocker/hive:3.1.2-postgresql-metastore
    hostname: ${HIVE_HOST_ALIAS}
    env_file:
      - ./hadoop-hive-3x.env
    command: /bin/bash /mnt/scripts/start-hive-metastore.sh
    environment:
      SERVICE_PRECONDITION: "${IP_HOST}:9870 ${IP_HOST}:9864 ${IP_HOST}:${PG_PORT}"
      HMS_PORT: "${HMS_PORT}"
    container_name: ${CONTAINER_UID}hive3-metastore
    expose:
      - "${HMS_PORT}"
    extra_hosts:
      - "${HIVE_HOST_ALIAS}:${IP_HOST}"
    volumes:
      - ./scripts:/mnt/scripts
      - ${HIVE_RUNTIME_DIR}:/mnt/hive-auxlib:ro
      - ${HIVE_VOLUME_PREFIX}-state:/mnt/state
      - /tmp/jfs-bucket:/tmp/jfs-bucket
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
    image: bde2020/hive-metastore-postgresql:3.1.0
    container_name: ${CONTAINER_UID}hive3-metastore-postgresql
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
