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

version: "3.8"

services:
  # S3 Catalog
  iceberg-rest-s3:
    image: apache/iceberg-rest-fixture:1.9.2
    container_name: ${CONTAINER_UID}iceberg-rest-s3
    ports:
      - "${ICEBERG_REST_S3_PORT}:8181"
    environment:
      - AWS_ACCESS_KEY_ID=${awsAccessKey}
      - AWS_SECRET_ACCESS_KEY=${awsSecretKey}
      - AWS_REGION=${awsRegion}
      - CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
      - CATALOG_URI=jdbc:sqlite:/tmp/s3_catalog.db
      - CATALOG_JDBC_USER=user
      - CATALOG_JDBC_PASSWORD=password
      - CATALOG_WAREHOUSE=s3://${awsBucket}/iceberg_rest_warehouse/
      - CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
      - CATALOG_S3_ENDPOINT=https://${awsEndpoint}
      - CATALOG_S3_REGION=${awsRegion}
      - CATALOG_S3_PATH__STYLE__ACCESS=false
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8181/v1/config"]
      start_period: 60s
      interval: 10s
      timeout: 15s
      retries: 20
    networks:
      - ${CONTAINER_UID}iceberg-rest

  # OSS Catalog
  iceberg-rest-oss:
    image: apache/iceberg-rest-fixture:1.9.2
    container_name: ${CONTAINER_UID}iceberg-rest-oss
    ports:
      - "${ICEBERG_REST_OSS_PORT}:8181"
    environment:
      - AWS_ACCESS_KEY_ID=${ossAccessKey}
      - AWS_SECRET_ACCESS_KEY=${ossSecretKey}
      - AWS_REGION=${ossRegion}
      - CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
      - CATALOG_URI=jdbc:sqlite:/tmp/oss_catalog.db
      - CATALOG_JDBC_USER=user
      - CATALOG_JDBC_PASSWORD=password
      - CATALOG_WAREHOUSE=s3://${ossBucket}/iceberg_rest_warehouse/
      - CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
      - CATALOG_S3_ENDPOINT=https://${ossEndpoint}
      - CATALOG_S3_REGION=${ossRegion}
      - CATALOG_S3_PATH__STYLE__ACCESS=false
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8181/v1/config"]
      start_period: 60s
      interval: 10s
      timeout: 15s
      retries: 20
    networks:
      - ${CONTAINER_UID}iceberg-rest

  # COS Catalog  
  iceberg-rest-cos:
    image: apache/iceberg-rest-fixture:1.9.2
    container_name: ${CONTAINER_UID}iceberg-rest-cos
    ports:
      - "${ICEBERG_REST_COS_PORT}:8181"
    environment:
      - AWS_ACCESS_KEY_ID=${cosAccessKey}
      - AWS_SECRET_ACCESS_KEY=${cosSecretKey}
      - AWS_REGION=${cosRegion}
      - CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
      - CATALOG_URI=jdbc:sqlite:/tmp/cos_catalog.db
      - CATALOG_JDBC_USER=user
      - CATALOG_JDBC_PASSWORD=password
      - CATALOG_WAREHOUSE=s3://${cosBucket}/iceberg_rest_warehouse/
      - CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
      - CATALOG_S3_ENDPOINT=https://${cosEndpoint}
      - CATALOG_S3_REGION=${cosRegion}
      - CATALOG_S3_PATH__STYLE__ACCESS=false
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8181/v1/config"]
      start_period: 60s
      interval: 10s
      timeout: 15s
      retries: 20
    networks:
      - ${CONTAINER_UID}iceberg-rest

  # OBS Catalog
  iceberg-rest-obs:
    image: apache/iceberg-rest-fixture:1.9.2
    container_name: ${CONTAINER_UID}iceberg-rest-obs
    ports:
      - "${ICEBERG_REST_OBS_PORT}:8181"
    environment:
      - AWS_ACCESS_KEY_ID=${obsAccessKey}
      - AWS_SECRET_ACCESS_KEY=${obsSecretKey}
      - AWS_REGION=${obsRegion}
      - CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
      - CATALOG_URI=jdbc:sqlite:/tmp/obs_catalog.db
      - CATALOG_JDBC_USER=user
      - CATALOG_JDBC_PASSWORD=password
      - CATALOG_WAREHOUSE=s3://${obsBucket}/iceberg_rest_warehouse/
      - CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
      - CATALOG_S3_ENDPOINT=https://${obsEndpoint}
      - CATALOG_S3_REGION=${obsRegion}
      - CATALOG_S3_PATH__STYLE__ACCESS=false
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8181/v1/config"]
      start_period: 60s
      interval: 10s
      timeout: 15s
      retries: 20
    networks:
      - ${CONTAINER_UID}iceberg-rest

  # GCS Catalog
  iceberg-rest-gcs:
    profiles: [gcs]
    image: apache/iceberg-rest-fixture:1.9.2
    container_name: ${CONTAINER_UID}iceberg-rest-gcs
    ports:
      - "${ICEBERG_REST_GCS_PORT}:8181"
    environment:
      - AWS_ACCESS_KEY_ID=${gcsAccessKey}
      - AWS_SECRET_ACCESS_KEY=${gcsSecretKey}
      - AWS_REGION=auto
      - CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
      - CATALOG_URI=jdbc:sqlite:/tmp/gcs_catalog.db
      - CATALOG_JDBC_USER=user
      - CATALOG_JDBC_PASSWORD=password
      - CATALOG_WAREHOUSE=s3://${gcsBucket}/iceberg_rest_warehouse/
      - CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
      - CATALOG_S3_ENDPOINT=https://${gcsEndpoint}
      - CATALOG_S3_REGION=auto
      - CATALOG_S3_PATH__STYLE__ACCESS=true
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8181/v1/config"]
      start_period: 60s
      interval: 10s
      timeout: 15s
      retries: 20
    networks:
      - ${CONTAINER_UID}iceberg-rest

  # Built-in HDFS NameNode
  hdfs-namenode:
    image: bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8
    platform: linux/amd64
    container_name: ${CONTAINER_UID}iceberg-hdfs-namenode
    restart: always
    ports:
      - "${HDFS_NAMENODE_WEBUI_PORT}:9870"
      - "${HDFS_NAMENODE_RPC_PORT}:8020"
    environment:
      - CLUSTER_NAME=iceberg-hdfs
      - CORE_CONF_fs_defaultFS=hdfs://hdfs-namenode:8020
      - CORE_CONF_hadoop_http_staticuser_user=root
      - CORE_CONF_hadoop_proxyuser_hue_hosts=*
      - CORE_CONF_hadoop_proxyuser_hue_groups=*
      - CORE_CONF_io_compression_codecs=org.apache.hadoop.io.compress.SnappyCodec
      - HDFS_CONF_dfs_webhdfs_enabled=true
      - HDFS_CONF_dfs_permissions_enabled=false
      - HDFS_CONF_dfs_namenode_rpc___address=hdfs-namenode:8020
      - HDFS_CONF_dfs_namenode_http___address=0.0.0.0:9870
      - HDFS_CONF_dfs_replication=1
      - HDFS_CONF_dfs_namenode_name_dir=/hadoop/dfs/name
      - HDFS_CONF_dfs_namenode_datanode_registration_ip___hostname___check=false
    networks:
      - ${CONTAINER_UID}iceberg-rest
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9870/"]
      interval: 30s
      timeout: 10s
      retries: 5

  # Built-in HDFS DataNode
  hdfs-datanode:
    image: bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
    platform: linux/amd64
    container_name: ${CONTAINER_UID}iceberg-hdfs-datanode
    restart: always
    ports:
      - "${HDFS_DATANODE_WEBUI_PORT}:9864"
    environment:
      - CORE_CONF_fs_defaultFS=hdfs://hdfs-namenode:8020
      - CORE_CONF_hadoop_http_staticuser_user=root
      - CORE_CONF_hadoop_proxyuser_hue_hosts=*
      - CORE_CONF_hadoop_proxyuser_hue_groups=*
      - CORE_CONF_io_compression_codecs=org.apache.hadoop.io.compress.SnappyCodec
      - HDFS_CONF_dfs_webhdfs_enabled=true
      - HDFS_CONF_dfs_permissions_enabled=false
      - HDFS_CONF_dfs_datanode_data_dir=/hadoop/dfs/data
      - HDFS_CONF_dfs_replication=1
      - SERVICE_PRECONDITION=hdfs-namenode:9870
    networks:
      - ${CONTAINER_UID}iceberg-rest
    depends_on:
      hdfs-namenode:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9864/"]
      interval: 30s
      timeout: 10s
      retries: 5

  # HDFS Catalog (using built-in HDFS)
  iceberg-rest-hdfs:
    image: tabulario/iceberg-rest:1.6.0
    container_name: ${CONTAINER_UID}iceberg-rest-hdfs
    ports:
      - "${ICEBERG_REST_HDFS_PORT}:8181"
    environment:
      - CATALOG_WAREHOUSE=hdfs://${LOCAL_IP}:${HDFS_NAMENODE_RPC_PORT}/user/hive/iceberg_rest_warehouse/
      - CATALOG_IO__IMPL=org.apache.iceberg.hadoop.HadoopFileIO
    networks:
      - ${CONTAINER_UID}iceberg-rest
    depends_on:
      - hdfs-namenode
      - hdfs-datanode
    healthcheck:
      # This image has bash but does not include curl or wget.
      test: ["CMD", "bash", "-ec", "exec 3<>/dev/tcp/127.0.0.1/8181; printf 'GET /v1/config HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' >&3; head -n 1 <&3 | grep -q '^HTTP/1.[01] 200 '"]
      start_period: 60s
      interval: 10s
      timeout: 15s
      retries: 20

networks:
  ${CONTAINER_UID}iceberg-rest:
    driver: bridge
    ipam:
      config:
        - subnet: 168.4.0.0/24
