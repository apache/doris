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

version: "3"

services:

  spark-iceberg:
    image: apache/spark:4.0.0@sha256:a89782d90529a623fc4471cdddb0f9c32d6eed10a81b256a80207b23c3b1df00
    container_name: doris--spark-iceberg
    hostname: doris--spark-iceberg
    depends_on:
      rest:
        condition: service_started
      mc:
        condition: service_completed_successfully
    volumes:
      - ./data/output/spark-warehouse:/opt/spark/warehouse
      - ./data:/mnt/data
      - ./scripts:/mnt/scripts
      - ./spark-defaults.conf:/opt/spark/conf/spark-defaults.conf
      - ./cache/jars/iceberg-aws-bundle-1.10.1.jar:/opt/spark/jars/iceberg-aws-bundle-1.10.1.jar:ro
      - ./cache/jars/iceberg-spark-runtime-4.0_2.13-1.10.1.jar:/opt/spark/jars/iceberg-spark-runtime-4.0_2.13-1.10.1.jar:ro
      - ./cache/jars/lance-spark-bundle-4.0_2.13-0.4.0.jar:/opt/spark/jars/lance-spark-bundle-4.0_2.13-0.4.0.jar:ro
      - ./cache/jars/paimon-s3-1.4.2.jar:/opt/spark/jars/paimon-s3-1.4.2.jar:ro
      - ./cache/jars/paimon-spark-4.0_2.13-1.4.2.jar:/opt/spark/jars/paimon-spark-4.0_2.13-1.4.2.jar:ro
    environment:
      - ICEBERG_PREBAKE_RESTORED=${ICEBERG_PREBAKE_RESTORED:-0}
      - AWS_ACCESS_KEY_ID=admin
      - AWS_SECRET_ACCESS_KEY=password
      - AWS_REGION=us-east-1
      # Keep the native Lance caches bounded in the shared regression container.
      - LANCE_ALLOCATOR_SIZE=536870912
      - LANCE_INDEX_CACHE_SIZE=268435456
      - LANCE_METADATA_CACHE_SIZE=134217728
    ports:
      - ${SPARK_THRIFT_PORT}:10000
    entrypoint: /bin/sh /mnt/scripts/entrypoint.sh
    user: root
    networks:
      - doris--iceberg
    healthcheck:
      test: ls /mnt/SUCCESS
      interval: 5s
      timeout: 120s
      retries: 120

  postgres:
    image: ${ICEBERG_POSTGRES_IMAGE:-postgis/postgis:14-3.3@sha256:b2ea11c9767c1b327f4c02252d9077fbbcea684d4d5b1369dc05f0eeebc82ff5}
    container_name: doris--iceberg-postgres
    environment:
      POSTGRES_PASSWORD: 123456
      POSTGRES_USER: root
      POSTGRES_DB: iceberg
    healthcheck:
      test: [ "CMD-SHELL", "pg_isready -U root -d iceberg" ]
      interval: 5s
      timeout: 60s
      retries: 120
    volumes:
      - ./data/input/pgdata:/var/lib/postgresql/data
    networks:
      - doris--iceberg

  rest:
    image: apache/iceberg-rest-fixture:1.10.0@sha256:df2e9dd421928b7aab01557678ce8e2bb73064d0e253baebd72adad3439ffc2e
    container_name: doris--iceberg-rest
    ports:
      - ${REST_CATALOG_PORT}:8181
    volumes:
      - ./data:/mnt/data
      - ./cache/jars/postgresql-42.7.4.jar:/opt/jdbc/postgresql.jar:ro
    depends_on:
      postgres:
        condition: service_healthy
      minio:
        condition: service_healthy
    environment:
      - AWS_ACCESS_KEY_ID=admin
      - AWS_SECRET_ACCESS_KEY=password
      - AWS_REGION=us-east-1
      - CATALOG_WAREHOUSE=s3a://warehouse/wh/
      - CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
      - CATALOG_S3_ENDPOINT=http://minio:9000
      - CATALOG_URI=jdbc:postgresql://postgres:5432/iceberg
      - CATALOG_JDBC_USER=root
      - CATALOG_JDBC_PASSWORD=123456
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://localhost:8181/v1/config"]
      start_period: 60s
      interval: 10s
      timeout: 15s
      retries: 20
    networks:
      - doris--iceberg
    command: 
      - java
      - -cp
      - /usr/lib/iceberg-rest/iceberg-rest-adapter.jar:/opt/jdbc/postgresql.jar
      - org.apache.iceberg.rest.RESTCatalogServer

  lance-rest:
    image: python:3.11.9-slim-bookworm@sha256:8fb099199b9f2d70342674bd9dbccd3ed03a258f26bbd1d556822c6dfc60c317
    container_name: doris--lance-rest
    depends_on:
      mc:
        condition: service_completed_successfully
    ports:
      - ${LANCE_REST_PORT}:8080
    volumes:
      - ./scripts/lance_rest_server.py:/opt/lance-rest/server.py:ro
    environment:
      LANCE_REST_BEARER_TOKEN: doris-lance-rest-test-token
      LANCE_REST_TABLES_JSON: '{"all_types":"s3://warehouse/lance/all_types.lance","all_types_unprefixed":"s3://warehouse/lance/all_types.lance","time_travel":"s3://warehouse/lance/time_travel.lance","search_snapshot":"s3://warehouse/lance/search_snapshot.lance","search_snapshot_pruned":"s3://warehouse/lance/search_snapshot_pruned.lance"}'
      # all_types_unprefixed serves the same dataset but vends its credentials under the
      # unprefixed object-store spelling, which is what real namespace servers emit.
      LANCE_REST_UNPREFIXED_TABLES_JSON: '["all_types_unprefixed","time_travel_managed_unprefixed"]'
      # The time_travel_managed tables are the same three-version dataset; they differ in what the namespace
      # records. A reader that resolves versions through the namespace cannot see a version
      # missing there even though its manifest is still in storage, and its latest version is
      # the namespace's latest, not storage's:
      #   time_travel_managed             every version, with commit times, and branch dev
      #                                   (versions 2 and 3 under tree/dev/)
      #   time_travel_managed_partial     versions 1 and 3
      #   time_travel_managed_lagging     versions 1 and 2, storage already has 3
      #   time_travel_managed_untimed     every version, no commit times reported
      #   time_travel_managed_unprefixed  every version, credentials vended unprefixed
      #   time_travel_managed_pending     every version, and version 4 (main and dev) recorded at a
      #                                   staged manifest whose commit never finalized
      #   time_travel_managed_staged      every version, version 3 recorded at its staged manifest
      #                                   although its canonical one exists
      #   time_travel_managed_misrecorded every version, version 3 recorded at a manifest Doris
      #                                   does not read
      # The search_snapshot_managed tables serve search_snapshot.lance (seven versions, see
      # lance_build_search_snapshot.py) to the search TVFs:
      #   search_snapshot_managed         every version, with commit times, and branch dev
      #                                   (versions 4 to 6 under tree/dev/)
      #   search_snapshot_managed_partial every version but 6
      # unicode_branch_managed serves unicode_branch.lance, whose branch dev\u1c89 has a letter newer
      # than the JDK's Unicode tables (see lance_build_unicode_branch.py).
      # Versions and commit times (epoch millis, UTC) match the committed time_travel.lance and
      # search_snapshot.lance, see lance_build_time_travel.py and lance_build_search_snapshot.py. Doris resolves FOR TIME AS OF from the manifests' commit
      # times, so the reported ones are not what the time-travel results depend on.
      LANCE_REST_MANAGED_TABLES_JSON: '{"time_travel_managed":{"uri":"s3://warehouse/lance/time_travel.lance","versions":[{"version":1,"timestamp_millis":1789823167597},{"version":2,"timestamp_millis":1789823169113},{"version":3,"timestamp_millis":1789823170621}],"branches":{"dev":{"versions":[2,3]}}},"time_travel_managed_partial":{"uri":"s3://warehouse/lance/time_travel.lance","versions":[{"version":1,"timestamp_millis":1789823167597},{"version":3,"timestamp_millis":1789823170621}]},"time_travel_managed_lagging":{"uri":"s3://warehouse/lance/time_travel.lance","versions":[{"version":1,"timestamp_millis":1789823167597},{"version":2,"timestamp_millis":1789823169113}]},"time_travel_managed_untimed":{"uri":"s3://warehouse/lance/time_travel.lance","versions":[1,2,3]},"time_travel_managed_unprefixed":{"uri":"s3://warehouse/lance/time_travel.lance","versions":[{"version":1,"timestamp_millis":1789823167597},{"version":2,"timestamp_millis":1789823169113},{"version":3,"timestamp_millis":1789823170621}]},"time_travel_managed_pending":{"uri":"s3://warehouse/lance/time_travel.lance","versions":[{"version":1,"timestamp_millis":1789823167597},{"version":2,"timestamp_millis":1789823169113},{"version":3,"timestamp_millis":1789823170621},{"version":4,"staged":true}],"branches":{"dev":{"versions":[2,3,{"version":4,"staged":true}]}}},"time_travel_managed_staged":{"uri":"s3://warehouse/lance/time_travel.lance","versions":[{"version":1,"timestamp_millis":1789823167597},{"version":2,"timestamp_millis":1789823169113},{"version":3,"timestamp_millis":1789823170621,"staged":true}]},"time_travel_managed_misrecorded":{"uri":"s3://warehouse/lance/time_travel.lance","versions":[{"version":1,"timestamp_millis":1789823167597},{"version":2,"timestamp_millis":1789823169113},{"version":3,"timestamp_millis":1789823170621,"manifest_path":"lance/time_travel.lance/_versions/custom.manifest"}]},"search_snapshot_managed":{"uri":"s3://warehouse/lance/search_snapshot.lance","versions":[{"version":1,"timestamp_millis":1790693511410},{"version":2,"timestamp_millis":1790693512929},{"version":3,"timestamp_millis":1790693514457},{"version":4,"timestamp_millis":1790693515985},{"version":5,"timestamp_millis":1790693517507},{"version":6,"timestamp_millis":1790693519031},{"version":7,"timestamp_millis":1790693520565}],"branches":{"dev":{"versions":[4,5,6]}}},"search_snapshot_managed_partial":{"uri":"s3://warehouse/lance/search_snapshot.lance","versions":[{"version":1,"timestamp_millis":1790693511410},{"version":2,"timestamp_millis":1790693512929},{"version":3,"timestamp_millis":1790693514457},{"version":4,"timestamp_millis":1790693515985},{"version":5,"timestamp_millis":1790693517507},{"version":7,"timestamp_millis":1790693520565}]},"unicode_branch_managed":{"uri":"s3://warehouse/lance/unicode_branch.lance","versions":[1],"branches":{"dev\u1c89":{"versions":[1,2]}}}}'
      LANCE_S3_ACCESS_KEY: admin
      LANCE_S3_SECRET_KEY: password
      LANCE_S3_REGION: us-east-1
    networks:
      - doris--iceberg
    command: ["python3", "/opt/lance-rest/server.py"]
    healthcheck:
      test:
        [
          "CMD",
          "python3",
          "-c",
          "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health')",
        ]
      interval: 5s
      timeout: 10s
      retries: 30

  trino:
    image: trinodb/trino:482@sha256:90b35b7c603eaa1f889bf03981a62b75f998ee6c0f851d9f4e341b49a57022b6
    container_name: doris--iceberg-trino
    depends_on:
      rest:
        condition: service_started
      mc:
        condition: service_completed_successfully
    user: root
    networks:
      - doris--iceberg
    healthcheck:
      test: ["CMD-SHELL", "test -d /etc/trino/catalog && command -v trino >/dev/null"]
      interval: 5s
      timeout: 60s
      retries: 120

  minio:
    image: doristhirdpartydocker/minio:RELEASE.2025-01-20T14-49-07Z@sha256:ed9be66eb5f2636c18289c34c3b725ddf57815f2777c77b5938543b78a44f144
    container_name: doris--iceberg-minio
    ports:
      - ${MINIO_API_PORT}:9000
    healthcheck:
      test: [ "CMD", "mc", "ready", "local" ]
      interval: 10s
      timeout: 60s
      retries: 120
    environment:
      - MINIO_ROOT_USER=admin
      - MINIO_ROOT_PASSWORD=password
      - MINIO_DOMAIN=minio
    volumes:
      - ./data/input/minio_data:/data
      - ./scripts/preinstalled_data/:/mnt/preinstalled_data
    networks:
      doris--iceberg:
        aliases:
          - warehouse.minio
    command: ["server", "/data", "--console-address", ":9001"]

  mc:
    depends_on:
      minio:
        condition: service_healthy
    image: doristhirdpartydocker/mc:RELEASE.2025-01-17T23-25-50Z@sha256:b55b1283c0b81b8bb473c94133d4e00a552518c4796a954ddb04bb7b6e05927d
    container_name: doris--iceberg-mc
    environment:
      - ICEBERG_PREBAKE_RESTORED=${ICEBERG_PREBAKE_RESTORED:-0}
      - AWS_ACCESS_KEY_ID=admin
      - AWS_SECRET_ACCESS_KEY=password
      - AWS_REGION=us-east-1
    networks:
      - doris--iceberg
    volumes:
      - ./data:/mnt/data
      - ./scripts/preinstalled_data/:/mnt/preinstalled_data
      - ./scripts/init-warehouse.sh:/mnt/init-warehouse.sh:ro
    entrypoint: ["/bin/sh", "/mnt/init-warehouse.sh"]

networks:
  doris--iceberg:
    ipam:
      driver: default
      config:
        - subnet: 168.38.0.0/24
