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

rm -f /mnt/SUCCESS || exit 1
export SPARK_MASTER_HOST=doris--spark-iceberg

# wait iceberg-rest start
while ! curl -s --fail http://rest:8181/v1/config >/dev/null; do
    sleep 1
done

set -ex

mkdir -p /opt/spark/events
SPARK_THRIFT_EXTENSIONS="org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions,org.lance.spark.extensions.LanceSparkSessionExtensions"

# -f, because the container's writable layer survives a stop: on `docker start`
# the links from the previous run are still there, and a bare `ln -s` would fail
# under `set -e` and take the whole entrypoint down.
for f in /opt/spark/sbin/*; do
  ln -sf $f /usr/local/bin/$(basename $f)
done

for f in /opt/spark/bin/*; do
  ln -sf $f /usr/local/bin/$(basename $f)
done


start-master.sh -p 7077
start-worker.sh "spark://${SPARK_MASTER_HOST}:7077"
start-history-server.sh

# Run a batch per dataset to share one Spark SQL client within the batch.
load_fixture_sql() {
    dataset="$1"
    extension="$2"
    start_time=$(date +%s)
    find "/mnt/scripts/create_preinstalled_scripts/${dataset}" -name '*.sql' \
        | sort | sed 's|^|source |; s|$|;|' > "${dataset}_total.sql"
    spark-sql --master "spark://${SPARK_MASTER_HOST}:7077" \
        --conf spark.cores.max=16 \
        --conf "spark.sql.extensions=${extension}" -f "${dataset}_total.sql"
    echo "Loaded ${dataset} fixture SQL in $(( $(date +%s) - start_time )) seconds"
}

if [ "${ICEBERG_PREBAKE_RESTORED:-0}" != "1" ]; then
    load_fixture_sql lance org.lance.spark.extensions.LanceSparkSessionExtensions
    load_fixture_sql iceberg org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
    load_fixture_sql paimon org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions
    load_fixture_sql iceberg_load org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions

    spark-sql \
      --master "spark://${SPARK_MASTER_HOST}:7077" \
      --conf spark.cores.max=16 \
      --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
      -e "CREATE DATABASE IF NOT EXISTS demo.default"
else
    echo "Restored Iceberg snapshot: skipping fixture SQL"
fi

start-thriftserver.sh \
  --master "spark://${SPARK_MASTER_HOST}:7077" \
  --conf "spark.sql.extensions=${SPARK_THRIFT_EXTENSIONS}" \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.cores.max=8 \
  --conf spark.executor.cores=4 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.sql.shuffle.partitions=16 \
  --conf spark.default.parallelism=16 \
  --driver-java-options "-Dderby.system.home=/tmp/derby"

SPARK_THRIFT_READY_ATTEMPTS=0
while ! beeline \
  -u "jdbc:hive2://localhost:10000/default" \
  -n hadoop \
  -p hadoop \
  -e "SELECT 1" >/tmp/spark-thriftserver-ready.log 2>&1; do
    SPARK_THRIFT_READY_ATTEMPTS=$((SPARK_THRIFT_READY_ATTEMPTS + 1))
    if [ "${SPARK_THRIFT_READY_ATTEMPTS}" -ge 120 ]; then
      echo "ERROR: Spark thriftserver did not become ready after ${SPARK_THRIFT_READY_ATTEMPTS} attempts" >&2
      cat /tmp/spark-thriftserver-ready.log >&2 || true
      tail -n 200 /opt/spark/logs/*HiveThriftServer2*.out >&2 || true
      exit 1
    fi
    sleep 1
done

touch /mnt/SUCCESS;

# PID 1 must handle TERM while waiting or Docker will eventually send KILL.
trap 'stop-thriftserver.sh && stop-history-server.sh && stop-worker.sh && stop-master.sh && exit 0; exit 1' TERM
tail -f /dev/null &
wait "$!"
