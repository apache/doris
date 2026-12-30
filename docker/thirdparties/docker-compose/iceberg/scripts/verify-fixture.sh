#!/usr/bin/env bash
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

set -eEuo pipefail
trap 'echo "Iceberg verification failed at line $LINENO ($check)" >&2' ERR
check="fixture arguments"

if [[ $# != 2 || $1 != --mode || ($2 != core && $2 != full) ]]; then
    echo "Usage: verify-fixture.sh --mode core|full" >&2
    exit 2
fi
fixture_dir="$(cd "$(dirname "$0")/.." && pwd)"
compose=(docker compose -f "$fixture_dir/iceberg.yaml" --env-file "$fixture_dir/iceberg.env")
spark() { "${compose[@]}" exec -T spark-iceberg "$@"; }

echo "Verifying Iceberg fixture ($2)"
check="Spark SQL"
# One session. A successful CLI exit alone does not prove all statements ran.
sql="
SELECT 'dv_test_1w', count(*), count_if(id % 2 = 1), count_if(id % 3 = 1) FROM demo.format_v3.dv_test_1w;
SELECT 'systable_entries', count(*) FROM demo.test_db.test_iceberg_systable_unpartitioned.entries;
SELECT 'sales_by_date', record_count, file_count, file_size_in_bytes
FROM paimon.test_paimon_partition.\`sales_by_date\$partitions\` WHERE \`partition\` = 'sale_date=2024-01-15';
SELECT 'complex_parquet_v2_schema_change', count(*), sum(id) FROM demo.test_db.complex_parquet_v2_schema_change;
SELECT 'two_partition', count(*), sum(id) FROM paimon.test_paimon_spark.two_partition;
SELECT 'lance_predicate', count(*), sum(row_id) FROM lance.doris.predicate_pushdown;
SHOW TABLES IN demo.multi_catalog;
"
# Only releases shipping this SQL create the BLOB database.
blob_sql="$fixture_dir/scripts/create_preinstalled_scripts/paimon/run15.sql"
if [[ -f $blob_sql ]]; then
    sql+="
SELECT 'blob_basic', count(*) FROM paimon.test_paimon_spark_blob.blob_basic;
SELECT 'blob_empty', count(*) FROM paimon.test_paimon_spark_blob.blob_empty;
SELECT 'blob_all_null', count(*) FROM paimon.test_paimon_spark_blob.blob_all_null;
SELECT 'blob_descriptor_default', count(*) FROM paimon.test_paimon_spark_blob.blob_descriptor_default;"
fi
rows=$(spark /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000/default -n hadoop -p '' \
    --silent=true --showHeader=false --outputformat=tsv2 --force=false -e "$sql")
printf '%s\n' "$rows"
expect_row() {
    if ! grep -Fxq -- "$1" <<<"$rows"; then
        echo "Iceberg verification failed, expected row: $1" >&2
        exit 1
    fi
}
expect_row $'dv_test_1w\t33334\t0\t0'
expect_row $'systable_entries\t11'
expect_row $'sales_by_date\t2\t1\t2100'
expect_row $'complex_parquet_v2_schema_change\t15\t120'
expect_row $'two_partition\t5\t15'
expect_row $'lance_predicate\t11\t66'
if [[ -f $blob_sql ]]; then
    expect_row $'blob_basic\t39'
    expect_row $'blob_empty\t0'
    expect_row $'blob_all_null\t4'
    expect_row $'blob_descriptor_default\t3'
fi
for name in equality_delete_{par,orc}_{1,2,3} migrated_nested_without_name_mapping; do
    expect_row $'multi_catalog\t'"$name"$'\tfalse'
done

check="PostgreSQL catalog"
"${compose[@]}" exec -T postgres sh -ec \
    'psql -XAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT 1 FROM iceberg_tables LIMIT 1"' |
    grep -Fxq 1
check="REST catalog"
spark curl -fsS --max-time 15 http://rest:8181/v1/namespaces/format_v3/tables/dv_test_1w >/dev/null
check="MinIO objects"
"${compose[@]}" run --no-deps --rm -T -e ICEBERG_PREBAKE_RESTORED=1 mc

if [[ $2 == full ]]; then
    check="Lance REST"
    spark curl -fsS --max-time 15 http://lance-rest:8080/health >/dev/null
    check="Trino"
    "${compose[@]}" exec -T trino sh -ec 'test -d /etc/trino/catalog && command -v trino >/dev/null'
fi
echo "Iceberg fixture verified ($2)"
