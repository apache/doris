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

set -euo pipefail
version=${1:?expected hive2 or hive3}
[[ ( $version == hive2 || $version == hive3 ) && ${2:-} == --mode && ${3:-} =~ ^(export|restore)$ ]] || exit 2
mode=$3
dir=$(cd "$(dirname "$0")/.." && pwd)
. "$dir/hive-${version#hive}x_settings.env"
prefix=${CONTAINER_UID-}
hive=$prefix$version
hadoop="${prefix}hadoop${version#hive}"
pg() { docker exec -i "$hive-metastore-postgresql" psql -X -v ON_ERROR_STOP=1 -U postgres -d metastore -qAt "$@"; }
check=health
trap 'echo "Hive fixture verification failed: $version $check" >&2' ERR

for service in "$hive-server" "$hive-metastore" "$hive-metastore-postgresql" "$hadoop-namenode" "$hadoop-datanode"; do
    state=$(docker inspect --format '{{.State.Status}}:{{.State.Health.Status}}' "$service")
    [[ $state == running:healthy ]]
done
check=modules
docker exec -e "HIVE_BOOTSTRAP_GROUPS=common,${version}_only" -e HIVE_STATE_DIR=/mnt/state \
    -e LOAD_PARALLEL=2 "$hive-metastore" bash -ec '
    source /mnt/scripts/hive-module-lib.sh
    for module in $(normalize_hive_modules all); do
        if module_needs_refresh "$module"; then
            echo "HIVE_MODULE_NOT_CURRENT module=$module" >&2
            exit 1
        fi
        echo "HIVE_MODULE_CURRENT module=$module"
    done'

check=metastore
totals=$(pg -c 'SELECT (SELECT count(*) FROM "DBS"), (SELECT count(*) FROM "TBLS"),
    (SELECT count(*) FROM "PARTITIONS" p JOIN "TBLS" t ON t."TBL_ID"=p."TBL_ID"
      JOIN "DBS" d ON t."DB_ID"=d."DB_ID" WHERE d."NAME"=$$partition_type$$ AND t."TBL_NAME"=$$int_partition$$)')
IFS='|' read -r dbs tables parts <<<"$totals"
echo "Hive $version databases=$dbs tables=$tables int_partitions=$parts"
(( dbs >= 5 && tables >= 100 && parts == 100 ))

check=hdfs
docker exec "$hadoop-namenode" hdfs dfs -ls -d /user/doris/{tpch1.db,paimon1,tvf_data,preinstalled_data,suites} /catalog/tvf /test_data
docker exec "$hadoop-namenode" hdfs fsck / 2>&1 | awk '
    /Total blocks \(validated\):/ {print; blocks=$4}
    /Status: HEALTHY/ {healthy=1}
    END {exit !(healthy && blocks+0 > 1000)}'
nn=$(docker exec "$hadoop-namenode" sed -n 's/^clusterID=//p' /hadoop/dfs/name/current/VERSION)
dn=$(docker exec "$hadoop-datanode" sed -n 's/^clusterID=//p' /hadoop/dfs/data/current/VERSION)
[[ $nn == CID-* && $dn == "$nn" ]]
echo "HDFS clusterID=$nn"

check=beeline
# One session and bounded fetches. Never sort or scan the full wide table.
sql="SET hive.fetch.task.conversion=more;
SET hive.fetch.task.conversion.threshold=-1;
SELECT 'fixture',a,b FROM test.hive_test LIMIT 2;
SELECT 'region',r_regionkey FROM tpch1_parquet.region LIMIT 6;
SELECT 'view',bill_code FROM default.test_view3 LIMIT 2;
SELECT 'day',day FROM multi_catalog.datev2_csv LIMIT 2;
SELECT 'partition',int_part FROM partition_type.int_partition WHERE int_part=1 LIMIT 1;"
if [[ $version == hive3 ]]; then
    sql+="SELECT 'wide',col1 FROM multi_catalog.wide_table1_orc LIMIT 1;
    SELECT 'logs',machine_name FROM multi_catalog.logs1_parquet LIMIT 1;"
else
    sql+="SELECT 'tiny',col1 FROM default.orc_tiny_stripes LIMIT 1;
    SHOW TABLES IN default LIKE 'hive_recursive_directories_table';"
fi
rows=$(docker exec "$hive-server" beeline -u "jdbc:hive2://127.0.0.1:$HS_PORT/default" -n health_check \
    --silent=true --showHeader=false --outputformat=tsv2 -e "$sql")
grep -Fxq $'fixture\t1\taaa' <<<"$rows"
[[ $(grep -c $'^fixture\t' <<<"$rows") == 1 ]]
for key in 0 1 2 3 4; do grep -Fxq $'region\t'"$key" <<<"$rows"; done
grep -Fxq $'view\tbill_code1' <<<"$rows"
grep -Fxq $'day\t2000-01-01' <<<"$rows"
grep -Fxq $'partition\t1' <<<"$rows"
if [[ $version == hive3 ]]; then
    grep -Eq $'^wide\t[0-9]+' <<<"$rows"
    grep -Eq $'^logs\t.+' <<<"$rows"
else
    grep -Eq $'^tiny\t-?[0-9]+' <<<"$rows"
    grep -Fxq hive_recursive_directories_table <<<"$rows"
fi

if [[ $mode == export ]]; then
    check=address-audit
    pg <<'SQL' | python3 "$dir/prebake.py" audit "$version"
SELECT json_build_array('DBS', '', "DB_LOCATION_URI") FROM "DBS"
UNION ALL SELECT json_build_array('SDS', '', "LOCATION") FROM "SDS"
UNION ALL SELECT json_build_array('TABLE_PARAMS', "PARAM_KEY", "PARAM_VALUE") FROM "TABLE_PARAMS"
UNION ALL SELECT json_build_array('SERDE_PARAMS', "PARAM_KEY", "PARAM_VALUE") FROM "SERDE_PARAMS"
UNION ALL SELECT json_build_array('VIEWS', '', concat_ws(' ', "VIEW_ORIGINAL_TEXT", "VIEW_EXPANDED_TEXT"))
    FROM "TBLS" WHERE "TBL_TYPE"='VIRTUAL_VIEW';
SQL
fi
echo "Hive fixture verified component=$version mode=$mode"
