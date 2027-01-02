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

# Exercise the HiveServer2 entrypoint with a controllable NameNode.
set -euo pipefail
hive="$(cd "$(dirname "$0")/../docker-compose/hive" && pwd)"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export PATH="$tmp:$PATH" EVENTS="$tmp/events"
echo 'prepare_hive_aux_lib() { echo aux >>"$EVENTS"; }' >"$tmp/hive-common-lib.sh"
echo 'configure_hive_gcs() { echo gcs >>"$EVENTS"; }' >>"$tmp/hive-common-lib.sh"
sed -e "s|/mnt/scripts/|$tmp/|g" -e "s|/opt/hive/bin/hive|$tmp/hive|g" \
    "$hive/scripts/start-hive-server.sh" >"$tmp/start.sh"
cat >"$tmp/timeout" <<'STUB'
#!/usr/bin/env bash
echo "$*" >>"$EVENTS"
exit "${WAIT_RESULT:-0}"
STUB
printf '#!/bin/sh\necho "$*" >>"$EVENTS"\n' >"$tmp/hive"
chmod +x "$tmp/timeout" "$tmp/hive"
export HIVE_BOOTSTRAP_GROUPS=common,hive2_only
bash "$tmp/start.sh"
diff -u <(printf '%s\n' aux '90s hdfs dfsadmin -safemode wait' gcs '--service hiveserver2') "$EVENTS"
: >"$EVENTS"
status=0
WAIT_RESULT=124 bash "$tmp/start.sh" || status=$?
[[ $status == 124 ]]
diff -u <(printf '%s\n' aux '90s hdfs dfsadmin -safemode wait') "$EVENTS"
grep -Fxq HDFS_CONF_dfs_namenode_safemode_extension=0 "$hive/hadoop-hive.env.tpl"
if grep -Eq 'safemode_threshold|sleep_interval_between_start_attempts' "$hive"/hadoop-hive*.env.tpl; then
    exit 1
fi
echo "PASS: wait for writable HDFS before HiveServer2, abort on timeout"

# The server must not see an unverified file, even after a bad cache hit.
mkdir -p "$tmp/tree/scripts" "$tmp/tree/cache/tez" "$tmp/repo/org/apache/tez/tez-api/0.9.1"
cp "$hive"/scripts/{fixture-lib,prepare-hive-runtime}.sh "$tmp/tree/scripts/"
jar=tez-api-0.9.1.jar
echo corrupt >"$tmp/tree/cache/tez/$jar"
echo truncated >"$tmp/repo/org/apache/tez/tez-api/0.9.1/$jar"
if MAVEN_REPOSITORY_URL="file://$tmp/repo" bash "$tmp/tree/scripts/prepare-hive-runtime.sh" hive3; then
    exit 1
fi
[[ -z $(find "$tmp/tree/cache/tez" -type f) ]]
for jar in tez-api-0.9.1.jar tez-dag-0.9.1.jar; do
    grep -Fq "/opt/hive/lib/$jar:ro" "$hive/hive-3x.yaml.tpl"
    if grep -Fq "$jar" "$hive/hive-2x.yaml.tpl"; then exit 1; fi
done
echo "PASS: corrupt Tez API cache and download rejected for Hive3"

# Exercise the real selection logic without copying into the host's /opt.
mkdir -p "$tmp/auxlib" "$tmp/lib"
touch "$tmp/auxlib"/{common,gcs-connector-hadoop3-2,hadoop-huaweicloud-3.1}.jar
sed -e "s|/mnt/scripts|$tmp|g" -e "s|/mnt/hive-auxlib|$tmp/auxlib|g" \
    -e "s|/opt/hadoop|$tmp/hadoop|g" -e "s|/opt/hive/lib|$tmp/lib|g" "$hive/scripts/hive-common-lib.sh" >"$tmp/lib.sh"
. "$tmp/lib.sh"
prepare_hive_aux_lib
[[ -f "$tmp/lib/common.jar" && $(find "$tmp/lib" -name '*.jar' | wc -l) -eq 1 ]]
HIVE_BOOTSTRAP_GROUPS=common,hive3_only prepare_hive_aux_lib
[[ $(find "$tmp/lib" -name '*.jar' | wc -l) -eq 3 ]]
echo "PASS: Hadoop 3 GCS and OBS providers stay off the Hive2 classpath"
