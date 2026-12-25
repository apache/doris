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
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fluss="$ROOT/docker-compose/fluss"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp "$fluss"/{fetch-paimon-s3.sh,fluss.env.tpl} "$tmp/"
export FLUSS_ARTIFACT_CACHE="$tmp/custom cache" MAVEN_REPO="$tmp/m2"
export MAVEN_REPOSITORY_URL="file://$tmp/mirror"
read -r pin jar <"$fluss/fixture-jars.manifest"
[[ $pin =~ ^[0-9a-f]{64}$ && $jar == paimon-s3-*.jar ]]
version=${jar#paimon-s3-}
version=${version%.jar}
path=org/apache/paimon/paimon-s3/$version/$jar
local_jar=$MAVEN_REPO/$path
remote=$tmp/mirror/$path
cached=$FLUSS_ARTIFACT_CACHE/$jar
mkdir -p "$FLUSS_ARTIFACT_CACHE" "${local_jar%/*}" "${remote%/*}"
printf valid >"$tmp/good"
sha=$(printf valid | python3 -c 'import hashlib, sys; print(hashlib.sha256(sys.stdin.buffer.read()).hexdigest())')
sed "s/$pin/$sha/" "$fluss/fixture-jars.manifest" >"$tmp/fixture-jars.manifest"
fetch() { bash "$tmp/fetch-paimon-s3.sh"; }

printf bad >"$cached"
printf bad >"$local_jar"
printf bad >"$remote"
if fetch; then echo 'accepted corrupt cached or downloaded jar' >&2; exit 1; fi
[[ -z "$(find "$FLUSS_ARTIFACT_CACHE" -name '*.tmp*' -print)" ]]
cp "$tmp/good" "$remote"
fetch
cmp "$cached" "$tmp/good"
rm "$remote"
fetch
rm "$cached"
cp "$tmp/good" "$local_jar"
fetch
cmp "$cached" "$tmp/good"
rm "$cached" "$local_jar"
if fetch; then echo 'accepted a missing artifact' >&2; exit 1; fi
[[ ! -e "$cached" ]]
# Exercise the same template rendering as start_fluss.
envsubst <"$fluss/fluss.env.tpl" >"$tmp/rendered"
( set +u; . "$tmp/rendered"; [[ "$FLUSS_PAIMON_S3_JAR" == "$cached" ]] )
echo 'Fluss artifact validation passed'
