<!-- 
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->


```
tools:
    gen_data.py: generate random data
    save_docker.sh: save the current docker state
```

## Clean builds and optional snapshots

Run `bash docker/thirdparties/run-thirdparties-docker.sh -c iceberg` from the repository root.
An ordinary start keeps the existing data directory. Use `ICEBERG_CLEAN_RESET=1` to discard
the current fixture and start from a verified ZIP. `--stop` preserves the directory.
The six Spark and JDBC artifacts are pinned in `fixture-jars.manifest`. Preparation checks
`cache/jars/`, then the extracted seed and finally `MAVEN_REPOSITORY_URL`.

On Linux amd64 use the same clean reset with `THIRD_PARTY_PREBAKE_ENABLED=1`,
`THIRD_PARTY_PREBAKE_REGISTRY` and `THIRD_PARTY_PREBAKE_NAMESPACE` to request a
snapshot by its exact fingerprint. A recoverable miss triggers one clean build.
A hit restores PostgreSQL, MinIO and the Spark warehouse. The object initializer is
read-only on this path and Spark skips the four SQL batches, including Lance.

Run `bash docker/thirdparties/docker-compose/iceberg/prebake.sh fingerprint` to inspect
the key. From a clean checkout, `export` builds and verifies the five core services and
publishes a candidate. Set `ICEBERG_PREBAKE_CANDIDATE` to the returned immutable
reference and test a clean reset with all seven services, including Lance REST and
Trino. Check `verify --mode full` and repeat after modifying the data. Only then use
`promote "$candidate" "$fingerprint"` and repeat without the candidate override.
Use a new builder revision if a change outside the fingerprint inputs alters the stored data.

## Canonical UUID fixture

Using `scripts/lance_fixture_requirements.txt`, run
`python scripts/lance_build_uuid.py scripts/preinstalled_data/lance_uuid` to
regenerate the committed fixtures in a clean output directory. The MinIO setup
mirrors that directory into `warehouse/lance_uuid` before `test_lance_uuid`. The
generator independently reopens both canonical and metadata-only Arrow inputs
and verifies scalar/list/struct/map UUIDs, NULLs, and ordinary fixed16 controls.

## Iceberg REST storage selection

Use `-c iceberg-rest-hdfs` for the local HDFS catalog, NameNode and DataNode.
The full `-c iceberg-rest` stack requires the AWS, OSS, COS and OBS bucket settings.
