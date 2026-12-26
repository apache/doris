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

## Spark SQL fixture

The Spark SQL service uses Spark 4.1.4 (Scala 2.13), Paimon 2.1.1, and
Iceberg 1.11.0. Use the Spark 4.1 connectors for both table formats. The
Paimon 2.1.x Spark 4.0 bundle refers to a Spark 4.1 Catalyst method when
resolving `paimon_incremental_query`, which fails on Spark 4.0.
Iceberg 1.11.0 retains the generic writer API used by the UNKNOWN and UUID
fixtures and supports reading newly added VARIANT columns before another write.

The launcher prepares the shared JARs through `prepare-jars.sh`. It downloads from
`MAVEN_REPOSITORY_URL` and verifies SHA-256 before writing to `cache/jars`.
Spark SQL and the separate encryption fixture each load their matching Iceberg
Spark runtime and AWS bundle from that cache. The REST catalog uses the cached
PostgreSQL driver.

The fixture data comes from `iceberg_data_spark40_paimon142.zip`, pinned by
object path and SHA-256 in `fixture-archives.manifest` and prepared through
`prepare-data.sh` using `s3BucketName` and `s3Endpoint` from
`custom_settings.env`. `prepare-data.sh` caches the verified read-only archive
under `cache/archives`, extracts `data/` on the first start, and preserves an
existing `data/` directory across ordinary restarts. For repeatable CI cold
builds that must discard mutable state from an earlier run, set
`ICEBERG_CLEAN_RESET=1` before running `run-thirdparties-docker.sh -c iceberg`:
the launcher tears down the stack with `--volumes` (clearing `encryption-state`),
resets `data/`, and re-extracts a fresh `data/` tree from the cached archive
without re-downloading it.

The Paimon catalog explicitly enables path-style S3 access for the standalone
MinIO service.

The Fluss image and Hive compatibility fixtures retain their own Paimon versions.

## Optional verified Iceberg snapshots

On a Linux amd64 runner with rootless Docker, Bash 4+, Python 3.7+, GNU timeout
and flock, a clean reset can restore a data image instead of extracting the ZIP
and executing the fixture SQL. Use a dedicated checkout and Compose project.
Export and clean reset discard the local Iceberg stack, volumes and mutable data.
Keep the existing `CONTAINER_UID` unique. Do not share the fixed subnet or
host ports with another stack on the same daemon.

Set `THIRD_PARTY_PREBAKE_REGISTRY` to the registry host (including an optional
port) and `THIRD_PARTY_PREBAKE_IMAGE_REPO` to its repository path. Use a trusted
repository with immutable tags. The default is the current Docker login. To
use a temporary file login, supply both `THIRD_PARTY_PREBAKE_USER` and
`THIRD_PARTY_PREBAKE_PASSWORD` through the job environment. Only the registry
commands use that login, on the same local Docker socket.

From the repository root, prepare and test a candidate before promotion.

```bash
fixture=docker/thirdparties/docker-compose/iceberg
fingerprint=$(bash "$fixture/prebake.sh" fingerprint)
bash "$fixture/prebake.sh" export  # optionally: --tag candidate-<unique-id>

# Set CANDIDATE to the full repository@sha256:... printed by export.
THIRD_PARTY_PREBAKE_ENABLED=1 ICEBERG_CLEAN_RESET=1 \
  ICEBERG_PREBAKE_CANDIDATE="$CANDIDATE" \
  bash docker/thirdparties/run-thirdparties-docker.sh -c iceberg
grep -Fx 'Iceberg prebake hit' docker/thirdparties/logs/start_iceberg.log
bash "$fixture/prebake.sh" verify --mode full
bash "$fixture/prebake.sh" promote "$CANDIDATE" "$fingerprint"
```

Export builds only Spark and its four dependencies. It checks actual SQL results,
stops writers before storage, checks PG shutdown and archives only PG data,
MinIO data and the Spark warehouse. No registry credentials, ZIP seed, JAR
cache, KMS state or scan-planning bucket belongs in the image. Promotion
checks the source manifest and refuses a conflicting fingerprint tag. Require
the candidate hit above before promotion, since a successful fallback only
proves that the cold build works.

For subsequent jobs omit `ICEBERG_PREBAKE_CANDIDATE`. Both switches default
to 0 and must be 1 to consume a snapshot. Ordinary starts preserve data and
`--stop` only tears down containers. The launcher controls the internal
`ICEBERG_PREBAKE_RESTORED` flag. A hit still prepares all nine verified JARs
and starts the full stack with fresh scan-planning and encryption services.
The standalone `prebake.sh restore [repository@sha256:digest]` expects a
stopped stack and an absent or empty `data/`. It installs data only.

Missing, incompatible or broken snapshots, registry failures and failed
restored starts trigger one clean rebuild and full verification. Cleanup
errors and failed rebuilds are fatal. Keep the ZIP mirror and Maven cache
available for fallback. Disable `THIRD_PARTY_PREBAKE_ENABLED` to use the
original launcher path.

The fingerprint covers the pinned seed manifest, preparation scripts,
Compose and entrypoint templates, warehouse initializer, Spark settings,
all SQL and preinstalled objects, resolved PG image, target platform and
format/builder versions. Keep those inputs clean for export. Bump the
builder revision when changing the data preparation contract outside these
inputs. The source commit and timestamp are for provenance only.

## Trino JDBC regressions

The Iceberg stack publishes Trino on `TRINO_JDBC_PORT` (8080 by default in
`iceberg.env`). The health check executes `SELECT 1`, so startup with `--wait`
waits for Trino to accept queries.

To run `test_trino_timestamp_query_tvf` and `test_trino_uuid_predicates`, start
the stack with `docker/thirdparties/run-thirdparties-docker.sh -c iceberg` and
set these regression options:

```groovy
enableTrinoJdbcTest = true
externalEnvIp = "<docker-host>"
trino_jdbc_port = 8080
```

Both FE and BE must be able to reach the Docker host at that port. If the host
port is already occupied, change `TRINO_JDBC_PORT` in `iceberg.env`, recreate
the Trino container, and use the same value for `trino_jdbc_port`. Trino's
container port remains 8080. The pinned Trino image supports `WITH SESSION`
and includes the `memory` catalog used by the UUID regression.

## Run on Apple Silicon macOS

Install Docker Desktop and Bash 4 or newer first. The macOS system Bash
is version 3.2 and cannot run `run-thirdparties-docker.sh`.

```bash
brew install bash
```

Set `CONTAINER_UID` to a unique value containing only letters, numbers,
and hyphens. Then start the local Iceberg stack from the repository
root:

```bash
CONTAINER_UID=dorismac- /opt/homebrew/bin/bash \
    docker/thirdparties/run-thirdparties-docker.sh -c iceberg
```

On macOS, the startup script uses the native ARM64 `postgres:14` image
instead of the amd64-only `postgis/postgis:14-3.3` image. Linux keeps
using the existing PostGIS image. Other images in this stack provide
native ARM64 variants.

The separate `iceberg-rest` stack includes legacy Hadoop images that
only provide amd64 variants. Docker Desktop runs these two images with
amd64 emulation:

```bash
CONTAINER_UID=dorismac- /opt/homebrew/bin/bash \
    docker/thirdparties/run-thirdparties-docker.sh -c iceberg-rest
```

Use `-c iceberg-rest-hdfs` to start just the HDFS catalog and its NameNode
and DataNode. This mode requires no cloud buckets. The full `-c iceberg-rest`
stack requires the AWS, OSS, COS, and OBS bucket settings.

## Server-side scan planning regression

The `iceberg` stack also starts `rest-scan-planning` and `scan-planning-init`.
Both the guard and STS suites require these services whenever
`enableIcebergTest=true`. The existing `rest` service remains the Spark/Postgres
baseline; the new REST service has its own disposable SQLite catalog and uses
the private `scan-planning` bucket in the same MinIO service.

The new fixture is pinned to the multi-platform image digest used by
[Iceberg Go's integration tests](https://github.com/apache/iceberg-go/issues/1880).
There is currently no `apache/iceberg-rest-fixture:1.11.0` tag. Do not replace the
pin with a floating `latest` tag or an older released image: the regression
requires the real `/plan` implementation. The pinned index includes both
`linux/amd64` and `linux/arm64`.

The image was built on 2026-04-29 from upstream `main` commit
[`b0df3ca01d61b2f7ae7143ac660c6b16e33b6e46`](https://github.com/apache/iceberg/commit/b0df3ca01d61b2f7ae7143ac660c6b16e33b6e46),
as recorded in its JAR's `iceberg-build.properties`. This commit is an ancestor
of `apache-iceberg-1.11.0`, with 105 intervening commits; it is a development
snapshot, not a 1.11.0 release build. The digest fixes the image contents;
`latest` moving does not change what is pulled. If the old manifest becomes
untagged and upstream removes it, fresh pulls will fail.

The preferred replacement is a multi-platform image built from the upstream
`apache-iceberg-1.11.0` tag and published by Doris CI maintainers as
`doristhirdpartydocker/iceberg-rest-fixture:1.11.0`. That image has not yet been
provisioned for this change. Keep the current digest until the replacement is
available, then verify its source and architectures, pin its digest, and rerun
the regression before switching. Mirroring the current image into the Doris
namespace is a fallback for retention, but would still be a snapshot build.
Upstream versioned-image availability is tracked by Iceberg Go issue #1880;
this change does not depend on an upstream publishing fix arriving first.

The standard `run-thirdparties-docker.sh -c iceberg` command starts the new
services automatically. Docker initialization creates the private bucket and a
test-only `scan_data_reader` identity. This identity can read table data but is
explicitly denied access to metadata under `wh/rest_guard_db/`. Initialization
is repeatable and does not change the existing `warehouse` bucket's policy.

Ports and regression settings must match:

| Compose environment variable | Default | Regression setting |
| --- | --- | --- |
| `ICEBERG_SCAN_PLANNING_REST_PORT` | 18182 | `iceberg_scan_planning_rest_uri_port` |
| `MINIO_API_PORT` | 19001 | `iceberg_minio_port` |

After starting the stack and FE/BE, run from the repository root:

```bash
bash run-regression-test.sh --run -d external_table_p0/iceberg \
    -s test_iceberg_rest_server_planning_guard
bash run-regression-test.sh --run -d external_table_p0/iceberg \
    -s test_iceberg_rest_server_planning_sts
```

The guard suite creates an empty table and a four-row table through a normal
client-planned catalog. It submits a real REST plan, reads a byte from every
planned data file with restricted credentials, and checks that a manifest HEAD
fails with HTTP 403. The restricted reader must still return the expected data
through server planning. The suite exercises both table cache settings, empty
tables, COUNT, EXPLAIN, DESC, SHOW CREATE TABLE and historical partition filters
after column renames. Writes and metadata table scans remain unsupported.
For v3 tables the server task lacks the file sequence number, so Doris rejects
requests for `_last_updated_sequence_number` and still supports `_row_id`.

The STS suite obtains temporary credentials from MinIO using AssumeRole. A
suite-local HTTP proxy forwards requests to the Docker REST service, forces
server planning for one table and adds credentials and row filters to its real
file tasks. FE must be able to reach the regression runner at `httpTvfHost`
(default `externalEnvIp`) on a dynamically allocated port. The suite checks
that an extra filter on a non-projected column affects the rows and COUNT, that
a decimal boundary retains its precision and that a plan can supply the entire
storage configuration. With caches disabled, a missing or mismatched session
token must cause a 403. A fresh session must work, and removing the credentials
must restore the denial. No cloud credentials are needed.

An absent service, missing `/plan`, failed storage initialization, or an invalid
storage-policy control **fails** the enabled suite. There is no capability-based
skip. The normal top-level `enableIcebergTest` gate still applies to jobs that do
not run external Iceberg tests.

For a lightweight local run without the Spark data archive, render the same
Compose template with a unique prefix, then start only the new fixture and its
MinIO dependencies (from this directory):

```bash
sed 's/doris--/scan-check-/g' iceberg.yaml.tpl > iceberg.yaml
# Override these ports if another local test stack already uses the defaults.
docker compose -p scan-check --env-file iceberg.env -f iceberg.yaml \
    up -d --wait rest-scan-planning
```

This uses the same repository services and initialization as the full stack.
Do not share the generated YAML between simultaneously running stacks. Set the
matching host/ports and `enableIcebergTest=true` in your local regression config.
The new catalog is ephemeral across container recreation; the suite recreates
its own tables. The bucket remains in MinIO's existing data volume.

## Encrypted HMS metadata regression

The stack also starts a separate Hive metastore, disposable Moto KMS and reference
fixture for `test_iceberg_encrypted_hms_metadata`. The reference service and its
Spark subprocess load the checksum-pinned Iceberg 1.12.0 JARs from the shared cache.

| Environment option | Default port | Regression option |
| --- | --- | --- |
| `ICEBERG_ENCRYPTION_HMS_PORT` | 18383 | `iceberg_encryption_metastore_port` |
| `ICEBERG_ENCRYPTION_KMS_PORT` | 18384 | `iceberg_encryption_kms_port` |
| `ICEBERG_ENCRYPTION_FIXTURE_PORT` | 18385 | `iceberg_encryption_fixture_port` |

The encryption fixture uses the stack's existing MinIO endpoint. Start the stack,
set `enableIcebergTest=true`, and run:

```sh
bash run-regression-test.sh --run -d external_table_p0/iceberg \
    -s test_iceberg_encrypted_hms_metadata
```

The suite resets only its own two HMS tables before use and keeps them afterward.
It checks encrypted Parquet/manifest/manifest-list samples using both Iceberg SDK
and Spark SQL historical reads, then validates Doris's default-off admission and
plaintext compatibility. KMS credentials and keys are synthetic; never use these
services or the fixture credential provider in a production deployment. Missing
services, decryption failures or incorrect reference results fail the enabled suite.
See the connector's [metadata validation contract](../../../../fe/fe-connector/docs/iceberg-encryption-read.md#hmskms-metadata-validation)
for the KMS failure coverage and encrypted-query boundary.

The fixture reset removes only the two fixture HMS entries and their dedicated
object prefixes, without decrypting old manifests. This also handles `stop`/`up`:
HMS retains its entries while the disposable KMS starts with new keys. Run the
lifecycle regression against an isolated stack (it restarts the fixture and KMS):

```sh
bash docker/thirdparties/docker-compose/iceberg/encryption/test_restart.sh \
    docker/thirdparties/docker-compose/iceberg/iceberg.yaml \
    isolated-project http://localhost:18385
```

The test requires the first reset after restart to succeed and then checks the
SDK/Spark snapshot results and KMS failure cases again. It never retries reset.

## Paimon vector regressions

The Spark service uses the Paimon 2.1.1 runtime described above, with
`paimon-vector` 2.1.1 and `paimon-vector-index-java` 0.5.0. In addition to the
shared runtime JARs, `start_iceberg` downloads these two vector artifacts through
`prepare-paimon-jars.sh` into `cache/paimon` and verifies their pinned SHA-256
checksums. Set `MAVEN_REPOSITORY_URL` to use a Maven mirror. The older Paimon
jars in the fixture archive are not mounted.

With this stack running and `enablePaimonTest=true`, run
`test_paimon_pk_vector_ann` and `test_paimon_pk_vector_exact_read` under
`external_table_p0/paimon`. The suites create and compact deterministic tables
through Spark at runtime; no generated vector table data is checked in. The ANN
suite builds real IVF-RQ indexes and compares them with ordinary scalar reads.
The exact-read suite covers batches, projections, nullable vectors and empty
results using `use_index=false`.

For Paimon `vector_search`, `metric='l2'` returns squared L2 in `_distance`,
whereas `l2_distance_approximate` returns L2. `metric='dot'` returns the negative
inner product so smaller `_distance` is better. The Paimon `filter` argument is
a Doris SQL scalar predicate over the table columns; it rejects subqueries,
aggregates and window functions. Lance uses its native filter dialect.

### Canonical UUID fixture

Using `scripts/lance_fixture_requirements.txt`, run
`python scripts/lance_build_uuid.py scripts/preinstalled_data/lance_uuid` to
regenerate the committed fixtures in a clean output directory. The MinIO setup
mirrors that directory into `warehouse/lance_uuid` before `test_lance_uuid`. The
generator independently reopens both canonical and metadata-only Arrow inputs
and verifies scalar/list/struct/map UUIDs, NULLs, and ordinary fixed16 controls.

## Lance Blob v2 regression fixtures

The committed `scripts/preinstalled_data/lance/blob_v2/` datasets are generated by
`scripts/lance_build_blob.py`, using the pins in `scripts/lance_fixture_requirements.txt`.
The existing `mc` service mirrors them into `s3://warehouse/lance/blob_v2/`; no Spark SQL
DDL is needed on master. The builder can run without Docker or a Doris cluster:

```bash
python3 -m venv /tmp/lance-fixtures
/tmp/lance-fixtures/bin/pip install -r scripts/lance_fixture_requirements.txt
/tmp/lance-fixtures/bin/python scripts/lance_build_blob.py --check
# Generate a new copy for inspection; existing output directories are never overwritten.
/tmp/lance-fixtures/bin/python scripts/lance_build_blob.py --output /tmp/lance-blob-fixture
```

| Dataset | Coverage |
| --- | --- |
| `managed.lance` | Inline, empty, binary, packed and dedicated payloads; two Blob columns; two appended fragments |
| `external.lance` | Whole objects, slices, repeated external URIs, inline and empty payloads |
| `missing_external.lance` | Descriptor-only scans and good-row filtering work; reading the missing object reports an error |
| `local_external.lance` | Scalar-only scans and good-row filtering work; projecting the local external descriptor reports an error |

The fixtures include ordinary binary reference columns. `test_lance_blob.groovy` uses the
regression framework's two-SQL comparison path to compare Blob lengths and MD5 values
against those reference columns before recording/checking each `.out` block. Coverage
includes reordered/duplicated rows, multiple source columns, SQL NULL propagation, S3 TVF
reads and two-phase `collect_list` states. Error cases use `test { sql; exception }`.
Generate output with the standard regression runner using `-genOut`; do not edit it by hand.
The pinned pylance writer round-trips a source `None` as an empty descriptor, so stored
Blob NULL shapes remain covered by BE unit tests; the Groovy suite tests SQL NULLs explicitly.

After starting the standard Iceberg fixture environment and a Doris cluster built with
Lance Blob support, enable `enableIcebergTest` and configure `externalEnvIp` and
`iceberg_minio_port`, then run from the repository root:

```bash
bash run-regression-test.sh --run -d external_table_p0/lance -s test_lance_blob
```


## Paimon BLOB regression fixtures

The Spark fixture uses the Spark 4.1 / Paimon 2.1.1 JARs prepared and verified in
`cache/jars` by `prepare-jars.sh`, as described above. BLOB tables are generated
by SQL on startup; the reused data archive remains `iceberg_data_spark40_paimon142.zip`.

`create_preinstalled_scripts/paimon/run15.sql` covers Append scalar BLOBs.
`run16.sql` creates a separate `test_paimon_spark_blob_pk` database with compacted
PK scalar/collection BLOBs, uncompacted PK updates/deletes that require JNI merge
reads, and Append collection controls. Ordinary binary tables hold independent
expected final rows. `test_paimon_blob_pk` compares native/JNI payloads, descriptor
output, size limits and FILE values consumed after partial/final aggregation.
The suite uses SQL-to-SQL comparisons and does not require a recorded `.out` file.

With `enablePaimonTest`, `externalEnvIp` and `iceberg_minio_port` configured:

```bash
bash run-regression-test.sh --run -d external_table_p0/paimon -s test_paimon_blob_pk
```
