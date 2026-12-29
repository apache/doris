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

# Fluss regression environment

Stack: ZooKeeper, a read-only ZooKeeper probe, MinIO, a fluss coordinator server, one fluss tablet server,
and a Flink cluster (jobmanager, taskmanager, sql-client). The sql-client
container builds the fixtures once and then idles; its healthcheck only turns
green after every statement succeeded, so `--wait` gates on the fixtures being
complete.

The fluss cluster is lakehouse-enabled: `datalake.format: paimon` with a
filesystem Paimon catalog whose warehouse is `s3://fluss-lake/wh` in MinIO. The
sql-client container runs the fluss lake tiering service as a Flink job while
building the fixtures.

## Where the images come from

Compose pins the ZooKeeper, MinIO, Fluss and Flink image indexes by digest.
The two Fluss images in `fluss.env.tpl` match the 1.0.0 release.

- `apache/fluss:1.0.0` runs the coordinator and the tablet server. It carries
  `plugins/paimon` (fluss-lake-paimon, paimon-bundle, a shaded hadoop) but not
  `paimon-s3`, which the servers need to open the object-store warehouse the
  moment a datalake-enabled table is created. `fetch-paimon-s3.sh` downloads
  the jar into `FLUSS_ARTIFACT_CACHE` (default `cache/`). It verifies the SHA-256
  in `fixture-jars.manifest` for every copy, including both local caches. Compose mounts
  the verified jar into both server containers.
- `apache/fluss-quickstart-flink:1.20-1.0.0` runs the Flink cluster and the
  sql-client: stock Flink 1.20 plus the fluss connector, the lake tiering job
  under `opt/`, and the paimon runtime (paimon-flink, paimon-s3,
  fluss-lake-paimon, hadoop) kept aside under `/opt/flink/paimon` until the
  image's `init_paimon.sh` copies it into `lib/`. Every flink container here
  starts through that script.

The version is the same one `fe/pom.xml` pins `fluss.version` to, so the
cluster the suites run against is the release the connector was compiled
against. Moving it means editing the two image tags, and `FLUSS_PAIMON_VERSION`
and its checksum in `fixture-jars.manifest` if the Fluss Paimon dependency changes.

The Fluss image determines the Paimon version used to write the lake tables.
Doris reads them with its own Paimon version from `fe/pom.xml`.

## Start / stop

```bash
CONTAINER_UID=doris-e2e-- bash docker/thirdparties/run-thirdparties-docker.sh -c fluss

CONTAINER_UID=doris-e2e-- bash docker/thirdparties/run-thirdparties-docker.sh -c fluss --stop
```

Then enable the suites in `regression-test/conf/regression-conf.groovy`:

```groovy
enableFlussTest=true
```

## P0 and live changes

The ordinary P0 CI profile enables `enableFlussEmbeddedTest`. It runs
`test_fluss_embedded` against a temporary Fluss cluster with two tablet
servers. During `./run-regression-test.sh --clean --compile`, Maven resolves
the Fluss version from the FE parent POM. The build packages the cluster
and its dependencies as isolated resources in the regression JAR. The suite
starts a child JVM without resolving dependencies on the worker. FE and BE
must be able to reach the runner. A missing fixture or a startup failure
fails the test. To reproduce locally, rebuild the regression JAR with the
command above, set the flag and run
`./run-regression-test.sh --run -s test_fluss_embedded`.

Both P0 profiles compare Doris results against Fluss lookups and a seeded
sequence of changes. They check merge engines, partial updates, partitioned
primary keys and new columns on older batches. The embedded suite also
moves a leader, restarts the coordinator and hides a snapshot file. Only
the private cluster is disrupted. The external suite waits for real KV
snapshots and needs the shared storage in [Ports and paths](#ports-and-paths).

The external P0 suites `test_fluss_live_changes` and
`test_fluss_read_consistency` use the Fluss client from the built FE
connector to write to the default `fluss` database. The runner needs write and
DDL access to a disposable Fluss test cluster. If FE is installed separately,
set `flussClientJar` in the regression configuration to the path of its
`fluss-client-1.0.0.jar`. Each suite creates its own catalog and tables and
removes the Doris catalog and Fluss tables after the run. The frozen tables
in `fluss_test` stay untouched. Use a disposable Paimon warehouse for live
tiering. Fluss 1.0 leaves the lake table and its files behind when dropping
the source table. The test environment owner should discard that warehouse
when tearing down the isolated cluster.

These additional suites are disabled by default. Set the corresponding flag
to `true` and use the same coordinator settings as P0.

| Suite | Flag | Requirements |
|---|---|---|
| P1 `test_fluss_live_tiering`, `test_fluss_tiered_updates` | `enableFlussLiveTieringTest` | A separate cluster with continuous Flink tiering and a Paimon filesystem warehouse accessible to Doris. Restarting tiering on the frozen fixture would invalidate its expected results. |
| P1 `test_fluss_log_retention` | `enableFlussRetentionTest` | Disable remote log offload and enable active segment rolling with a short retention check interval so that a five-second TTL advances the earliest offset within 90 seconds. |
| P2 `test_fluss_concurrent_reads` | `enableFlussStressTest` | The regression account must be able to view and cancel its own queries. Adjust `flussStressRows` (100000), `flussStressReaders` (4) and `flussStressRounds` (5) for longer runs. |

## Ports and paths

| What | Host port |
|---|---|
| ZooKeeper | 22181 |
| fluss coordinator server | 19123 |
| fluss tablet server | 19124 |
| Flink jobmanager UI | 18085 |
| MinIO S3 API | 19125 |

The servers advertise `<host ip>:<published port>`, because Doris FE/BE run on
the host rather than inside the compose network.

On Linux, when `IP_HOST` is loopback, the launcher detects a host IPv4 address for Fluss
so the bridge containers can reach its published ports. Override it with
`FLUSS_HOST_IP` when the host has multiple networks. This must be an address
reachable from both Doris and the bridge containers; loopback and wildcard
addresses are rejected. Other components can continue using `IP_HOST=127.0.0.1`.
On Docker Desktop, set `FLUSS_HOST_IP` explicitly to a mutually reachable address.

Fluss stores absolute paths to remote log segments, KV snapshots and lake
offsets. The launcher always keeps those files under this checkout's
`data/remote`. By default Fluss sees the same path as a native Doris BE.
With `THIRD_PARTY_PREBAKE_ENABLED=1`, the logical path defaults to
`/doris/docker/thirdparties/docker-compose/fluss/data/remote`. Use that mode
when the Doris container mounts this checkout at `/doris`. An explicit
`FLUSS_REMOTE_DATA_DIR` overrides either default. The directory must be
readable at that absolute path by BE. Snapshot restore requires the fixed
path. Other paths retain the full cold build.

The launcher resets the following fixture directories on startup. Stopping
the stack leaves the bind-mounted files in place.

| Directory | Contents |
|---|---|
| `data/state/zk-data`, `data/state/zk-datalog` | ZooKeeper snapshots and transactions |
| `data/state/tablet` | Local Fluss log, KV and checkpoint files |
| `data/state/minio` | Paimon objects and MinIO metadata |
| `data/remote` | Fluss files referenced by absolute path |

MinIO has a stable network alias, `fluss-lake-minio`, independent of the
container prefix. The control directories below are transient.

Lake files are objects under `s3://fluss-lake/wh`, written by the tiering job and
read by Doris FE/BE through the Paimon connector. `data/paimon` remains only as
the documented local-directory debugging fallback. `data/minio-control` is a
small request/response directory used by the sql-client to ask MinIO's `mc` tool
to remove a failed attempt's `fluss_test.db` prefix before retrying.
`data/zookeeper-control` connects the SQL client to a read-only ZooKeeper
sidecar that exports the exact lake snapshot IDs the Fluss coordinator has
published as readable.

## Verified snapshots

Use the eight-service build to produce data on Linux amd64. A successful
restore runs only ZooKeeper, MinIO, the coordinator and the tablet server.
The Flink services and ZooKeeper probe are needed for building the data.
The regular launcher still starts all eight services by default.

Set `THIRD_PARTY_PREBAKE_REGISTRY` to a trusted registry host (with optional
port). The repository is `$THIRD_PARTY_PREBAKE_NAMESPACE/fluss`.
`FLUSS_PREBAKE_IMAGE_REPO` overrides that path. For authentication, use
the existing Docker CLI configuration or supply both
`THIRD_PARTY_PREBAKE_USER` and `THIRD_PARTY_PREBAKE_PASSWORD` through the
job environment. Registry operations use a temporary Docker configuration
when explicit credentials are supplied. Enable immutable tags on the registry.

### Build and validate a candidate

Run from the repository root. Use a dedicated rootless daemon, free ports,
a clean checkout of the producer inputs and a unique container prefix.
Export replaces the local fixture, checks all 30 tables, stops writers,
verifies shutdown and pushes a candidate. It never promotes it.

```bash
fixture=docker/thirdparties/docker-compose/fluss
export CONTAINER_UID=example-build-
export THIRD_PARTY_PREBAKE_NAMESPACE=doris-prebake
fp=$(bash "$fixture/prebake.sh" fingerprint)
bash "$fixture/prebake.sh" export
```

The fingerprint includes the pinned image templates, JAR manifest, producer
scripts, SQL, format revision, platform and logical root. The container prefix,
build directory and advertised IP can change. The image carries a manifest
and a compressed archive of the five data directories and their verification
receipt. A single-replica server cannot transfer leadership to a peer during
shutdown. Check that LogManager closed, the checkpoints agree and the live
ZooKeeper registrations disappeared. Never package a killed server.

Set `CANDIDATE` to the complete `repository@sha256:...` value from the
`Candidate:` line. Use a fresh consumer workspace. Its BE must see this
checkout at `/doris`. Use the same registry host and namespace.

```bash
export CONTAINER_UID=example-test-
export THIRD_PARTY_PREBAKE_ENABLED=1
FLUSS_PREBAKE_CANDIDATE="$CANDIDATE" \
    bash docker/thirdparties/run-thirdparties-docker.sh -c fluss
grep '^PREBAKE_SUMMARY component=fluss result=hit ' docker/thirdparties/logs/start_fluss.log
bash "$fixture/prebake.sh" verify --mode restore
```

Require a real cold pull and a hit. Check all 63 bucket boundaries and
exercise a dirty reset using the same candidate before promoting it.
Promotion rejects an existing tag with a different digest. The registry
must also enforce tag immutability against concurrent publishers.
Then verify the published fingerprint without a candidate override.

```bash
bash "$fixture/prebake.sh" promote "$CANDIDATE" "$fp"
unset FLUSS_PREBAKE_CANDIDATE
bash docker/thirdparties/run-thirdparties-docker.sh -c fluss
grep '^PREBAKE_SUMMARY component=fluss result=hit ' docker/thirdparties/logs/start_fluss.log
```

### Diagnosing a miss

Read `docker/thirdparties/logs/start_fluss.log`. The summary reports
`restore_s`, `up_s`, `verify_s` and `total_s` in seconds. On a fallback,
startup time includes both attempts. A zero launcher exit alone can mean
the cold build succeeded.

- `cold` indicates disabled snapshots or an incompatible logical path.
- `fallback` identifies the failed phase and return code. Check registry
  access, the fingerprint, the archive and the data checks. The launcher
  tears down the partial stack, resets its managed directories and runs
  one cold build. A cleanup failure or a signal aborts startup.
- `hit` requires clean physical state before starting, healthy services,
  the current endpoints, exact lake and KV boundaries and matching MinIO
  objects. The restore path uses the image mount when supported and falls
  back to `docker cp` before extraction on older engines.

Use the launcher for resets. The low-level `prebake.sh restore [DIGEST_REF]`
requires a stopped stack and an absent or empty data directory. It verifies
the staged files before replacing that directory. The tablet consumes
`.fluss_cleanshutdown` on startup, so the offline checks belong before
Compose starts. Run `prebake.sh verify --mode export` only on a producer
with all eight services running. `--stop` skips downloads and verification.

## Fixtures

Cold starts recreate database `fluss_test`. Persistent tables
use `table.log.ttl = 0ms` so stored log tails survive time-based retention.
The tiering job polls for work every two seconds. Table freshness stays at
30 seconds. See `logs/start_fluss.log` under the launcher for `FLUSS_TIMING`
in seconds across attempts. Cancellation includes both job cleanup passes.
ZooKeeper time is separate from the readable snapshot SQL check.

| Table | Shape |
|---|---|
| `log_basic` | log table, 3 rows, table and column comments |
| `log_types` | log table, one column per mapped fluss type, plus an all-NULL row |
| `log_part` | log table partitioned by `dt`, partitions `20260101`, `20260102`, `20260103` |
| `log_comma_part` | log table whose quoted partition key is `region,code`, with ordinary `region` and `code` columns beside it |
| `log_empty` | log table with no rows at all (planning must emit zero scan ranges) |
| `log_nested` | log table whose complex types are nested inside complex types, plus rows with NULLs at every level |
| `log_time` | log table carrying a fluss TIME column, the one type Doris cannot represent |
| `part_types` | log table partitioned by one column of every type that survives fluss's partition naming (STRING, CHAR, BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, DATE, BINARY) |
| `part_ts` | log table partitioned by a TIMESTAMP, whose value fluss rewrites into the partition name and nothing can read back |
| `pk_basic` | primary-key table, one updated row and one deleted row |
| `pk_types` | primary-key table with the same type coverage as `log_types` |
| `pk_part` | primary-key table partitioned by `dt`, with an update and a delete inside a partition |
| `pk_nested` | primary-key table with the same nesting as `log_nested`, in the kv row format |
| `pk_empty` | primary-key table with no rows and therefore no kv snapshot |
| `lake_log` | lake table, 4 rows tiered + 2 in the log, 3 buckets (some bucket has no tail) |
| `lake_cold` | lake table read entirely from the lake — no log tail at all |
| `lake_types` | lake table with the full type coverage; non-NULL rows tiered, the all-NULL row in the log |
| `lake_part` | lake table partitioned by `dt`; `20260101` has a log tail, while `20260102` remains only in the readable lake snapshot after its live Fluss partition is dropped to model retention |
| `lake_pk` | primary-key lake table, one bucket; its tail updates one tiered row, deletes another and adds a key the lake never saw |
| `lake_pk_comma` | primary-key lake table whose composite key includes quoted `region,code` plus `region` and `code`; its tail updates one row while another shares the latter two values |
| `lake_pk_ltz` | primary-key lake table with two different LTZ instants that render as the same local time at a DST overlap, one in the lake and one in the tail |
| `lake_pk_multi` | primary-key lake table over 3 buckets; the tail reaches some buckets and not others, which is what makes per-bucket binding observable |
| `lake_pk_part` | primary-key lake table partitioned by `dt`: `20260101` is lake + tail, `20260102` remains only in the readable lake snapshot after its live Fluss partition is dropped, and `20260103` was written after tiering stopped so the lake has never seen it |
| `lake_pk_cold` | primary-key lake table read entirely from the lake — no tail, so nothing to merge |
| `lake_nested` | lake table with nested complex types; the populated row is tiered, the all-NULL row stays in the log |
| `lake_empty` | lake table nothing was ever written to, so tiering has never committed and there is no snapshot to read |
| `lake_part_int` | lake table partitioned by an INT; one partition has a tail, the other does not |
| `lake_pk_part_int` | primary-key lake table partitioned by an INT — the halves cannot be matched by a non-STRING partition value, so it falls back to the fluss-only read |
| `big_log` | lake table, 100000 rows tiered + 1000 in the log (ids 1..101000) |
| `big_pk` | primary-key lake table, 100000 keys tiered; the tail updates 500, adds 500 and deletes 5 |

There is deliberately no deletion-vector fixture. Fluss does forward a
`paimon.deletion-vectors.enabled` table property into the paimon table it
creates, but its tiering service writes no deletion vector index, and paimon then
reads such a table as empty — see the note in `sql/init.sql`.

### Lake tables are frozen half in, half out

Building them takes three steps (`scripts/run-init-sql.sh`):

1. `sql/init.sql` writes the rows that belong in paimon, tiering service running;
2. `sql/lake-row-counts.sql` is polled until Paimon holds every one of them;
   the ZooKeeper sidecar then reads each coordinator-published readable
   snapshot ID, and `sql/lake-readable-counts.sql` is generated to count that
   exact Paimon snapshot rather than Paimon's latest snapshot or Fluss's
   snapshot-plus-log view;
3. the tiering job is cancelled, and only then does `sql/init-lake-tail.sql`
   write the rows that must stay in the fluss log and drop the two live
   `20260102` partitions whose already-tiered rows must remain queryable.

Both the counting and the cancelling are load-bearing. Left running, the tiering
service would keep consuming the tail, and a suite asserting that a table is read
as "lake plus log" would quietly become one asserting "lake only" — passing or
failing by how long the environment had been up. And waiting for *a* paimon
snapshot rather than verifying the coordinator's *exact readable snapshot*
would freeze some fixtures half-tiered: an older readable snapshot plus its log
tail can still return the complete Fluss count.

Fixture initialization has one 3000-second wall-clock deadline shared by
startup, SQL probes, cleanup and all three retries. Every command and stage is
capped by the remaining time, and the compose healthcheck stays in its startup
period for that same budget before applying its retry window.

### Primary-key tables come with a kv snapshot

The server takes kv snapshots every ten seconds here rather than every ten
minutes, and startup does not report the environment ready until each
primary-key table has one on disk (`wait_for_kv_snapshots` in
`scripts/run-init-sql.sh`).

Doris BE and the servers must be able to read those files at the same
absolute path. A primary-key table without a snapshot can still return
the correct rows by replaying the entire log. Waiting for the snapshot
ensures the suites exercise the file reader.

Short intervals do not pile up files: a tablet whose log has not advanced since
its last snapshot is skipped, and the fixtures stop writing when init ends.
