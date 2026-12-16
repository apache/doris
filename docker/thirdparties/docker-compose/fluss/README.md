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
readable at that absolute path by BE. This switch only selects a path here.
The launcher still builds the data from scratch.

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

## Fixtures

The fixtures recreate database `fluss_test` on every start. Persistent tables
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

That is not tuning: Doris BE reads those snapshot files directly, from the
host, at the path this container wrote them to — the directory is bind mounted
at the same absolute path on both sides — and nothing but an end-to-end run
covers that. A primary-key table with no snapshot is read by replaying its
whole change log instead, which is equally correct and takes a different code
path, so without the wait the interesting path would only be exercised by luck.

Short intervals do not pile up files: a tablet whose log has not advanced since
its last snapshot is skipped, and the fixtures stop writing when init ends.
