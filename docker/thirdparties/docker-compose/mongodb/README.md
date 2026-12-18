# MongoDB regression fixture

This standalone MongoDB 8.0.20 service supplies deterministic BSON data for the native MongoDB Catalog and the embedded Trino 435 MongoDB connector. External CI starts it through the `all` component set. For local tests, start it with:

```bash
CONTAINER_UID=doris-mongodb-test- bash docker/thirdparties/run-thirdparties-docker.sh -c mongodb
```

Set `MONGODB_PORT` to override the published port. Restarting this stack recreates the synthetic database `doris_mongodb_test`; do not point it at a production database. Both MongoDB data directories use disposable tmpfs mounts, so recreating or stopping the stack leaves no anonymous data volumes. The service authenticates with the fixture account `mongodb_test` / `mongodb_test` in `admin`. Readiness requires the final network-facing MongoDB process and the completed fixtures.

Install the complete MongoDB plugin ZIP (`io.trino:trino-mongodb:435:zip`, published on Maven Central), or its directory from the Trino 435 server distribution in the operator-controlled Trino plugin directory on every FE and BE. Use the same connector version on both sides; copying only `trino-mongodb-435.jar` omits its runtime dependencies and service-provider metadata. Configure `trino_connector_plugin_dir` before starting Doris, and restart the processes after changing plugins. These suites use the preinstalled plugin and do not download or replace the other Trino fixtures.

Add these values to `regression-test/conf/regression-conf-custom.groovy`, using the reachable Docker host and published port:

```groovy
enableMongoDBTest = true
externalEnvIp = "127.0.0.1"
mongodb_port = 27017
mongodb_user = "mongodb_test"
mongodb_password = "mongodb_test"
```

Run the suites with the normal runner:

```bash
bash run-regression-test.sh --run -d external_table_p0/trino_connector/mongodb
```

| Suite | Coverage |
|---|---|
| `test_trino_mongodb_metadata` | Discovery, explicit and inferred schemas, hidden `_id`, custom schema collections, refresh, missing tables and unsupported types |
| `test_trino_mongodb_types` | ObjectId and ordinary Binary, numerical/date/string values, unicode, null/missing fields, nullable nested rows, arrays, mixed numeric types and empty collections |
| `test_trino_mongodb_queries` | Scalar filters, null logic, residual predicates with Limit, projections, sort/offset, aggregates, joins, subqueries, CTEs, unions, windows, array expansion, views, joins with internal tables and hexadecimal materialization |
| `test_trino_mongodb_batches` | 2,081 documents across Mongo cursor and Trino page boundaries, exact byte conversion, aggregates and repeated early termination |
| `test_trino_mongodb_json` | Native JSON values and functions, BSON documents, JSON null versus SQL NULL, nested JSON in arrays/maps/rows, multi-page reads, views and internal-table materialization |

ObjectId maps to `VARBINARY(12)`, retaining the original bytes. Use `from_binary(_id)` for a deterministic hexadecimal string in filters, joins and grouping. Native scalar VARBINARY comparisons, grouping and join keys retain their existing Doris restrictions and are covered by negative tests. These suites do not claim arbitrary BSON-to-VARIANT support, CDC, writes, transactions, replica-set failover or parallel range splitting.

Most collections have explicit `_schema` records; `inferred_records` intentionally exercises automatic initialization. The connector may write to `_schema` even for read queries. The invalid schema fixture intentionally declares an unsupported interval column to verify error reporting. Metadata refreshes must account for both Doris and connector caches; refresh tests here re-read an unchanged schema and do not claim immediate invalidation of the connector cache after external changes.

## JSON columns

Fields explicitly declared as `json` in the connector's `_schema` collection map to native Doris `JSON`. This also applies to JSON fields inside Trino `array`, `map` and `row` types. JNI transfers the connector's UTF-8 JSON text and parses it into Doris JSONB; SQL NULL and the JSON value `null` remain distinct. Scalar JSON supports JSON functions and internal-table materialization. Nested JSON can be queried through the catalog; internal-table creation retains the engine's existing complex-type restrictions, including rejecting `ARRAY<JSON>`.

Casting a complex value containing JSON to `STRING` preserves each JSON value's own quotes. JSON children use lowercase `null` for JSON null and uppercase `NULL` for SQL NULL, so a cast back to the original array, map or struct type preserves the distinction. This typed SQL text can contain `NULL` and is therefore not always a standalone JSON document.

For example, the fixture declares `json_records.payload` as `json`. Its BSON document is queryable with:

```sql
SELECT seq, json_extract_string(payload, '$.city')
FROM mongodb_catalog.doris_mongodb_test.json_records
WHERE json_extract_int(payload, '$.n') = 7;
```

Automatic schema inference still maps BSON documents to Trino `row` / Doris `STRUCT`. Use an explicit `json` declaration when a field should be read as a whole JSON value. BSON documents use the connector's Extended JSON representation, so embedded ObjectIds appear as `{"$oid":"..."}` objects. For BSON string values declared as `json`, their contents must be valid JSON text; malformed text fails the query. The JSON suite covers both real BSON documents and valid JSON text, plus a malformed-text negative case.

## Native MongoDB Catalog

`02-native-fixtures.js` initializes the separate `doris_mongodb_native` database.
Its fixture contains validator-based collections, a computed view without `_id`,
a time-series collection with duplicate timestamps, BSON special values, malformed
historical values, and a reader granted `find` only on the view. These tests use
the native FE plugin and C++ reader and need no Trino plugin installation.

Configure the fixture host, port, and credentials as above, then run:

```bash
bash run-regression-test.sh --run -d external_table_p0/mongodb
```

The External CI configuration defaults `enableMongoDBNativeTest` to `true`. This runs
`test_mongodb_native`, `test_mongodb_native_acceptance`, `test_mongodb_m1`, and
`test_mongodb_read_policy`, including collections, standard views and logical time-series
reads, independently of the optional Trino plugin. The shared/local configuration defaults
this switch to `false`, so ordinary local and P0 runs need no MongoDB service. To run these
suites locally, start the fixture and set `enableMongoDBNativeTest = true`.

External also enables `enableMongoSplitTest` and `enableMongoReadParameterTest` by default.
The standard `run-thirdparties-docker.sh -c mongodb` startup now prepares both the standalone
fixture and the authenticated snapshot topology used by these matrices. It needs Python 3.9+
with `venv`. A pinned, size/SHA-256-verified pip wheel bootstraps the ignored `.ci-venv`
directory even when the system Python has no `ensurepip`; no system package installation is
needed. The pinned `requirements-ci.txt` dependencies support Python 3.10 and are installed
only in that venv. Linux uses bridge networking for a routable `IP_HOST`. A loopback
`IP_HOST` uses the shared host network so replica members and routers resolve peer addresses
in the same namespace; rootless Docker requires Engine 29.5 or newer for this mode.
Linux host-network members mount `/sys` read-only because rootless host networking otherwise
hides the CPU topology required by MongoDB 8's allocator. No privileged mode is needed.
The advertised host must be reachable from the controller, containers and FE/BE.
Startup fails if the topology or deterministic data cannot be prepared.

The controller writes private, mode-0600 `regression.json` and `state.json` files under
`.ci-state`. External reads the generated replica-set/mongos URIs from that file; credentials
and addresses are not checked in. `MONGODB_CI_STATE_DIR` can select another private directory
for both startup and the runner; `MONGODB_CI_BASE_PORT` changes the twelve-port range
(default base 28100). The controller image is `THIRDPARTY_MONGODB_IMAGE` from the image
catalog (default `mongo:8.0.20`), so the fixture follows the same registry mapping as the
compose service. Split SQL uses mongos, and read-parameter SQL checks both sources and both
planning modes. Enabled suites fail on missing fixture configuration instead of skipping.
Stopping the MongoDB component removes its recorded advanced services too; startup failure
cleanup also removes them. Local/shared runs leave these two switches disabled until opted in.

The separate `enableMongoDBTest` switch still opts into the five Trino MongoDB suites.

The suite covers auto/explicit/document schemas, exact ObjectId and int64 values,
Decimal128 scales, UTC dates, binary subtypes, nested arrays/structs, canonical
Extended JSON, missing/null/mismatch handling, SQL filters and LIKE/REGEXP,
aggregations, joins, windows, multi-batch reads, repeated early termination,
views, time-series measurements and view-only authorization. Legal tuple/pattern/
dependency validators verify complete document fallback. A 900,000-container BSON
fixture exercises scalar projection through whole-document validation; the separate
`doris_mongodb_pagination` database has 140 empty collections to cross the metadata
cursor's 128-name batch boundary. Binary displays and
analysis use `FROM_BINARY`; direct VARBINARY operations keep Doris's existing
analysis restrictions.

`test_mongodb_native_acceptance` also checks authentication failure and recovery
after credential correction, rejection of unsupported read-concern/range policies,
local SQL case/NULL semantics over a non-simple-collation view, and materialization
into an internal table with a two-way result difference. Batch-boundary queries
explicitly set `batch_size=1024`: the default batch size can hold the entire
2,081-row fixture without issuing a `getMore`.

### Native cursor fault checks

`verify_native_lifecycle.py` exercises real FE-to-BE scans with MongoDB command
failpoints. Run it separately against an otherwise idle, disposable copy of this
fixture started with `mongod --setParameter enableTestCommands=1`. It reserves the
`mongodb_native_lifecycle` catalog, uses the initialized `doris_mongodb_native`
data, and requires a MongoDB account allowed to configure failpoints and read
server status. The supplied URI and Doris credentials come from the environment.

Install `pymongo` and `pymysql` in a test virtual environment, then run:

```bash
export MONGODB_URI='mongodb://<fixture-user>:<fixture-password>@<fixture-host>:<port>/?authSource=admin'
export DORIS_FE_HOST='<fe-host>'
export DORIS_FE_PORT='<mysql-port>'
export DORIS_FE_USER='<test-user>'
export DORIS_FE_PASSWORD='<test-password>'
python3 docker/thirdparties/docker-compose/mongodb/verify_native_lifecycle.py --allow-failpoints
```

The checks cover EOF, repeated LIMIT, decoding errors, an injected `getMore`
command error, socket/query timeouts, cancellation after a blocked `getMore` has
actually started, and concurrent reads. Every scenario checks source-side cursor
closure and a subsequent successful read. Failpoints target this test's application
name and are disabled in `finally` blocks. The catalog remains available for
inspection. This is a focused lifecycle check; the release soak and topology/TLS
matrices remain separate qualification work.

`03-m1-fixtures.js` creates the independent `doris_mongodb_m1` database for
`test_mongodb_m1`. The suite compares full sorted results with predicate/LIKE/projection
switches disabled and enabled, and covers dirty scalar/array values, exact int64 and
Decimal128 literals, UTC date ranges, nested rollback, subtype mismatches, source
collation, strict errors, residuals, views, time-series scans and statement overrides.
Its completed Profile check also verifies the selective candidate reduces `MongoRowsRead`
from ten source documents to one.

## Authenticated common-snapshot matrix

`snapshot_fixture.py` creates an independent Linux host-network fixture with a
three-member replica set, two three-member shards, a configuration replica set,
and two mongos routers. It pins `mongo:7.0.28` or `mongo:8.0.20`, enables test commands,
and uses keyfile authentication. Data is disposable tmpfs; credentials and the
recorded container names stay in the caller's private state directory. This is a
functional snapshot/routing fixture; having secondaries does not qualify shard failover.
Use an otherwise idle host and reachable advertised address. The fixture reserves
twelve ports after `--base-port`; every process advertises the supplied host.

Install `pymongo` and `pymysql` in a test virtual environment. Supply synthetic
administrator credentials through the environment, then create and validate a fixture:

```bash
export MONGODB_SNAPSHOT_ADMIN_USER='<fixture-administrator>'
export MONGODB_SNAPSHOT_ADMIN_PASSWORD='<fixture-password>'
python3 docker/thirdparties/docker-compose/mongodb/snapshot_fixture.py \
  --state-dir '<private-state-directory>' --image mongo:8.0.20 \
  --base-port 28010 --advertised-host '<reachable-fixture-host>'
export DORIS_FE_HOST='<fe-host>'
export DORIS_FE_PORT='<mysql-port>'
export DORIS_FE_HTTP_ADDRESS='<fe-host>:<http-port>'
export DORIS_FE_USER='<doris-test-user>'
export DORIS_FE_PASSWORD='<doris-test-password>'
python3 docker/thirdparties/docker-compose/mongodb/verify_native_snapshot.py \
  --fixture-state '<private-state-directory>/state.json' --allow-failpoints --iterations 20
```

The verifier recreates only `doris_mongodb_snapshot` in this disposable fixture. It
creates read-only query users with data/metadata access plus the narrow snapshot
identity privilege (`replSetGetConfig`, or `find` on `config.version`). Administrators
are used only for fixture control and source-oracle checks. Two 2,081-row collections
cross source/Doris batch boundaries; an atomic transaction changes both bank balances
while SQL reads. Each native scan's Profile must report the same T, and the complete
aggregate tuples must match independent source reads at that exact T. Cross-router
catalogs exercise one cluster identity. Precision cases retain a 34-significant-digit
Decimal128, pre-epoch milliseconds, DATETIME(3/6), and four session time zones.

Command failpoints cover getMore failure, SnapshotTooOld propagation, observed
getMore cancellation/deadline, concurrent transaction visibility, replica-set
configuration changes, DROP/CREATE replacement, and cleanup/recovery. Concurrent scans
with a one-client bound use independent pools: one query completes while the other's
getMore holds a client. Time-series cases cover logical duplicate timestamps,
concurrent inserts and observed public-options changes; concurrent drop/rename is
explicitly outside the qualified time-series source contract. Failpoints are always
disabled in `finally` blocks. The test does not enable range scans or claim a release
soak. Repeat using `--image mongo:7.0.28` and a separate state directory/port range.

For the checked-in SQL regression, seed a fresh fixture with the same verifier's
`--prepare-only` option, then set these private regression settings. Read the query
URI from `reader_uris[0]` in its mode-0600 state file; do not commit that URI.

```groovy
enableMongoSnapshotTest = true
mongodb_snapshot_uri = '<authenticated-replica-set-query-uri>'
```

```bash
bash run-regression-test.sh --run -d external_table_p0/mongodb -s test_mongodb_snapshot
python3 docker/thirdparties/docker-compose/mongodb/snapshot_fixture.py \
  --state-dir '<private-state-directory>' --remove
```

`--remove` removes only containers recorded by that fixture. Preserve its state
privately until cleanup, since it contains credentials. Stop/removal discards data;
no fixture data volumes are created. The standard standalone suites continue to use
the separate original fixture and remain required alongside this snapshot matrix.

Run the complete fault matrix with one BE so the independent queries exercise
separate pools on the same BE. To additionally qualify a cluster with at least two BEs, rerun
the verifier with `--oracle-only --require-cross-backend --iterations 20`. This mode
requires a query in each deployment's concurrent oracle to execute actual MongoDB
scanners on at least two distinct BEs, as recorded next to the scanner timestamps
in completed Profiles. Aggregate-only fragments do not count as native scans.
The oracle enables the existing all-candidate external-scan spreading policy through
statement hints, since default single-split placement may choose one BE for both
collections. Every scan still has to share T and match the source result at T. It deliberately
omits the single-BE pool-isolation fault case in this multi-BE run.

## Frozen range-plan qualification

`verify_native_splits.py` uses the same disposable authenticated 7.0.28/8.0.20
replica-set and sharded fixtures. It only creates synthetic data in the reserved
`doris_mongodb_splits` database. It never takes an arbitrary production MongoDB URI.
The state file contains credentials and must remain private.

```bash
python3 verify_native_splits.py --fixture-state ./snapshot-state/state.json \
    --prepare-only --allow-failpoints
# Set DORIS_FE_HOST, DORIS_FE_PORT, DORIS_FE_USER, DORIS_FE_PASSWORD and
# DORIS_FE_HTTP_ADDRESS for the isolated Doris test cluster, then run:
python3 verify_native_splits.py --fixture-state ./snapshot-state/state.json \
    --iterations 20 --allow-failpoints
```

The script creates read-only query identities and exercises replica-set and mongos
catalogs. It checks source partition predicates at the exact T from completed
Profiles, full result multisets across single/range paths, missing/null/array/other
BSON families, ObjectIds, int64 boundaries, duplicate/skewed keys, DATETIME(0..6),
Decimal precisions/scales and four time zones. Transactional split-key updates are
compared against an independent single-cursor source read at exactly the same T.
A one-client pool case keeps a source getMore blocked while a separate 2-second
query completes from its first batch using its own scan pool. A multi-batch self
join also verifies independent build/probe admission with a one-client bound.

After `--prepare-only`, enable the retained SQL suite with `enableMongoSplitTest=true`
and set `mongodb_split_uri` from the corresponding `split_reader_uris` entry in the
private fixture state. Run `test_mongodb_splits` with the regression runner, including
`-d external_table_p0/mongodb` with `-s test_mongodb_splits`. The ordinary basic-read
and snapshot suites remain required independently. The split suite covers compound
wildcard indexes before an ordinary compound index, plus wildcard-only collections:
it verifies ordinary-index selection, `auto` fallback and explicit `range` rejection
in both synchronous and streaming reads. Remove only fixture-owned
containers with `snapshot_fixture.py --state-dir ./snapshot-state --remove`.

For a second Doris BE, rerun with `--oracle-only --require-cross-backend` so the
exact-T transaction oracle also verifies that native partitions actually ran on
multiple BEs. Keep fault tests on the isolated one-BE fixture. Independent fixture
runs may use distinct `--catalog-prefix` values to avoid dropping each other's SQL
catalogs. Each invocation reseeds its fixture and replaces its read-only identity;
do not run a retained regression suite against that same fixture concurrently.

The range verifier also covers normal 60,000-character predicate staging in both
synchronous and streaming plans, cancellation during the exhausted-reply FE random sample,
257 empty fallbacks against one pinned source, and a one-worker workload group
with a one-client pool. The worker fixture has enough rows to keep a cursor live
across output blocks; a tiny collection can reach EOF before exercising contention.
Range tests use the shared `file_split_size`/`max_file_split_num` settings. Only
`mongodb_split_strategy` and `mongodb_split_field` are MongoDB-specific session knobs.


## Native read-parameter qualification

`verify_native_read_parameters.py` complements the snapshot/split fault oracles
with source-observed routing. Use the replicated fixture above, seed it using
`verify_native_splits.py --prepare-only --allow-failpoints`, and run with exactly
one live Doris BE so competing queries verify independent scan-local client pools:

```bash
python3 docker/thirdparties/docker-compose/mongodb/verify_native_read_parameters.py \
    --fixture-state '<private-state-directory>/state.json' --allow-failpoints \
    --report '<private-report-file>'
```

The administrator enables per-member profiling and restores its previous level
in `finally`; SQL uses synthetic read-only identities. Every successful native
read must appear on an actual primary/secondary with the expected readConcern.
For snapshot reads every observed native find must use the same T. Run separately
for MongoDB 7.0.28 and 8.0.20. The fixture state and reports are private artifacts.

| Settings | Retained coverage |
| --- | --- |
| `mongodb.uri`, `mongodb.read_preference`, `mongodb.read_concern`; session overrides | Replica set and mongos, five preferences, four concerns, three split strategies, synchronous/streaming plans; 90 successful combinations per topology. Catalog inheritance, URI precedence, tags/max staleness, conflicting primary override, missing tags, replica discovery/direct primary, multiple/alternate routers and both SCRAM mechanisms. |
| `mongodb.username`, `mongodb.password`, `mongodb.auth_database` | URI/separate credentials, authentication database differing from data access, invalid password, ALTER recovery. |
| `mongodb.databases`, `mongodb.schema.mode`, `mongodb.schema` | Trimmed allowlists, all four schema modes, explicit mapping aliases, missing validator/manifest rejection. |
| `mongodb.type_mismatch`, `mongodb.datetime_timezone` | Null/error field conversion, explicit UTC, invalid non-UTC setting; the split oracle independently covers DATETIME(0..6), nine Decimal precision/scale pairs and four session time zones. |
| Three Catalog timeout properties | FE settings/bounds UT; URI transport options lose to explicit properties, actual socket-delay success/timeout, missing-member selection timeout and recovery. |
| `mongodb.pool_max_clients` | Legal/illegal bounds and independent one-client pools for concurrent scans. A competitor completes from its first source batch while another query is blocked in getMore; same-scan exhaustion/deadline handling is covered by native-stream UT and the single-worker range oracle. |
| Three MongoDB pushdown switches | Disabled/enabled combinations, full residual equality and source policy checks; existing predicate/precision suites retain LIKE and typed candidate coverage. |
| `mongodb_split_strategy`, `mongodb_split_field`; shared file sizes/counts | Policy matrix, invalid values, incompatible range/concern rejection, one/large/unlimited user caps, shared size heuristic, explicit fields and qualified scalar families in the split suite. |
| `batch_size`, generic scanner/pipeline controls | 1/16/1024/65535 batches, invalid bounds, scanner/pipeline hints; split oracle covers single-worker contention and actual cross-BE partition placement separately. |

For the normal SQL runner, set `enableMongoReadParameterTest=true` and the private
`mongodb_replica_uri` / `mongodb_mongos_uri` from `split_reader_uris`, then run
`test_mongodb_read_parameters`. It checks complete result equality for both
topologies, policies, strategies and planning modes, hint isolation, pushdown
switches, batch/pool limits and invalid settings. The Python verifier adds the
source-side proof that a secondary policy really reads a secondary rather than
merely succeeding against a standalone server. Neither matrix claims arbitrary
TLS/SRV combinations, source failover, or release-soak qualification.

For cursor-lifetime checks, the Python read-parameter verifier temporarily disables
hedging on both fixture routers and restores their previous setting, including on
failure. MongoDB 7 hedged reads can leave a losing shard cursor after a fully consumed
PyMongo read, with no remaining mongos cursor. This source-only behavior is outside
the native cursor-ownership assertion; the verifier keeps its strict zero-cursor
check and still exercises all five read preferences. Hedged source cursor cleanup
is not qualified by this matrix. Preferred policies permit a cold driver's fallback;
strict `primary`/`secondary` policies are checked by actual node role, and preferred
and `nearest` policies also retain their source wire-mode assertions.

Range qualification also checks mixed BSON `_id` values (including precise Decimal128,
int64 endpoints, NaN/infinities, dates, binary, objects and MinKey/MaxKey). Source
profiles require exactly one data-document pass for `_id` ranges, no independent
complement, the same T for sampling and all readers, and no sampling getMore. Custom
multikey/missing fields retain their disjoint typed complement.
