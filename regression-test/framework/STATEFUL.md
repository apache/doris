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

# Stateful regression tests for external connectors

The runner owns the order of operations. A connector supplies two independent
implementations. Its model is in memory and has no external dependencies. Its
target performs real operations and checks external observations against the
model. [HistoryRunnerTest](src/test/groovy/org/apache/doris/regression/stateful/HistoryRunnerTest.groovy)
has a minimal counter and stack example. See the [Paimon histories](../suites/external_table_p0/paimon/stateful/README.md)
for a SQL example.

## Run a history

Select the suite in `run-regression-test.sh --run -s <suite>`. Each suite reads
`stateful/smoke.json` next to its script by default. Set the file property below
in the regression configuration to select another JSON file.

| Suite | File property | Prerequisites | Writer |
| --- | --- | --- | --- |
| [test_hive_stateful](../suites/external_table_p0/hive/stateful/smoke.json) | `hiveHistoryFile` | `enableHiveTest=true`, Hive 2 HMS and HDFS | Doris |
| [test_iceberg_stateful](../suites/external_table_p0/iceberg/stateful/smoke.json) | `icebergHistoryFile` | Same Hive fixture, Iceberg v1/v2/v3 via HMS | Doris |
| [test_lance_stateful](../suites/external_table_p0/lance/stateful/smoke.json) | `lanceHistoryFile` | `enableIcebergTest=true`, the shared MinIO fixture and `lanceHistoryPython` | PyLance |
| [test_paimon_stateful](../suites/external_table_p0/paimon/stateful/README.md) | `paimonHistoryFile` | `enablePaimonTest=true`, Spark and MinIO | Spark, Doris JNI or Rust |

Lance uses Doris for DDL and queries. Set `lanceHistoryPython` to the Python
executable in a test environment containing `pylance` and `pyarrow` (tested with
15.0.0 and 27.0.0). Without it the Lance suite logs the prerequisite and returns.
The helper takes JSON on stdin and uses only the generated test dataset name.
Each table belongs to one attempt. A history runs one operation at a time.

### Configure the fixture

Start with the default smoke histories. Each suite also has a `stateful/workload.json`
with a short load phase followed by a phase mixing writes, reads and maintenance.
The weights are relative. Only enabled operations legal at the current step participate.
Keep an always-legal choice such as `insert` so a phase can continue after a delete.

| Connector | Table fields | More examples |
| --- | --- | --- |
| Iceberg | `format` parquet/orc, `version` 1/2/3 (default 2), `partition` identity/none/bucket/truncate, `sort`, `distribution`, `mode`, `spark` | [Fixed](../suites/external_table_p0/iceberg/stateful/extended.json) · [Mixed](../suites/external_table_p0/iceberg/stateful/workload.json) |
| Hive | `format` parquet/orc, `partition` identity/none, `hiveDdl` | [Fixed](../suites/external_table_p0/hive/stateful/extended.json) · [Mixed](../suites/external_table_p0/hive/stateful/workload.json) |
| Lance | `"format":"lance"` | [Fixed](../suites/external_table_p0/lance/stateful/extended.json) · [Mixed](../suites/external_table_p0/lance/stateful/workload.json) |
| Paimon | See the [Paimon operation reference](../suites/external_table_p0/paimon/stateful/README.md) | [Fixed](../suites/external_table_p0/paimon/stateful/operations.json) · [Mixed](../suites/external_table_p0/paimon/stateful/workload.json) |

### Hive, Iceberg and Lance operations

Rows begin as `[id,v,n,pt]` with signed INT values. Only v and n may be null.
Hive and Iceberg default to identity partitions on pt. Lance treats pt as a
regular column. One action may affect many rows with the same id and pt.

| Operation | Parameters and effect | Supported by |
| --- | --- | --- |
| `insert`, `overwrite` | Append `rows` or replace the table. Partitioned Hive overwrite replaces only partitions present in the batch | All three |
| `insertPartition`, `overwritePartition` | Append or replace one static partition. Supply `rows` with a single pt | Hive and Iceberg identity |
| `copyPartition` | `INSERT INTO ... SELECT` duplicates every row with the given `pt`. At most 10,000 rows before the copy | Hive and Iceberg |
| `read`, `refresh` | Check an unchanged version with the chosen `query`. Each step already refreshes before reading | All three |
| `update`, `delete`, `deleteAll` | Match rows as below. `deleteAll` clears the table without a predicate | Iceberg v2/v3 merge-on-read and Lance |
| `merge` | Supply `rows` unique on (id,pt). Replace matching rows, preserving multiplicity, and insert missing keys | Iceberg v2/v3 merge-on-read and Lance |
| `add`, `rename`, `drop`, `widen` | Add a nullable INT x as the fifth cell, rename x to y, drop the fifth column or widen v to BIGINT. Drop a tag or branch or consume a checkpoint before changing the schema | Iceberg and Lance |
| `compact` | Request a data file rewrite (minimum two input files) or PyLance fragment compaction. Set `"requireRewrite":true` on a fixed explicit-row action to require a physical rewrite | Iceberg and Lance |
| `checkpoint`, `restore` | Save a version then restore it after writing. Consume the checkpoint. A replay captures its own version ID | Lance |
| `createIndex`, `dropIndex` | Build, replace or drop a BTREE on id. Check it with PyLance and Doris `SHOW INDEX`. Restoring a checkpoint also checks its index metadata | Lance |

Ordinary compaction checks the rows even when the engine skips the rewrite.
For a required rewrite, put at least two small files in one partition or write
two Lance fragments. Iceberg must add and remove data files in a new snapshot.
Lance must report both removed and added fragments. Before that compaction the
suite reads the same rows with one and three fragments per split.

On Hive, `"hiveDdl":true` also requires the Hive 2 SQL endpoint. It enables
`hiveInsert` (one static pt on a partitioned table), `dropPartition` (existing pt),
`truncate` and `add` via Hive SQL. The JSON order remains id,v,n,pt,x even when
the Hive metastore puts partition columns last.

For update/delete, choose `predicate` from `key` (id and pt, default), `id`,
`partition` (pt), `value` (value including null), `range` (inclusive low/high
on id), or `all`. An update takes `set` and optional `column` v or n. For example,
`{"op":"update","predicate":"range","low":1,"high":9,"column":"n","set":null}`.
By default a mutation must match at least one row. To test an empty match, use
a fixed action such as `{"op":"delete","predicate":"id","id":99,"expectNoMatch":true}`.
The model rejects this action if id 99 exists. The runner still executes the
statement and checks all rows. An empty match cannot require a deletion vector.

Random overrides accept `"predicates":{"key":3,"range":2,"all":1}` and
`"columns":["v","n"]` on updates. Set `requireVector:true` on a fixed Iceberg v3
merge-on-read update or delete to require a new PUFFIN deletion vector. A whole-file
delete may produce none.

### Iceberg versions, sorting and maintenance

The default suite covers v1, v2 and v3 with both Parquet and ORC. Configure the
initial order with `sort`, an array of distinct base columns. Each entry needs
`column`, `direction` (asc/desc), and `nulls` (first/last). An empty array means
unordered. The fixture checks sort IDs in new entries and reads sorted files
by physical position to check adjacent keys. Row-level MERGE writes unsorted
replacement files. A metadata-only upgrade keeps the pre-v3 snapshot. The
first v3 snapshot assigns row IDs, checked for uniqueness and missing lineage.

```json
{
  "table":{"format":"parquet","version":1,"distribution":"range",
           "sort":[{"column":"v","direction":"desc","nulls":"first"},
                   {"column":"id","direction":"asc","nulls":"last"}]},
  "seed":71,
  "actions":[
    {"op":"insert","rows":[[1,null,3,0],[2,7,1,0],[3,7,8,0]]},
    {"op":"upgrade","version":2},
    {"op":"createTag"},
    {"op":"merge","rows":[[2,9,1,0],[4,2,5,1]]},
    {"op":"readTag"},
    {"op":"rollback"},
    {"op":"dropTag"},
    {"op":"upgrade","version":3},
    {"op":"insert","rows":[[5,1,0,0]],"query":"window"}
  ]
}
```

| Operation | Action fields and prerequisites |
| --- | --- |
| `upgrade` | Higher `version` through 3. V1 excludes row-level DML |
| `setFormat`, `setDistribution` | Change `format` or `distribution` (none/hash/range, default hash). Older files keep their format |
| `setMode`, `rejectUpdate` | For v2/v3 switch `mode` between merge-on-read (default) and copy-on-write. In copy-on-write require the specific Doris UPDATE error, unchanged snapshot and rows |
| `createBranch`, `copyToBranch`, `dropBranch` | Fork main at its current snapshot, append all main rows with the supplied `pt` to the branch, or remove the branch. The suite checks both heads and their separate row sets after each step while the branch exists |
| `createTag`, `readTag`, `rollback`, `dropTag` | Hold one snapshot, compare against frozen rows, restore its data after a write or release the tag |
| `rewriteManifests` | Run Iceberg manifest maintenance and check rows and history |
| `setSort` | Spark changes `sort` and sets range distribution. Use `[]` to clear the order and set distribution to none. Random override `sorts` selects among complete arrays |
| `setPartition` | Spark adds a field to an unpartitioned v2/v3 table or drops it with `"partition":"none"`. Use identity (pt), bucket (4 buckets on id) or truncate (width 8 on id) |
| `sparkInsert`, `sparkUpdate`, `sparkDelete` | Use the same fields as the Doris actions. Spark also exercises copy-on-write on v2/v3 |

The last three rows require `"spark":true` and the Iceberg Spark ThriftServer
with Iceberg SQL extensions and network access to the same Hive metastore
and HDFS. They use a Spark session catalog named `history_hms`.

Writes use the [same batch options as Paimon](../suites/external_table_p0/paimon/stateful/README.md),
including `existingPartitionRatio`. The operation selects the writer.
Random mutations sample a live row to build the predicate. Updates choose between
null and a random INT. Set `query` on an action or `queries` (a nonempty list)
on a phase or operation. Choices are `filter` (fixed default), `aggregate`,
`project`, `range`, `distinct`, `point`, `topN`, `window` (partition counts), `nullSafe` (v <=> n),
`having` (partitions with multiple rows), `semiJoin` (IDs with any null value) and
`unionAll` (recombine rows split on n nullability).

After each step the suite refreshes the table, checks column order and the type
of `v`, compares the full sorted result and a second query to the logical
model with lazy materialization disabled and enabled. The switch tests both
settings even when the plan cannot use lazy materialization. Iceberg and Lance
also check all four base columns at the previous snapshot or version when one
exists. Hive has no equivalent snapshot check here. Paimon uses its own reader
matrix and physical file checks.

## Large batches and typed columns

Set the suite's history file to its optional volume plan. The default smoke suite
stays small. Each volume file contains a million-row write, a wide table,
a mutation history and a seeded workload. Run one object alone to isolate it.

| Suite | File | Writers |
| --- | --- | --- |
| Iceberg | [volume.json](../suites/external_table_p0/iceberg/stateful/volume.json) | `doris` |
| Hive | [volume.json](../suites/external_table_p0/hive/stateful/volume.json) | `doris` |
| Paimon | [volume.json](../suites/external_table_p0/paimon/stateful/volume.json) | `rust`, `jni`, `spark` |
| Lance | [volume.json](../suites/external_table_p0/lance/stateful/volume.json) | `pylance` |

Setting `table.types` selects generated batches. Omit it to keep explicit
`rows`, custom predicates, history operations and the other options above.
Use distinct names from the following table. Each creates a column prefixed
with `c_`. The initial schema also contains id, v (batch ID), n (offset),
row_token (a string unique to the batch and ID), and pt.

| JSON types | Values exercised |
| --- | --- |
| `boolean`, `tinyint`, `smallint`, `int`, `bigint` | Both truth values, signed limits, zero, values outside INT. Omit tinyint and smallint on Iceberg |
| `float`, `double`, `decimal` | Exactly representable fractions and DECIMAL(30,6) limits |
| `date`, `timestamp` | Pre-epoch dates, leap days and six fractional digits |
| `string`, `binary` | Empty, long and Unicode strings, spaces, zero bytes, non-UTF-8 bytes |
| `array`, `map`, `struct` | ARRAY of INT, MAP from STRING to INT, STRUCT of code INT and label STRING |
| `matrix`, `maps`, `records` | ARRAY containing the array, map or struct above |
| `arraysByKey`, `mapsByKey`, `recordsByKey` | MAP from STRING to the array, map or struct above |
| `payload`, `nested`, `deep` | STRUCT of array and map, STRUCT with a struct child, MAP from STRING to ARRAY of structs |
| `prices`, `dates`, `times`, `mixed` | Arrays of decimals, dates or timestamps, and a struct of boolean, decimal and date |

For example, this Iceberg history appends after adding a column, updates
the old batch, then samples six more operations.

```json
{
  "table":{"format":"parquet","version":3,"partitions":7,
           "types":["string","decimal","dates","payload","deep"]},
  "seed":101,
  "actions":[
    {"op":"insert","batch":0,"count":1000000,"offset":0,"writer":"doris"},
    {"op":"add"},
    {"op":"insert","batch":1,"count":8193,"offset":3,"writer":"doris"},
    {"op":"update","batch":0}
  ],
  "random":{"steps":6,"weights":{"insert":5,"overwrite":1,"delete":1,"compact":1},
            "options":{"counts":[4095,4096,4097,65537],"writers":["doris"]}}
}
```

- `partitions` is 1–32 (default 1). ID starts at zero in each batch. Its
  remainder modulo partitions determines pt. Lance uses pt as an ordinary
  column. Iceberg also accepts version, sort and distribution. Paimon
  requires model append or deduplicate and uses (pt,v,id) for deduplication.
- Start with `insert` or `overwrite`. Specify a writer, `count` (1–10,000,000),
  `batch` (0–1,000,000) and `offset` (0–7). Live batches have distinct IDs.
  Overwrite replaces all batches. For Hive it must cover every partition.
  Paimon records the requested writer. Enabling Rust allows JNI fallback
  for unsupported combinations such as complex columns in ORC or Avro.
- All suites accept `read` and `refresh`. Except on Hive, `add` appends a
  nullable BIGINT extra column, populated with the batch ID on subsequent
  writes. `drop` removes it. `update` sets n to NULL for a given live batch
  once and `delete` removes that batch. Both require Iceberg v2+ or Paimon
  or Lance. Iceberg and Lance can request `compact` with two live batches.
- Random writes sample `counts` (default 4095, 4096, 4097, 65537) and
  `writers` (default all listed for that suite), choose an offset and assign
  an unused batch ID. The replay stores these choices. Generated inputs
  use SQL number ranges or Arrow batches of up to 8,192 rows.
- After each action the suite verifies the distinct ID count per batch
  and groups every row by batch, ID remainder modulo eight times the
  partition count, pt, n and projected values. It checks group counts,
  minimum and maximum IDs, and every row token. The eight repeating
  patterns rotate by offset. Checks include parent nullability, collection
  sizes, key presence, element order and leaf values. This bounds JDBC
  results by the number of batches and partitions.
- Paimon compares results across four scanner settings. With FE debug points
  enabled, it also requests Rust for eligible native splits in this catalog.
  The other suites read with lazy materialization
  off and on. These checks cover the current table state. Use the
  explicit-row histories for snapshot comparisons and tags.

## Recover a failure

Look up `HISTORY_ARTIFACTS` in the log. Each suite creates a unique directory
under `historyFailureDir` (default `history` under the regression log directory).
Successful suites remove their directories. A failure leaves the following files.

- `source.json` preserves the supplied input, including all seeds and random phases.
  Use it for configuration or setup errors before execution.
- `plan.json` holds the current expanded history before the table opens.
- `trace.jsonl` records the original and retry attempts in order, including
  generated statements, actions and snapshot choices. Catalog credentials are
  excluded from statement tracing. Treat logs and driver errors as private.
- `failure.txt` contains the exception and stack. For row mismatches look for
  expected and actual rows in the trace or assertion message.
- `replay.json` is the original failing prefix with resolved actions. Open and
  close failures retain the full plan. `reduced.json` is separate and optional.
- `retry-N.json` and `retry-N.txt` retain the candidate and exception for each
  failed reduction attempt, including failures with a different cause.

Point the same suite's file property at `replay.json` and set its retry budget
(`hiveReduceAttempts`, `icebergReduceAttempts`, `lanceReduceAttempts` or
`paimonReduceAttempts`) to 0 for a single attempt. The default is 4. The replay
uses new tables and physical IDs. It reproduces the inputs, while timing,
file layout and external failures can differ. If the process was killed, use
`HISTORY_JOURNAL` to locate the last plan and trace. A crash may prevent writing
the final exception and replay file.

## Add a connector

1. Implement `HistoryModel`. Validate connector-specific `table` options in the
   constructor. Return a stable operation list from `operations()`. Use `accepts(op, options)`
   for state-dependent eligibility. Check phase defaults and per-operation overrides
   in `validateOptions`. Use `generate` to materialize every random choice
   as JSON using the supplied RNG. Reject unknown keys, unsafe identifiers and
   invalid transitions with `IllegalArgumentException` in `apply`. Never modify
   the input action, read the target or run SQL in the model.
2. Implement `HistoryTarget<M>` or provide Groovy closures for its methods.
   Open a fresh, isolated fixture for each attempt. In `execute`, issue the action
   once, retaining physical metadata or copies of pre-change values as needed.
   If a selector depends on physical metadata, store the equivalent concrete
   action in `step.resolved[step.index]` before executing it. The runner uses
   this action for failure replay and reduction. It must have the same logical
   effect and be valid input to the model.
   The runner advances the model only after success. In `verify`, read the
   target and compare with the updated model. Set `step.stage` before distinct
   assertions and record completed paths with `step.cover(label)`. Throw on
   mismatch. Implement `close` for success and failure. The factory owns
   cleanup if opening fails.
3. Register the two factories in a connector suite. Keep session setup, external
   dependencies and teardown there. No connector registry or changes to the
   runner are needed.

```groovy
def runner = new HistoryRunner({ options -> new MyModel(options) },
                               { options -> new MyTarget(options) },
                               { message -> logger.info(message.toString()) })
def plans = runner.load(file)
runner.run(plans, 4)
```

## Configuration and replay

The input is an object or a nonempty array. Every object contains a connector
`table` map, integer `seed`, nonempty `actions` list and optionally `random`.
The runner reads only `op` from an action. Other fields belong to the connector.
`random` is one phase or an ordered list of phases sharing the model and random
source. Each phase has positive `steps`, operation `weights` and optional connector
`options`. A weight is an integer (0 to 10000) or an object with a `weight` and
operation-specific overrides. The runner validates defaults and overrides even
if the operation is never drawn, then passes their shallow merge to `accepts` and `generate`.
Total length is limited to 500 per history.
The runner expands and validates the entire file before opening a target.

The log contains steps, coverage of successful transitions and connector labels,
and the expanded prefix for a failing step. Save the JSON after `HISTORY_REPLAY`
as the next input. Reduction removes contiguous chunks before the final step and
skips invalid candidates. It requires the same final check, exception type and
throw site, plus matching messages for non-assertion errors. The retry budget is
0–50. `HISTORY_REDUCED` is a candidate for investigation, with no guarantee of
minimality. The original exception is rethrown even if a shorter history passes.
