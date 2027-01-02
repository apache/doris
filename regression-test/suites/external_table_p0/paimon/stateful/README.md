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

# Run a Paimon history

Use the external Paimon regression fixture (Spark, MinIO and Doris) with `enablePaimonTest = true`.
Run the checked-in [smoke histories](smoke.json) from the repository root.

```sh
bash run-regression-test.sh --run -d external_table_p0/paimon -s test_paimon_stateful
```

To reproduce a specific state, put one object or an array of objects in a JSON file.
Set `paimonHistoryFile` to its absolute path in your regression configuration and run
the same command with `--conf <config-file>` before `--run`. Each history starts with a
fresh partitioned table. The suite creates a unique catalog and database for each
run and removes its fixtures during cleanup.

Use [volume.json](volume.json) for generated batches up to 10 million rows
and scalar, binary, array, map, struct and nested columns. See the
[typed operations](../../../../framework/STATEFUL.md#large-batches-and-typed-columns)
for the separate input schema and verification rules.

For example, keep the same key in two partitions and update only partition 1.
Remove the `random` block to stop at that exact state. Keep it to explore ten more
actions from that state. No SQL, Groovy or expected result files are needed.

```json
{
  "table": {"model": "deduplicate", "format": "parquet"}, "seed": 71,
  "actions": [
    {"op": "insert", "writer": "spark", "rows": [[1,10,2,0],[1,20,4,1]]},
    {"op": "widen"},
    {"op": "insert", "writer": "rust", "rows": [[1,4294967297,null,1]], "query": "aggregate"}
  ],
  "random": {
    "steps": 10,
    "weights": {"insert": 6, "compact": 2, "overwrite": 1, "add": 1, "drop": 1},
    "options": {
      "writers": ["spark", "jni", "rust"],
      "queries": ["filter", "project", "aggregate"]
    }
  }
}
```

## Specify the state

* Choose `append` (duplicates preserved), `deduplicate` (last row), `partial-update`
  (last non-null field), `aggregation` (sum of v and max of n) or `first-row`.
  Primary keys are (pt, id). Formats are `parquet`, `orc`, `avro` and `row`.
* Use `bucket` 1–1024 for fixed buckets (default 2 on primary-key tables).
  Deduplicate accepts -1 for dynamic buckets. Bucket-unaware append tables
  can set `tracking` to true for row tracking. On deduplicate, `sequence:true`
  uses non-null n as the sequence field. A lower sequence cannot replace
  a higher one. Sequence histories exclude update, delete and merge.
  Begin with `insert`, `insertPartition` or `overwrite` (replace the whole table). Supply a writer
  and 1–10000 rows of integers in order `[id, v, n, pt]`. Only v and n can be null.
  Use separate operations for different versions of a primary key.
* Append and deduplicate support `widen` (v to BIGINT), `rename` (v to amount),
  `add` (append a nullable INT named extra to every input row) and `drop` (remove extra).
  Column positions in JSON stay fixed across renames. Use `compact` on nonempty
  tables except first-row to request full Spark compaction.
* For Parquet or ORC append, set `"dv": true` inside `table` to enable deletion vectors.
  Use `{"op":"delete","id":1,"pt":0}` to remove all matching rows via Spark.
  Add `"requireVector":true` to require a nonempty deletion vector index afterwards.
  A whole-file delete may leave no vector.
* Supply an integer seed even for a fixed history. Random operations are sampled
  among legal, positively weighted choices. Writers and queries default to the
  available choices. Each random delete targets live rows. Invalid histories, empty
  choices and histories longer than 500 steps fail before creating the catalog.

## Combine workloads

`random` accepts one phase or a list. Each phase continues from the previous
state with its own step count, operation weights and defaults. For example,
replace the `random` value above with this array to load new partitions, run
frequent small updates interleaved with compaction, then replace the table.

```json
[
  {
    "steps": 1,
    "weights": {"insert": 1},
    "options": {
      "batchSize": {"min": 1000, "max": 10000},
      "writers": {"spark": 30, "jni": 20, "rust": 50},
      "partitionCount": 10, "existingKeyRatio": 0, "existingPartitionRatio": 0
    }
  },
  {
    "steps": 100,
    "options": {"partitionCount": 10, "queries": {"filter": 3, "aggregate": 2, "project": 1}},
    "weights": {
      "insert": {
        "weight": 6, "writers": {"spark": 30, "jni": 20, "rust": 50},
        "batchSize": {"min": 1, "max": 20},
        "existingKeyRatio": 0.7, "existingPartitionRatio": 1,
        "nullRatio": 0.2, "boundaryValueRatio": 0.1
      },
      "compact": {"weight": 2, "queries": ["aggregate"]}
    }
  },
  {
    "steps": 1,
    "weights": {"overwrite": {"weight": 1, "writers": ["rust"], "batchSize": {"min": 4, "max": 8}}}
  }
]
```

An operation can have a numeric weight or an object with `weight` and overrides.
Overrides replace individual phase options, including the entire writer or query
distribution. Lists sample uniformly. Weight maps use relative integer weights
from 0 to 10000. At least one eligible choice must have positive weight.
All operations can override `queries`. `insert`, `insertPartition`, `overwrite` and `overwritePartition` accept writer and batch options.
`merge` and `insertBranch` accept batch options. One statement uses one writer, chosen independently for each step.

| Write option | Default | Meaning |
| --- | --- | --- |
| `writers` | Spark, JNI and Rust equally | Requested writer, subject to Java fallback |
| `batchSize` | 1 row | Uniform integer from min through max, both in 1–10000 |
| `partitionCount` | 2 | Candidate partition IDs from 0 through count minus one, count in 1–10000 |
| `existingKeyRatio` | 0.5, or 0 when only a partition ratio is set | Probability of sampling a live (pt, id) in the candidate partitions |
| `existingPartitionRatio` | 0.5 | For a fresh key, probability of choosing a partition with visible rows |
| `nullRatio` | 0.2 | Probability of SQL NULL per nullable cell |
| `boundaryValueRatio` | 0 | Probability of a type minimum or maximum among non-null cells |

Ratios are probabilities in [0,1]. Counts will vary. Keys and partitions refer to the
state **before** the statement, including for overwrite. An existing key fixes
its partition. Sampling on primary key tables is without replacement. When the
eligible keys run out, the generator emits fresh keys. When all candidate
partitions are occupied or all are empty, it uses the available group. To force
new partitions, set both lookup ratios to zero and leave unused IDs in range.
For aggregation, generated deltas keep the running sum within INT bounds.
Large batches increase the cost of every subsequent full scan. Start small and
increase the batch size or step count for dedicated runs.

## Change a schema and compact files

Use [extended.json](extended.json) as `paimonHistoryFile` to run the longer histories.
Each object also runs on its own.

| Seed | What to check |
| --- | --- |
| 72 | Add a default through Doris, read old and new rows, reorder, rename, widen, drop and reuse a name |
| 73 | Write a struct through Spark, Rust and JNI across nested field changes |
| 74 | Save a tag, update and delete across partitions, read the tag, roll back, truncate and write again |
| 75 | Require a physical rewrite of one partition, overwrite partitions with all three writers and run minor compaction |
| 76 | Pick an ORC partition with a deletion vector, compact it and update a partition |
| 77 | Generate a narrow integer with a default, write boundary values, reorder, compact and reject NOT NULL |

For a mixed workload, use this object as a complete input. The first two writes
put different versions of a key in separate files. The random phase draws a
legal operation, then draws its parameters. A write remains eligible even after the last row is deleted.

```json
{
  "table": {"model": "deduplicate", "format": "parquet"},
  "seed": 81,
  "actions": [
    {"op": "insert", "writer": "spark", "rows": [[1,10,2,0],[1,20,4,1]]},
    {"op": "insert", "writer": "rust", "rows": [[1,null,3,0]]}
  ],
  "random": {
    "steps": 12,
    "weights": {
      "insert": {"weight": 6, "batchSize": {"min": 2, "max": 5}},
      "overwritePartition": 1,
      "update": {"weight": 2, "predicates": {"id": 1, "value": 1}},
      "delete": {"weight": 1, "predicates": {"key": 3, "partition": 1}},
      "schemaEvolution": {
        "weight": 4, "executors": {"spark": 2, "doris": 1},
        "operations": {"addColumn": 3, "dropColumn": 1, "renameColumn": 1,
          "modifyColumnType": 2, "reorderColumn": 1, "addNestedField": 2,
          "dropNestedField": 1, "renameNestedField": 1},
        "types": {"INT": 2, "BIGINT": 1, "STRUCT": 1},
        "minColumns": 4, "maxColumns": 8, "defaultValueRatio": 0.5,
        "nullableRatio": 0.9, "reuseDroppedColumnNameRatio": 0.8
      },
      "compact": {
        "weight": 3, "strategies": {"full": 2, "minor": 1},
        "scopes": {"table": 1, "singlePartition": 2, "multiplePartitions": 1},
        "partitionSelection": {"random": 1, "recentlyWritten": 2, "mostFiles": 1},
        "maxPartitionsPerOperation": 3
      }
    }
  }
}
```

### Schema evolution

Use `schemaEvolution` on append or deduplicate. Fixed actions require `executor`,
`change` and `column`. Random actions sample eligible changes, executors and new
column types uniformly unless their weight maps specify otherwise.

| Change | Fixed action parameters and effect |
| --- | --- |
| `addColumn` | Name `extra` or `c` followed by 1–4 digits and `type` TINYINT, SMALLINT, INT or BIGINT. Spark also accepts `payload` with type STRUCT. |
| `dropColumn` | Remove an added column and its input slots. Adding it again creates a new field with NULL for old rows. |
| `renameColumn` | Set `to` to another available extra name, or switch v and amount. |
| `modifyColumnType` | Set `type` to a wider integer for v, amount or an added integer. |
| `reorderColumn` | Move a scalar other than id or pt immediately `after` another column. |
| `addNestedField`, `dropNestedField`, `renameNestedField` | Spark only. Use `payload.f1` through four-digit suffixes. Give both paths for a rename, e.g. `"column":"payload.f1","to":"payload.f2"`. |

Each added scalar appends a slot to the JSON row. STRUCT adds one INT slot for
`payload.keep`. Add up to seven more INT fields, each at the end of the input
row, even when other columns follow payload in the table. Renames and reorders
keep input slots stable. The suite checks physical order, field IDs, types,
defaults and projected values independently.

* `minColumns` and `maxColumns` limit random drops and adds (defaults 4 and 12,
  both in 4–32). The core four columns remain. `reuseDroppedColumnNameRatio`
  defaults to 0.5 for available dropped scalar names.
* For Doris scalar additions, `defaultValue` supplies an integer for subsequent
  writes of NULL. Existing rows remain NULL until rewritten. Spark updates
  fill defaults on matching rows. `defaultValueRatio` defaults to zero.
  `nullableRatio` defaults to one. A fixed `"nullable":false` or a generated
  NOT NULL addition must fail and leave the schema history unchanged.

### Compaction

`compact` calls Spark with `strategy` full (default) or minor. Omit `partitions`
for the entire table, or supply a list of live integer partition IDs. Random
`scopes` default to table. Multiple partitions means two through
`maxPartitionsPerOperation` (default 3, range 1–100), limited by live partitions.
`partitionSelection` defaults to random. Recently written uses logical write
order. `mostFiles` and `withDeletionVectors` (DV tables only) sort eligible live
partitions by descending active file count, then ascending partition ID.
These two selectors resolve at execution and the replay records the chosen IDs.

A procedure may do no work. To test a required rewrite, set
`"minInputFiles":2,"requirePhysicalRewrite":true` as in seed 75. Each targeted
partition must meet the input count and lose and gain a file path. The snapshot
must advance. Defaults are 0 and false. Missing physical inputs fail the test.
The suite always checks other partitions' file paths, levels and schema IDs
for scoped compaction. Append fixtures set the minimum file count to two.

## Change rows and revisit snapshots

See [fixed actions](operations.json), [branch, delta and DML examples](features.json)
and the [two-phase workload](workload.json).

* `refresh` takes `scope` table (default), database or catalog.
* On deduplicate, `update`, `delete` and `merge` accept `executor` spark
  (default) or doris. Random overrides take `"executors":{"spark":1,"doris":1}`.
  Set `expectNoMatch:true` on a fixed update or delete with a predicate
  that matches nothing. Other models support `rejectUpdate` to require the
  expected Doris rejection and verify the rows.
* Before any schema changes on append or deduplicate, `createTag` then
  `createBranch` forks at the tag. `insertBranch` takes rows and uses Spark.
  `readBranch` reads the fork. Each step checks the branch separately from
  main. After writing to the branch, use `fastForward` to publish it if main
  has not changed since the tag. Use `dropBranch` before dropping the tag,
  rollback or schema changes. The suite checks the branch listing on creation
  and removal. `dropPartition` takes a live integer `pt` and drops it via Spark.
* For append tables, `startIncremental` saves the current snapshot. Append
  with `insert` or `insertPartition` and call `readIncremental` to check the
  delta in (start, end]. `readAudit` checks the audit log and +I row kinds.
  `readOptimized` compares the read-optimized view with the append rows.

* `read` rechecks current and previous data. `refresh` also refreshes Spark.
* `merge` defaults to Spark on a deduplicate table with the four base fields. Supply
  `rows` with unique keys and no writer. Matching keys replace v and n,
  including NULL. Missing keys are inserted.
* `insertPartition` appends to a static partition. `overwritePartition` replaces it.
  Both write exactly one pt per batch. Other partitions survive.
  Random batches choose a partition first, then sample keys within it.
* On append and deduplicate, Spark `delete` and `update` support `predicate`
  key (id and pt, default), id (all partitions), partition (pt), value
  (exact v including NULL), range (inclusive low/high on id) or all (no fields). Use the corresponding fields on a fixed action.
  An update also needs `set`, an integer or NULL. Set `column` to v (default, follows renames)
  or n. Use `"columns":["v","n"]` for random updates. Random `predicates`
  choose a live row and match all rows satisfying that predicate. Updates
  alternate a sampled value between NULL and 17. `requireVector` applies to
  key deletes on DV tables and checks the affected partition.
* Spark `truncate` empties a nonempty table. `createTag` captures one committed
  snapshot. After DDL, write before creating the tag. `readTag` compares the
  tagged rows using the original projection in all reader modes. `rollback` restores the tagged
  state after a data change within the same schema. Newer snapshots are
  removed, so the previous snapshot check is skipped on that step. `dropTag`
  releases the tag. Each of these operations accepts a numeric random weight.

## Check and replay

Each step compares all rows with the in-memory model through Spark and four
combinations of forced JNI and Rust enabled or disabled in Doris. Native reads
take precedence when available. With FE debug points enabled, a fifth pass
requests Rust for eligible native splits in the test catalog. All passes compare
results without requiring a specific profile marker. Writer coverage records
the requested setting, which may fall back to Java.
Each Doris mode also checks id, n and pt in the preceding snapshot and one query per step.
`filter` (default) selects null or negative values, `project` selects n and v in
partition 1, and `aggregate` groups counts and sums by partition. `range` combines
partition and value predicates. `point` looks up a key, `distinct` deduplicates
partition and ID, and `topN` selects the three greatest core tuples.
The [shared query list](../../../../framework/STATEFUL.md) also includes `window`,
`nullSafe`, `having`, `semiJoin` and `unionAll`.

Find `HISTORY_ARTIFACTS` for the [saved plan, trace and replay files](../../../../framework/STATEFUL.md#recover-a-failure).
Find `HISTORY_STEP` in the regression log for the actual operations and
`HISTORY_COVERAGE` for completed checks. Copy the JSON after `HISTORY_REPLAY` to
a file and set `paimonHistoryFile` to it. It contains the concrete failing prefix,
including generated rows. The suite tries to remove earlier operations on fresh
tables. `paimonReduceAttempts` defaults to 4 (0 disables retries, maximum 50).
When a shorter history reproduces the failure at its final step, the log also
includes `HISTORY_REDUCED`. The original failure still fails the suite.
