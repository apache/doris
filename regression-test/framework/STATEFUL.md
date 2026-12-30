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
| [test_iceberg_stateful](../suites/external_table_p0/iceberg/stateful/smoke.json) | `icebergHistoryFile` | Same Hive fixture, Iceberg v2 via HMS | Doris |
| [test_lance_stateful](../suites/external_table_p0/lance/stateful/smoke.json) | `lanceHistoryFile` | `enableIcebergTest=true`, the shared MinIO fixture and `lanceHistoryPython` | PyLance |
| [test_paimon_stateful](../suites/external_table_p0/paimon/stateful/README.md) | `paimonHistoryFile` | `enablePaimonTest=true`, Spark and MinIO | Spark, Doris JNI or Rust |

Lance uses Doris for DDL and queries. Set `lanceHistoryPython` to the Python
executable in a test environment containing `pylance` and `pyarrow` (tested with
15.0.0 and 27.0.0). Without it the Lance suite logs the prerequisite and returns.
The helper takes JSON on stdin and uses only the generated test dataset name.
Each table belongs to one attempt. A history runs one operation at a time.

### Hive, Iceberg and Lance operations

Start with `{"format":"parquet"}` or `{"format":"orc"}` for Hive and Iceberg,
or `{"format":"lance"}` for Lance. Rows begin as `[id,v,n,pt]` with signed INT
values. Only `v` and `n` may be null. Hive and Iceberg partition by `pt`.
For Lance, `pt` is an ordinary column. A key identifies **all** matching rows,
including duplicates. The model retains duplicates.

| Operation | Parameters and effect | Supported by |
| --- | --- | --- |
| `insert` | Append `rows` | All three |
| `overwrite` | Replace the partitions present in `rows` on Hive, replace the table on Iceberg and Lance | All three |
| `overwritePartition` | All `rows` must have the same `pt`. Keep other partitions | Hive and Iceberg |
| `refresh` | Re-read metadata and check the unchanged state | All three |
| `update`, `delete` | Supply existing `id` and `pt`. Update also takes `set`, a new value for `v` or null | Iceberg and Lance |
| `add`, `rename`, `drop` | Add a nullable INT `x` as the fifth cell, rename it to `y`, or drop the fifth column. Re-adding starts with nulls | Iceberg and Lance |
| `widen` | Change `v` to BIGINT once | Iceberg and Lance |

For example, this Iceberg history exercises a duplicate key across a schema
change and a partition overwrite, then generates 50 more operations.

```json
{
  "table": {"format":"parquet"},
  "seed": 71,
  "actions": [
    {"op":"insert","rows":[[1,2,null,0],[1,2,null,0],[2,3,4,1]]},
    {"op":"widen"},
    {"op":"update","id":1,"pt":0,"set":4294967297,"query":"aggregate"},
    {"op":"overwritePartition","rows":[[4,null,3,1]]}
  ],
  "random": {
    "steps":50,
    "weights":{"insert":6,"overwritePartition":2,"delete":2,"add":1,"drop":1},
    "options":{"batchSize":{"min":2,"max":12},"partitionCount":4,
               "existingKeyRatio":0.6,"nullRatio":0.2,"boundaryValueRatio":0.1}
  }
}
```

Writes use the [same batch options as Paimon](../suites/external_table_p0/paimon/stateful/README.md),
including `existingPartitionRatio`. The writer is fixed by the connector.
Random updates and deletes sample an existing row's key. Updates choose between
null and a random INT. Set `query` on an action or `queries` (a nonempty list)
on a phase or operation. Choices are `filter` (fixed default), `aggregate`,
`project`, `range`, `distinct`, `point` and `topN`. Random steps sample all seven
by default.

After each step the suite refreshes the table, checks column order and the type
of `v`, compares the full sorted result and a second query to the logical
model with lazy materialization disabled and enabled. The switch tests both
settings even when the plan cannot use lazy materialization. Iceberg and Lance
also check all four base columns at the previous snapshot or version when one
exists. Hive has no equivalent snapshot check here. Paimon uses its own reader
matrix, writer profiles and physical file checks.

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
