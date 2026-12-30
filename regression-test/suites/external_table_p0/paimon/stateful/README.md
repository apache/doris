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
* Begin with `insert` or `overwrite` (replace the whole table). Supply a writer
  and 1–100 rows of integers in order `[id, v, n, pt]`. Only v and n can be null.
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
  lists above. Each random delete targets a live key. Invalid histories, empty
  choices and histories longer than 500 steps fail before creating the catalog.

## Check and replay

Each step compares all rows with the in-memory model through Spark and four
combinations of forced JNI and Rust enabled or disabled in Doris. Nonempty full
scans check profiles against the default split plan, forced JNI or Rust. Doris
writes check the committed backend and selection reason, including Java fallback
for first-row and append with deletion vectors when Rust is requested.
Each Doris mode also checks id, n and pt in the preceding snapshot and one query per step.
`filter` (default) selects null or negative values, `project` selects n and v in
partition 1, and `aggregate` groups counts and sums by partition.

Find `HISTORY_STEP` in the regression log for the actual operations and
`HISTORY_COVERAGE` for completed checks. Copy the JSON after `HISTORY_REPLAY` to
a file and set `paimonHistoryFile` to it. It contains the concrete failing prefix,
including generated rows. The suite tries to remove earlier operations on fresh
tables. `paimonReduceAttempts` defaults to 4 (0 disables retries, maximum 50).
When a shorter history reproduces the failure at its final step, the log also
includes `HISTORY_REDUCED`. The original failure still fails the suite.
