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

# Find TIMESTAMPTZ AUTO LIST partitions by name

For existing AUTO RANGE tables, follow the
[upgrade procedure](timestamptz-auto-partition-upgrade.md) before resuming writes.

New AUTO LIST partitions use UTC text for each TIMESTAMPTZ partition column.
The text includes the column's fractional-second precision and the `+00:00`
offset. For example, `2024-06-17 08:00:00+08:00` in a `TIMESTAMPTZ(6)` column
uses `2024-06-17 00:00:00.000000+00:00` when FE generates a partition name.

`AUTO_PARTITION_NAME('list', ...)` encodes its string arguments. It does not
read table metadata or convert time zones. `CAST(ts AS STRING)` uses the session
time zone. To generate the standard name for a TIMESTAMPTZ value, set the session
time zone to UTC before the cast:

```sql
CREATE TABLE tz_name_example (ts TIMESTAMPTZ(6) NOT NULL)
DUPLICATE KEY(ts)
AUTO PARTITION BY LIST(ts) ()
DISTRIBUTED BY HASH(ts) BUCKETS 1
PROPERTIES ("replication_num" = "1");

SET time_zone = '+08:00';
INSERT INTO tz_name_example VALUES ('2024-06-17 08:00:00+08:00');

SET time_zone = '+00:00';
SELECT CAST(ts AS STRING), AUTO_PARTITION_NAME('list', CAST(ts AS STRING))
FROM tz_name_example;
-- 2024-06-17 00:00:00.000000+00:00
-- p20242d062d1720003a003a002e0000002b003a0032

SELECT partition_name
FROM information_schema.partitions
WHERE table_schema = DATABASE() AND table_name = 'tz_name_example'
  AND partition_name IN (
      SELECT AUTO_PARTITION_NAME('list', CAST(ts AS STRING)) FROM tz_name_example
  );
-- p20242d062d1720003a003a002e0000002b003a0032
```

Restore the previous session time zone after the lookup if later statements need
it. An explicit UTC string with the same precision also works without changing
the session time zone. For `TIMESTAMPTZ(0)`, use
`2024-06-17 00:00:00+00:00`; for `TIMESTAMPTZ(6)`, include `.000000`.

For a composite LIST key, supply values in partition-column order. Normalize only
the TIMESTAMPTZ values. Keep VARCHAR and CHAR values unchanged, even when their
text looks like a timestamp with an offset. This gives a candidate name, not a
guaranteed catalog match; the composite-key limit below also applies.

## Limits

A later string argument that starts with `-` can produce a different composite
name even on an empty table. For `LIST(ts, v)`, consider `TIMESTAMPTZ(0)` value
`2024-06-17 00:00:00+00:00` and VARCHAR value `-a`. FE encodes the combined tuple
once. The scalar function encodes each argument separately and adds an underscore
before the encoded `-a`. UTC normalization does not remove this difference.

Do not change the string value to make the names match. Use
`SHOW PARTITIONS FROM table_name` and inspect the partition values. The scalar
function retains its existing string-encoding behavior.

The function generates a candidate name. It does not resolve a key against the
catalog. A partition can keep an older or manually assigned name. A name collision
can also cause FE to assign a suffix such as `_1`. The function cannot infer these
names from values alone, even with UTC input. Use `SHOW PARTITIONS FROM table_name`
and inspect the partition values when the table contains such names.

Regression coverage: `regression-test/suites/datatype_p0/timestamptz/test_timestamptz_auto_partition_name.groovy`.
