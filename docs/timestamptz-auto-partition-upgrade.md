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

# Upgrade existing TIMESTAMPTZ automatic RANGE tables

This fix changes BE routing for `AUTO PARTITION BY RANGE (date_trunc(ts, ...))`
when `ts` is TIMESTAMPTZ. The new writer tests the original timestamp against the
stored partition bounds. The old writer tests the session-time-zone floor.
The change takes effect when the BE is upgraded. It does not wait for an FE RPC.

For example, consider these existing partitions:

| Partition | Stored UTC interval |
| --- | --- |
| p_old | [2024-01-03 16:00:00, 2024-01-04 16:00:00) |
| p_next | [2024-01-04 16:00:00, 2024-01-05 16:00:00) |

In a UTC session, the old writer sends `2024-01-04 20:00:00+00:00` to p_old,
because its floor is Jan 4 00:00Z. The new writer sends the same value to p_next.
Both partitions can be present in the sink plan, so neither write needs an FE
partition-creation RPC.

For a UNIQUE KEY table, merge-on-write resolves versions within a tablet. It
cannot remove a version of the same key from another partition. Mixing old and
new writers can therefore leave two visible versions of a key. The same problem
can occur after the upgrade if an old misplaced row remains and the key is
updated. Changing `be_exec_version` is not a migration procedure for these rows.

## Coordinate the cutover

Use the normal Doris upgrade order: disable replica repair and balance, upgrade
all BEs, upgrade FE Observer/Follower nodes, upgrade the FE Master, then restore
replica repair and balance. Add the following maintenance steps for existing
automatic TIMESTAMPTZ RANGE tables:

1. Before upgrading the first BE, stop all writes to the affected tables. Pause
   scheduled loads and retries, including writes from remote Doris clusters.
   Wait for in-flight loads and transactions to
   finish or abort. Keep writes stopped through the remaining steps.
2. Save a recoverable snapshot of the table and its schema, partition bounds,
   properties, indexes and dependent objects. Identify and preserve any
   application sequence values needed to resolve conflicting keys.
3. Complete the BE-then-FE upgrade. Do not resume writes when only some BEs have
   been upgraded. Every BE that can write these tables must use the upgraded
   routing, including remote source BEs. A healthy FE Master does not prove that
   writer routing agrees.
4. Audit the existing visible rows as described below. Rebuild affected tables
   with the upgraded writers. Resolve conflicting UNIQUE KEY versions before
   loading the rebuilt table.
5. Verify the rebuilt data and its partition placement. Replace the old table
   through the normal controlled table-replacement procedure. Preserve the old
   table or snapshot until verification is complete. Then resume writes.

This is a maintenance procedure. This fix does not implement online migration
or automatic repair of historical rows. A routing switch cannot determine which
of two historical values is authoritative.

## Audit all partitions without partition pruning

Do not search the original table with a timestamp `WHERE` predicate. Partition
pruning can hide exactly the misplaced rows being investigated. Enumerate every
formal partition with `SHOW PARTITIONS`, then copy each partition without a
filter into a separate DUPLICATE KEY audit table. Include the source partition
name. Preserve every data column and every UNIQUE KEY column.

For a source with columns `(id, ts, v)`, an audit table can use:

```sql
SET time_zone = '+00:00';
CREATE TABLE tz_upgrade_audit (
    id INT, ts TIMESTAMPTZ(6), v INT, source_partition VARCHAR(128)
)
DUPLICATE KEY(id, ts)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("replication_num" = "1");

INSERT INTO tz_upgrade_audit
SELECT id, ts, v, 'p_old' FROM source_table PARTITION(p_old);
INSERT INTO tz_upgrade_audit
SELECT id, ts, v, 'p_next' FROM source_table PARTITION(p_next);
```

Use the source table's actual types, nullability and required replication policy.
Repeat the copy for every partition. Keep this audit table unpartitioned and use
DUPLICATE KEY so that the audit does not merge conflicting versions.

On the audit copy, check each source partition against its recorded half-open
bounds. For p_old in the example:

```sql
SELECT COUNT(*) AS misplaced_rows
FROM tz_upgrade_audit
WHERE source_partition = 'p_old'
  AND (ts IS NULL
       OR ts < CAST('2024-01-03 16:00:00+00:00' AS TIMESTAMPTZ(6))
       OR ts >= CAST('2024-01-04 16:00:00+00:00' AS TIMESTAMPTZ(6)));
```

For a UNIQUE KEY `(id, ts)`, find keys present more than once in the audit:

```sql
SELECT id, ts, COUNT(*) AS visible_versions
FROM tz_upgrade_audit
GROUP BY id, ts
HAVING COUNT(*) > 1
ORDER BY id, ts;
```

Use the complete key of the actual table. Do not run this check on a UNIQUE KEY
audit table, because it would already have merged rows.

## Rebuild and verify

Create a replacement table with the required schema, properties and indexes.
Write the resolved snapshot through the upgraded writer. New automatic RANGE
partitions use UTC boundaries; reused explicit bounds must contain the original
timestamps.

If the audit has duplicate UNIQUE KEY values, use an application-defined sequence
or an authoritative source to select the correct version. Do not use partition
order, tablet version numbers, arbitrary `MAX(v)`, or input order to choose a
winner. If the audit has no sufficient ordering information, reload from the
authoritative source. Re-inserting all conflicting audit rows without resolving
them does not establish which value is correct.

Compare the rebuilt rows and values with the resolved snapshot. Repeat the
partition-placement audit on the rebuilt table and require zero misplaced rows.
For a UNIQUE KEY table, also require one visible row per complete key, then test
an upsert of an existing key. Resume writes only after these checks pass.

The audit queries and a resolved-snapshot rebuild are covered by
`regression-test/suites/datatype_p0/timestamptz/test_timestamptz_auto_partition_upgrade.groovy`.
The SQL fixture models an audit containing historical conflicts; it does not run
an old BE binary. The BE routing unit test separately compares the retained
legacy projection path with original-instant routing.
