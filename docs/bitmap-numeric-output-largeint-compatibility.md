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

# Bitmap member outputs: migration to LARGEINT

Doris stores bitmap members as unsigned 64-bit integers in [0,18446744073709551615]. The former BIGINT member outputs made legal values from 9223372036854775808 onward negative. The new FE returns the existing LARGEINT type at every affected member output boundary.

Bitmap serialization, BITMAP column storage, protocol definitions and execution versions are unchanged. Existing BITMAP data needs no rewrite or column rebuild. Result schemas change for small values too. The BE retains the old BIGINT implementations alongside distinct LARGEINT implementations. Upgrade every BE before upgrading any FE, and upgrade Observer/Follower FEs before the Master. The experiments use the source pair recorded below; release-branch support and any backports require a separate decision.

## Signatures and NULL behavior

| Expression | Result |
| --- | --- |
| `bitmap_min(BITMAP)` | Nullable LARGEINT |
| `bitmap_max(BITMAP)` | Nullable LARGEINT |
| `bitmap_to_array(BITMAP)` | ARRAY<LARGEINT>; existing nullable elements and input-dependent outer nullability retained |
| `explode_bitmap(BITMAP)` | LARGEINT; existing input-dependent nullability retained |
| `explode_bitmap_outer(BITMAP)` | Nullable LARGEINT |
| Bitmap SELECT/FROM/outer `UNNEST` | LARGEINT; existing nullable attributes retained |

An empty or NULL bitmap yields NULL extrema. An empty bitmap exports `[]`, while a NULL bitmap exports NULL. Ordinary expansion emits no row for either input; outer expansion emits one NULL row. Members keep unsigned numeric order and remain deduplicated.

The additional `bitmap_from_array(ARRAY<LARGEINT>)` overload preserves direct array round trips. Every member must be in [0,18446744073709551615]. An empty array constructs an empty bitmap. A NULL array, NULL member, negative member or member above the bound makes the entire constructor result NULL. Existing narrower integer-array signatures remain available. Existing invalid string/integer constructor behavior is unchanged: invalid `bitmap_from_string` inputs return NULL; invalid `to_bitmap` inputs return an empty bitmap.

```sql
SELECT bitmap_min(bitmap_from_string('9223372036854775808'));
-- 9223372036854775808
SELECT bitmap_max(bitmap_from_string('18446744073709551615'));
-- 18446744073709551615
SELECT bitmap_to_string(bitmap_from_array(bitmap_to_array(
    bitmap_from_string('9223372036854775808,18446744073709551615'))));
-- 9223372036854775808,18446744073709551615
```

## Clients and dependent schemas

Use the existing native LARGEINT reading path. With the tested FE setting `use_mysql_bigint_for_largeint=false`, MySQL text and actual server-prepared execution returned exact decimal Strings. Read a scalar with `ResultSet.getString()` and parse arbitrary precision when needed:

```java
String text = resultSet.getString("member");
BigInteger member = text == null ? null : new BigInteger(text);
```

A signed 64-bit `getLong()` reader cannot represent H=9223372036854775808 or U=18446744073709551615. The local tests compared bitmap outputs with native LARGEINT controls and parsed U exactly with `BigInteger`.

| Client observation | Scalar LARGEINT | ARRAY<LARGEINT> |
| --- | --- | --- |
| MySQL JDBC text and server prepared | JDBC 1 / CHAR; metadata and returned scalar class `java.lang.String` | JDBC 1 / CHAR, decimal array text |
| Arrow Flight SQL JDBC | JDBC 12 / VARCHAR; returned scalar class `java.lang.String` | JDBC 2003 / ARRAY, Utf8 element values |

This Flight driver's `getColumnClassName()` returned NULL for both bitmap and native controls; returned scalar values were Strings. Every direct/control type, type-name and class-name equality matched. Flight uses the existing Arrow Utf8 mapping for LARGEINT, including array elements; preserve decimal text or parse it into arbitrary-precision integers. No Arrow integer/protocol mapping was added.

New views, scalar CTAS, INSERT targets, JOIN keys, UNION common types and COALESCE defaults must accommodate LARGEINT. New array CTAS infers ARRAY<LARGEINT> and preserves H/U through `bitmap_from_array`. Existing BIGINT destinations and application schemas retain their own range constraints. With `enable_strict_cast=true`, both a bitmap U result and a native LARGEINT U literal failed narrowing to BIGINT; 20 remained 20. The existing runtime error was “out of range for type bigint”; native FE constant folding reported “can't cast to BIGINT, overflow.” General cast behavior was not changed.

Previously materialized wrong numeric values require recomputation from the original BITMAP source. Widening a stored -1 to LARGEINT preserves -1. Inventory affected numeric/array columns, materialized results, BI schemas and prepared-result metadata separately from the original BITMAP column.

## BE-first rolling upgrade

SQL names stay unchanged. The new FE selects these backend implementations through the existing function-name field:

| SQL expression | Old FE request and BE result | New FE request and BE result |
| --- | --- | --- |
| `bitmap_min` | `bitmap_min`: BIGINT | `bitmap_min_v2`: LARGEINT |
| `bitmap_max` | `bitmap_max`: BIGINT | `bitmap_max_v2`: LARGEINT |
| `bitmap_to_array` | `bitmap_to_array`: ARRAY<BIGINT> | `bitmap_to_array_v2`: ARRAY<LARGEINT> |
| `explode_bitmap`, ordinary bitmap UNNEST | `explode_bitmap`: BIGINT | `explode_bitmap_v2`: LARGEINT |
| `explode_bitmap_outer`, outer bitmap UNNEST | `explode_bitmap_outer`: BIGINT | `explode_bitmap_v2_outer`: LARGEINT |

The `_v2` names are internal dispatch names, not additional SQL APIs. There is no new query option, protocol field, execution version or general negotiation mechanism. Function preparation continues to check the selected return contract. All BEs must understand the new names before any FE sends them.

| Upgrade stage | Supported contract |
| --- | --- |
| Old FEs; old and new BEs | Old BIGINT/ARRAY<BIGINT> on either BE |
| Old FEs; all new BEs | Old BIGINT/ARRAY<BIGINT> |
| Mixed FE versions; all new BEs | Contract of the FE that plans the request |
| All new FEs and BEs | LARGEINT/ARRAY<LARGEINT> |
| New FE; any old BE eligible for execution | Unsupported; do not use this order |

An old FE still exposes the original upper-half defect: H becomes -9223372036854775808 and U becomes -1. Preserving that old request contract during transition does not fix old FE results. Newly planned SELECTs on an upgraded FE preserve exact positive H/U. Ordinary INSERTs in this baseline forward to the current Master; their backend contract follows the planning Master rather than the client ingress FE. Stream Load expression planning also follows its planning FE. A new Observer does not change a statement forwarded to an old Master.

The disposable local rolling fixture uses two BEs, three electable FEs and one Observer on independent container IPs with common isolated service ports. The unfixed source is `4802594f5adc21967d0d3bed4d645ae6af8693ec`; matching ASAN artifacts and candidate source fingerprints are retained in the development handoff. The fixture uses two replicas so one BE can restart while queries use the surviving replica. This validates the local source pair, not arbitrary release combinations or production fault tolerance.

The rolling acceptance record covers all eight numeric exits at the old baseline, each BE replacement, Observer, each Follower and finally Master. At each stable stage, both constant-folding modes and each fixed scan replica are exercised from every FE. COMPLETE execution profiles identify the actual scan BE. Additional probes cover literals, genuine server-prepared statements, all seven old view definitions, INSERT and Stream Load expressions, and unchanged original BITMAP strings/cardinalities. Restart-time probes are recorded separately from stable-stage acceptance. On 2026-12-02, all seven stages and 1525 observations passed independent exact-integer verification. Profiles proved both scan BEs for every FE/outlet combination (196 combinations); reported node versions and the elected Master confirmed the upgrade order. No supported-stage contract failure occurred.

Before rollout, inventory dependent result schemas, numeric targets and client metadata caches, save original view SQL, and keep a consistent recoverable checkpoint. Replace BEs one at a time and verify readiness and legacy requests after each replacement. Once every BE is new, replace Observer/Follower FEs and then the actual elected Master. Check both FE contracts during this transition, then verify exact H/U and native LARGEINT metadata on the homogeneous cluster.

## Old views and prepared sessions

Old view catalog schemas can remain BIGINT/ARRAY<BIGINT> while SELECT reanalysis uses the requesting FE's current signatures. Inspect both DESC and result metadata before modifying a view. Recreate affected views from their original SQL where the stored and inferred schemas disagree; the original BITMAP source does not need rebuilding. In the local experiment, all seven old definitions retained their old catalog types on every FE, while new-FE SELECTs returned the exact positive members and LARGEINT metadata. Recreating those seven definitions from their saved SQL made the stored and result schemas agree; 56 before/after checks across four FEs passed. This covered extrema, arrays, ordinary/outer expansion and all three bitmap UNNEST forms. Stored SQL retained public names throughout.

A server-prepared connection to a surviving FE retains that FE's contract during BE replacements and other FE restarts. Restarting its own FE closes the connection; reconnect and prepare again on that FE. Refresh application metadata when the result changes to LARGEINT. No cross-restart statement handle survival is promised.

## Coordinated maintenance fallback

Coordinated downtime is an alternative when rolling service is unnecessary. It does not replace validation of the supported rolling matrix.

1. Drain queries, close client sessions, inventory dependent definitions and save their original SQL.
2. Stop every FE and BE, and save a consistent metadata/data/config checkpoint with matching old binaries.
3. Replace FE and BE together, start homogeneous binaries and wait for actual SQL/backend readiness.
4. Verify original BITMAP strings/cardinalities, exact H/U and new metadata without rewriting BITMAP storage.
5. Repair observed stale dependent schemas and reopen prepared sessions before restoring traffic.

The earlier bounded one-FE/one-BE experiment exercised this same-storage coordinated procedure, including view inventory/recreation and fresh prepared execution. It used the earlier homogeneous LARGEINT implementation; the D3 dual-dispatch rolling experiment is separate. Its result is not evidence for arbitrary mixed versions.

## Snapshot rollback

Recovery restores a consistent pre-upgrade metadata/data/config checkpoint together with its matching old binaries after stopping every process and closing sessions. Validate original BITMAP strings/cardinalities, old schemas and small values after recovery. Returning to the old implementation also restores H→-H and U→-1; it does not preserve the new numeric semantics.

The D3 four-FE/two-BE recovery experiment restored the pre-upgrade metadata/data/config checkpoint with old binaries. All 24 per-FE checks passed: original BITMAP strings/cardinalities, old view SQL and schemas, scalar/array values and JDBC metadata. Small values remained correct, and the legacy upper-half defect returned as expected. Restoring the separate post-upgrade checkpoint with new binaries then passed 24 checks for unchanged BITMAP data, exact LARGEINT values and the recreated view schemas. Actual reported versions and readiness matched the six restored processes in both directions.

Snapshot restoration returns data and metadata to the checkpoint; account for later writes in the recovery plan. This bounded recovery test does not establish binary-only downgrade, arbitrary downgrade order, or old-FE replay of newly created LARGEINT-dependent metadata. New FE with old BE remains unsupported.

## Output width and bounded resource observations

Actual numeric-column allocation accounting for 65536 distinct small members [0,65535] recorded 524288 bytes before the fix and 1048576 bytes afterward for both array elements and generator output. This is 8→16 bytes per numeric member, excluding array offsets and nullable maps. BITMAP storage and wire byte counts are separate quantities.

These resource measurements were collected before D3 using the original homogeneous builds; D3 retains the same new numeric layouts. They are historical bounded measurements, not a fresh rolling-cluster performance comparison.

Both homogeneous builds used an 8-CPU environment, identical queries, one FE/BE, ASAN, batch_size=1024, SQL cache disabled, three warmups and three full client fetches per query. Compiler jobs were inactive. Each of the twelve timed executions had a COMPLETE successful Profile matched by query ID to final audit statistics.

| Query | Baseline median wall time | Patched median wall time | Numeric payload before / after |
| --- | --- | --- | --- |
| array | 80.273 ms | 107.018 ms | 524288 / 1048576 bytes |
| generator | 429.574 ms | 415.002 ms | 524288 / 1048576 bytes |

Total tracked BE query peak came from final FE audit `PeakMemoryBytes`, independently of the numeric-column measurement. This is the single BE query peak; FE/client process RSS is outside this counter:

| Query | Baseline peaks, three runs (bytes) | Patched peaks, three runs (bytes) |
| --- | --- | --- |
| array | 33952064 / 33952064 / 33952064 | 35000640 / 35000640 / 35000640 |
| generator | 196612160 / 196612160 / 262148160 | 262148160 / 262148160 / 262148160 |

Operator peaks were not summed. These wall times include query lifecycle, serialization and client fetch; three warmed ASAN samples do not establish production throughput or a general latency guarantee. The observations document the width cost without a RELEASE build, OOM study or unrelated optimization.

## Release note and website scope

Release-note draft: Bitmap minima, maxima, arrays, generators and bitmap UNNEST return LARGEINT and preserve every legal unsigned 64-bit member. Result metadata changes for small values too. ARRAY<LARGEINT> inputs support direct bitmap array round trips with whole-row NULL for invalid members. Update dependent schemas and client readers, recreate affected views and reopen prepared sessions as needed after inspecting stored schemas and result metadata. For rolling upgrades, replace every BE before any FE, and replace Observer/Follower FEs before Master; old FEs retain their original BIGINT result contract during the transition.

A corresponding `apache/doris-website` change must update bitmap_min, bitmap_max, bitmap_to_array, bitmap_from_array, explode_bitmap, explode_bitmap_outer and bitmap UNNEST: signatures, H/U examples, NULL/empty behavior, checked array inputs, JDBC String/BigInteger and Arrow Utf8 reading, and migration guidance. No website PR is published by this implementation.

## Validation and release gate

The original homogeneous verification covers bitmap representations and boundaries, constructor round trips and invalid members, SQL consumers, MySQL text/server-prepared and Flight clients, same-storage upgrade/recovery, and bounded resource measurements. The main SQL suite has 93 result blocks, UNNEST boundary suite 10, JDBC suite 14 and Flight suite 7. Their expected results were generated by the standard regression runner, with exact values checked independently.

D3 verification on 2026-12-02 passed a full ASAN BE/FE build, FE Checkstyle, 74 targeted BE tests and 21 targeted FE tests, clang-format16, header hygiene and clang-tidy on all ten changed C++ files. The four committed regression suites passed against the fully rolled cluster, with no skipped suites or golden edits. D3 additionally verifies dual backend contracts, FE request translation and the supported BE-before-FE matrix. Current commands, terminal results, source/binary identities and the final self-review are recorded in the development handoff. Earlier same-name mixed-version failures describe the defect D3 fixes and are not acceptance results for the dual-dispatch implementation.

Release-branch combinations, backports, remote CI and production rollout are outside this local validation. The target release branch remains undecided; this document does not claim release readiness.
