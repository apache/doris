# Historical VARIANT segments

Keep the data pages and footer of each recorded file intact. These files contain only generated test data.

| File | Producer and data | SHA-256 |
| --- | --- | --- |
| `unsorted_sparse.dat` | VARIANT V2 writer before sparse keys were ordered by raw bytes. The row has `a.c=1`, `a.d=2`, and `a-b=3`. The file stores `a.c` followed by `a-b` in the sparse map, with `a.d` materialized. | `4d96d40f8940e7415d4e30df1fe2a41f0cd5247e60a9c958c80f2b21ee8036e7` |
| `unsorted_three_bucket.dat` | branch-4.1 BE at `d12b1241a1c`, V2 writer before #70189. Three rows, one materialized column (`hot`), three sparse buckets. Row 1 stores `a.c` before `a#` in bucket 2. Rows 2 and 3 have empty buckets. | `f039395c77b67e7480108890fdce05ce27c6867afd63c7513cf0ddb99e2ad6e5` |
| `literal_host_name.dat` | Doris 4.1.5, V1 writer, storage format V2, one SQL row with key `1` and `{"host.name":101,"near":5}`. | `5443604cfbe9c0ec0ab079074d3a346cbbadd9e06ea0f8162f21288417e44578` |
| `nested_host_name.dat` | Same writer and schema, with key `1` and `{"host":{"name":201},"near":6}`. | `8f6db1708bdccb91cd274c9fa4d25c7f087eb12b9b3f78b3d4be5536fcf51c92` |
| `single_part_host_name.dat` | Doris 3.1.1 V1 writer. One SQL row with key 1, literal `host.name=101` and `near=5`. | `e4151e54f944277e013cd9887d9e26c5974174217bc974086dca7149af4cb053` |
| `colliding_host_name.dat` | Same 3.1.1 writer. The row contains both literal `host.name=101` and nested `host.name=201`, plus `near=5`. | `1ddeb0343effa47dc6d0b8e1ddb867fa7c1c48fed65e5b2d7e67dd2c5e7a6e58` |
| `legacy_v1_doc.dat` | Doris 4.1.5 V1 writer, storage format V2, three doc buckets with a materialization threshold of 1000. | `a8d9392152c731e04112573fd86e33c1b938e83c48adf72273b4b2a4044386b9` |
| `legacy_v1_bucket_sparse.dat` | Same writer and storage format, with one materialized subcolumn and three sparse buckets. | `0fc75606598275df3ef57691aeeca1020a9ac9c6df268e82bccb22bc82da1743` |

The unsorted file was checked against the archived reproduction's physical input. The two dotted-key
files were captured from separate disposable tables. Both use `DUPLICATE KEY(k)` with
`k INT NOT NULL` and `v VARIANT<PROPERTIES("variant_max_subcolumns_count"="0")>`. The
4.1.5 BE executable SHA-256 is `4c1cf77db1df26ddeabfbe0a87a3d86e8956bd95cc4cf40c59c6810d901803ae`.
Inspection of both original footers shows a normalized path `["v", "host", "name"]`.
The 3.1.1 files came directly from the Apache Doris `be-3.1.1` and `fe-3.1.1` amd64 images.
The BE package layer digest is `sha256:2b55e10874c72313386758312b48e1a055066e2bdac5782a30e5acbe0b9912c1`.
The table had columns `k INT NOT NULL, v VARIANT`, a duplicate key on `k`, and auto compaction disabled.
The old footer stores the literal key as `["v","host.name"]`. In the collision file the second
physical shape is `["v","host","name"]`. Both original payloads survive in separate columns.

The pre-fix three-bucket writer used `variant_max_subcolumns_count=1` and
`variant_sparse_hash_shard_count=3`. Row 1 contains `hot=9`, nested `a.c=1`, `a#=2`,
`a-b=3`, `z=4`, and keys `a-0` through `a-11` with values 100 through 111.
Rows 2 and 3 contain only `hot=10` and `hot=11`, respectively.

The doc and bucket sparse files are the committed segments from the 4.1.5 seed runs of
`regression-test/script/variant_wal_upgrade.py`, with both source tables using
`DUPLICATE KEY(k)` and columns `k INT NOT NULL`, `v VARIANT NULL`, and `tail BIGINT NOT NULL`.
The rows are `(1, {"hot":1,"deep":{"old":"c1"},"arr":[1,null,2]}, 1001)`,
`(2, {"hot":2,"deep":{"old":"c2"}}, 1002)`, and `(3, NULL, 1003)`.

The default BE unit tests check the original unsorted file's footer and rewrite the V1 dotted-key
files with compaction. To reproduce the current sorted-key assertion, set
`GTEST_ALSO_RUN_DISABLED_TESTS=1` and run each of the following BE unit test filters separately.

- `VariantColumnWriterReaderTest.DISABLED_HistoricalUnsortedSparseSegmentPreservesPaths`
- `VariantColumnWriterReaderTest.DISABLED_HistoricalUnsortedSparseSegmentPreservesWholeValue`
- `KeepOrPromote/HistoricalSparseCompactionTest.DISABLED_PreservesValues/KeepSparse`
- `KeepOrPromote/HistoricalSparseCompactionTest.DISABLED_PreservesValues/Promote`
- `HistoricalThreeBucketTest.DISABLED_ReadsOriginalPaths`
- `KeepOrPromote/HistoricalThreeBucketRewriteTest.DISABLED_PreservesRowsAcrossTwoVerticalRewrites/KeepSparse`
- `KeepOrPromote/HistoricalThreeBucketRewriteTest.DISABLED_PreservesRowsAcrossTwoVerticalRewrites/Promote`
