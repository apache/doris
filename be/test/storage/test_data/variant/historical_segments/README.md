# Historical VARIANT segments

Keep the data pages and footer of each recorded file intact. These files contain only generated test data.

| File | Producer and data | SHA-256 |
| --- | --- | --- |
| `unsorted_sparse.dat` | VARIANT V2 writer before sparse keys were ordered by raw bytes. The row has `a.c=1`, `a.d=2`, and `a-b=3`. The file stores `a.c` followed by `a-b` in the sparse map, with `a.d` materialized. | `4d96d40f8940e7415d4e30df1fe2a41f0cd5247e60a9c958c80f2b21ee8036e7` |
| `literal_host_name.dat` | Doris 4.1.5, V1 writer, storage format V2, one SQL row with key `1` and `{"host.name":101,"near":5}`. | `5443604cfbe9c0ec0ab079074d3a346cbbadd9e06ea0f8162f21288417e44578` |
| `nested_host_name.dat` | Same writer and schema, with key `1` and `{"host":{"name":201},"near":6}`. | `8f6db1708bdccb91cd274c9fa4d25c7f087eb12b9b3f78b3d4be5536fcf51c92` |
| `single_part_host_name.dat` | Compatibility sample derived from `literal_host_name.dat`. Its footer represents `host.name` as a single part. | `f92c520dda2e73991838827ab8a8c087fc9353e030f8786c4658bdbb2f198e9c` |

The unsorted file was checked against the archived reproduction's physical input. The two dotted-key
files were captured from separate disposable tables. Both use `DUPLICATE KEY(k)` with
`k INT NOT NULL` and `v VARIANT<PROPERTIES("variant_max_subcolumns_count"="0")>`. The
4.1.5 BE executable SHA-256 is `4c1cf77db1df26ddeabfbe0a87a3d86e8956bd95cc4cf40c59c6810d901803ae`.
Inspection of both original footers shows a normalized path `["v", "host", "name"]`.
For the compatibility sample, the data pages were copied byte for byte and the two leaf parts
in the footer were combined into `["v", "host.name"]`. The footer length and CRC32C were
recomputed. The sample models the older path shape without claiming the 4.1.5 writer emitted it.

The default BE unit tests check the original unsorted file's footer and rewrite the V1 dotted-key
files with compaction. To reproduce the current sorted-key assertion, set
`GTEST_ALSO_RUN_DISABLED_TESTS=1` and run each of the following BE unit test filters separately.

- `VariantColumnWriterReaderTest.DISABLED_HistoricalUnsortedSparseSegmentPreservesPaths`
- `VariantColumnWriterReaderTest.DISABLED_HistoricalUnsortedSparseSegmentPreservesWholeValue`
- `KeepOrPromote/HistoricalSparseCompactionTest.DISABLED_PreservesValues/KeepSparse`
- `KeepOrPromote/HistoricalSparseCompactionTest.DISABLED_PreservesValues/Promote`
