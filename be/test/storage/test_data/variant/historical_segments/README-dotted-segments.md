# Historical VARIANT segments

Keep the data pages and footer of each recorded file intact. These files contain only generated test data.

| File | Producer and data | SHA-256 |
| --- | --- | --- |
| `literal_host_name.dat` | Doris 4.1.5, V1 writer, storage format V2, one SQL row with key `1` and `{"host.name":101,"near":5}`. | `5443604cfbe9c0ec0ab079074d3a346cbbadd9e06ea0f8162f21288417e44578` |
| `nested_host_name.dat` | Same writer and schema, with key `1` and `{"host":{"name":201},"near":6}`. | `8f6db1708bdccb91cd274c9fa4d25c7f087eb12b9b3f78b3d4be5536fcf51c92` |
| `single_part_host_name.dat` | Doris 3.1.1 V1 writer. One SQL row with key 1, literal `host.name=101` and `near=5`. | `e4151e54f944277e013cd9887d9e26c5974174217bc974086dca7149af4cb053` |
| `colliding_host_name.dat` | Same 3.1.1 writer. The row contains both literal `host.name=101` and nested `host.name=201`, plus `near=5`. | `1ddeb0343effa47dc6d0b8e1ddb867fa7c1c48fed65e5b2d7e67dd2c5e7a6e58` |

The two 4.1.5 dotted-key files were captured from separate disposable tables. Both use `DUPLICATE KEY(k)` with
`k INT NOT NULL` and `v VARIANT<PROPERTIES("variant_max_subcolumns_count"="0")>`. The
4.1.5 BE executable SHA-256 is `4c1cf77db1df26ddeabfbe0a87a3d86e8956bd95cc4cf40c59c6810d901803ae`.
Inspection of both original footers shows a normalized path `["v", "host", "name"]`.
The 3.1.1 files came directly from the Apache Doris `be-3.1.1` and `fe-3.1.1` amd64 images.
The BE package layer digest is `sha256:2b55e10874c72313386758312b48e1a055066e2bdac5782a30e5acbe0b9912c1`.
The table had columns `k INT NOT NULL, v VARIANT`, a duplicate key on `k`, and auto compaction disabled.
The old footer stores the literal key as `["v","host.name"]`. In the collision file the second
physical shape is `["v","host","name"]`. Both original payloads survive in separate columns.
