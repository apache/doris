# Historical VARIANT segments

Keep the data pages and footer of each recorded file intact. These files contain only generated test data.

| File | Producer and data | SHA-256 |
| --- | --- | --- |
| `legacy_v1_doc.dat` | Doris 4.1.5 V1 writer, storage format V2, three doc buckets with a materialization threshold of 1000. | `a8d9392152c731e04112573fd86e33c1b938e83c48adf72273b4b2a4044386b9` |
| `legacy_v1_bucket_sparse.dat` | Same writer and storage format, with one materialized subcolumn and three sparse buckets. | `0fc75606598275df3ef57691aeeca1020a9ac9c6df268e82bccb22bc82da1743` |

The doc and bucket sparse files are the committed segments from the 4.1.5 seed runs of
`regression-test/script/variant_wal_upgrade.py`, with both source tables using
`DUPLICATE KEY(k)` and columns `k INT NOT NULL`, `v VARIANT NULL`, and `tail BIGINT NOT NULL`.
The rows are `(1, {"hot":1,"deep":{"old":"c1"},"arr":[1,null,2]}, 1001)`,
`(2, {"hot":2,"deep":{"old":"c2"}}, 1002)`, and `(3, NULL, 1003)`.
