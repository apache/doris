# Iceberg encrypted scan wire contract

This is the opt-in native encrypted-read wire contract. The deployment switch,
SDK scheme validation, runtime reader capability and both protected private RPC
channels are required before secret-bearing ranges can leave FE.

## File payload

`PlanNodes.thrift:TFileEncryptionInfo` is a query-scoped secret carrier.
Its optional fields are `1: version`, `2: binary key`, `3: binary aad_prefix`,
and `4: map<i32,binary> column_keys`. Legacy version 1 remains accepted for Parquet.
FE emits version 2 for expanded Parquet PME and authenticated Puffin and Avro AGS1
streams; AGS1 readers require version 2.
The authenticated Parquet footer declares GCM or CTR; metadata always uses GCM,
and signed plaintext footers are verified before metadata or pruning is used.
AAD is binary; do not convert it to text or reconstruct it from the file path.
Each native reader owns independent decryption state.

The optional column map is version-2-only, contains at most 65,536 entries and
uses `(row_group_ordinal << 16) | physical_leaf_ordinal`; each ordinal is in
`[0, 32767]`. Keys contain 16/24/32 bytes and AAD is limited to 64 KiB. Absent
maps retain footer-key encryption. Independent columns require their own key;
missing, extra or malformed entries cannot silently use the footer key.
Puffin and Avro descriptors reject nonempty column maps. Puffin blob ranges and
Avro OCF ranges address logical plaintext alongside the physical encrypted file size.

Each `TIcebergFileDesc` has optional field **14** for the data-file payload.
Each `TIcebergDeleteFileDesc` has optional field **12** for its own payload.
Data and delete files never inherit each other's keys. This also preserves a
plaintext data file with encrypted deletes, and encrypted data with plaintext
deletes. These numbers were checked against master and branches 4.2, 4.1, 4.0
and 3.1; data-file field 13 remains reserved for historical equality-delete schemas.

Absence of the entire payload retains the existing plaintext wire semantics.
Presence requires an explicitly supported version, a 16/24/32-byte key and a
present AAD field, including an empty prefix. Empty structures, missing fields,
invalid key sizes and future versions fail with static classifications:
`INVALID_DESCRIPTOR` or `UNSUPPORTED_VERSION`. They never fall back to plaintext.
Table admission still detects encrypted declarations before file descriptors exist.

Binary and Compact Thrift preserve every byte, including NUL and non-UTF-8 bytes.
Java's existing object serialization also uses explicit Compact Thrift encoding.
These encodings are transport representations, not permission to persist keys.
Never put them in durable plan dumps, persistent caches or audit records.

## Dispatch

`TBackendInfo` optional boolean field **12**, `supports_native_file_encryption`,
reports whether the BE has the native reader and protected private RPC support.
Optional heartbeat field **14**, `native_file_encryption_version`, advertises
the expanded reader version. FE requires version 2 and the existing boolean
within a fresh runtime heartbeat, with no image-persisted proof. Boolean-only
or downgraded heartbeats revoke authorization. FE, BE and connector plugins
are deployed together; no caller capability is added to `TFetchSplitBatchRequest`.

Keyed Parquet ranges use `FORMAT_PARQUET_PME = 22`.
Plaintext ORC data with encrypted deletes uses `FORMAT_ORC_ENCRYPTED_DELETES = 23`;
a direct encrypted ORC data descriptor is rejected. Avro data with any encrypted
input uses `FORMAT_AVRO_ENCRYPTED = 24`, including
plaintext Avro with independently encrypted deletes. Avro ranges additionally require
the fresh `supports_native_avro_reader` heartbeat boolean at field **15**. These
three markers exclude COUNT shortcuts. Avro retains its ordinary OCF split/row-position
coordinates; the AGS1 reader authenticates complete blocks and exposes plaintext size,
while the descriptor and disk File Cache retain trusted ciphertext length and bytes.
Avro does not enable Parquet/ORC physical split refinement. Native
readers validate both marker and descriptor before I/O or COUNT shortcuts.
Shared scan parameters retain their first protected marker after publication;
each range keeps its physical format for mixed Parquet/ORC reader dispatch.
Plaintext wire values and absent descriptors retain their existing behavior.

The pipeline task builder validates assigned file parameters and ranges before
serialization. The direct typed fragment RPC entry has the same restriction.
Each lazy `SplitSource` batch is checked before the FE response is populated.
A rejected lazy batch stops its producers and keeps a terminal failure, including
when the final batch was already drained. Replanned or reassigned attempts repeat
the checks. Errors contain classifications, not payloads. The BE checks both data
and delete payloads before reader selection,
I/O, cache lookup and metadata COUNT handling, even if FE sent an unsupported range.

## Transport prerequisite

Before native reads can open, **both** fragment dispatch from FE to BE and lazy
split responses from FE to BE must have authenticated, confidential transport.
The latter uses the separate BE-to-FE Thrift connection. Every selected endpoint,
including retry targets, must meet this requirement. HTTPS for SQL, catalog or
object storage access does not establish protection of either internal channel.

The OSS providers support opt-in private mutual TLS. Capability proof requires
both fragment and split transports, mandatory trusted peer identities, a running
TLS split listener and fresh capable backends. Unknown custom providers default
to unavailable. The plugin option cannot override missing proof. See the
[deployment contract](iceberg-encryption-read.md#requirements-before-enabling-execution)
and [private RPC TLS configuration](../../../docs/private-rpc-tls.md).

## Diagnostic redaction

Thrift 0.24 does not enforce sensitive annotations. The normal FE generation,
regression-framework generation and C++ generation apply the same narrowly scoped
`gensrc/script/redact_file_encryption.py` transform. A compiler shape mismatch
fails generation. The transform is idempotent and leaves wire field IDs intact. C++ redaction
targets only `TFileEncryptionInfo` inside the generated `PlanNodes_types.cpp`;
other plan descriptors retain their ordinary diagnostic output.

- Generated Java `toString()` and C++ `printTo()` redact the entire carrier,
  including when nested inside scan descriptors and plan parameters.
- C++ `ThriftDebugString` serializes through a debug protocol, so changing
  `printTo()` alone is insufficient. Only supported Binary/Compact wire protocol
  implementations receive the actual fields; diagnostic protocols receive a
  redacted placeholder. Java JSON Thrift protocols behave the same way.
- Generated Java instance fields are transient for reflective diagnostic Gson.
  Thrift explicitly reads/writes the fields, so RPC and existing Java object
  serialization are unchanged. Default Gson and FE's Gson configuration omit the
  carrier fields. Non-wire diagnostic JSON is deliberately unable to restore keys.

Do not log serialized RPC byte strings or manually format key/AAD buffers.
Keys have query-scoped cache and reader ownership. This contract does not promise
deterministic memory zeroization or protected crash dumps.

## Validation

`FileEncryptionInfoTest` covers Java Binary/Compact round trips, distinct data
and delete values, absent payloads, object serialization, nested strings, Gson
and both JSON Thrift protocols. `FileScanEncryptionTest` checks descriptor shape.
FE guard tests cover independent delete kinds, unknown payload versions, shared
parameters across simplified fragments, unavailable target capabilities,
repeated dispatch and rejection before execution. SplitSource tests preserve a terminal
error when a rejected last batch is fetched again.
`FileEncryptionInfoTest` in BE covers binary bytes, key sizes, stream printing,
nested containers, `ThriftDebugString` and JSON; FileScannerV2 has a pre-reader
rejection test. Generator self-tests cover idempotence and compiler drift.

Run the generator checks with:

```sh
python3 gensrc/script/test_redact_file_encryption.py
```

`test_iceberg_encryption_wire_guard` is an external SQL regression. It uses
plaintext v2/v3 tables, then a path-scoped debug point injects synthetic descriptors
at the dispatch/fetch guard. Eighty expected rejections cover data/delete payloads,
invalid/future descriptors, synchronous/streaming scans, count pushdown on/off and
repeated queries. EXPLAIN verifies that v2 actually takes the lazy path while
current v3 planning remains synchronous. Plaintext rows/counts are compared before
and after. This tests protocol enforcement; the real encrypted HMS fixture is separate metadata work.

```sh
bash run-regression-test.sh --run -d external_table_p0/iceberg \
    -s test_iceberg_encryption_wire_guard
```

The standard Iceberg stack and FE debug points must be enabled. No separate
feature-mode variable is needed for the default-off guard suites. The separate
`test_iceberg_encryption_native_read_integration` suite requires the explicitly
enabled deployment and validates real SDK-generated encrypted tables.
