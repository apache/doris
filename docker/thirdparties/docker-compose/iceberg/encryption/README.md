# Iceberg encryption reference fixtures

The isolated service uses Iceberg 1.12.0 and Parquet Java from the checksum-pinned
reference jars prepared by the stack's `../prepare-jars.sh`. `start.sh` compiles the fixture
classes into the container's temporary directory. Production Doris plugins do
not include these classes.

The existing `/reset` and `/verify` endpoints exercise HMS metadata encryption
with the test KMS. The native delete endpoints use the same HMS, S3 storage and
fixture service:

- `POST /native-deletes/reset` replaces only the dedicated
  `iceberg_encryption_delete_db` tables and their fixture object prefixes.
- `GET /native-deletes/verify` reads the physical files with the Java SDK and
  checks delete application, descriptor keys and actual encrypted footer magic.

`NativeDeleteFixture` creates all eight combinations of plaintext/encrypted data,
position-delete and equality-delete files. Mode bits 1, 2 and 4 identify those
three file kinds. Their public synthetic AES keys and AAD prefixes are distinct.
Each table starts with values 1 through 8; position deletes remove offsets 1 and
6, and the equality delete removes value 5. The remaining values are
`1, 3, 4, 6, 8`.

V2 fixtures keep plaintext metadata with public synthetic StandardKeyMetadata V1
file descriptors. Their V3 counterparts retain the legacy Parquet position deletes
and register a V3 snapshot with the configured test KMS, then rewrite data and
delete manifests through the SDK. The current V3 manifest lists and manifests are
encrypted, and verification checks their table key chain before reading the files.
This fixture arrangement is not a production table-encryption migration workflow.

`test_iceberg_encryption_delete_reader` runs with the deployment read switch off.
It checks ordinary V2 results and rejects encrypted V3 metadata or undeclared
per-file keys before publishing native descriptors. Plain V2 position-delete
metadata remains readable independently of encrypted data/equality files.

The enabled SQL suites launch their own isolated Linux FE/BE child through
`withIcebergEncryptionCluster`. Build compatible local FE and native BE packages
first (`bash build.sh --fe --be`), and make JDK 17, Python 3 and OpenSSL available
on the regression host. The helper accepts either a repository containing
`output/fe` and `output/be`, or a package root containing `fe` and `be`. It uses
the regression repository by default; set the regression configuration property
`icebergEncryptionPackageHome = "/path/to/doris-package"` to use another package.
Packages must include the current native encryption capability and Java plugins.

Set `enableIcebergTest=true` and `enableIcebergEncryptionNativeRead=true` in the
regression configuration. The fixture configures mutual TLS and
`enable_encryption_read=true` in the child, uses isolated ports and metadata,
and stops the child afterward. Keep the regression runner's parent cluster at
the default `enable_encryption_read=false`: the default-off suites deliberately
perform REST V3 plaintext seed writes, which an enabled parent rejects with
`REST_ENCRYPTION_FENCE_UNAVAILABLE`. No production credentials are required.

`test_iceberg_encryption_native_read_integration` runs both HMS and REST catalogs
over the same physical fixtures and
compares SQL against SDK/Spark history and the eight delete-key modes,
with cache, COUNT pushdown, batch planning and pruning toggles. Encrypted metadata
tables are authenticated on FE and sent as bounded, detached row batches with
key metadata removed; native position-deletes use the protected reader path.
Native ranges share a file's column-key storage across byte splits. Encrypted
scan tasks cap estimated retained keys and delete descriptors at 64 MiB, failing
with `ENCRYPTION_PLAN_TOO_LARGE` before resolving more delete footers. Lazy
responses target less than 8 MiB of serialized ranges, and backend queues target
32 MiB of serialized ranges. A range larger than either target travels alone.
The range and its RPC envelope must still fit the transport message limit.
With FE `thrift_server_type=THREADED_SELECTOR`, each range must also fit
the existing 100 MiB minus 64 KiB sender limit.
Producer batches also stop at 8 MiB of estimated connector metadata, including
the split that crosses the threshold; one oversized split can still progress.
Protected eager fragments stop serialization at 64 MiB with `FRAGMENT_TOO_LARGE`;
use batch planning where supported or narrow the scan (native position-deletes
remain synchronous). Authenticated Puffin blocks use an eight-entry, at most
8 MiB plaintext LRU owned by the query's scan operator, keyed by storage and
resolved encryption identity; another query or key must authenticate again.
These budgets do not cap the total FE heap or upstream SDK manifest allocations.

`GET /metadata/verify` counts all fifteen non-position-delete metadata table
types with SDK data tasks for an encrypted V3 and V4 table. SQL compares those
counts with both eager and lazy planning. `GET /objects/state` returns a bounded
ciphertext-object digest and snapshot ID for the dedicated V3 table, allowing
rejected writes and maintenance actions to prove that no objects changed.

`POST /encrypted-dv/reset` creates fourteen V3/V4 tables using the official SDK's
`BaseDVFileWriter`. They cover encrypted Parquet data with encrypted or plaintext
DVs, plaintext Parquet or ORC data with encrypted DVs, and plaintext payloads with
encrypted table metadata. Two DVs share a physical Puffin file, independently keyed
from both data files. `GET /encrypted-dv/verify` validates each live result and
all three historical snapshots with the SDK before SQL comparisons. ORC data
encryption remains unsupported by the pinned SDK; this tests plaintext ORC with
encrypted deletes.
The padded Puffin variant places a real DV eight bytes before the 1 MiB AGS
boundary, so its logical range requires authenticating two ciphertext blocks.
The V4-only variants retain relative encrypted data/DV descriptors and upgrade
an encrypted V3 snapshot to mixed Avro/Parquet manifest history. The reference
reader resolves fixture-relative physical locations before using typed SDK IO.

`POST /pme-variants/reset` creates eight V3/V4 tables with Parquet Java's GCM or
CTR writer, encrypted or signed plaintext footers, and independent column keys
for nested and dotted physical paths. Column keys are wrapped by the disposable
KMS and embedded as opaque producer metadata. `GET /pme-variants/verify` reads
every value with Parquet Java. The native regression installs the matching
fixture provider only in its owned child plugin; it uses the restricted KMS
callback and does not add the provider to production packages.

`POST /pme-evolution/reset` creates matched plaintext/encrypted V3/V4 rich-type
tables containing decimals, binary/fixed/UUID, dates/times/timestamps, nullable
lists/maps/structs, and nullable primitive columns. It renames and promotes
fields without changing IDs, adds a column with an initial default, and changes
day partitioning to bucket partitioning before appending more rows. The SDK
reference verifies the complete records and initial defaults. SQL compares all
mapped columns and exercises physical COUNT, filtering, TopN and joins across
both partition specifications. Iceberg TIME has no Doris mapping, so the SQL
suite checks its explicit rejection for both plaintext and encrypted tables.

`POST /kms-rotation/reset` creates three generations of encrypted data and DVs
for V3 and V4, retaining snapshot tags. Each generation rotates the physical KMS
master key behind a stable alias and rewraps the existing root KEKs while
preserving child-key IDs and properties. Preparation failures must leave the
alias and table metadata unchanged. Alias cutover and the table CAS are
coordinated during quiescent fixture maintenance, with alias rollback on CAS
failure; this does not claim atomic or uninterrupted production rotation.

`GET /kms-rotation/verify` uses a fresh SDK manager and checks all six snapshots
while old master keys are disabled. It also requires direct decryption of each
old wrap to fail. Moto does not enforce disabled state or requested key IDs on
Decrypt; `/kms/runtime` therefore checks DescribeKey state and the requested
key's resolved ARN against the actual Decrypt response before returning bytes.
This explicit mock policy prevents false-positive revocation tests and remains
separate from real AWS IAM acceptance. The native SQL suite repeats history
reads after a genuine child FE process restart and requires new KMS requests.

For warm-cache authorization checks, `/kms/runtime` proxies requests only to the
disposable Moto service configured at startup. `POST /kms/access/deny` revokes
mock decrypt permission without changing the Doris catalog or endpoint;
`POST /kms/access/allow` restores it. `GET /kms/access` reports the state and the
number of decrypt requests. Moto uses signing scopes for routing but does not
validate AWS signatures: this is test fault injection, not AWS IAM acceptance or
a production KMS gateway. Private RPC identities are generated separately at test
time by `generate-tls-fixture.sh`.

`POST /kms/fault/{mode}/{count}/{delay_ms}` injects a bounded number of
`throttle`, `internal` or `credentials` failures. The native suite checks a
single delayed throttle followed by SDK retry, terminal failures and recovery
through the same endpoint. `GET /kms/fault` reports cumulative injected failures;
`POST /kms/fault/clear` restores normal service. These controls share fixture
state, so fault tests and reference verification must run serially.

`POST /benchmark/reset` creates a matched pair of plaintext/encrypted V3 tables,
each with 1,048,576 integer rows in four files, Zstandard compression, 64 KiB row
groups and Bloom filters. `GET /benchmark/verify` checks their row count, sum,
physical file count and independent encrypted file keys with the SDK. These
larger samples exercise row-group boundaries and provide identical writer
settings for cost measurements; timing comparisons still require matching
release builds, explicit cache conditions and a declared regression threshold.
Appending `?files=64` to both benchmark endpoints creates and verifies separate
`benchmark_many_plain_v3` and `benchmark_many_encrypted_v3` tables with the same
1,048,576 rows in 64 independently keyed files. This bounded many-file sample is
for explicit performance/resource acceptance; the default P0 sample stays at
four files.

Encrypted V3/V4 read-only scans may plan lazily when batch planning is enabled.
Encrypted COUNT reads physical rows rather than metadata-only counts. Plaintext
V3/V4 scans retain eager planning to preserve the write-side delete rewrite stash.

The read-only `/rest` fixture exposes its dedicated REST metadata namespace and
the existing metadata/delete namespaces. Native REST tests therefore consume
the exact same encrypted data, manifests, position deletes and equality deletes
as HMS, including independent file keys. They also exercise physical COUNT,
encrypted-write refusal, enabled SQL-cache settings and warm KMS denial/recovery.
The fixture does not implement REST mutations or a production authentication service.

Load-table responses include content-based ETags and return HTTP 304 for matching
`If-None-Match` requests. `GET /rest/access` reports total and encrypted
conditional-response counts. The native suite requires encrypted HTTP 304
responses during KMS denial, followed by successful reads after access is restored.
