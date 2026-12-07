# FileScannerV2 Scan Pipeline Design

> **Core conclusion:** FileScannerV2 is not primarily about rewriting a file reader. Its purpose is
> to establish stable layer boundaries: Operator/Scheduler owns the control plane, Scanner owns
> query integration and the Split lifecycle, table-reader implementations own table semantics, and format readers
> own physical reads. All optimizations aim to eliminate unnecessary I/O as early as possible,
> control batch cost, preserve consistent semantics across formats, and make state reusable and
> observable.

## 1. Design Goals and Boundaries

FileScannerV2 targets external-data scans. It separates query execution, table-format semantics,
and file-format details into layers that can evolve independently. The design prioritizes durable
boundaries rather than isolated acceleration for a particular format.

### Core goals

- Unify the read pipeline for Parquet, ORC, text, JSON, JNI, and other formats.
- Complete pruning and short-circuit evaluation before file I/O whenever possible.
- Isolate table-level semantics from file-local schemas.
- Reuse heavyweight Scanner state across multiple Splits.
- Maintain consistent resource accounting and Profile conventions.

### Non-goals

- Do not reimplement every file format inside Scanner.
- Do not force every optimization onto every reader.
- Do not expose file-local column positions to the query layer.
- Do not sacrifice error semantics in order to continue execution.
- Do not embed ingestion conversion and validation in Scanner or physical decoders.
  `LoadTableReader` adapts the existing source/destination tuple protocol at the table-reader layer.

> **Design placement rule:** The correct layer for a capability depends on whether it manages the
> query, manages a Split, restores table semantics, or interprets a physical file. Layer boundaries
> take priority over code reuse.

## 2. Overall Architecture

V2 divides the scan pipeline into four layers. Upper layers depend only on stable contracts, while
lower layers may evolve independently for each format.

```mermaid
flowchart TB
    Q[Query Plan and Scan Operator] --> S[Scanner Scheduler and Split Source]
    S --> F[FileScannerV2 Query Integration]
    F --> I[ITableReader Protocol]
    I --> T[NativeTableReader]
    I --> J[JNI / Arrow / Hybrid Readers]
    T --> B[FileReaderFactory]
    B --> N[Native FileReader]
    N --> P[Parquet / ORC / Avro / CSV / Text / JSON]
    J --> C[Paimon / Hudi / JDBC / Trino / MaxCompute]
    F -. "Profile and Resource Accounting" .-> O[Query Observability]
    N -. "FileCache and I/O Statistics" .-> O
```

| Layer | Primary responsibilities | Intentionally isolated concerns |
| --- | --- | --- |
| Operator / Scheduler | Create FileScannerV2, control concurrency, distribute Splits, and apply late Runtime Filters | Does not understand file-schema mapping or interpret format metadata |
| FileScannerV2 | Maintain Scanner lifecycle, advance Splits, connect query context, predict batch size, handle errors, and collect statistics | Does not decode specific formats or implement table-format delete semantics |
| Table-reader implementations | Restore table-level column semantics and manage partition constants, predicates, deletes, Split state, and reader open order | Does not depend on Scanner scheduling |
| Format Reader | Interpret physical formats, metadata, encodings, pages, row groups, and JNI protocols | Does not control query-level concurrency or resource governance |

> **Primary benefit:** Add a new format by extending a reader, add new table semantics by extending
> NativeTableReader, and add query-level governance in Scanner/Operator. Each change remains in the layer
> that owns it.

### Reader contracts and ownership

`ITableReader` is the Scanner-facing execution protocol. Projection annotation is valid before
initialization. `TableReaderRuntime` shares query options, predicate snapshots, partition pruning,
metadata-count eligibility, batch sizing and row accounting. JNI, Lance, Rust and Hybrid readers
inherit that runtime without native file readers, mappers, delete state or condition-cache bitmaps.
The native `NativeTableReader` owns those resources in its file session.

The inheritance tree separates the public protocol from implementation reuse:

```mermaid
classDiagram
    FileScannerV2 --> ITableReader : owns
    ITableReader <|-- TableReaderRuntime
    TableReaderRuntime <|-- NativeTableReader
    TableReaderRuntime <|-- JniTableReader
    TableReaderRuntime <|-- LanceTableReader
    TableReaderRuntime <|-- PaimonRustTableReader
    TableReaderRuntime <|-- HudiHybridReader
    NativeTableReader <|-- HiveReader
    NativeTableReader <|-- IcebergTableReader
    NativeTableReader <|-- LoadTableReader
    HudiHybridReader --> ITableReader : selects child
```

| Base | Ownership and interface responsibility | Extension contract |
| --- | --- | --- |
| `ITableReader` | Stateless Scanner protocol: projection annotation/validation, initialization, split preparation, block output, predicate refresh, refinement, abort, close and cumulative counters | Implement an execution model without exposing physical state to Scanner |
| `TableReaderRuntime` | Query options, shared snapshots, partition values, batch hints, profiles and metadata-count state | Abstract: no `get_block` implementation; derived readers close their own native/JNI/SDK resources before resetting shared state |
| `NativeTableReader` | Current canonical file resource, `FileReader`, `TableColumnMapper`, file Block, delete dependencies and complete condition-cache bitmap | Declare mapping/request/output policy through protected hooks; retain the fixed native opening, batch and cleanup pipeline |

Scanner calls projection annotation and validation **before** `init`, so these hooks use
`ProjectedColumnBuildContext` instead of initialized reader members. It then repeats
`prepare_split` and `get_block` until the split reaches EOF, optionally refreshing predicates at
reader-supported boundaries. An empty filtered/rejected batch does not by itself mean EOF.
`abort_split` discards an incomplete split; `close` releases execution resources explicitly.
Successful repeated cleanup is harmless. Metadata COUNT keeps terminal zero until the next split.

Native extension points have separate responsibilities: `create_file_reader` constructs a reader;
`plan_file_mapping` declares semantic schema and mapper options; `customize_file_scan_request` adds
file-local dependencies, followed by mapper reconciliation and `validate_file_mapping`.
`prepare_output_materializer` runs after physical open; `materialize_output` consumes the current
batch before physical EOF cleanup. Its default calls `finalize_chunk`, including virtual columns
and character bounds. Load overrides output hooks rather than native opening or cleanup.
Profile names and existing debug-point identifiers remain stable when implementation classes move.

`FileReaderFactory` constructs physical decoders for data files, delete files and schema inference.
Its inputs keep schema interpretation (standard, Hive or Iceberg), UUID/spatial representations,
per-file transport/encryption metadata and runtime services separate. Encryption belongs to each
resource; a delete must not inherit the data file's key or filesystem namespace. The prepared file
description remains the canonical physical resource, while the original range retains table identity.

A native file opens in fixed phases: discover its schema, declare a `TableFileMappingPlan`, let
`TableColumnMapper` construct the authoritative mapping/request, add table dependencies and reconcile
the mapping, then open the decoder and prepare the output materializer. Load consumers provide a
materializer without replacing opening or cleanup. EOF, abort and cooperative stop all use the same
physical close protocol; incomplete scans never publish condition-cache entries.

Raw binary output for an annotated spatial field is an explicit file-local binding in
`FileScanRequest`. The mapper resolves its table field once. The Parquet adapter validates that
binding before decoder creation, preserving physical IDs and neighboring timestamp types. There is
no reverse callback from table semantics into a concrete reader's mutable schema.

Physical split support comes from factory capabilities and can be checked without opening a file.
COUNT, MIN/MAX and condition-cache eligibility remain runtime decisions: deletes, casts, residual
expressions, predicate identity and incomplete runtime filters can disable them on a capable format.

## 3. Core Scan Pipeline

One Scanner consumes multiple Splits sequentially. The main pipeline advances through a loop rather
than reconstructing the entire scan object for every file.

```mermaid
sequenceDiagram
    participant O as FileScanOperator
    participant S as ScannerScheduler
    participant X as SplitSource
    participant F as FileScannerV2
    participant T as ITableReader
    participant R as Format Reader
    participant U as Upstream Operator
    O->>S: Create and schedule Scanner
    S->>F: prepare / open
    F->>X: Fetch first or next Split
    X-->>F: Split descriptor and partition values
    S->>F: Refresh late Runtime Filters
    F->>T: prepare split
    alt Split is pruned early
        T-->>F: pruned
        F->>X: Continue with next Split
    else Split must be read
        F->>T: get block
        T->>R: Lazily create and open concrete Reader
        R-->>T: File-local Block
        T-->>F: Table-level Block
        F-->>U: Deliver upstream
        loop Current Split is not finished
            F->>T: get block
            T->>R: read next batch
            T-->>F: Table-level Block
            F-->>U: Deliver upstream
        end
        F->>X: Advance to next Split
    end
```

1. **Selection and scheduling:** Operator selects V2 from feature flags, the scan scenario, and the
   complete format-support matrix. Multiple Scanners dynamically fetch work from one SplitSource.
2. **One-time initialization:** Expressions, projected columns, I/O Context, and the table reader are
   reused throughout the Scanner lifecycle.
3. **Per-Split preparation:** Update only the current file, partition values, delete information,
   and the latest available filters.
4. **Open on demand:** Construct the format reader only when data must actually be read, preserving
   the opportunity for early pruning.
5. **Repeated delivery:** The table reader produces stable table-level Blocks. Scanner then applies the
   common upstream filtering, projection, and statistics path.

> **Core invariant:** Upstream operators always observe table-level column order and types. Split
> transitions, file-schema differences, cache sources, and concrete formats remain hidden below.

## 4. Split Lifecycle and Early Pruning

Split is the most important state-isolation unit in V2. Every transition clears the previous
Split's local state before deciding whether the current Split warrants reader construction.

```mermaid
stateDiagram-v2
    [*] --> FetchSplit
    FetchSplit --> PrepareSplit: Range acquired
    PrepareSplit --> Pruned: Partition predicates reject all rows
    PrepareSplit --> Ready: Read required
    PrepareSplit --> Ignored: Ignorable NOT_FOUND
    Ready --> Reading: First get block
    Reading --> Reading: Return non-empty Block
    Reading --> Finished: Current Split EOF
    Reading --> Ignored: NOT_FOUND while reading
    Pruned --> FetchSplit
    Ignored --> FetchSplit
    Finished --> FetchSplit
    FetchSplit --> [*]: No more Splits or stopped
```

### Why pruning happens during prepare split

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant F as FileScannerV2
    participant T as ITableReader
    participant R as Concrete Reader
    S->>F: Inject latest Runtime Filters
    F->>T: Current Split and latest filter snapshot
    T->>T: Build one-row semantics from partition constants
    T->>T: Select only predicates fully answerable by partitions
    alt All rows are filtered
        T-->>F: Mark Split as pruned
        Note over R: No construction, open, or file I/O
    else Split may contain matches
        T-->>F: Split ready
        F->>T: get block
        T->>R: Create and open Reader
    end
```

### Benefits

- Late Runtime Filters can affect subsequent Splits.
- Unnecessary object-storage requests and metadata reads are avoided.
- Delete-file parsing can also be skipped after pruning.
- All formats share the same Split-pruning semantics.

### Required constraints

- Make a pruning decision only when the current partition values fully determine the expression.
- Conservatively retain a Split when the result cannot be determined.
- Pruning, normal completion, and ignored errors must all advance the finished range consistently.
- Cleanup must cover native, JNI, and hybrid child readers.

## 5. Block Reading and Table-Semantics Restoration

A file reader returns a file-local Block, while query execution requires a table-level Block. V2
models the conversion explicitly so schema evolution, partition columns, and virtual columns do not
leak into format readers.

```mermaid
flowchart LR
    A[Table Projection and Predicates] --> B[Global Column Semantics]
    B --> C[Column Mapper]
    D[File Schema and Local Column Positions] --> C
    E[Partition Values / Defaults / Virtual Columns] --> C
    C --> F[File Scan Request]
    F --> G[Format Reader Reads Required Columns]
    G --> H[File-local Block]
    H --> I[Type Conversion and Nested-Column Reconstruction]
    I --> J[Delete Semantics and Table-level Filtering]
    J --> K[Stable Table-level Block]
```

| Design object | Problem addressed | Optimization enabled |
| --- | --- | --- |
| Global Index | Expressions use stable table-level positions independent of file-column order | Predicates can be relocated for different file schemas |
| Column Mapper | Handles names, positions, field IDs, missing columns, partition columns, and nested projection uniformly | Reads only required physical columns and enables nested-field pruning |
| File Scan Request | Translates table intent into a local request understood by a format reader | Predicate pushdown, lazy materialization, and dictionary/page/row-group pruning |
| Finalize | Restores file columns to the types, order, and virtual semantics required by the query | Upstream layers remain unaware of file-format differences |

> **Tradeoff:** The mapping layer adds orchestration cost, but enables cross-format consistency,
> schema evolution, and fine-grained projection and filter optimizations. It is core V2
> infrastructure.

## 6. Key Optimizations

V2 optimization is a continuous pipeline: eliminate work, control the cost of each remaining unit,
and reuse work already performed.

```mermaid
flowchart TB
    A[Eliminate Irrelevant Splits] --> A1[Runtime Filter Partition Pruning]
    A --> A2[Constant-Predicate Short Circuit]
    B[Eliminate Irrelevant Data] --> B1[Column and Subfield Projection]
    B --> B2[Predicate Pushdown and Format-level Pruning]
    B --> B3[Delete-Semantics Pushdown]
    C[Control Per-batch Cost] --> C1[Small Probe Batch]
    C --> C2[Adapt from Materialized Bytes per Row]
    D[Reuse and Caching] --> D1[Scanner / Reader Reuse Across Splits]
    D --> D2[FileCache]
    D --> D3[Condition Cache and Metadata Cache]
    E[Avoid Materialization] --> E1[COUNT / MIN / MAX Aggregate Pushdown]
```

| Optimization | Design motivation | Key consideration |
| --- | --- | --- |
| Shared SplitSource with dynamic work assignment | Prevent a Scanner from binding to fixed files and reduce long-tail imbalance | Control concurrency by execution resources, not simply by file count |
| Lazy reader open | Allow pruning before remote I/O and format initialization | Define clear state contracts between prepare and read |
| Adaptive batches | A fixed row count cannot bound memory for wide or nested rows | Sample the final table-level Block's bytes per row; use a small probe without history |
| Projection and predicate localization | Translate table intent into the minimum physical read set | Pushdown must not change final query semantics |
| Layered caches | Reuse remote data and stabilize object-storage access cost | Attribute cache sources accurately to local, remote, and peer reads |
| Aggregate pushdown | Avoid data-page materialization when metadata can answer the query | Disable conservatively when filters or deletes may change the result |

> **Optimization rule:** First prove that data need not be read, then decide what must be read, and
> finally optimize how much to read at once. Earlier optimizations usually provide greater benefit
> and require stricter correctness boundaries.

## 7. Format Extension and Hybrid Readers

V2 does not require every data source to use one physical execution mechanism. `ITableReader`
provides the uniform execution protocol. Each split can use `NativeTableReader`, JNI, or a hybrid
reader that dispatches between children while sharing `TableReaderRuntime` behavior.

```mermaid
flowchart TB
    S[Current Split] --> D{Table Format and Split Type}
    D -->|Regular File| N[NativeTableReader]
    D -->|Java Connector| J[JniTableReader]
    D -->|Mixed Splits in One Table| H[Hybrid Reader]
    H --> HN[Native Child]
    H --> HJ[JNI Child]
    N --> U[Uniform Table-level Block]
    J --> U
    HN --> U
    HJ --> U
    P[Pruning State / abort split / Profile] -. "Uniform Contract" .-> N
    P -. "Uniform Contract" .-> J
    P -. "Forward to Active Child" .-> H
```

### Adding a new file format

- Implement schema discovery, reads, and format-level Profile reporting.
- Reuse NativeTableReader mapping, deletes, constants, and finalize logic.
- Register the reader in the format factory and report unsupported operations explicitly.

### Adding a new table format

- Add field identity, historical schema, and delete semantics.
- Select native or JNI execution per Split.
- Ensure state queries and cleanup reach the actual child reader.

All file formats use V2. Reader factories and concrete readers report unsupported formats or
operations explicitly; there is no V1 fallback or scanner-level capability matrix.

## 8. Observability and Failure Semantics

Scan optimization remains maintainable only when costs are visible, sources are distinguishable,
and failure semantics are explicit. V2 provides three complementary views: Query Profile, query
resource context, and global metrics.

Query Profile uses one stable ownership tree:

```text
FileScannerV2
└── TableReader
    └── FileReader
        ├── format-specific reader (ParquetReader, OrcReader, ...)
        └── IO
```

Scanner lifecycle and Split scheduling are charged to `FileScannerV2`; table-schema restoration,
delete handling, and reader lifecycle are charged to the stable `TableReader` profile node; metadata, index, decode, and
materialization are charged to `FileReader` and its format subtree; physical reads, bytes, cache
waits, and remote/local attribution remain under `IO`. Every executable lifecycle path needs a
timer, and cumulative child-reader statistics must be published at batch boundaries as well as
close, so an active slow query never presents an unexplained timing gap.

```mermaid
flowchart LR
    R[FileReader and FileCache Raw Statistics] --> P[Query Profile]
    R --> Q[Query Resource Context]
    R --> M[Doris Metrics]
    P --> P1[Per-query Layer Timings and Counts]
    Q --> Q1[Resource Governance and Local/Remote I/O Attribution]
    M --> M1[Long-term Node Trends]
    C[Condition Cache / Pruning / NOT_FOUND] --> P
    C --> Q
```

| Failure category | Default semantics | Design rationale |
| --- | --- | --- |
| Query cancellation / should stop | Stop Reader and Scanner loops promptly | Propagate the stop signal through I/O Context to avoid further remote-resource use |
| NOT_FOUND | Return an error by default; skip the current Split only when explicitly configured | Clean reader state and update counters before skipping; do not disguise another error as a missing file |
| Schema / decode / delete-semantics error | Fail immediately | These errors can affect result correctness and must not be swallowed defensively |
| Pruning | Complete the current Split normally | Pruning is an optimization result, not an error, and must be observed separately from Empty/NOT_FOUND |

> **Observability rule:** Profile explains why one query is slow, ResourceContext explains what that
> query consumed, and DorisMetrics describes overall node health. Their measurements are related but
> not interchangeable.

## 9. Summary of Design Tradeoffs

| Design choice | Primary benefit | Cost and constraint |
| --- | --- | --- |
| Scanner, table-reader, and format-reader layering | Stable responsibilities, extensible formats, and clear test boundaries | Adds translation and state contracts |
| One Scanner consumes multiple Splits | Reuses expressions, caches, and reader-orchestration state | Requires complete isolation of Split-local state |
| Separate table-global and file-local semantics | Supports schema evolution, field mapping, and complex-column pruning | Makes Column Mapper and finalize logic more complex |
| Prune before opening a reader | Maximizes avoided remote I/O and initialization | Can evaluate only predicates that are safe to decide early |
| Adapt batches from actual bytes | Controls memory peaks for wide and nested rows | Requires an initial probe and uses a dynamic estimate |
| Explicit unsupported-operation errors | Keeps format support at the reader that owns it | New readers must implement the shared contracts before registration |

> **In one sentence:** FileScannerV2 separates whether to read, what to read, how to read, how to
> restore table semantics, and how to account for cost, allowing correctness, performance, and
> extensibility to evolve independently.

## File Load Adapter

Traditional `FileLoadScanNode` plans keep their existing FE and Thrift representation.
`LoadTableReader` derives from `NativeTableReader` and consumes `src_tuple_id`, `required_slots`,
source defaults, pre-filters, destination expressions and strict-mode metadata. It returns the
original destination tuple, so Scanner continues to apply destination conjuncts before its
ordinary output projections.

The base reader receives no destination predicates, aggregate pushdown or condition-cache
snapshot. `LoadNativeTableReader::materialize_output()` invokes base finalization to materialize and validate
the source schema, including path columns, then applies per-record defaults or flexible-update
missing-column marks, source pre-filters, destination expressions and strict/nullability checks.
Avro keeps typed, lexical, and JSON source views for consumers sharing the same source slot.
The JSON view encodes BYTES and FIXED values as hexadecimal strings, including `"0x"` for an empty
value, so nested binary data remains valid JSON without assuming UTF-8.
The base read loop owns file opening, batch progression and EOF, without any load-specific state
or branches. Source schema checks run before the output materializer changes columns or row counts.
`LoadNativeTableReader::customize_file_scan_request()` enables malformed-record rejection before the
physical reader opens. Rejected and unselected rows are counted separately through scanner-local
IOContext counters. Physical text decoders report malformed records through the same rejected-row
channel.

JSON field-presence metadata is separate from NULL values and from the immutable read request.
FileReader reports masks keyed by physical column identity; LoadTableReader translates them using
TableColumnMapper during finalization, before the physical reader closes. Missing keys in a
flexible update are rejected, while omitted values and an omitted sequence-map column retain the
corresponding skip-bitmap marks. A fully rejected batch is not EOF.
Non-line JSON pipes read successive messages until pipe EOF; chunked HTTP buffers are still
combined into one document. File ranges in non-line mode remain single-document inputs.

All file scans, schema inference, file loads, and external row-ID fetches use V2.
`enable_file_scanner_v2` is a deprecated compatibility variable: setting it to false has no effect.
The FE keeps sending true in the existing optional Thrift field for compatibility with older BEs.
Unsupported table formats or reader operations return an error from the concrete reader rather
than selecting another scanner. Arrow IPC stream loads use `LoadTableReader` and the V2 Arrow
stream reader. Historical Push ingestion also uses `LoadTableReader`, and Iceberg position-delete
files are read through a standalone V2 `NativeTableReader`. Load ranges retain FE split boundaries
rather than publishing additional physical children.

## Further Reading

- [FileScannerV2 profiling and pruning PR](https://github.com/apache/doris/pull/65449)
