// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.metastore.paimon.jdbc.PaimonJdbcMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.JdbcDriverSupport;
import org.apache.doris.connector.spi.ConnectorBrokerAddress;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ConnectorColumnCategory;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanProfile;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.foundation.format.AvroFileSplitSize;
import org.apache.doris.rpc.HdfsParams;
import org.apache.doris.thrift.TBlobReadProvider;
import org.apache.doris.thrift.TBlobReadResource;
import org.apache.doris.thrift.TColumnType;
import org.apache.doris.thrift.TExpr;
import org.apache.doris.thrift.TExternalSearchRequest;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPaimonBlobResource;
import org.apache.doris.thrift.TPaimonDeletionFileDesc;
import org.apache.doris.thrift.TPaimonFileDesc;
import org.apache.doris.thrift.TPaimonTableDesc;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TTableFormatFileDesc;
import org.apache.doris.thrift.schema.external.TArrayField;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TFieldPtr;
import org.apache.doris.thrift.schema.external.TMapField;
import org.apache.doris.thrift.schema.external.TNestedField;
import org.apache.doris.thrift.schema.external.TSchema;
import org.apache.doris.thrift.schema.external.TStructField;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.mergetree.compact.IntervalPartition;
import org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction;
import org.apache.paimon.operation.DataEvolutionSplitRead;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.rest.RESTToken;
import org.apache.paimon.rest.RESTTokenFileIO;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.PrimaryKeyTableUtils;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.BucketVectorSearchSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.InnerTableScan;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.Splits;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.VectorSearchSplit;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.system.ReadOptimizedTable;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.RowDataToObjectArrayConverter;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Scan plan provider for Paimon tables.
 *
 * <p>Three split paths:
 * <ol>
 *   <li><b>JNI reader</b> (default): Serializes the entire Paimon {@code Split} object.
 *       BE calls back into Paimon Java code via JNI.</li>
 *   <li><b>Native reader</b>: When {@code DataSplit.convertToRawFiles()} succeeds and
 *       all files are eligible ORC/Parquet/Avro files. BE reads files natively.</li>
 *   <li><b>COUNT pushdown</b>: When the query is COUNT(*) and the split has
 *       pre-computed merged row count.</li>
 * </ol>
 *
 * <p><b>Partition pruning (P5-T09): pure predicate pushdown.</b> Only the 4-arg
 * {@link #planScan} is overridden; the engine's 6-arg {@code planScan(..., requiredPartitions)}
 * (the Nereids-pruned partition set) is intentionally NOT overridden. Paimon prunes partitions
 * <em>and</em> data files internally: the Doris filter is converted by
 * {@link PaimonPredicateConverter} and pushed via {@code ReadBuilder.withFilter}, and the Paimon
 * SDK's {@code newScan().plan().splits()} eliminates non-matching partitions/files from those
 * predicates. Partition columns are ordinary columns in Paimon's {@code RowType}, so a partition
 * predicate is just another pushed predicate. This differs from MaxCompute (whose ODPS read
 * session needs explicit {@code PartitionSpec}s and therefore consumes {@code requiredPartitions});
 * for Paimon the engine set would be redundant with the predicate it already pushes. The SPI
 * default chain (6-arg &rarr; 5-arg &rarr; 4-arg) routes correctly with {@code requiredPartitions}
 * dropped. As of B5 the connector emits {@code partition_columns} (see
 * {@code PaimonConnectorMetadata.buildTableSchema}), so FE now treats Paimon tables as partitioned and
 * the Nereids-pruned set feeds FE EXPLAIN ({@code partition=N/M}) only. Because Paimon is fully
 * predicate-driven, this provider returns {@code true} from {@link #ignorePartitionPruneShortCircuit()}:
 * a GENUINE prune-to-zero (FE pruning emptied the partition set) is NOT short-circuited to zero rows but
 * mapped to scan-all, so {@code planScan} re-plans from the pushed predicate. This is load-bearing once a
 * genuine-null partition is rendered as a NON-null sentinel ({@code isNull=false}, master parity): {@code
 * col IS NULL} prunes every partition away at FE, yet the genuine-null rows must still be returned via the
 * pushed predicate (the legacy {@code PaimonScanNode} never consults the FE partition selection). The
 * time-travel pin (empty partition-item map over an empty universe) was already guarded the same way in
 * {@code PluginDrivenScanNode.resolveRequiredPartitions}. None of this affects read-row correctness.
 */
public class PaimonScanPlanProvider implements ConnectorScanPlanProvider {
    static final String BLOB_READ_RESOURCE = "paimon.blob.read_resource";

    private static final Logger LOG = LogManager.getLogger(PaimonScanPlanProvider.class);

    private static final Base64.Encoder BASE64_ENCODER = Base64.getEncoder();

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, String>> MAP_TYPE_REF =
            new TypeReference<Map<String, String>>() {};

    // Session variable name (byte-identical to SessionVariable.FORCE_JNI_SCANNER) surfaced through
    // ConnectorSession.getSessionProperties() (VariableMgr.toMap). When true it is the user/session JNI
    // escape hatch: every native-eligible DataSplit is routed to the JNI reader (legacy
    // PaimonScanNode.getSplits gate, sessionVariable.isForceJniScanner()), bypassing the native
    // readers to dodge native-reader bugs. Default false (legacy default).
    //
    private static final String FORCE_JNI_SCANNER = "force_jni_scanner";
    private static final String PAIMON_FILE_PATH_COL = "__paimon_file_path";
    private static final String PAIMON_ROW_POSITION_COL = "__paimon_row_index";

    @Override
    public ConnectorColumnCategory classifyColumn(String columnName) {
        if (PAIMON_FILE_PATH_COL.equalsIgnoreCase(columnName)
                || PAIMON_ROW_POSITION_COL.equalsIgnoreCase(columnName)) {
            return ConnectorColumnCategory.SYNTHESIZED;
        }
        return ConnectorColumnCategory.DEFAULT;
    }

    // Session variable name (byte-identical to SessionVariable.IGNORE_SPLIT_TYPE) surfaced through the same
    // VariableMgr.toMap channel. A debugging escape hatch to isolate reader bugs: IGNORE_JNI drops every JNI
    // split, IGNORE_NATIVE drops every native split (legacy PaimonScanNode.getSplits). IGNORE_PAIMON_CPP is a
    // documented option but was NEVER consulted by legacy getSplits, so it stays a no-op here (legacy parity).
    // Default NONE, so normal reads are unaffected.
    private static final String IGNORE_SPLIT_TYPE = "ignore_split_type";
    private static final String IGNORE_SPLIT_TYPE_JNI = "IGNORE_JNI";
    private static final String IGNORE_SPLIT_TYPE_NATIVE = "IGNORE_NATIVE";
    static final String SCAN_REUSE_NAMESPACE = "paimon.scan-reuse";

    // FIX-NATIVE-SUBSPLIT (M-3): file-split session vars (byte-identical to SessionVariable.{FILE_SPLIT_SIZE,
    // MAX_INITIAL_FILE_SPLIT_SIZE, MAX_FILE_SPLIT_SIZE, MAX_INITIAL_FILE_SPLIT_NUM, MAX_FILE_SPLIT_NUM}),
    // read via the same VariableMgr.toMap channel as FORCE_JNI_SCANNER. They drive the native
    // sub-split target size, mirroring legacy PaimonScanNode.determineTargetFileSplitSize without
    // importing fe-core SessionVariable/FileSplitter. Defaults below are byte-identical to SessionVariable.
    private static final String FILE_SPLIT_SIZE = "file_split_size";
    private static final String MAX_INITIAL_FILE_SPLIT_SIZE = "max_initial_file_split_size";
    private static final String MAX_FILE_SPLIT_SIZE = "max_file_split_size";
    private static final String MAX_INITIAL_FILE_SPLIT_NUM = "max_initial_file_split_num";
    private static final String MAX_FILE_SPLIT_NUM = "max_file_split_num";
    private static final long DEFAULT_MAX_INITIAL_FILE_SPLIT_SIZE = 32L * 1024 * 1024;
    private static final long DEFAULT_MAX_FILE_SPLIT_SIZE = 64L * 1024 * 1024;
    private static final long DEFAULT_MAX_INITIAL_FILE_SPLIT_NUM = 200L;
    private static final long DEFAULT_MAX_FILE_SPLIT_NUM = 100000L;

    // FIX-SCHEMA-EVOLUTION (B-1a): scan-level prop carrying the base64 TBinaryProtocol-serialized
    // schema dictionary (a throwaway TFileScanRangeParams holding current_schema_id +
    // history_schema_info). getScanNodeProperties builds it from the live table; populateScanLevelParams
    // applies it to the real params. Transport via the props map because getScanPlanProvider() returns a
    // fresh provider per call (no shared instance state between the two SPI methods).
    private static final String SCHEMA_EVOLUTION_PROP = "paimon.schema_evolution";
    // Legacy parity: current_schema_id is the -1 sentinel ("latest"); the current/target schema is
    // also pushed into history_schema_info under this key (PaimonScanNode.doInitialize -> -1L).
    private static final long CURRENT_SCHEMA_ID = -1L;

    // Connector-private scan node property key (the engine never reads it): carries the base64-serialized
    // paimon Table from getScanNodeProperties to populateScanLevelParams, which puts it on the thrift.
    private static final String PROP_SERIALIZED_TABLE = "paimon.serialized_table";
    private static final String PROP_SERIALIZED_TABLE_CACHE_KEY =
            "paimon.serialized_table_cache_key";
    private static final String DORIS_MANIFEST_PARALLELISM_CAP =
            "doris.scan.manifest.parallelism-cap";
    private static final String DORIS_SERIALIZED_SYSTEM_SOURCE = "doris.serialized-system-source";
    private static final String DORIS_SYSTEM_TABLE_TYPE = "doris.system-table-type";
    static final String DORIS_TIMESTAMP_PRECISION_REPAIR = "doris.timestamp-precision-repair";

    private final PaimonCatalogProperties catalogProps;
    private final PaimonCatalogOps catalogOps;
    private final ConnectorContext context;
    // FIX-B-R2-be: connector-level (per-catalog, long-lived) memo of the per-committed-schema-id field
    // read used by the schema-evolution dict (buildSchemaEvolutionParam). Injected by PaimonConnector so
    // it is the SAME instance getMetadata uses (the cached fact (handle,schemaId)->schema fields is shared
    // with the B-MC2 time-travel path). The public 2/3-arg ctors give each provider its OWN fresh memo so
    // the existing construction sites are unchanged (first build = direct read = pre-fix behavior).
    private final PaimonSchemaAtMemo schemaAtMemo;

    // FIX-SCAN-METRICS: per-query stash of the paimon SDK scan diagnostics harvested during planScan, keyed
    // by session queryId. fe-core drains it (collectScanProfiles) right after planScan on the same thread;
    // releaseReadTransaction reclaims any entry a thrown planScan left behind. Bounded to the sync planScan
    // path (paimon never streams), so the CopyOnWriteArrayList value is only ever appended single-threaded.
    private final ConcurrentHashMap<String, List<ConnectorScanProfile>> scanProfileStash = new ConcurrentHashMap<>();

    public PaimonScanPlanProvider(PaimonCatalogProperties catalogProps, PaimonCatalogOps catalogOps) {
        this(catalogProps, catalogOps, null);
    }

    public PaimonScanPlanProvider(PaimonCatalogProperties catalogProps, PaimonCatalogOps catalogOps,
            ConnectorContext context) {
        this(catalogProps, catalogOps, context, new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE));
    }

    PaimonScanPlanProvider(PaimonCatalogProperties catalogProps, PaimonCatalogOps catalogOps,
            ConnectorContext context, PaimonSchemaAtMemo schemaAtMemo) {
        this.catalogProps = catalogProps;
        this.catalogOps = catalogOps;
        this.context = context;
        this.schemaAtMemo = schemaAtMemo;
    }

    /** Test-only: the schema memo this provider was wired with (to pin the connector injection). */
    PaimonSchemaAtMemo schemaAtMemoForTest() {
        return schemaAtMemo;
    }

    /**
     * Reads the {@code force_jni_scanner} session flag from the SPI session properties (forwarded by the
     * engine via {@code VariableMgr.toMap}). When true the JNI escape
     * hatch is engaged: native-eligible DataSplits are routed to JNI (see
     * {@link #shouldUseNativeReader}), bypassing the native readers to dodge native-reader
     * bugs. Default false (legacy default), so normal reads are unaffected. Package-private static for
     * offline unit testing.
     */
    static boolean isForceJniScannerEnabled(ConnectorSession session) {
        if (session == null) {
            return false;
        }
        return Boolean.parseBoolean(session.getSessionProperties().get(FORCE_JNI_SCANNER));
    }

    /**
     * Reads the {@code ignore_split_type} session variable (same {@code VariableMgr.toMap} channel as
     * {@link #isForceJniScannerEnabled}). Returns {@code "NONE"} when the session is absent (offline unit tests)
     * or the variable is unset, matching this file's null-tolerant session-read convention. Only
     * {@code IGNORE_JNI} / {@code IGNORE_NATIVE} carry behavior (skip the matching split type, legacy
     * {@code PaimonScanNode.getSplits}); every other value (incl. {@code NONE} / {@code IGNORE_PAIMON_CPP})
     * is a no-op. Package-private static for offline unit testing.
     */
    static String resolveIgnoreSplitType(ConnectorSession session) {
        if (session == null) {
            return "NONE";
        }
        return session.getSessionProperties().getOrDefault(IGNORE_SPLIT_TYPE, "NONE");
    }

    /**
     * Returns the handle's transient Paimon {@link Table}, reloading it from the catalog seam
     * when the transient reference is null (e.g. after a serialization round-trip across the
     * FE/BE boundary or plan reuse). Delegates to the single sys-aware {@link PaimonTableResolver}
     * shared with the metadata path, so a deserialized SYSTEM handle reloads its own (sys) Table
     * via the 4-arg sys {@link Identifier} instead of silently scanning the base table.
     * Package-private for direct unit testing.
     *
     * <p>NOTE: the reloaded Table may come from a different {@link org.apache.paimon.catalog.Catalog}
     * instance than the one that produced the handle. That is acceptable for this fallback safety
     * net (it is not snapshot-consistent with the handle's originating catalog).
     */
    Table resolveTable(PaimonTableHandle paimonHandle) {
        // M-11: wrap the (possibly remote) reload in executeAuthenticated (D-052) so the scan path's
        // table resolution runs under the FE-injected Kerberos UGI, matching the metadata twin. The
        // transient-table fast path issues no RPC. The FileIO split planning is wrapped separately in
        // planSplits (iceberg fourth-locus parity — the un-wrapped plan-time manifest read is exactly
        // what failed SASL on iceberg's kerberos CI). When there is no context (offline unit tests
        // via the 2-arg ctor), resolve directly — same convention as getScanNodeProperties above.
        try {
            if (context == null) {
                return PaimonTableResolver.resolve(catalogOps, paimonHandle);
            }
            return context.executeAuthenticated(() -> PaimonTableResolver.resolve(catalogOps, paimonHandle));
        } catch (Exception e) {
            throw new RuntimeException("Failed to load Paimon table: " + paimonHandle, e);
        }
    }

    /**
     * Resolves the live {@link Table} for the SCAN path and pins it to the handle's snapshot when
     * the handle carries scan options (set by {@code applySnapshot}'s time-travel / MVCC pin). The
     * pin is applied here (NOT in the metadata {@code resolveTable}) so BOTH the planned splits AND
     * the JNI serialized-table read see the same pinned version, while schema/column/partition
     * metadata reads keep resolving the latest table.
     *
     * <p>{@code Table.copy(dynamicOptions)} layers the paimon scan options (e.g.
     * {@code scan.snapshot-id}) over the resolved table — the same mechanism legacy paimon used.
     */
    Table resolveScanTable(PaimonTableHandle paimonHandle) {
        Table table = resolveTable(paimonHandle);
        if (!paimonHandle.isSystemTable() && PaimonTableDecorators.isChainTable(table)) {
            // A chain table reads a partition its main branch lacks from its snapshot and delta branches.
            // Doris plans neither those partitions nor the chain splits yet, so it would read them as empty.
            throw new DorisConnectorException("Reading Paimon chain table " + paimonHandle.getDatabaseName() + "."
                    + paimonHandle.getTableName() + " (chain-table.enabled) is not supported yet");
        }
        return withBoundSchemaAuthentication(paimonHandle, () -> applyScanOptions(paimonHandle, table));
    }

    private <T> T withBoundSchemaAuthentication(PaimonTableHandle handle, Supplier<T> action) {
        if (context == null || (handle.getScanOptions().isEmpty()
                && PaimonTableOptions.extractCompatible(catalogProps.getRaw()).isEmpty())) {
            return action.get();
        }
        // Historical and statement schema restoration read FileIO after table resolution leaves its scope.
        try {
            return context.executeAuthenticated(action::get);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to restore Paimon statement schema", e);
        }
    }

    private Map<String, String> effectiveScanOptions(PaimonTableHandle handle) {
        Map<String, String> options = handle.getScanOptions();
        // An explicit catalog value may equal latest's value but differ from the historical schema.
        return PaimonScanParams.withCatalogOptions(options,
                PaimonTableOptions.extractCompatible(catalogProps.getRaw()));
    }

    private Table applyScanOptions(PaimonTableHandle paimonHandle, Table table) {
        Map<String, String> scanOptions = effectiveScanOptions(paimonHandle);
        Table finalTable = table;
        if (scanOptions != null && !scanOptions.isEmpty() && !paimonHandle.isSystemTable()) {
            // System wrappers are rebuilt below from their schema-bound source. Copying the wrapper
            // first would time-travel inside the SDK before historical field options can be restored.
            if (table instanceof FileStoreTable
                    && PaimonScanParams.preservesBoundSchema(scanOptions)) {
                // A statement fence owns data visibility, not schema time travel. Reusing Table.copy
                // here would roll schema-only ALTERs back to the data snapshot's older schema.
                finalTable = PaimonScanParams.applyOptionsWithoutTimeTravel(
                        (FileStoreTable) table, scanOptions);
            } else if (PaimonScanParams.isOptionsPin(scanOptions)) {
                // An @options pin owns the whole scan-startup state: applyOptions strips the internal
                // markers and nulls out the absent members of paimon's inherited read-state family, so a
                // scan.mode / tag persisted on the base table cannot leak into this relation's read.
                finalTable = PaimonScanParams.applyOptions(table, scanOptions);
            } else {
                // FIX-INCR-SCAN-RESET: for an @incr read, reapply legacy's null reset of
                // scan.snapshot-id/scan.mode here (the single Table.copy chokepoint shared by both the
                // native/JNI scan path and the JNI serialized-table path) so a stale persisted pin on the
                // base table cannot hijack incremental-between. Non-incremental pins pass through unchanged.
                finalTable = PaimonScanParams.copyWithHistoricalSchema(table,
                        PaimonIncrementalScanParams.applyResetsIfIncremental(scanOptions));
            }
        }
        finalTable = PaimonReaderOptions.runtimeSafeTable(finalTable);
        finalTable = runtimeSafeSystemTable(paimonHandle, finalTable, scanOptions);
        // This is the last common boundary before planning and serialization. Normalize and
        // validate only after relation > catalog > physical precedence is established.
        PaimonReaderOptions.validateEffectiveTable(finalTable);
        return finalTable;
    }

    private Table runtimeSafeSystemTable(
            PaimonTableHandle handle, Table systemTable, Map<String, String> scanOptions) {
        if (!handle.isSystemTable()) {
            return systemTable;
        }
        try {
            Table dataTable = PaimonTableResolver.resolveSystemSource(catalogOps, handle, context);
            // System wrappers hide the fallback pair from instanceof checks. Retain the exact source
            // resolved here so split-limit safety applies after transient handles are reloaded too.
            handle.setSystemTableSource(dataTable);
            return PaimonReaderOptions.runtimeSafeSystemTable(
                    handle.getSysTableName(), systemTable, dataTable, scanOptions);
        } catch (IllegalArgumentException e) {
            // Validation details must reach the SQL boundary so users can correct unsafe table options.
            throw new DorisConnectorException(e.getMessage(), e);
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to validate Paimon system table source", e);
        }
    }

    @Override
    public boolean supportsFileCache() {
        // Paimon reads native sub-splits where it can (see isNativeReadRange), so the BE file cache
        // applies; this preserves the governance paimon catalogs already had.
        return true;
    }

    @Override
    public boolean applyColumnDefaultsOnRead() {
        // Paimon applies a field default when a later write omits that field. It does not reinterpret
        // rows in files written before the field existed; Spark/Paimon returns NULL for those rows.
        return false;
    }

    /**
     * Paimon is predicate-driven: {@code planScan} ignores {@code requiredPartitions} and re-plans through
     * the SDK with the pushed predicate, so a FE prune-to-zero must scan-all rather than short-circuit to
     * zero rows (required for {@code col IS NULL} parity once a genuine-null partition renders as a NON-null
     * sentinel). See the class-level partition-pruning note.
     */
    @Override
    public boolean ignorePartitionPruneShortCircuit() {
        return true;
    }

    /**
     * Which paimon SYSTEM tables honor {@code @incr}. Only views whose reader can serve a commit range
     * qualify: {@code FilesScan} enumerates the LATEST partitions before its range-aware per-partition
     * scan, so it cannot read a range whose partition has since been dropped.
     */
    @Override
    public boolean supportsSystemTableIncrementalRead(String sysTableName) {
        return PaimonScanParams.supportsIncrementalRead(sysTableName);
    }

    /**
     * Which paimon SYSTEM tables honor {@code @options}. A view qualifies only when EVERY row-producing
     * stage observes the selected snapshot; {@code $files} / {@code $buckets} still consult latest
     * metadata internally, so they decline rather than answer a historical question with current data.
     */
    @Override
    public boolean supportsSystemTableOptions(String sysTableName) {
        return PaimonScanParams.supportsOptions(sysTableName);
    }

    /**
     * The distinct scanned partitions among the just-planned ranges (FIX-L12) — restores legacy
     * {@code PaimonScanNode}'s {@code selectedPartitionNum = partitionInfoMaps.size()} (keyed by
     * {@code dataSplit.partition()}) so EXPLAIN {@code partition=N/M} and {@code sql_block_rule} reflect
     * the partitions the paimon SDK actually resolved after manifest/file-stat pruning, not the engine's
     * declared-column Nereids count. The identity is the rendered {@link PaimonScanRange#getPartitionValues()}
     * map — {@code getPartitionInfoMap(table, dataSplit.partition(), tz)}, deterministic and injective per
     * partition within a scan, so distinct maps == distinct native partitions (multiple ranges of one
     * partition de-dup). Returns empty for an unpartitioned table (every range's partition map is empty),
     * so the engine keeps its own count. A partition column whose type is unserializable makes
     * {@code getPartitionInfoMap} drop the whole map to empty too → empty here → engine keeps the (safe,
     * &ge; real) Nereids count. Only counts this provider's own {@link PaimonScanRange} instances.
     */
    @Override
    public OptionalLong scannedPartitionCount(List<ConnectorScanRange> scanRanges) {
        Set<Map<String, String>> distinctPartitions = new HashSet<>();
        for (ConnectorScanRange range : scanRanges) {
            if (range instanceof PaimonScanRange) {
                Map<String, String> partitionValues = range.getPartitionValues();
                if (partitionValues != null && !partitionValues.isEmpty()) {
                    distinctPartitions.add(partitionValues);
                }
            }
        }
        return distinctPartitions.isEmpty()
                ? OptionalLong.empty() : OptionalLong.of(distinctPartitions.size());
    }

    /**
     * Harvest the paimon SDK scan metrics recorded into {@code registry} by {@code scan.plan()} and stash
     * them keyed by the session queryId for fe-core to drain (FIX-SCAN-METRICS). No-op for a blank queryId
     * (offline/no-session) or a scan the SDK recorded no metrics for.
     */
    private void stashScanProfile(ConnectorSession session, Table table, PaimonTableHandle handle,
            PaimonMetricRegistry registry) {
        // Guard a null session (offline unit tests) — production planScan always carries one.
        if (session == null) {
            return;
        }
        String queryId = session.getQueryId();
        if (queryId == null || queryId.isEmpty()) {
            return;
        }
        String scanLabel = "Table Scan (" + handle.getDatabaseName() + "." + handle.getTableName() + ")";
        PaimonScanMetrics.harvest(registry, table.name(), scanLabel).ifPresent(profile ->
                scanProfileStash.computeIfAbsent(queryId, k -> new CopyOnWriteArrayList<>()).add(profile));
    }

    @Override
    public List<ConnectorScanProfile> collectScanProfiles(ConnectorSession session) {
        String queryId = session.getQueryId();
        if (queryId == null || queryId.isEmpty()) {
            return Collections.emptyList();
        }
        List<ConnectorScanProfile> profiles = scanProfileStash.remove(queryId);
        return profiles == null ? Collections.emptyList() : profiles;
    }

    @Override
    public void releaseReadTransaction(String queryId) {
        // Paimon opens no metastore read transaction (it inherits the SPI no-op); this override only reclaims
        // the scan-metrics stash for a query whose planScan threw AFTER harvesting (the normal path drains it
        // via collectScanProfiles). Same queryId fe-core registered the query-finish callback with.
        if (queryId != null && !queryId.isEmpty()) {
            scanProfileStash.remove(queryId);
        }
    }

    /**
     * The scan entry. Of everything on the request, paimon consumes the handle, the columns, the filter and
     * the row limit, and the no-grouping {@code COUNT(*)} signal (FIX-COUNT-PUSHDOWN, which lets a split
     * answer from its precomputed merged row count); the pruned partition set is not consumed by the paimon
     * read path — it is predicate-driven and re-plans through the SDK from the filter.
     */
    @Override
    public List<ConnectorScanRange> planScan(ConnectorSession session, ConnectorScanRequest request) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) request.getTableHandle();
        if (request.getVectorSearch().isPresent()) {
            return planVectorScan(session, request, paimonHandle);
        }
        if (session == null || !session.isExternalScanTaskReuseEnabled()) {
            return planScanInternal(session, request.getTableHandle(), request.getColumns(),
                    request.getFilter(), request.getLimit(), request.isCountPushdown(),
                    request.isAggregatePushdown(),
                    request.allBackendsSupport(PaimonRustReaderSelector.BACKEND_CAPABILITY),
                    request.getCoarseSplitSize());
        }
        if (paimonHandle.isSystemTable()) {
            // System tables resolve their snapshot on the BE and carry deferred side effects
            // (authorized file enumeration); never reuse their planned ranges.
            return planScanInternal(session, request.getTableHandle(), request.getColumns(),
                    request.getFilter(), request.getLimit(), request.isCountPushdown(),
                    request.isAggregatePushdown(),
                    request.allBackendsSupport(PaimonRustReaderSelector.BACKEND_CAPABILITY),
                    request.getCoarseSplitSize());
        }
        // Resolve the table ONCE at the statement scope so both the scan-planning path (here) and
        // the properties path (getScanNodeProperties) observe the SAME table generation. Without
        // this, a no-cache catalog or a schema change between two aliases can give alias A's ranges
        // to alias B's generation-B serialized table.
        Table table = resolveScanTableConsistent(session, paimonHandle);
        long generation = resolvePaimonGeneration(paimonHandle, table);
        // Statement-scoped reuse: within one statement the identical scan (same table, same
        // branch/options pin, same generation, same projection shape, same backend Rust eligibility,
        // same filter, same limit, same aggregate pushdown) plans once and every duplicated relation
        // shares the result. Session variables are constant within a statement and deliberately
        // absent from the key. Every scan of a statement is planned within one plan, so the memo is
        // dropped when planning ends.
        String memoKey = SCAN_REUSE_NAMESPACE + ":" + session.getCatalogId() + ":" + session.getQueryId();
        Map<PaimonScanReuseKey, List<ConnectorScanRange>> scanReuse =
                session.getStatementScope().computeIfAbsentForPlanning(memoKey, () -> new ConcurrentHashMap<>());
        PaimonScanReuseKey reuseKey = new PaimonScanReuseKey(paimonHandle, request, generation);
        return scanReuse.computeIfAbsent(reuseKey,
                key -> Collections.unmodifiableList(planScanInternal(session,
                        request.getTableHandle(), request.getColumns(), request.getFilter(),
                        request.getLimit(), request.isCountPushdown(), request.isAggregatePushdown(),
                        request.allBackendsSupport(PaimonRustReaderSelector.BACKEND_CAPABILITY),
                        request.getCoarseSplitSize(), table)));
    }

    @Override
    public Optional<ConnectorVectorSearch> prepareVectorSearch(ConnectorSession session,
            ConnectorTableHandle handle, ConnectorVectorSearch search, Set<String> backendCapabilities) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        Map<String, String> scanOptions = effectiveScanOptions(paimonHandle);
        if (paimonHandle.isSystemTable() || paimonHandle.isForceJni()
                || scanOptions.containsKey("incremental-between")
                || scanOptions.containsKey("incremental-between-timestamp")
                || scanOptions.containsKey(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key())
                || scanOptions.containsKey(CoreOptions.SCAN_CREATION_TIME_MILLIS.key())
                || PaimonScanParams.getPinnedFileCreationTime(scanOptions).isPresent()) {
            return Optional.empty();
        }
        Table resolved = resolveScanTableConsistent(session, paimonHandle);
        if (!(resolved instanceof FileStoreTable)) {
            return Optional.empty();
        }
        FileStoreTable table = (FileStoreTable) resolved;
        PaimonRustReaderSelector selector = new PaimonRustReaderSelector(session,
                backendCapabilities.contains(PaimonRustReaderSelector.BACKEND_CAPABILITY), table,
                rustStorageProperties(),
                usesFallbackRead(table, paimonHandle), false, false);
        if (!selector.canPlanVectorSearch()) {
            return Optional.empty();
        }
        if ("true".equalsIgnoreCase(catalogProps.getRaw().get("paimon.resolving-file-io.enabled"))
                || "true".equalsIgnoreCase(table.options().get("resolving-file-io.enabled"))) {
            return Optional.empty();
        }
        return withSchemaHistoryAuthentication(() -> PaimonVectorSearch.prepare(table, search,
                () -> compatibleVectorSchema(session, paimonHandle, table, search)).filter(prepared -> {
                    if (prepared.isTableFunction()
                            || PaimonScanParams.isPinnedEmptyScan(effectiveScanOptions(paimonHandle))) {
                        return true;
                    }
                    String column = prepared.getRequest().getSearchQuery().getVectorSearch().getColumn();
                    int fieldId = table.rowType().getFields().get(table.rowType().getFieldIndex(column)).id();
                    return PaimonVectorSearch.hasSqlCoverage(
                            fieldId, table.coreOptions().primaryKeyVectorIndexType(column),
                            vectorBuckets(session, paimonHandle, table, prepared));
                }));
    }

    boolean compatibleVectorSchema(ConnectorSession session, PaimonTableHandle handle,
            FileStoreTable table, ConnectorVectorSearch search) {
        String column = search.getRequest().getSearchQuery().getVectorSearch().getColumn();
        Supplier<Boolean> validate = () -> PaimonVectorSearch.compatibleSchemaHistory(
                table, column, search.isTableFunction());
        if (session.getStatementScope() == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return validate.get();
        }
        Map<PaimonVectorSchemaKey, Boolean> history = session.getStatementScope().computeIfAbsentForPlanning(
                SCAN_REUSE_NAMESPACE + ":vector-schema:" + session.getCatalogId() + ":" + session.getQueryId(),
                ConcurrentHashMap::new);
        return history.computeIfAbsent(new PaimonVectorSchemaKey(
                new PaimonTableResolutionKey(handle, effectiveScanOptions(handle)), table.schema().id(),
                column.toLowerCase(Locale.ROOT), search.isTableFunction()), ignored -> validate.get());
    }

    private record PaimonVectorSchemaKey(PaimonTableResolutionKey table, long schemaId,
            String column, boolean tableFunction) {
    }

    @Override
    public void populateVectorSearchParams(TFileScanRangeParams params, ConnectorVectorSearch search,
            List<TExpr> prefilter) {
        TExternalSearchRequest wire = search.getRequest();
        wire.getPaimonOptions().setPrefilter(prefilter);
        if (wire.isSetVectorSearchOptions() && wire.getVectorSearchOptions().isSetUseIndex()
                && !wire.getVectorSearchOptions().isUseIndex()) {
            params.setPaimonTableDesc(vectorTableDescriptor(params.getPaimonTableDesc(), false));
        }
        params.setExternalSearchRequest(wire);
    }

    static TPaimonTableDesc vectorTableDescriptor(TPaimonTableDesc descriptor, boolean useIndex) {
        if (useIndex) {
            return descriptor;
        }
        // FULL/FAST is read from the table schema, not the vector builder's options.
        TPaimonTableDesc exact = descriptor.deepCopy();
        TableSchema schema = JsonSerdeUtil.fromJson(
                descriptor.getSchemaJson(), TableSchema.class);
        Map<String, String> options = new HashMap<>(schema.options());
        options.put("vector-index.search-mode", "full");
        exact.setSchemaJson(JsonSerdeUtil.toJson(schema.copy(options)));
        return exact;
    }

    private List<ConnectorScanRange> planVectorScan(ConnectorSession session, ConnectorScanRequest request,
            PaimonTableHandle handle) {
        ConnectorVectorSearch search = prepareVectorSearch(session, handle, request.getVectorSearch().get(),
                request.getBackendCapabilities()).orElseThrow(() ->
                        new IllegalArgumentException("Paimon vector search is not supported for this scan"));
        if (PaimonScanParams.isPinnedEmptyScan(effectiveScanOptions(handle))) {
            return Collections.emptyList();
        }
        FileStoreTable table = (FileStoreTable) resolveScanTableConsistent(session, handle);
        boolean useIndex = !search.getRequest().isSetVectorSearchOptions()
                || !search.getRequest().getVectorSearchOptions().isSetUseIndex()
                || search.getRequest().getVectorSearchOptions().isUseIndex();
        return readVectorRanges(session, handle, table, vectorBuckets(session, handle, table, search), useIndex);
    }

    private List<BucketVectorSearchSplit> vectorBuckets(ConnectorSession session, PaimonTableHandle handle,
            FileStoreTable table, ConnectorVectorSearch search) {
        Supplier<List<BucketVectorSearchSplit>> plan = () -> withSchemaHistoryAuthentication(() -> {
            List<org.apache.paimon.predicate.Predicate> predicates = search.getFilter()
                    .map(filter -> new PaimonPredicateConverter(table.rowType()).convert(filter))
                    .orElse(Collections.emptyList());
            PartitionPredicate partitionFilter = PartitionPredicate.splitPartitionPredicatesAndDataPredicates(
                    predicates, table.rowType(), table.partitionKeys()).getLeft().orElse(null);
            List<BucketVectorSearchSplit> buckets = new ArrayList<>();
            for (VectorSearchSplit split : table.newBatchVectorSearchBuilder()
                    .withVectorColumn(search.getRequest().getSearchQuery().getVectorSearch().getColumn())
                    .withPartitionFilter(partitionFilter).newVectorScan().scan().splits()) {
                if (!(split instanceof BucketVectorSearchSplit)) {
                    throw new IllegalArgumentException("Unexpected Paimon vector split: " + split.getClass());
                }
                buckets.add((BucketVectorSearchSplit) split);
            }
            return Collections.unmodifiableList(buckets);
        });
        if (session.getStatementScope() == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return plan.get();
        }
        // Admission and execution must inspect the same pinned bucket plan. Reuse only within this
        // statement, independently of the optional ordinary-scan task cache.
        String memoKey = SCAN_REUSE_NAMESPACE + ":vector-buckets:"
                + session.getCatalogId() + ":" + session.getQueryId();
        Map<PaimonVectorPlanKey, List<BucketVectorSearchSplit>> plans = session.getStatementScope()
                .computeIfAbsentForPlanning(memoKey, () -> new ConcurrentHashMap<>());
        PaimonVectorPlanKey key = new PaimonVectorPlanKey(
                new PaimonTableResolutionKey(handle, effectiveScanOptions(handle)),
                resolvePaimonGeneration(handle, table), table.schema().id(),
                search.getRequest().getSearchQuery().getVectorSearch().getColumn(), search.getFilter());
        return plans.computeIfAbsent(key, ignored -> plan.get());
    }

    private record PaimonVectorPlanKey(PaimonTableResolutionKey table, long snapshotId, long schemaId,
            String column, Optional<ConnectorExpression> filter) {
    }

    List<ConnectorScanRange> readVectorRanges(ConnectorSession session, PaimonTableHandle handle,
            FileStoreTable table, List<BucketVectorSearchSplit> buckets, boolean useIndex) {
        return withSchemaHistoryAuthentication(() -> {
            List<ConnectorScanRange> ranges = new ArrayList<>();
            // Exact search still decodes keys from the same positional files.
            validateRowLayouts(table, handle, buckets.stream().map(BucketVectorSearchSplit::dataSplit).toList());
            for (BucketVectorSearchSplit planned : buckets) {
                BucketVectorSearchSplit bucket = planned;
                if (!useIndex) {
                    bucket = new BucketVectorSearchSplit(bucket.dataSplit(), Collections.emptyList(),
                            bucket.rowRangesByFile());
                }
                DataOutputSerializer out = new DataOutputSerializer(256);
                try {
                    bucket.serialize(out);
                } catch (IOException e) {
                    throw new RuntimeException("Failed to serialize Paimon vector split", e);
                }
                DataSplit data = bucket.dataSplit();
                if (PaimonRustReaderSelector.splitHasExternalFiles(data)
                        || (PaimonRustReaderSelector.splitHasOrcFile(data) && table.schema().fields().stream()
                                .anyMatch(field -> PaimonRustReaderSelector.containsTimestampLtz(field.type())))) {
                    throw new IllegalArgumentException("Unsupported storage layout for Paimon vector search");
                }
                ranges.add(new PaimonScanRange.Builder()
                        .fileFormat(dataSplitFileFormat(data,
                                table.options().getOrDefault(CoreOptions.FILE_FORMAT.key(), "orc")))
                        .vectorSplit(out.getCopyOfBuffer(), data.snapshotId() + ":" + data.bucketPath())
                        .partitionValues(getPartitionInfoMap(table, data.partition(), session.getTimeZone()))
                        .selfSplitWeight(computeSplitWeight(data))
                        .targetSplitSize(resolveSplitWeightDenominator(session)).bucket(data.bucket()).build());
            }
            return ranges;
        });
    }

    private long resolvePaimonGeneration(PaimonTableHandle handle, Table table) {
        Map<String, String> scanOptions = effectiveScanOptions(handle);
        if (PaimonScanParams.isPinnedEmptyScan(scanOptions)) {
            return -1L;
        }
        String pinnedSnapshotId = scanOptions.get(CoreOptions.SCAN_SNAPSHOT_ID.key());
        if (pinnedSnapshotId != null) {
            // The resolved handle already owns this scan's immutable data identity. Re-reading the
            // table's live latest pointer here would both add remote I/O for every alias and make two
            // aliases pinned to the same snapshot miss reuse when a later commit advances latest.
            return Long.parseLong(pinnedSnapshotId);
        }
        if (catalogOps == null) {
            return -1L;
        }
        if (context == null) {
            return catalogOps.latestSnapshotId(table).orElse(-1L);
        }
        try {
            return context.executeAuthenticated(() -> catalogOps.latestSnapshotId(table).orElse(-1L));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to resolve latest Paimon snapshot", e);
        }
    }

    /** Resolve one data table for each full relation identity in a statement. */
    Table resolveScanTableConsistent(ConnectorSession session, PaimonTableHandle paimonHandle) {
        if (paimonHandle.isSystemTable()) {
            // System-table split planning deliberately bypasses reuse. Keep its wrapper and the
            // source generation retained on this handle together on the properties path too.
            return resolveScanTable(paimonHandle);
        }
        if (session != null && session.isExternalScanTaskReuseEnabled()
                && session.getStatementScope() != null
                && session.getStatementScope() != ConnectorStatementScope.NONE) {
            String memoKey = SCAN_REUSE_NAMESPACE + ":tables:"
                    + session.getCatalogId() + ":" + session.getQueryId();
            Map<PaimonTableResolutionKey, Table> tables = session.getStatementScope().computeIfAbsent(
                    memoKey, () -> new ConcurrentHashMap<>());
            PaimonTableResolutionKey key = new PaimonTableResolutionKey(
                    paimonHandle, effectiveScanOptions(paimonHandle));
            return tables.computeIfAbsent(key, ignored -> resolveScanTable(paimonHandle));
        }
        return resolveScanTable(paimonHandle);
    }

    /**
     * Enumerate the read splits — {@code scan.plan()} reads paimon's snapshot/manifest files remotely —
     * inside the auth context when present, the scan-side twin of {@link #resolveTable}'s wrap and the
     * paimon mirror of iceberg's fourth Kerberos locus: on a Kerberos filesystem catalog the plugin bundles
     * hadoop child-first, so the planning thread's FileIO reads the PLUGIN's UserGroupInformation copy,
     * which only the plugin-side doAs ({@code TcclPinningConnectorContext}) logs in — un-wrapped, the
     * plan-time manifest read hits secured HDFS as SIMPLE (iceberg CI proof:
     * test_iceberg_hadoop_catalog_kerberos SELECT failing SASL at exactly this point). Paimon's shared
     * manifest-reader pool reuses the FileSystem paimon cached at first (authenticated) touch — paimon's
     * cache is not UGI-keyed — so the thread-level wrap carries to parallel manifest reads. No live paimon
     * kerberos e2e gates this (parity/defence, same footing as the TcclPinningConnectorContext port); a
     * {@code null} context (offline unit tests) plans directly.
     */
    private List<Split> planSplits(TableScan scan) {
        if (context == null) {
            return scan.plan().splits();
        }
        try {
            return context.executeAuthenticated(() -> scan.plan().splits());
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to plan paimon splits, error message is:" + e.getMessage(), e);
        }
    }

    /**
     * Plans the splits of a {@code scan.file-creation-time-millis} / fallback
     * {@code scan.creation-time-millis} read. Paimon's own file-creation scanner consults LATEST lazily,
     * which would re-race the snapshot the relation was bound at; so the resolution replaced the live
     * lookup with a fixed {@code scan.snapshot-id} and carried the creation-time threshold as an internal
     * marker, and this method reads that pinned snapshot directly with the threshold as a manifest-entry
     * filter.
     *
     * <p>Reading through {@code SnapshotReader} bypasses {@code DataTableBatchScan}, so
     * {@link #preserveBatchScanFilters} re-applies the correctness filters that scan would have added.
     */
    private List<Split> planFileCreationTimeSplits(
            Table table,
            Map<String, String> pinnedOptions,
            List<org.apache.paimon.predicate.Predicate> predicates,
            long fileCreationTime) {
        if (!(table instanceof FileStoreTable)) {
            throw new DorisConnectorException("Paimon file-creation OPTIONS require a data table.");
        }
        FileStoreTable fileStoreTable = (FileStoreTable) table;
        String pinnedSnapshotId = table.options().get(CoreOptions.SCAN_SNAPSHOT_ID.key());
        if (pinnedSnapshotId == null) {
            throw new DorisConnectorException(
                    "Paimon file-creation OPTIONS resolved without a pinned snapshot.");
        }
        SnapshotReader snapshotReader = fileStoreTable.newSnapshotReader()
                .withMode(ScanMode.ALL)
                .withSnapshot(Long.parseLong(pinnedSnapshotId))
                .withManifestEntryFilter(entry -> entry.file().creationTimeEpochMillis() >= fileCreationTime);
        preserveBatchScanFilters(fileStoreTable, snapshotReader);
        predicates.forEach(snapshotReader::withFilter);
        if (context == null) {
            return snapshotReader.read().splits();
        }
        try {
            return context.executeAuthenticated(() -> snapshotReader.read().splits());
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to plan paimon file-creation splits, error message is:" + e.getMessage(), e);
        }
    }

    /**
     * Re-applies the correctness filters {@code DataTableBatchScan} would have added, for the direct
     * {@link SnapshotReader} path above: level-0 skipping plus value filtering on deletion-vector /
     * first-row tables, and real-bucket-only reads on a postponed-bucket table. Without them the direct
     * read returns rows the ordinary batch scan would have merged away.
     */
    private void preserveBatchScanFilters(FileStoreTable table, SnapshotReader snapshotReader) {
        CoreOptions options = table.coreOptions();
        if (!table.primaryKeys().isEmpty()
                && options.batchScanSkipLevel0()
                && options.toConfiguration().get(CoreOptions.BATCH_SCAN_MODE) == CoreOptions.BatchScanMode.NONE) {
            snapshotReader.withLevelFilter(level -> level > 0).enableValueFilter();
        }
        if (options.bucket() == BucketMode.POSTPONE_BUCKET) {
            snapshotReader.onlyReadRealBuckets();
        }
    }

    /**
     * Whether this scan is an {@code @incr} read of the {@code $binlog} system table. Detected from the
     * handle (the system-table name) plus the resolved pin (the {@code incremental-between*} keys the
     * {@code @incr} resolution produced), because the connector never sees the raw scan-param clause.
     */
    private boolean isIncrementalBinlogScan(PaimonTableHandle handle, Map<String, String> scanOptions) {
        if (!handle.isSystemTable()
                || !PAIMON_BINLOG_SYSTEM_TABLE.equalsIgnoreCase(handle.getSysTableName())) {
            return false;
        }
        return scanOptions != null
                && (scanOptions.containsKey("incremental-between")
                        || scanOptions.containsKey("incremental-between-timestamp"));
    }

    private static void validateMetadataColumnReader(ConnectorSession session,
            PaimonTableHandle handle, boolean requiresMetadataColumns) {
        if (!requiresMetadataColumns) {
            return;
        }
        if (handle.isForceJni() || isForceJniScannerEnabled(session)) {
            throw new DorisConnectorException(
                    "Paimon metadata columns are only supported by FileScannerV2 native Parquet/ORC/Avro "
                            + "reader; actual reader is JNI");
        }
    }

    private static void validateMetadataColumnReader(boolean requiresMetadataColumns,
            boolean nativeReader) {
        if (requiresMetadataColumns && !nativeReader) {
            throw new DorisConnectorException(
                    "Paimon metadata columns are only supported by FileScannerV2 native Parquet/ORC/Avro "
                            + "reader; actual reader is JNI");
        }
    }

    private List<ConnectorScanRange> planScanInternal(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter,
            long limit,
            boolean countPushdown,
            boolean aggregatePushdown,
            boolean backendsSupportRust, long coarseSplitSize) {
        return planScanInternal(session, handle, columns, filter, limit, countPushdown,
                aggregatePushdown, backendsSupportRust, coarseSplitSize,
                resolveScanTable((PaimonTableHandle) handle));
    }

    private List<ConnectorScanRange> planScanInternal(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter,
            long limit,
            boolean countPushdown,
            boolean aggregatePushdown,
            boolean backendsSupportRust,
            long coarseSplitSize, Table table) {

        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        boolean requiresMetadataColumns = requiresMetadataColumns(columns);
        validateMetadataColumnReader(session, paimonHandle, requiresMetadataColumns);
        Map<String, String> pinnedOptions = paimonHandle.getScanOptions();
        boolean optionsPin = PaimonScanParams.isOptionsPin(pinnedOptions);
        if (countPushdown && isIncrementalBinlogScan(paimonHandle, pinnedOptions)) {
            // A binlog reader packs an UPDATE_BEFORE/UPDATE_AFTER pair into ONE logical row, so a
            // DataSplit's physical merged row count is not a valid COUNT(*) for this relation. Veto the
            // engine's table-level count pushdown rather than answer with the physical count.
            countPushdown = false;
        }
        if (PaimonScanParams.isPinnedEmptyScan(pinnedOptions)) {
            // Every latest fence, including a plain relation, preserves an empty table as statement
            // state so a commit between binding and split planning cannot appear mid-statement.
            return Collections.emptyList();
        }
        Optional<Long> fileCreationTime = optionsPin
                ? PaimonScanParams.getPinnedFileCreationTime(pinnedOptions)
                : Optional.empty();

        // Metadata predicates must be evaluated against actual rows. A merged-row-count range has no
        // file path or physical row positions, so it cannot satisfy the predicate correctly.
        // A residual may survive even when no predicate converts. Never collapse its input splits.
        if (requiresMetadataColumns || filter.isPresent()) {
            countPushdown = false;
        }

        // Build predicates from filter expression
        RowType rowType = table.rowType();
        List<org.apache.paimon.predicate.Predicate> predicates = Collections.emptyList();
        // Paimon can cast historical timestamp statistics with the current precision while planning
        // splits. Keep these predicates as Doris residuals so an old file cannot be pruned before JNI
        // widens and repairs its timestamp values.
        if (filter.isPresent()) {
            PaimonPredicateConverter converter = predicateConverter(
                    session, table, paimonHandle);
            predicates = converter.convert(filter.get());
        }

        // Build column projection
        List<String> fieldNames = rowType.getFieldNames().stream()
                .map(String::toLowerCase)
                .collect(Collectors.toList());
        int[] projected = columns.stream()
                .filter(c -> c instanceof PaimonColumnHandle)
                .map(PaimonColumnHandle.class::cast)
                .filter(c -> !c.isMetadataColumn())
                .mapToInt(c -> fieldNames.indexOf(
                        c.getName().toLowerCase()))
                .filter(i -> optionsPin || i >= 0)
                .toArray();
        Set<String> projectedNames = columns.stream().map(PaimonColumnHandle.class::cast)
                .map(PaimonColumnHandle::getName)
                .map(name -> name.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
        boolean hasBlobProjection = rowType.getFields().stream().anyMatch(field ->
                projectedNames.contains(field.name().toLowerCase(Locale.ROOT))
                        && PaimonBlobScanPlanner.containsBlob(field.type()));
        List<Integer> blobDescriptorFieldIds = hasBlobProjection && !paimonHandle.isForceJni()
                && !isForceJniScannerEnabled(session) && !usesFallbackRead(table, paimonHandle)
                ? PaimonBlobScanPlanner.descriptorFieldIds(table, projectedNames) : Collections.emptyList();
        boolean hasVariantProjection = Arrays.stream(projected)
                .filter(index -> index >= 0)
                .anyMatch(index -> containsVariant(rowType.getTypeAt(index)));

        // FIX-L14: honor the ignore_split_type debugging escape hatch (legacy PaimonScanNode.getSplits):
        // IGNORE_JNI drops JNI splits (nonDataSplit + DataSplit-JNI arms), IGNORE_NATIVE drops native splits.
        // The COUNT(*) arm is never dropped. The deprecated IGNORE_PAIMON_CPP compatibility value stays
        // a no-op. Read once here so discarded JNI splits bypass carrier compatibility checks.
        String ignoreSplitType = resolveIgnoreSplitType(session);
        boolean ignoreJni = IGNORE_SPLIT_TYPE_JNI.equals(ignoreSplitType);
        boolean ignoreNative = IGNORE_SPLIT_TYPE_NATIVE.equals(ignoreSplitType);

        if (optionsPin && Arrays.stream(projected).anyMatch(index -> index < 0)) {
            // Only an @options read can bind against a schema the scan table does not have: its snapshot
            // is chosen per relation, so a column bound from one version may be absent from the version
            // this scan resolves. Dropping it (what the filter above does for every other path, where the
            // two schemas agree by construction) would silently shift every later projection index by one
            // and hand BE the wrong column. Fail loud instead.
            throw new DorisConnectorException("Paimon scan schema does not contain all bound Doris columns.");
        }

        // Call Paimon SDK
        ReadBuilder readBuilder = table.newReadBuilder();
        if (!predicates.isEmpty()) {
            readBuilder.withFilter(predicates);
        }
        if (projected.length > 0) {
            readBuilder.withProjection(projected);
        }
        if (limit > 0 && limit <= Integer.MAX_VALUE
                && filter.isEmpty()
                && fileCreationTime.isEmpty()
                && hasTrustworthyLimitAccounting(table)
                && !usesFallbackRead(table, paimonHandle)
                && !ignoreJni
                && !ignoreNative) {
            // Only append-only FileStore manifests count final output rows: format tables count
            // files, while primary-key metadata may count deletes that its reader later removes.
            // Ignore routing happens after planning, so pruning first could discard every retained
            // split and hide rows from the non-ignored reader path.
            readBuilder.withLimit((int) limit);
        }
        TableScan scan = readBuilder.newScan();
        // FIX-SCAN-METRICS: attach a metric registry so scan.plan() records its ScanMetrics (manifest cache
        // hit/miss, scan durations, table files skipped/resulted), then harvest them below — restores the
        // legacy PaimonScanNode scan-metrics profile. InnerTableScan.withMetricRegistry is a real body on the
        // AbstractDataTableScan a data table returns; other scan types keep the no-op default (no metrics).
        PaimonMetricRegistry metricRegistry = new PaimonMetricRegistry();
        if (scan instanceof InnerTableScan) {
            scan = ((InnerTableScan) scan).withMetricRegistry(metricRegistry);
        }
        List<Split> paimonSplits = fileCreationTime.isPresent()
                ? planFileCreationTimeSplits(table, pinnedOptions, predicates, fileCreationTime.get())
                : planSplits(scan);
        boolean incrementalRead = pinnedOptions.containsKey("incremental-between")
                || pinnedOptions.containsKey("incremental-between-timestamp");
        boolean audit = "audit_log".equals(paimonHandle.getSysTableName());
        FileStoreTable source = backendsSupportRust && !requiresMetadataColumns && !hasBlobProjection
                ? rustSource(session, table, paimonHandle) : null;
        Set<Integer> readFieldIds = scanReadFieldIds(rowType, columns, filter);
        PaimonRustReaderSelector rustReaderSelector = source != null
                ? new PaimonRustReaderSelector(session, backendsSupportRust,
                        source, rustStorageProperties(),
                        usesFallbackRead(table, paimonHandle), incrementalRead, hasVariantProjection,
                        // Audit and read-optimized views preserve physical field IDs
                        // even when synthetic columns change their positions.
                        projected.length > 0 ? readFieldIds : Set.of())
                : null;

        // An append-only main branch can fall back to a primary-key branch. Use the
        // branch that produced the split for both delete statistics and Row layout.
        Table keySource = usesFallbackRead(table, paimonHandle)
                ? withSchemaHistoryAuthentication(() -> resolveTimestampHistoryTable(table, paimonHandle)) : null;
        java.util.function.Function<Split, Table> splitSource = split -> keySource instanceof FileStoreTable pair
                ? legacyOrcSplitTable(pair, split) : table;
        if (paimonSplits.stream().anyMatch(split -> indexedRowSplit(split)
                && !splitSource.apply(split).primaryKeys().isEmpty()
                && (audit || !(split instanceof IndexedSplit indexed) || rustReaderSelector == null
                        || !rustReaderSelector.canRead(normalizePrimaryKeySplit(indexed.dataSplit()))))) {
            // Rust can consume exact positions. Java needs a KV scan instead. Preserve the
            // statement schema even when an ALTER is newer than the pinned data snapshot.
            stashScanProfile(session, table, paimonHandle, metricRegistry);
            metricRegistry = new PaimonMetricRegistry();
            Table unindexed = withSchemaHistoryAuthentication(() -> withoutRowIndex(table, paimonHandle));
            ReadBuilder plain = unindexed.newReadBuilder();
            if (!predicates.isEmpty()) {
                plain.withFilter(predicates);
            }
            if (projected.length > 0) {
                plain.withProjection(projected);
            }
            TableScan plainScan = plain.newScan();
            if (plainScan instanceof InnerTableScan inner) {
                plainScan = inner.withMetricRegistry(metricRegistry);
            }
            paimonSplits = planSplits(plainScan);
        }
        validateRowLayouts(table, paimonHandle, paimonSplits);
        stashScanProfile(session, table, paimonHandle, metricRegistry);

        String defaultFileFormat = table.options().getOrDefault(
                CoreOptions.FILE_FORMAT.key(), "parquet");

        List<DataSplit> dataSplits = new ArrayList<>();
        List<Split> nonDataSplits = new ArrayList<>();
        for (Split planned : paimonSplits) {
            boolean keyed = !audit && !splitSource.apply(planned).primaryKeys().isEmpty();
            Split split = keyed ? normalizePrimaryKeySplit(planned) : planned;
            if (split instanceof DataSplit) {
                dataSplits.add((DataSplit) split);
            } else {
                nonDataSplits.add(split);
            }
        }

        List<ConnectorScanRange> ranges = new ArrayList<>();

        // FIX-REST-VENDED-URI-NORMALIZE (P9-1): extract the per-table vended token ONCE per scan
        // (validToken() may refresh; legacy computes its storage map once in doInitialize), threaded into
        // the native-path URI normalization below so REST object-store reads normalize via the vended
        // credentials (a REST catalog's static storage map is empty by design, so the static-only path
        // would throw "No storage properties found for schema: oss"). Empty for non-REST tables (FileIO
        // gate in extractVendedToken) and offline unit tests (no context) → the 2-arg normalize folds to
        // the static-map path, leaving non-REST reads byte-unchanged.
        Map<String, String> vendedToken =
                context != null ? extractVendedToken(table) : Collections.emptyMap();

        // FIX-A1: the FE FileSplit proportional-weight denominator (legacy PaimonScanNode:499, set on ALL
        // splits). Session-only, so compute once here (before any split is built). DISTINCT from the
        // file-splitting targetSplitSize below — named weightDenominator to make a positional swap impossible.
        long weightDenominator = resolveSplitWeightDenominator(session);

        // COUNT(*) pushdown (FIX-COUNT-PUSHDOWN): collapse every split whose merged (post-merge /
        // post-deletion-vector) row count is precomputed into ONE count range carrying the summed
        // total, emitted after the loop — BE serves the count from table_level_row_count (CountReader)
        // without reading data. Mirrors legacy PaimonScanNode's count short-circuit, which is the
        // FIRST routing arm (BEFORE the native/JNI gate): a count-eligible split must NOT also emit a
        // data range, or BE would re-scan and double-count against deletion vectors / PK merge. The
        // collapse == legacy's <=10000 case (singletonList(first) + assignCountToSplits([one], sum) ->
        // one split bearing the full total); legacy's >10000 parallel-split trim needs numBackends (an
        // fe-core-only concern) and is intentionally dropped -> perf-only divergence [deviations-log].
        // Splits WITHOUT a precomputed merged count fall through to the normal native/JNI routing so
        // BE still counts them from file metadata / by reading.
        long countSum = 0;
        DataSplit countRepresentative = null;

        // FIX-NATIVE-SUBSPLIT: target file split size for native sub-splitting, computed
        // lazily ONCE on the first native split (legacy hasDeterminedTargetFileSplitSize parity).
        long targetSplitSize = -1;
        long coarseTargetSplitSize = -1;
        long blobTargetSplitSize = hasBlobProjection
                ? resolveTargetSplitSize(session, dataSplits, coarseSplitSize) : -1;

        Set<Long> physicalVariantSchemaIds = hasVariantProjection
                ? physicalVariantSchemaIds(table, paimonHandle, rowType, columns, dataSplits)
                : Collections.emptySet();

        // Schema IDs are branch-local, even when both branches expose the same current row type.
        // Only a single physical source can use this relation's catalog key.
        PaimonTableHandle historyHandle = paimonHandle.isSystemTable() || usesFallbackRead(table, paimonHandle)
                ? null : paimonHandle;
        Map<FileStoreTable, NativeCastChecks> branchChecks = new java.util.IdentityHashMap<>();
        Map<FileStoreTable, Map<Long, Boolean>> nativeCastSchemas = new java.util.IdentityHashMap<>();
        RowType scanReadType = new RowType(rowType.getFields().stream()
                .filter(field -> readFieldIds.contains(field.id())).collect(Collectors.toList()));
        Map<String, Map<List<String>, Boolean>> logicalPaths = logicalReadPaths(columns);
        // BinlogTable wraps each physical value in a synthetic array of change records.
        int pathDepth = PAIMON_BINLOG_SYSTEM_TABLE.equalsIgnoreCase(paimonHandle.getSysTableName()) ? 2 : 1;
        Set<Integer> nestedIds = new HashSet<>();
        // System tables can hide the base primary key while still merging on
        // an unprojected ordering field. Check the physical split before narrowing.
        boolean mayMerge = !table.primaryKeys().isEmpty() || keySource != null || paimonHandle.isSystemTable();
        RowType validationType = mayMerge ? rowType : scanReadType;
        validationType.getFields().forEach(field -> field.type().collectFieldIds(nestedIds));
        boolean readsTimestamp = containsTimestampType(scanReadType);
        boolean checkNativeCasts = !readFieldIds.isEmpty();
        // Native INT96/ORC materialization currently narrows these values to microseconds.
        // JNI retains the source precision, including nested and filter-only timestamp fields.
        boolean needsNanosecondReader = rowType.getFields().stream()
                .anyMatch(field -> readFieldIds.contains(field.id()) && containsNanosecondTimestamp(field.type()));
        // $ro wraps the pinned file-store table; resolve its schema dictionary once, only if native is considered.
        java.util.function.Supplier<Table> legacyOrcSchemaTable = com.google.common.base.Suppliers.memoize(
                () -> resolveSchemaDictTable(table, paimonHandle));
        // The wrappers read through JNI report the options of the main branch, but their splits come from a branch
        // of the pinned source, which the timestamp-history checks resolve the same way.
        java.util.function.Supplier<Table> physicalSource = paimonHandle.isForceJni() || audit
                ? com.google.common.base.Suppliers.memoize(() -> withSchemaHistoryAuthentication(
                        () -> resolveTimestampHistoryTable(table, paimonHandle)))
                : legacyOrcSchemaTable;
        int[] binaryPartitionFields = binaryPartitionFields(table);
        Map<FileStoreTable, Map<Long, Boolean>> legacyPartitionNameSchemas = new java.util.IdentityHashMap<>();
        Map<String, Boolean> fileExistence = new HashMap<>();
        java.util.function.Function<FileStoreTable, NativeCastChecks> checksFor = splitTable ->
                branchChecks.computeIfAbsent(splitTable, branch -> new NativeCastChecks(historyHandle, branch,
                        nativeCastSchemas.computeIfAbsent(branch, k -> new HashMap<>()),
                        () -> {
                            // Audit and row-tracking wrappers add synthetic fields. Align by physical ID
                            // before applying the positional mapping between fallback branches.
                            RowType physical = physicalSource.get().rowType();
                            return branch == table ? scanReadType : branchReadType(physical, branch, readFieldIds);
                        }));

        // DIFF compares full rows before projection. A projected check for the same schema
        // cannot certify the unprojected fields used to determine whether a row changed.
        Map<FileStoreTable, NativeCastChecks> diffChecks = new java.util.IdentityHashMap<>();
        // Only a resolved index has concrete row ranges. Deferred index queries still need the Java evaluator.
        for (Split split : nonDataSplits) {
            if (ignoreJni) {
                // FIX-L14: ignore_split_type=IGNORE_JNI drops JNI splits (legacy getSplits:401).
                continue;
            }
            if (requiresMetadataColumns) {
                validateMetadataColumnReader(true, false);
            }
            // Check the files even for deferred index queries. Keep the original wrapper
            // for execution so its index predicate and authorization cannot be lost.
            Split underlying = Splits.underlying(split);
            if (underlying instanceof IncrementalSplit && physicalSource.get() instanceof FileStoreTable diffSource) {
                FileStoreTable branch = legacyOrcSplitTable(diffSource, split);
                diffChecks.computeIfAbsent(branch, key -> new NativeCastChecks(historyHandle, key,
                        new HashMap<>(), key::rowType)).validateNestedProjection(underlying, Map.of(), 0);
            } else if (!nestedIds.isEmpty() && physicalSource.get() instanceof FileStoreTable schemaSource) {
                checksFor.apply(legacyOrcSplitTable(schemaSource, split))
                        .validateNestedProjection(underlying, logicalPaths, pathDepth);
            }
            if (split instanceof IndexedSplit indexed) {
                DataSplit data = indexed.dataSplit();
                if (!audit && rustReaderSelector != null && rustReaderSelector.canRead(data)) {
                    // Serializing just the underlying files would discard the index's row selection.
                    ranges.add(buildRustScanRange(data, defaultFileFormat,
                            getPartitionInfoMap(table, data.partition(), session.getTimeZone()),
                            weightDenominator, indexed::serialize, false));
                    continue;
                }
            }
            ranges.add(buildJniScanRange(jniWrappedSplit(splitSource.apply(split), split), defaultFileFormat,
                    Collections.emptyMap(), false, weightDenominator));
        }

        // Process DataSplits
        for (DataSplit dataSplit : dataSplits) {
            if (isCountPushdownSplit(countPushdown, dataSplit)) {
                countSum += dataSplit.mergedRowCount().getAsLong();
                if (countRepresentative == null) {
                    countRepresentative = dataSplit;
                }
                continue;
            }
            // Native BLOB planning can return ranges before reader selection. Its Parquet anchor
            // needs the same physical child to recover the parent struct's nullability.
            if (!nestedIds.isEmpty() && physicalSource.get() instanceof FileStoreTable schemaSource) {
                checksFor.apply(legacyOrcSplitTable(schemaSource, dataSplit))
                        .validateNestedProjection(dataSplit, logicalPaths, pathDepth);
            }
            if (binaryPartitionFields.length > 0) {
                checkBinaryPartitionFiles(paimonHandle, table, dataSplit, binaryPartitionFields,
                        physicalSource, legacyPartitionNameSchemas, fileExistence);
            }

            Map<String, String> partitionValues = getPartitionInfoMap(
                    table, dataSplit.partition(), session.getTimeZone());

            if (hasBlobProjection && table instanceof FileStoreTable
                    && !paimonHandle.isForceJni() && !isForceJniScannerEnabled(session)
                    && !needsNanosecondReader && !usesFallbackRead(table, paimonHandle)) {
                Optional<List<PaimonScanRange>> blobRanges = withSchemaHistoryAuthentication(() ->
                        new PaimonBlobScanPlanner((FileStoreTable) table, path -> normalizeUri(path, vendedToken),
                                anchor -> !checkNativeCasts || supportsBlobAnchor(historyHandle, (FileStoreTable) table,
                                        scanReadType, anchor, nativeCastSchemas.computeIfAbsent(
                                                (FileStoreTable) table, ignored -> new HashMap<>())))
                                .planAppend(dataSplit, projectedNames, partitionValues,
                                        blobTargetSplitSize, weightDenominator));
                if (blobRanges.isPresent()) {
                    if (!ignoreNative) {
                        ranges.addAll(blobRanges.get());
                    }
                    continue;
                }
            }

            Optional<List<RawFile>> optRawFiles = dataSplit.convertToRawFiles();
            Optional<List<DeletionFile>> optDeletionFiles = dataSplit.deletionFiles();

            boolean nativeEligible = (!hasBlobProjection || !blobDescriptorFieldIds.isEmpty())
                    && shouldUseNativeReader(paimonHandle.isForceJni() || needsNanosecondReader,
                    isForceJniScannerEnabled(session), hasVariantProjection, physicalVariantSchemaIds, optRawFiles);
            if (nativeEligible && optRawFiles.get().stream().anyMatch(PaimonScanPlanProvider::isAvro)) {
                // A fallback branch can reuse schema IDs, and raw primary-key files can still need merging.
                nativeEligible = !usesFallbackRead(table, paimonHandle)
                        && supportsJniPhysicalMetadata(table, dataSplit);
            }
            if (hasBlobProjection && nativeEligible) {
                nativeEligible = optRawFiles.get().stream().allMatch(file -> file.path().endsWith(".parquet"));
            }
            boolean rustEligible = rustReaderSelector != null && !(audit && dataSplit.isStreaming())
                    && rustReaderSelector.canRead(dataSplit);
            boolean needsSdkCast = false;
            boolean checkCasts = nativeEligible && checkNativeCasts && (!rustEligible || aggregatePushdown);
            if (checkCasts && physicalSource.get() instanceof FileStoreTable schemaSource) {
                needsSdkCast = checksFor.apply(legacyOrcSplitTable(schemaSource, dataSplit))
                        .requiresSdkCast(optRawFiles.get(), readsTimestamp);
            }
            // Only the native reader can answer COUNT(column) and MIN/MAX from file footers.
            // Keep ordinary compatible scans on Rust, but preserve native aggregate pushdown.
            if (rustEligible && !(aggregatePushdown && nativeEligible && !needsSdkCast)) {
                // Rust consumes logical splits, so IGNORE_JNI applies just as on branch-4.1.
                if (ignoreJni) {
                    continue;
                }
                ranges.add(buildRustScanRange(dataSplit,
                        defaultFileFormat, partitionValues, weightDenominator, dataSplit::serialize, audit));
                continue;
            }
            if (nativeEligible && !needsSdkCast) {
                if (ignoreNative) {
                    if (requiresMetadataColumns) {
                        throw new DorisConnectorException(
                                "Paimon metadata columns require FileScannerV2 native Parquet/ORC/Avro reader");
                    }
                    // FIX-L14: ignore_split_type=IGNORE_NATIVE drops native splits (legacy getSplits:443).
                    continue;
                }
                // Native reader path: sub-split large native files for read parallelism
                // (FIX-NATIVE-SUBSPLIT), mirroring legacy fileSplitter.splitFile. Under COUNT(*) pushdown
                // legacy passes splittable=!applyCountPushdown, so a native split that reaches this arm
                // (i.e. NOT siphoned to the count arm because its merged count is not precomputed — e.g. a
                // DV with null cardinality) is kept WHOLE. We mirror that by passing target size 0, which
                // makes buildNativeRanges emit a single whole-file range; the target heuristic is then not
                // needed (and not computed) under count pushdown.
                List<RawFile> rawFiles = optRawFiles.get();
                for (int i = 0; i < rawFiles.size(); i++) {
                    RawFile file = rawFiles.get(i);
                    long nativeCoarseSize = coarseSplitSizeForRawFile(file.path(), defaultFileFormat,
                            countPushdown ? -1 : coarseSplitSize);
                    if (!countPushdown && nativeCoarseSize <= 0 && targetSplitSize < 0) {
                        targetSplitSize = resolveTargetSplitSize(session, dataSplits, -1);
                    }
                    // A small coarse target must not bypass max_file_split_num and expand one
                    // large native file into an unbounded list of FE ranges.
                    if (!countPushdown && nativeCoarseSize > 0 && coarseTargetSplitSize < 0) {
                        coarseTargetSplitSize = resolveTargetSplitSize(session, dataSplits, nativeCoarseSize);
                    }
                    long effectiveSplitSize = countPushdown ? 0L
                            : nativeCoarseSize > 0 ? coarseTargetSplitSize : targetSplitSize;
                    long nativeWeightTarget = nativeCoarseSize > 0 ? nativeCoarseSize : weightDenominator;
                    DeletionFile deletionFile =
                            (optDeletionFiles.isPresent() && i < optDeletionFiles.get().size())
                                    ? optDeletionFiles.get().get(i) : null;
                    ranges.addAll(buildNativeRanges(file, deletionFile, defaultFileFormat,
                            partitionValues, vendedToken, effectiveSplitSize, nativeWeightTarget,
                            dataSplit.bucket(), blobDescriptorFieldIds));
                }
            } else {
                // Logical fallback after Rust/native eligibility checks.
                if (ignoreJni) {
                    // FIX-L14: ignore_split_type=IGNORE_JNI drops JNI splits (legacy getSplits:483).
                    continue;
                }
                DataSplit jniSplit = jniDataSplit(splitSource.apply(dataSplit), dataSplit);
                if (requiresMetadataColumns && jniSplit != dataSplit && needsNanosecondReader
                        && legacyOrcSchemaTable.get() instanceof FileStoreTable sourceTable) {
                    // All-null projections of newly added fields need no physical Row offsets.
                    // Retain the raw iterator so file paths and row positions remain available.
                    FileStoreTable branch = legacyOrcSplitTable(sourceTable, dataSplit);
                    RowType projection = branch == table ? scanReadType : branchReadType(rowType, branch, readFieldIds);
                    if (dataSplit.dataFiles().stream().allMatch(file -> file.schemaId() != branch.schema().id()
                            && withSchemaHistoryAuthentication(() -> historicalType(historyHandle, branch,
                                    file.schemaId())).getFields().stream().noneMatch(
                                            field -> projection.containsField(field.id())))) {
                        jniSplit = dataSplit;
                    }
                }
                // Schema evolution fallbacks can expose metadata through the SDK's physical iterator.
                // Raw convertibility alone does not select the SDK raw reader: historical primary-key
                // files without delete counts require merging and lose physical file/row positions.
                if (requiresMetadataColumns && (!(needsSdkCast || needsNanosecondReader)
                        || !supportsJniPhysicalMetadata(
                        legacyOrcSchemaTable.get(), jniSplit))) {
                    validateMetadataColumnReader(true, false);
                }
                ranges.add(buildJniScanRange(jniSplit, defaultFileFormat,
                        partitionValues, true, weightDenominator));
            }
        }

        // Emit the single collapsed count range carrying the summed total (legacy's <=10000 case: one
        // split bearing the full count). Skipped when no split had a precomputed merged count.
        if (countRepresentative != null) {
            Map<String, String> partitionValues = getPartitionInfoMap(
                    table, countRepresentative.partition(), session.getTimeZone());
            ranges.add(buildCountRange(countRepresentative, defaultFileFormat,
                    partitionValues, countSum, weightDenominator));
        }

        return ranges;
    }

    private boolean supportsBlobAnchor(PaimonTableHandle handle, FileStoreTable table, RowType readType,
            DataFileMeta anchor, Map<Long, Boolean> schemaCasts) {
        // Companion-file planning bypasses convertToRawFiles, but the anchor has the same casts.
        return anchor.schemaId() == table.schema().id() || !schemaCasts.computeIfAbsent(anchor.schemaId(),
                id -> needsSdkCast(historicalType(handle, table, id), readType));
    }

    private Table withoutRowIndex(Table table, PaimonTableHandle handle) {
        Table resolved = resolveTimestampHistoryTable(table, handle);
        if (!(resolved instanceof FileStoreTable source)) {
            throw new DorisConnectorException("Cannot resolve the source of an indexed Paimon Row scan");
        }
        FileStoreTable plain = source.copyWithoutTimeTravel(Map.of(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        return handle.isSystemTable() ? SystemTableLoader.load(handle.getSysTableName(), plain) : plain;
    }

    private void validateRowLayouts(Table table, PaimonTableHandle handle, List<? extends Split> splits) {
        if (table.primaryKeys().isEmpty() && !handle.isSystemTable() && !usesFallbackRead(table, handle)) {
            return;
        }
        // A thin file omits the key prefix. Both SDKs can interpret a value as a key.
        // Per-write overrides in either direction keep the schema ID unchanged.
        // The physical record is authoritative, even if the table defaults to thin.
        Map<FileStoreTable, Map<Long, TableSchema>> schemas = new java.util.IdentityHashMap<>();
        Set<Path> checked = new HashSet<>();
        Supplier<PaimonRowLayout> layout = com.google.common.base.Suppliers.memoize(PaimonRowLayout::new);
        Supplier<Table> source = com.google.common.base.Suppliers.memoize(
                () -> withSchemaHistoryAuthentication(() -> resolveTimestampHistoryTable(table, handle)));
        for (Split split : splits) {
            Split underlying = Splits.underlying(split);
            Iterable<DataFileMeta> files;
            if (underlying instanceof DataSplit data) {
                files = data.dataFiles();
            } else if (underlying instanceof IncrementalSplit diff) {
                // A diff decodes both sides, including files no longer in the final snapshot.
                files = com.google.common.collect.Iterables.concat(diff.beforeFiles(), diff.afterFiles());
            } else {
                continue;
            }
            for (DataFileMeta file : files) {
                if (!"row".equalsIgnoreCase(file.fileFormat()) || !(source.get() instanceof FileStoreTable base)) {
                    continue;
                }
                FileStoreTable branch = legacyOrcSplitTable(base, split);
                if (branch.primaryKeys().isEmpty()) {
                    continue;
                }
                withSchemaHistoryAuthentication(() -> {
                    TableSchema schema = schemas.computeIfAbsent(branch, ignored -> new HashMap<>())
                            .computeIfAbsent(file.schemaId(), id -> id == branch.schema().id()
                                    ? branch.schema() : branch.schemaManager().schema(id));
                    Path path = file.externalPath().map(Path::new).orElseGet(() -> {
                        if (underlying instanceof DataSplit data) {
                            return new Path(data.bucketPath(), file.fileName());
                        }
                        IncrementalSplit diff = (IncrementalSplit) underlying;
                        return new Path(branch.store().pathFactory().bucketPath(diff.partition(), diff.bucket()),
                                file.fileName());
                    });
                    if (checked.add(path)) {
                        layout.get().validate(branch.fileIO(), path, schema, branch.coreOptions());
                    }
                    return null;
                });
            }
        }
    }

    private static boolean indexedRowSplit(Split split) {
        if (split instanceof QueryAuthSplit auth) {
            return indexedRowSplit(auth.split());
        }
        if (!(split instanceof DataSplit) && split instanceof FallbackReadFileStoreTable.FallbackSplit fallback) {
            return indexedRowSplit(fallback.wrapped());
        }
        return split instanceof IndexedSplit indexed && indexed.dataSplit().dataFiles().stream()
                .anyMatch(file -> "row".equalsIgnoreCase(file.fileFormat()));
    }

    private static Split jniWrappedSplit(Table table, Split split) {
        if (split instanceof DataSplit data) {
            return jniDataSplit(table, data);
        }
        // Authorization and fallback routing must survive the switch to the key-value reader.
        if (split instanceof QueryAuthSplit auth) {
            Split inner = jniWrappedSplit(table, auth.split());
            return inner == auth.split() ? split : new QueryAuthSplit(inner, auth.authResult());
        }
        if (split instanceof FallbackReadFileStoreTable.FallbackSplit fallback) {
            Split inner = jniWrappedSplit(table, fallback.wrapped());
            return inner == fallback.wrapped() ? split
                    : FallbackReadFileStoreTable.toFallbackSplit(inner, fallback.isFallback());
        }
        return split;
    }

    static DataSplit jniDataSplit(Table table, DataSplit split) {
        if (!split.rawConvertible() || split.isStreaming() || table.primaryKeys().isEmpty()
                || split.dataFiles().stream().noneMatch(file -> "row".equalsIgnoreCase(file.fileFormat()))) {
            return split;
        }
        // Paimon 2.1 projects Row by position. Its raw reader skips the key-value
        // schema and can return the internal sequence number as a user column.
        return keyValueSplit(split);
    }

    static Split normalizePrimaryKeySplit(Split split) {
        if (split instanceof IndexedSplit indexed) {
            DataSplit data = normalizePrimaryKeySplit(indexed.dataSplit());
            return data == indexed.dataSplit() ? indexed
                    : new IndexedSplit(data, indexed.rowRanges(), indexed.scores());
        }
        // FallbackDataSplit wraps itself. Handle it before descending into other branch wrappers.
        if (split instanceof DataSplit data) {
            return normalizePrimaryKeySplit(data);
        }
        if (split instanceof QueryAuthSplit auth) {
            Split inner = normalizePrimaryKeySplit(auth.split());
            return inner == auth.split() ? auth : new QueryAuthSplit(inner, auth.authResult());
        }
        if (split instanceof FallbackReadFileStoreTable.FallbackSplit fallback) {
            Split inner = normalizePrimaryKeySplit(fallback.wrapped());
            return inner == fallback.wrapped() ? fallback
                    : FallbackReadFileStoreTable.toFallbackSplit(inner, fallback.isFallback());
        }
        return split;
    }

    // Both SDKs trust the raw flag when delete counts are present, even if positive.
    // Require proof of zero deletes before COUNT, native file splitting or SDK dispatch.
    static DataSplit normalizePrimaryKeySplit(DataSplit split) {
        if (split.isStreaming() || !split.rawConvertible()
                || split.dataFiles().stream().allMatch(file -> file.deleteRowCount().orElse(-1L) == 0L)) {
            return split;
        }
        return keyValueSplit(split);
    }

    // Row layout and delete reconciliation must preserve the same branch and DV metadata.
    private static DataSplit keyValueSplit(DataSplit split) {
        DataSplit.Builder builder = DataSplit.builder()
                .withSnapshot(split.snapshotId()).withPartition(split.partition())
                .withBucket(split.bucket()).withBucketPath(split.bucketPath()).withTotalBuckets(split.totalBuckets())
                .withDataFiles(split.dataFiles()).rawConvertible(false);
        split.deletionFiles().ifPresent(builder::withDataDeletionFiles);
        DataSplit normalized = builder.build();
        // Java dispatches by the wrapper, and the branches may reuse schema IDs.
        return split instanceof FallbackReadFileStoreTable.FallbackSplit fallback
                ? (DataSplit) FallbackReadFileStoreTable.toFallbackSplit(normalized, fallback.isFallback())
                : normalized;
    }

    private static boolean supportsJniPhysicalMetadata(Table table, DataSplit split) {
        if (!split.rawConvertible() || split.isStreaming()) {
            return false;
        }
        // Match Paimon's PrimaryKeyTableRawFileSplitReadProvider eligibility, not convertToRawFiles().
        return table.primaryKeys().isEmpty()
                || split.dataFiles().stream().allMatch(file -> file.deleteRowCount().isPresent());
    }

    private FileStoreTable rustSource(ConnectorSession session, Table table, PaimonTableHandle handle) {
        if (session == null || isForceJniScannerEnabled(session)
                || !Boolean.parseBoolean(session.getSessionProperties().get("enable_paimon_rust_reader"))) {
            return null;
        }
        if (!handle.isSystemTable()) {
            return table instanceof FileStoreTable ? (FileStoreTable) table : null;
        }
        boolean audit = "audit_log".equals(handle.getSysTableName());
        if (!audit && !"ro".equals(handle.getSysTableName())) {
            return null;
        }
        Table source = withSchemaHistoryAuthentication(() -> resolveTimestampHistoryTable(table, handle));
        if (!(source instanceof FileStoreTable)) {
            return null;
        }
        FileStoreTable base = (FileStoreTable) source;
        // The C audit entry point accepts current-state merge groups only. Java owns
        // incremental row kinds and the overlapping groups of first-row and DV scans.
        if (audit && (handle.getScanOptions().containsKey("incremental-between")
                || handle.getScanOptions().containsKey("incremental-between-timestamp")
                || base.coreOptions().deletionVectorsEnabled()
                || base.coreOptions().mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW)) {
            return null;
        }
        return base;
    }

    private static boolean usesFallbackRead(Table scanTable, PaimonTableHandle handle) {
        return isFallbackFileStoreTable(scanTable)
                || isFallbackFileStoreTable(handle.getSystemTableSource())
                || isFallbackFileStoreTable(handle.getSysBaseTable());
    }

    private static boolean hasTrustworthyLimitAccounting(Table table) {
        return table instanceof FileStoreTable && table.primaryKeys().isEmpty();
    }

    private static boolean isFallbackFileStoreTable(Table table) {
        return table instanceof FileStoreTable
                && PaimonTableDecorators.unwrapToFallbackOrBase((FileStoreTable) table)
                        instanceof FallbackReadFileStoreTable;
    }

    /**
     * Builds the native-reader {@link PaimonScanRange} for one raw file plus its optional
     * deletion vector. BOTH the data-file path and the deletion-vector path are routed through
     * {@link #normalizeUri} so BE's scheme-dispatched S3 factory receives canonical {@code s3://}
     * URIs on OSS/COS/OBS/s3a warehouses (FIX-URI-NORMALIZE; legacy {@code PaimonScanNode} normalizes
     * both via the 2-arg {@code LocationPath.of}). The {@code vendedToken} (empty for non-REST) is the
     * per-table vended credential map, routed into normalization so REST object-store paths normalize via
     * the vended map (FIX-REST-VENDED-URI-NORMALIZE). Package-private so both normalization sites are
     * unit-testable without a live deletion-vector-bearing split.
     */
    PaimonScanRange buildNativeRange(RawFile file, DeletionFile deletionFile,
            String defaultFileFormat, Map<String, String> partitionValues,
            Map<String, String> vendedToken, long start, long length, long weightDenominator,
            int bucket) {
        return buildNativeRange(file, deletionFile, defaultFileFormat, partitionValues, vendedToken,
                start, length, weightDenominator, bucket, Collections.emptyList());
    }

    private PaimonScanRange buildNativeRange(RawFile file, DeletionFile deletionFile,
            String defaultFileFormat, Map<String, String> partitionValues,
            Map<String, String> vendedToken, long start, long length, long weightDenominator,
            int bucket, List<Integer> blobDescriptorFieldIds) {
        String fileFormat = getFileFormatBySuffix(file.path()).orElse(defaultFileFormat);
        // FIX-A1: native sub-split FE weight = the sub-range byte length, + the deletion-vector length when
        // attached (legacy PaimonSplit(LocationPath,...).selfSplitWeight = length, setDeletionFile += DV).
        // This is FE-scheduling only; the BE-thrift paimon.self_split_weight stays gated on paimonSplit (A3)
        // so native ranges still do not emit it to BE.
        long selfSplitWeight = length + (deletionFile != null ? deletionFile.length() : 0);
        PaimonScanRange.Builder builder = new PaimonScanRange.Builder()
                .path(normalizeUri(file.path(), vendedToken))
                .originalFilePath(file.path())
                .start(start)
                .length(length)
                .fileSize(file.length())
                .fileFormat(fileFormat)
                .partitionValues(partitionValues)
                .selfSplitWeight(selfSplitWeight)
                .targetSplitSize(weightDenominator)
                .schemaId(file.schemaId())
                .blobDescriptorFieldIds(blobDescriptorFieldIds)
                .bucket(bucket);
        if (deletionFile != null) {
            builder.deletionFile(
                    normalizeUri(deletionFile.path(), vendedToken),
                    deletionFile.offset(), deletionFile.length());
        }
        return builder.build();
    }

    /**
     * Builds the native sub-range(s) for one raw file (FIX-NATIVE-SUBSPLIT): slices it at
     * {@code targetSplitSize} via {@link #computeFileSplitOffsets} and emits one {@link PaimonScanRange}
     * per {@code [start, length)} sub-range. The SAME per-file deletion vector is attached to EVERY
     * sub-range — BE indexes the DV by GLOBAL file row position, so disjoint sub-ranges share the
     * unmodified deletion file (no offset re-basing); attaching it to only some sub-ranges would let
     * deleted rows reappear in the others (merge-on-read corruption). A non-positive
     * {@code targetSplitSize} yields a single whole-file range (used under COUNT(*) pushdown, where
     * legacy keeps the split whole via {@code splittable=!applyCountPushdown}). Package-private so the
     * DV-on-every-sub-range invariant is unit-testable without a live DV-bearing split.
     */
    List<PaimonScanRange> buildNativeRanges(RawFile file, DeletionFile deletionFile,
            String defaultFileFormat, Map<String, String> partitionValues,
            Map<String, String> vendedToken, long targetSplitSize, long weightDenominator,
            int bucket) {
        return buildNativeRanges(file, deletionFile, defaultFileFormat, partitionValues, vendedToken,
                targetSplitSize, weightDenominator, bucket, Collections.emptyList());
    }

    private List<PaimonScanRange> buildNativeRanges(RawFile file, DeletionFile deletionFile,
            String defaultFileFormat, Map<String, String> partitionValues,
            Map<String, String> vendedToken, long targetSplitSize, long weightDenominator,
            int bucket, List<Integer> blobDescriptorFieldIds) {
        List<PaimonScanRange> result = new ArrayList<>();
        // Each OCF range walks the prefix to prove block ownership and absolute row ids.
        // Keep zero as the whole-file sentinel used for aggregate reads.
        if (isAvro(file) && targetSplitSize > 0) {
            targetSplitSize = AvroFileSplitSize.bounded(file.length(), targetSplitSize);
        }
        for (long[] offset : computeFileSplitOffsets(file.length(), targetSplitSize)) {
            result.add(buildNativeRange(file, deletionFile, defaultFileFormat,
                    partitionValues, vendedToken, offset[0], offset[1], weightDenominator, bucket,
                    blobDescriptorFieldIds));
        }
        return result;
    }

    /**
     * Normalizes a raw paimon-SDK storage URI (native data-file or deletion-vector path) into BE's
     * canonical scheme via the engine ({@code oss://}/{@code cos://}/{@code obs://}/{@code s3a://}
     * &rarr; {@code s3://}; OSS {@code bucket.endpoint} &rarr; {@code bucket}). Ports legacy
     * {@code PaimonScanNode}'s 2-arg {@code LocationPath.of(path, storagePropertiesMap)} — BE's S3
     * file factory only recognizes {@code s3://}, so an un-normalized OSS/COS/OBS path fails the
     * native read (data file) or silently drops the deletion vector (merge-on-read wrong rows). The
     * connector cannot import fe-core's {@code LocationPath}, so it delegates to the
     * {@link ConnectorStorageContext#normalizeStorageUri(String, Map)} seam, passing the per-table
     * {@code vendedToken} (empty for non-REST) so a REST object-store path normalizes via the vended
     * credentials — the catalog's static storage map is empty for REST, so the static-only path would
     * throw (FIX-REST-VENDED-URI-NORMALIZE). With no context (offline unit tests) the raw path is
     * preserved — same null-guard as the {@code vendStorageCredentials} overlay below.
     */
    private String normalizeUri(String rawUri, Map<String, String> vendedToken) {
        return context != null ? storage().normalizeStorageUri(rawUri, vendedToken) : rawUri;
    }

    @Override
    public Map<String, String> getScanNodeProperties(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter) {

        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        // Keep properties on the same physical generation as the scan plan. Data tables use the
        // statement memo shared with planScan; system tables keep their handle-local wrapper and
        // source pair because their split planning deliberately bypasses reuse.
        Table table = resolveScanTableConsistent(session, paimonHandle);

        Map<String, String> props = new LinkedHashMap<>();

        boolean hasBlobProjection = table.rowType().getFields().stream().anyMatch(field ->
                PaimonBlobScanPlanner.containsBlob(field.type()) && columns.stream().anyMatch(column ->
                        ((PaimonColumnHandle) column).getName().equalsIgnoreCase(field.name())));
        boolean blobDescriptorReading = hasBlobProjection
                && new Options(table.options()).get(CoreOptions.BLOB_AS_DESCRIPTOR);
        if (hasBlobProjection && !paimonHandle.isForceJni() && !isForceJniScannerEnabled(session)) {
            props.put("paimon.blob.reading", "true");
        }
        if (requiresMetadataColumns(columns) || hasBlobProjection) {
            props.put(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS,
                    hasBlobProjection ? "Paimon BLOB reading" : "Current Paimon metadata column semantics");
        }

        // File format type (default)
        props.put(ScanNodePropertyKeys.FILE_FORMAT_TYPE, "jni");
        props.put("table_format_type", "paimon");

        // Path partition keys: declare the partition columns at the scan-node level so
        // FileQueryScanNode excludes them from the file/decode column set (num_of_columns_from_file +
        // classifyColumn -> PARTITION_KEY). Paimon physically stores partition columns IN the data
        // file, and the per-split PaimonScanRange.populateRangeParams already emits them as
        // columnsFromPath; without this declaration the BE both DECODES dt/hh from the ORC file AND
        // APPENDS them from columnsFromPath -> a row-count double-fill that trips the OrcReader DCHECK
        // (block rows != partition col rows). Case-preserved to match the Doris column names and the
        // columnsFromPath keys (getPartitionInfoMap). Restores legacy PaimonScanNode.getPathPartitionKeys
        // parity (and mirrors the hive connector). PluginDrivenScanNode.getPathPartitionKeys reads this.
        List<String> partitionKeys = table.partitionKeys();
        if (partitionKeys != null && !partitionKeys.isEmpty()) {
            props.put(ScanNodePropertyKeys.PATH_PARTITION_KEYS, String.join(",", partitionKeys));
        }

        // Serialized table for BE's JNI reader, stripped of its catalog loader (see
        // tableForBackend) so the BE never has to deserialize the Hive metastore stack.
        Table backendTable = tableForBackend(paimonHandle, table);
        String serializedTable = encodeObjectToString(backendTable);
        props.put(PROP_SERIALIZED_TABLE, serializedTable);
        props.put(PROP_SERIALIZED_TABLE_CACHE_KEY, UUID.randomUUID().toString());
        OptionalInt backendManifestCap = backendManifestParallelism(paimonHandle, table);

        // Serialized predicates for BE's JNI scanner. ALWAYS emit, even for the no-filter / empty-predicate
        // case: an empty list still serializes to a non-null base64 string, and PaimonJniScanner.getPredicates()
        // deserializes this param UNCONDITIONALLY — omitting it makes the JNI reader NPE on deserialize(null)
        // ("encodedStr is null"). Mirrors legacy PaimonScanNode.createScanRangeLocations, which always called
        // setPaimonPredicate(encodeObjectToString(predicates)) regardless of whether predicates was empty.
        List<org.apache.paimon.predicate.Predicate> predicates = Collections.emptyList();
        // The same predicate must stay out of the BE Paimon reader: JNI materializes and repairs the
        // value first, then the generic scan path evaluates the residual against the repaired column.
        if (filter.isPresent()) {
            PaimonPredicateConverter converter = predicateConverter(
                    session, table, paimonHandle);
            predicates = converter.convert(filter.get());
        }
        props.put("paimon.predicate", encodeObjectToString(predicates));

        // Paimon JDBC metastore options for BE (if applicable)
        Map<String, String> backendOptions = new LinkedHashMap<>(getBackendPaimonOptions());
        backendOptions.put(CoreOptions.BLOB_AS_DESCRIPTOR.key(),
                String.valueOf(new Options(table.options()).get(CoreOptions.BLOB_AS_DESCRIPTOR)));
        Set<Integer> readFieldIds = scanReadFieldIds(table.rowType(), columns, filter);
        boolean readsTimestamp = table.rowType().getFields().stream().anyMatch(field ->
                readFieldIds.contains(field.id())
                        && containsTimestampType(field.type()));
        backendOptions.put(DORIS_TIMESTAMP_PRECISION_REPAIR, String.valueOf(
                (readsTimestamp || hasTimestampPolicy(table, paimonHandle))
                        && requiresTimestampPrecisionRepair(session, table, paimonHandle)));
        backendManifestCap.ifPresent(cap -> backendOptions.put(
                DORIS_MANIFEST_PARALLELISM_CAP, String.valueOf(cap)));
        if (paimonHandle.isSystemTable() && backendManifestCap.isPresent()) {
            Table source = paimonHandle.getSystemTableSource();
            if (source == null) {
                source = paimonHandle.getSysBaseTable();
            }
            Table effectiveSource = source == null ? null
                    : prepareSystemSource(paimonHandle, source);
            if (effectiveSource instanceof FileStoreTable) {
                // A system wrapper can hide its physical option map. Ship the exact catalog-less
                // source so a smaller BE can cap it and rebuild without reopening catalog state.
                backendOptions.put(DORIS_SERIALIZED_SYSTEM_SOURCE,
                        encodeObjectToString(dropCatalogLoader((FileStoreTable) effectiveSource)));
                backendOptions.put(DORIS_SYSTEM_TABLE_TYPE, paimonHandle.getSysTableName());
            }
        }
        if (!backendOptions.isEmpty()) {
            // Encode as JSON for transport
            StringBuilder sb = new StringBuilder("{");
            boolean first = true;
            for (Map.Entry<String, String> entry : backendOptions.entrySet()) {
                if (!first) {
                    sb.append(",");
                }
                sb.append("\"").append(escapeJson(entry.getKey()))
                        .append("\":\"").append(escapeJson(entry.getValue())).append("\"");
                first = false;
            }
            sb.append("}");
            props.put("paimon.options_json", sb.toString());
        }

        // FIX-STATIC-CREDS-BE (B-9): static catalog-level storage credentials/config, normalized to
        // BE-canonical keys (AWS_* for object stores). BE's native (FILE_S3) reader understands ONLY the
        // canonical keys, so the raw catalog aliases (s3.access_key, oss.access_key, …) must be translated
        // before they leave FE — copying them verbatim gives the native reader no usable creds (403 on a
        // private bucket). Sourced from the typed fe-filesystem StorageProperties bound by fe-core and
        // handed over via storage().getStorageProperties() (P1-T04): each backend's toBackendProperties().toMap()
        // yields the canonical map (e.g. S3FileSystemProperties IS-A BackendStorageProperties → AWS_*).
        // This replaces the legacy getBackendStorageProperties() seam so the connector derives BOTH its
        // Hadoop config (P1-T03) and its BE creds from the SAME typed source (design D-003). Empty when no
        // context (offline unit tests) → no storage props emitted (never the broken raw aliases).
        //
        // HDFS (DV-004 / R-007 — CLOSED by FU-T01): fe-filesystem now has a typed HDFS BE model
        // (HdfsFileSystemProperties); HdfsFileSystemProvider.bind() yields it, so an HDFS-warehouse catalog
        // emits the hadoop/dfs/HA/kerberos keys here (→ THdfsParams) at parity with the legacy path
        // (hadoop.config.resources resolved under the operator-configured Config.hadoop_config_dir).
        // KNOWN GAP 2 (R-008): the typed OSS/COS/OBS models omit AWS_CREDENTIALS_PROVIDER_TYPE, which legacy
        // emitted as ANONYMOUS for credential-less catalogs — a fe-filesystem parity gap (out of P1 whitelist),
        // tracked as a follow-up; only affects OSS/COS/OBS catalogs with no static ak/sk.
        if (context != null) {
            for (Map.Entry<String, String> e : backendStorageProperties().entrySet()) {
                props.put(ScanNodePropertyKeys.LOCATION_PREFIX + e.getKey(), e.getValue());
            }
            if (hasBlobProjection && storage().getStorageProperties().stream()
                    .anyMatch(storageProperties -> "OSS".equals(storageProperties.providerName()))) {
                // Canonical AWS_* properties lose the provider identity. Preserve it for BLOB
                // descriptors, whose embedded URIs cannot pass through FE path normalization.
                props.put(ScanNodePropertyKeys.LOCATION_PREFIX + "doris.paimon.blob.oss_uri", "true");
            }
        }

        // FIX-REST-VENDED: overlay per-table vended cloud-storage credentials (REST catalogs).
        // The raw token is extracted from the live, snapshot-pinned table's RESTTokenFileIO (paimon
        // SDK only), then normalized to BE-facing AWS_* keys by the engine (the connector cannot
        // import fe-core's StorageProperties). Vended overlays static (legacy precedence). Skipped
        // when no context (offline unit tests) or the table is non-REST (empty token -> no-op).
        Map<String, String> vendedToken = context == null ? Collections.emptyMap() : extractVendedToken(table);
        if (context != null) {
            Map<String, String> vendedBeProps = storage().vendStorageCredentials(vendedToken);
            for (Map.Entry<String, String> e : vendedBeProps.entrySet()) {
                props.put(ScanNodePropertyKeys.LOCATION_PREFIX + e.getKey(), e.getValue());
            }
        }

        if (blobDescriptorReading) {
            props.put(BLOB_READ_RESOURCE, encodeBlobReadResource(table, paimonHandle, props, vendedToken));
        }

        // FIX-SCHEMA-EVOLUTION (B-1a): emit the native-reader schema dictionary so BE matches file<->table
        // columns BY FIELD ID across schema evolution (rename/reorder) instead of falling back to NAME
        // matching (which silently reads NULL/garbage for renamed columns). Only meaningful when the table
        // can take the native path: both handle-level and session-level JNI forcing are unconditional.
        if (!paimonHandle.isForceJni() && !isForceJniScannerEnabled(session)) {
            // The schema dict must be built from a FileStoreTable. A normal data table IS one; a $ro
            // (read-optimized) system table is a ReadOptimizedTable that WRAPS a FileStoreTable and reads
            // its data files with its field ids, so resolve the underlying base FileStoreTable here.
            Table schemaDictTable = resolveSchemaDictTable(table, paimonHandle);
            if (schemaDictTable != null) {
                buildSchemaEvolutionParam(paimonHandle, schemaDictTable, columns)
                        .ifPresent(v -> props.put(SCHEMA_EVOLUTION_PROP, v));
            }
        }

        // Offline metadata callers have no session and cannot select a Rust split.
        FileStoreTable source = rustSource(session, table, paimonHandle);
        if (source != null) {
            Map<String, String> storageOptions = new LinkedHashMap<>(backendOptions);
            String locationPrefix = ScanNodePropertyKeys.LOCATION_PREFIX;
            props.forEach((key, value) -> {
                if (key.startsWith(locationPrefix)) {
                    storageOptions.put(key.substring(locationPrefix.length()), value);
                }
            });
            TPaimonTableDesc descriptor = PaimonTableDescriptor.describeForScan(source,
                    paimonHandle.getDatabaseName(), paimonHandle.getTableName(), storageOptions);
            try {
                props.put("paimon.table_descriptor", Base64.getEncoder().encodeToString(
                        new TSerializer(new TBinaryProtocol.Factory()).serialize(descriptor)));
            } catch (org.apache.thrift.TException e) {
                throw new DorisConnectorException("Failed to serialize Paimon table descriptor", e);
            }
        }
        return props;
    }

    static boolean containsTimestampType(DataType type) {
        return containsType(type, leaf -> leaf instanceof org.apache.paimon.types.TimestampType
                || leaf instanceof org.apache.paimon.types.LocalZonedTimestampType);
    }

    private static boolean containsType(DataType type, java.util.function.Predicate<DataType> match) {
        if (type instanceof RowType) {
            return ((RowType) type).getFields().stream().anyMatch(field -> containsType(field.type(), match));
        }
        if (type instanceof ArrayType) {
            return containsType(((ArrayType) type).getElementType(), match);
        }
        if (type instanceof MapType) {
            MapType map = (MapType) type;
            return containsType(map.getKeyType(), match) || containsType(map.getValueType(), match);
        }
        return match.test(type);
    }

    private PaimonPredicateConverter predicateConverter(ConnectorSession session, Table table,
            PaimonTableHandle handle) {
        // Split pruning and the serialized JNI predicate must agree. A pre-cast value can
        // fail a predicate even when the value returned by the SDK matches it.
        CastHistory history = castHistory(session, table, handle);
        return new PaimonPredicateConverter(table.rowType(), history.timestampRepair, history.residualColumns);
    }

    private boolean hasTimestampPolicy(Table table, PaimonTableHandle handle) {
        // SQL projections may omit timestamp fields required by a secondary branch's catalog policy.
        return containsTimestampType(table.rowType()) && withSchemaHistoryAuthentication(
                () -> queryAuthEnabled(resolveTimestampHistoryTable(table, handle)));
    }

    private static boolean queryAuthEnabled(Table table) {
        if (table instanceof FileStoreTable) {
            FileStoreTable base = PaimonTableDecorators.unwrapToFallbackOrBase((FileStoreTable) table);
            if (base instanceof FallbackReadFileStoreTable) {
                FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) base;
                return queryAuthEnabled(pair.wrapped()) || queryAuthEnabled(pair.other());
            }
        }
        return table != null && new Options(table.options()).get(CoreOptions.QUERY_AUTH_ENABLED);
    }

    boolean requiresTimestampPrecisionRepair(ConnectorSession session, Table table, PaimonTableHandle handle) {
        return containsTimestampType(table.rowType()) && castHistory(session, table, handle).timestampRepair;
    }

    private static final class CastHistory {
        private final Set<String> residualColumns = new HashSet<>();
        private boolean timestampRepair;
    }

    private record HistoryKey(PaimonTableResolutionKey relation,
            com.google.common.base.Equivalence.Wrapper<Object> generation) {
    }

    private CastHistory castHistory(ConnectorSession session, Table table, PaimonTableHandle handle) {
        // Initial data schemas need neither a remote history lookup nor another authentication.
        // An independent fallback branch can still have evolved even when the main ID is zero.
        if (!handle.isSystemTable() && table instanceof FileStoreTable data
                && !isFallbackFileStoreTable(data) && data.schema().id() == 0) {
            return new CastHistory();
        }
        Supplier<CastHistory> lookup = () -> withSchemaHistoryAuthentication(() -> {
            CastHistory result = new CastHistory();
            Table source = resolveTimestampHistoryTable(table, handle);
            if (source instanceof FileStoreTable data) {
                collectHistory(data, data.rowType(), handle.isSystemTable() ? null : handle, result);
            }
            return result;
        });
        if (session == null || session.getStatementScope() == null
                || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return lookup.get();
        }
        String memoKey = SCAN_REUSE_NAMESPACE + ":cast-history:" + session.getCatalogId() + ":" + session.getQueryId();
        Map<HistoryKey, CastHistory> history = session.getStatementScope().computeIfAbsent(
                memoKey, () -> new ConcurrentHashMap<>());
        // System wrappers and non-reused aliases can resolve different generations of the same relation.
        HistoryKey key = new HistoryKey(new PaimonTableResolutionKey(handle, effectiveScanOptions(handle)),
                handle.isSystemTable() || !session.isExternalScanTaskReuseEnabled()
                        ? com.google.common.base.Equivalence.identity().wrap(handle) : null);
        return history.computeIfAbsent(key, ignored -> lookup.get());
    }

    private <T> T withSchemaHistoryAuthentication(Supplier<T> action) {
        if (context == null) {
            return action.get();
        }
        try {
            return context.executeAuthenticated(action::get);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to access Paimon table files", e);
        }
    }

    private void collectHistory(FileStoreTable table, RowType visible, PaimonTableHandle handle, CastHistory result) {
        FileStoreTable base = PaimonTableDecorators.unwrapToFallbackOrBase(table);
        if (base instanceof FallbackReadFileStoreTable pair) {
            // The same schema ID may denote unrelated files on the two branches. Neither
            // branch may populate the catalog cache under the logical pair's handle.
            collectHistory(pair.wrapped(), visible, null, result);
            collectHistory(pair.other(), visible, null, result);
            return;
        }
        if (base.schema().id() == 0) {
            return;
        }
        RowType current = table.rowType();
        SchemaManager manager = base.schemaManager();
        for (long id : manager.listAllIds()) {
            if (id == base.schema().id()) {
                continue;
            }
            List<DataField> fields = committedFields(handle, manager, id);
            Map<Integer, DataType> oldTypes = new HashMap<>();
            for (DataField field : fields) {
                oldTypes.put(field.id(), field.type());
            }
            for (int i = 0; i < current.getFieldCount(); i++) {
                DataField field = current.getFields().get(i);
                DataType old = oldTypes.get(field.id());
                if (old == null || old.equalsIgnoreNullable(field.type())) {
                    continue;
                }
                boolean narrowed = hasTimestampPrecisionNarrowing(old, field.type());
                result.timestampRepair |= narrowed;
                if (narrowed || needsSdkCast(old, field.type())) {
                    // The two fallback branches share ordinals but may have different names.
                    result.residualColumns.add(visible.getFields().get(i).name().toLowerCase(Locale.ROOT));
                }
            }
        }
    }

    private RowType historicalType(PaimonTableHandle handle, FileStoreTable branch, long id) {
        return new RowType(committedFields(handle, branch.schemaManager(), id));
    }

    private List<DataField> committedFields(PaimonTableHandle handle, SchemaManager manager, long id) {
        if (handle == null) {
            return manager.schema(id).fields();
        }
        // Share immutable schema files with the native schema dictionary across statements.
        return schemaAtMemo.getOrLoad(handle, id, () -> {
            TableSchema schema = manager.schema(id);
            return new PaimonCatalogOps.PaimonSchemaSnapshot(
                    id, schema.fields(), schema.partitionKeys(), schema.primaryKeys());
        }).fields();
    }

    static boolean hasTimestampPrecisionNarrowing(DataType historicalType, DataType currentType) {
        return hasTimestampPrecisionNarrowing(historicalType, currentType, 0);
    }

    private static boolean hasTimestampPrecisionNarrowing(
            DataType historicalType, DataType currentType, int minimumHistoricalPrecision) {
        return anyTypeChange(historicalType, currentType,
                (from, to) -> narrowsTimestamp(from, to, minimumHistoricalPrecision));
    }

    static boolean needsSdkCast(DataType historicalType, DataType currentType) {
        return anyTypeChange(historicalType, currentType, PaimonScanPlanProvider::requiresSdkLeafCast);
    }

    private static boolean requiresSdkLeafCast(DataType from, DataType to) {
        // A second projected column can switch the entire split to the SDK. Keep native casts
        // only where that switch preserves the value (e.g. INT to TIMESTAMP means epoch seconds
        // in Paimon, whereas Doris parses a calendar date).
        if (from.equalsIgnoreNullable(to)) {
            return false;
        }
        if (from.is(DataTypeFamily.INTEGER_NUMERIC) && to.is(DataTypeFamily.INTEGER_NUMERIC)) {
            return from.defaultSize() > to.defaultSize();
        }
        if (from.is(DataTypeRoot.FLOAT) && to.is(DataTypeRoot.DOUBLE)) {
            return false;
        }
        if (from instanceof DecimalType oldDecimal && to instanceof DecimalType newDecimal) {
            return oldDecimal.getScale() > newDecimal.getScale()
                    || oldDecimal.getPrecision() - oldDecimal.getScale()
                    > newDecimal.getPrecision() - newDecimal.getScale();
        }
        // Even an equal-width VARCHAR to CHAR can require padding.
        if (from.isAnyOf(DataTypeRoot.CHAR, DataTypeRoot.VARCHAR) && to.is(DataTypeRoot.VARCHAR)) {
            return DataTypeChecks.getLength(from) > DataTypeChecks.getLength(to);
        }
        // Same-family timestamps have dedicated precision handling, including the ORC check.
        return from.getTypeRoot() != to.getTypeRoot()
                || !from.isAnyOf(DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE, DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
    }

    private static boolean narrowsTimestamp(DataType historicalType, DataType currentType,
            int minimumHistoricalPrecision) {
        if ((historicalType instanceof org.apache.paimon.types.TimestampType
                || historicalType instanceof org.apache.paimon.types.LocalZonedTimestampType)
                && (currentType instanceof org.apache.paimon.types.TimestampType
                || currentType instanceof org.apache.paimon.types.LocalZonedTimestampType)) {
            // Paimon also casts between timestamp families before truncating precision.
            int historicalPrecision = DataTypeChecks.getPrecision(historicalType);
            int currentPrecision = DataTypeChecks.getPrecision(currentType);
            return historicalPrecision > currentPrecision && historicalPrecision >= minimumHistoricalPrecision;
        }
        return false;
    }

    private static boolean anyTypeChange(DataType historicalType, DataType currentType,
            BiPredicate<DataType, DataType> match) {
        if (historicalType instanceof RowType && currentType instanceof RowType) {
            RowType historicalRow = (RowType) historicalType;
            Map<Integer, DataField> currentFields = new HashMap<>();
            for (DataField field : ((RowType) currentType).getFields()) {
                currentFields.put(field.id(), field);
            }
            for (DataField historicalField : historicalRow.getFields()) {
                DataField currentField = currentFields.get(historicalField.id());
                if (currentField != null && anyTypeChange(historicalField.type(), currentField.type(), match)) {
                    return true;
                }
            }
            return false;
        }
        if (historicalType instanceof ArrayType && currentType instanceof ArrayType) {
            return anyTypeChange(((ArrayType) historicalType).getElementType(),
                    ((ArrayType) currentType).getElementType(), match);
        }
        if (historicalType instanceof MapType && currentType instanceof MapType) {
            MapType from = (MapType) historicalType;
            MapType to = (MapType) currentType;
            return anyTypeChange(from.getKeyType(), to.getKeyType(), match)
                    || anyTypeChange(from.getValueType(), to.getValueType(), match);
        }
        return match.test(historicalType, currentType);
    }

    OptionalInt backendManifestParallelism(PaimonTableHandle handle, Table scanTable) {
        Table planningTable = scanTable;
        if (handle.isSystemTable()) {
            Table source = handle.getSystemTableSource();
            if (source == null) {
                source = handle.getSysBaseTable();
            }
            if (source != null) {
                // System wrappers hide their manifest planner, so send its FE-safe value out of
                // band; a smaller BE can lower the same hidden planner after deserialization.
                planningTable = prepareSystemSource(handle, source);
            }
        }
        return PaimonReaderOptions.backendManifestParallelismCap(planningTable);
    }

    private Table prepareSystemSource(PaimonTableHandle handle, Table source) {
        // These later property transformations can reopen schema files on the retained source,
        // after tableForBackend has already left its authentication and plugin classloader scope.
        return withBoundSchemaAuthentication(handle, () -> {
            Table prepared = source;
            if (source instanceof FileStoreTable
                    && PaimonScanParams.resolvesSnapshotOnBackend(handle.getSysTableName())) {
                // JNI rebuilds the wrapper from this second payload, so it needs the same catalog
                // visibility bound as the serialized table before either loader is removed.
                prepared = pinCatalogSnapshot((FileStoreTable) source, (FileStoreTable) source);
            }
            return PaimonReaderOptions.runtimeSafeSystemSource(prepared, effectiveScanOptions(handle));
        });
    }

    /**
     * Build the Paimon table object that is serialized to the BE.
     *
     * <p>Every table loaded from a metastore-backed Paimon catalog (HMS / DLF) carries a Paimon
     * {@code HiveCatalogLoader} in its {@link CatalogEnvironment}. The BE only reads — via
     * FE-resolved splits and the object store — and never needs the catalog, yet deserializing that
     * loader forces the whole Hive metastore stack onto the BE classpath: {@code HiveConf}, the
     * metastore API, and, when a system table resolves its latest snapshot, even the metastore
     * client (DLF's {@code ProxyMetaStoreClient} and its REST stack). So we serialize a catalog-less
     * table to the BE:
     * <ul>
     *   <li>data table: drop the catalog loader. A {@link FileStoreTable} is fully defined by
     *       fileIO / location / schema / catalogEnvironment, and its dynamic options (time travel,
     *       incremental) are merged into the schema by {@code copy(...)} — which
     *       {@link #resolveScanTable} has already applied — so rebuilding from
     *       fileIO / location / schema preserves everything except the catalog loader.</li>
     *   <li>system table (e.g. {@code $snapshots}): rebuild it over a catalog-less data table so
     *       {@code SnapshotManager#latestSnapshotId} lists the snapshot directory on the filesystem
     *       instead of calling the metastore. The base table is the one the FE-side wrapper was
     *       built over ({@link PaimonTableHandle#getSysBaseTable()}), and for the system tables that
     *       pick their snapshot on the BE ({@link PaimonScanParams#resolvesSnapshotOnBackend}) what
     *       the catalog would have done there is done here instead: see
     *       {@link #authorizeDeferredScan} and {@link #pinCatalogSnapshot}. Every other system table
     *       reads what the FE already planned, so it is handed over untouched. The relation-scoped
     *       scan params {@link #resolveScanTable} applied to the original wrapper are re-applied to
     *       the rebuilt one by {@link #reapplyScanParams}.</li>
     * </ul>
     */
    // Package-private for direct unit testing (PaimonBackendBoundTableTest).
    Table tableForBackend(PaimonTableHandle handle, Table scanTable) {
        return withBoundSchemaAuthentication(handle, () -> buildBackendTable(handle, scanTable));
    }

    private Table buildBackendTable(PaimonTableHandle handle, Table scanTable) {
        if (scanTable instanceof FileStoreTable) {
            // resolveScanTable's copy(...) merged the relation's dynamic options into the schema,
            // and the rebuild below goes through that schema, so this branch needs no re-application.
            return dropCatalogLoader((FileStoreTable) scanTable);
        }
        if (!handle.isSystemTable()) {
            return scanTable;
        }
        // The very same base table the FE-side wrapper was built over, so that the BE never sees a
        // different schema generation than the one this query was planned with.
        FileStoreTable dataTable = handle.getSysBaseTable();
        if (dataTable == null) {
            return scanTable;
        }
        String sysTableType = handle.getSysTableName();
        boolean resolvesOnBackend = PaimonScanParams.resolvesSnapshotOnBackend(sysTableType);
        if (PAIMON_FILES_SYSTEM_TABLE.equalsIgnoreCase(sysTableType)
                || "file_indexes".equalsIgnoreCase(sysTableType)) {
            authorizeDeferredScan(dataTable);
        }
        FileStoreTable preparedDataTable = dataTable;
        if (resolvesOnBackend) {
            preparedDataTable = pinCatalogSnapshot(preparedDataTable, dataTable);
        }
        Map<String, String> scanOptions = effectiveScanOptions(handle);
        boolean optionsAppliedToSource = PaimonScanParams.isOptionsPin(scanOptions);
        if (optionsAppliedToSource) {
            // Fallback snapshot translation consults each branch catalog, so options must be
            // resolved while both loaders are still present and only then made BE-safe.
            // Rebuild the backend wrapper with the same schema provenance used during binding and planning.
            preparedDataTable = (FileStoreTable) PaimonReaderOptions.runtimeSafeSystemSource(
                    preparedDataTable, scanOptions);
        }
        FileStoreTable baseForBackend = dropCatalogLoader(preparedDataTable);
        Table catalogLessSysTable = SystemTableLoader.load(sysTableType, baseForBackend);
        if (catalogLessSysTable == null) {
            return scanTable;
        }
        return reapplyScanParams(catalogLessSysTable, dataTable, resolvesOnBackend,
                optionsAppliedToSource ? Collections.emptyMap() : scanOptions);
    }

    /**
     * Re-apply the relation-scoped scan params to a rebuilt system-table wrapper.
     *
     * <p>{@link #resolveScanTable} applies {@code @incr} / {@code @options} to the wrapper the
     * handle carries, and every Paimon system table delegates {@code copy(...)} to the data table it
     * wraps. The wrapper rebuilt above is a different object, so the same copy has to be redone on
     * it, otherwise the BE would materialize its splits against the unpinned latest state. The
     * branches mirror {@link #resolveScanTable}'s exactly — one chokepoint's worth of logic applied
     * to two different objects.
     *
     * <p>This runs last on purpose: an explicit relation option outranks anything this class pins on
     * the rebuilt table, and {@code copy(...)} lets the option win. An incremental relation outranks
     * {@link #pinCatalogSnapshot} the same way but cannot inherit its bound, so it is bound to the
     * catalog's snapshot separately by {@link PaimonIncrementalScanParams#bindRangeToCatalog}.
     *
     * <p>The {@code @options} family is applied to the catalog-backed source before this method is
     * reached. That ordering is required for fallback tables because Paimon's snapshot translation
     * must consult each branch's catalog-visible pointer before the loaders are removed.
     */
    private Table reapplyScanParams(Table rebuiltSysTable, FileStoreTable dataTable,
            boolean resolvesOnBackend, Map<String, String> scanOptions) {
        if (scanOptions == null || scanOptions.isEmpty()) {
            return rebuiltSysTable;
        }
        if (PaimonScanParams.isOptionsPin(scanOptions)) {
            return PaimonScanParams.applyOptions(rebuiltSysTable, scanOptions);
        }
        Map<String, String> params = resolvesOnBackend
                ? PaimonIncrementalScanParams.bindRangeToCatalog(scanOptions, dataTable)
                : scanOptions;
        return rebuiltSysTable.copy(PaimonIncrementalScanParams.applyResetsIfIncremental(params));
    }

    /**
     * {@code $files} and {@code $file_indexes} plan only partition-level splits on the FE and re-plan
     * the base table on the BE through {@code DataTableScan#plan()}
     * ({@code FilesTable.FilesRead#createReader}). That
     * deferred plan normally authorizes itself through the catalog loader
     * ({@code CatalogEnvironment#tableQueryAuth} -&gt; {@code Catalog#authTableQuery}); once the
     * loader is dropped it silently allows everything. So authorize here, while the loader is still
     * around. Paimon discards the predicates the call returns (row level access control is a TODO in
     * {@code AbstractDataTableScan#authQuery}), so running it on the FE loses nothing.
     *
     * <p>Only {@code $files} and {@code $file_indexes} may do this: {@code auth(null)} means "every column" to
     * {@code Catalog#authTableQuery}, and the system tables that keep planning on the FE
     * ({@code $ro}, {@code $row_tracking}, {@code $audit_log}, {@code $binlog}) already authorize
     * themselves through {@code DataTableBatchScan} with the slot projection the query really reads.
     * Authorizing those again for every column would reject a user allowed to read only some of the
     * base columns. {@code $partitions} never reaches {@code plan()} on either side
     * ({@code listPartitionEntries} does not authorize), so it has no authorization to transfer.
     *
     * <p>A {@code scan.fallback-branch} table has to be authorized branch by branch.
     * {@code FallbackReadFileStoreTable#newScan} builds a {@code FallbackReadScan} over both
     * branches' own scans, so each authorizes itself, and {@code FileStoreTableFactory#create} gives
     * the fallback branch a {@link CatalogEnvironment} of its own carrying a branch-qualified
     * {@code Identifier}. Since the pair delegates {@code catalogEnvironment()} to its main branch,
     * authorizing the pair would check the main branch alone and never the fallback one - and once
     * its loader is dropped that missing check turns into a permanent allow, letting a user denied on
     * the fallback branch read the fallback rows of {@code $files}.
     */
    // Package-private for direct unit testing (PaimonBackendBoundTableTest).
    static void authorizeDeferredScan(FileStoreTable dataTable) {
        FileStoreTable undecorated = PaimonTableDecorators.unwrapToFallbackOrBase(dataTable);
        if (undecorated instanceof FallbackReadFileStoreTable) {
            FallbackReadFileStoreTable fallbackReadTable = (FallbackReadFileStoreTable) undecorated;
            authorizeBranch(fallbackReadTable.wrapped());
            authorizeBranch(fallbackReadTable.other());
            return;
        }
        authorizeBranch(undecorated);
    }

    private static void authorizeBranch(FileStoreTable branch) {
        CoreOptions options = branch.coreOptions();
        if (options.queryAuthEnabled()) {
            branch.catalogEnvironment().tableQueryAuth(options).auth(null);
        }
    }

    /**
     * For catalogs that manage versions themselves (Paimon REST / DLF REST) the committed snapshot
     * is the one the catalog points at, not the newest file in the snapshot directory: Paimon
     * publishes the snapshot file before the pointer moves, and a rollback leaves newer files
     * behind. Without the catalog loader {@code SnapshotManager} falls back to listing that
     * directory, so the BE could plan on a snapshot the catalog has not published while the FE
     * planned on the previous one. Pin the catalog-visible snapshot instead.
     *
     * <p>Only for {@link PaimonScanParams#resolvesSnapshotOnBackend} system tables, because only
     * those pick their snapshot inside the BE reader. Every other system table materializes the
     * splits the FE already planned, so pinning them would bind nothing that is not already bound.
     * The pin goes through {@code copyWithoutTimeTravel}, so it bounds which snapshot the BE plans
     * on without rewinding the BE's schema to that snapshot.
     *
     * <p>Known gap: {@code scan.snapshot-id} only bounds plans that go through
     * {@code DataTableScan}. {@code $snapshots} ({@code SnapshotManager#snapshotsWithinRange}) and
     * {@code $buckets} ({@code SnapshotReader#bucketEntries}) ignore it, so on the BE they observe
     * the snapshot directory rather than the catalog's pointer. Both are read-only metadata tables,
     * so this shows up only as a transient extra row inside the publication window of a
     * version-managed catalog.
     *
     * <p>Known gap: {@code $files} is planned in two phases and only the second one can be pinned.
     * The FE emits one marker split per partition of {@code SnapshotManager#latestSnapshot()} at
     * split generation time ({@code FilesTable.FilesScan#innerPlan} -&gt;
     * {@code SnapshotReader#partitions}), and that path reads {@code ManifestsReader#read(null, ..)},
     * which ignores {@code scan.snapshot-id} - so the marker set cannot be bound to the pin, and
     * {@code FilesSplit} is private to {@code FilesTable}, so Doris cannot emit a snapshot
     * independent marker either. A commit landing between initialization and split generation that
     * drops a partition therefore hides that partition's rows even though the BE stays on the older
     * snapshot. Paimon's two-phase plan has this gap regardless: before the pin the BE resolved the
     * latest snapshot at read time, i.e. across a strictly wider window, so this only moves which
     * side of the window the mismatch falls on.
     *
     * <p>A fallback pair is pinned branch by branch. Its branches may expose different committed
     * pointers, and pinning the pair through its delegated main catalog would otherwise translate
     * the fallback id against uncommitted snapshot files after that branch loader is removed.
     */
    // Package-private for direct unit testing (PaimonBackendBoundTableTest).
    static FileStoreTable pinCatalogSnapshot(FileStoreTable catalogLessTable, FileStoreTable dataTable) {
        return pinCatalogSnapshotOfBranches(PaimonTableDecorators.unwrapToFallbackOrBase(catalogLessTable),
                PaimonTableDecorators.unwrapToFallbackOrBase(dataTable));
    }

    private static FileStoreTable pinCatalogSnapshotOfBranches(FileStoreTable target, FileStoreTable source) {
        if (source instanceof FallbackReadFileStoreTable) {
            if (!(target instanceof FallbackReadFileStoreTable)) {
                throw new IllegalStateException("Catalog-less Paimon table lost its fallback branch");
            }
            FallbackReadFileStoreTable sourcePair = (FallbackReadFileStoreTable) source;
            FallbackReadFileStoreTable targetPair = (FallbackReadFileStoreTable) target;
            // A chain table nests its snapshot and delta branches in a pair of their own; pin those too.
            return PaimonTableDecorators.rebuildFallbackPair(targetPair,
                    pinCatalogSnapshotOfBranches(targetPair.wrapped(), sourcePair.wrapped()),
                    pinCatalogSnapshotOfBranches(targetPair.other(), sourcePair.other()));
        }
        return pinCatalogSnapshotBranch(target, source);
    }

    private static FileStoreTable pinCatalogSnapshotBranch(
            FileStoreTable target, FileStoreTable source) {
        if (!source.catalogEnvironment().supportsVersionManagement()) {
            return target;
        }
        Long snapshotId = source.snapshotManager().latestSnapshotId();
        if (snapshotId == null) {
            return target;
        }
        // Without time travel: pin which snapshot the BE plans on, leave schema resolution alone.
        return target.copyWithoutTimeTravel(
                Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(snapshotId)));
    }

    /**
     * Return an equivalent {@link FileStoreTable} without the catalog loader, so the BE never
     * deserializes a {@code HiveCatalogLoader} (and snapshot loading uses the filesystem instead of
     * the catalog's metastore). fileIO / location / schema (and the schema's options) are preserved.
     *
     * <p>A {@code scan.fallback-branch} table must be rebuilt branch by branch.
     * {@link FallbackReadFileStoreTable} exposes only its main branch through {@code schema()}, and
     * the plain {@code FileStoreTableFactory#create} re-expands the fallback branch from
     * {@code SchemaManager(fallbackBranch).latest()} instead of the object the FE captured. That
     * would ship a main/fallback pair from two different generations: after external DDL publishes
     * a new schema on both branches, the FE keeps planning on the cached M1/F1 while the BE gets
     * M1/F2 and fails in {@code FallbackReadFileStoreTable#validateSchema}. So rebuild each branch
     * from the schema the FE really planned with, and re-wrap.
     */
    // Package-private for direct unit testing (PaimonBackendBoundTableTest).
    static FileStoreTable dropCatalogLoader(FileStoreTable dataTable) {
        if (dataTable.catalogEnvironment().catalogLoader() == null) {
            return dataTable;
        }
        return dropCatalogLoaderOfBranches(PaimonTableDecorators.unwrapToFallbackOrBase(dataTable));
    }

    private static FileStoreTable dropCatalogLoaderOfBranches(FileStoreTable table) {
        if (table instanceof FallbackReadFileStoreTable) {
            // A chain table nests its snapshot and delta branches in a pair of their own; rebuild those too.
            FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) table;
            return PaimonTableDecorators.rebuildFallbackPair(pair,
                    dropCatalogLoaderOfBranches(pair.wrapped()), dropCatalogLoaderOfBranches(pair.other()));
        }
        return rebuildWithoutCatalogLoader(table);
    }

    private static FileStoreTable rebuildWithoutCatalogLoader(FileStoreTable branch) {
        // The factory invokes copy(Map) before returning, so selectors can rewind a schema-only
        // ALTER and fail field-option validation before the bound schema can be restored.
        Map<String, String> factoryOptions = new HashMap<>(branch.schema().options());
        PaimonScanParams.inheritedReadStateKeys().forEach(factoryOptions::remove);
        return FileStoreTableFactory.createWithoutFallbackBranch(
                branch.fileIO(), branch.location(), branch.schema().copy(factoryOptions), new Options(),
                CatalogEnvironment.empty()).copy(branch.schema());
    }

    private Table resolveTimestampHistoryTable(Table table, PaimonTableHandle handle) {
        if (handle.isSystemTable() && Arrays.asList("audit_log", "binlog", "row_tracking")
                .contains(handle.getSysTableName())) {
            Table pinned = handle.getSystemTableSource();
            if (pinned == null) {
                pinned = handle.getSysBaseTable();
            }
            return pinned == null ? prepareSystemSource(handle, reloadBaseTable(handle))
                    : prepareSystemSource(handle, pinned);
        }
        return resolveSchemaDictTable(table, handle);
    }

    /**
     * Resolves the {@link FileStoreTable} whose schema dictionary BE needs to field-id-match the native
     * data files for {@code table}. A normal data table IS the FileStoreTable. A read-optimized system
     * table ({@code $ro} &rarr; {@link ReadOptimizedTable}) is NOT a {@code FileStoreTable} (it wraps one)
     * but reads the BASE table's data files with the BASE field ids, so its dict must come from the base
     * FileStoreTable, reloaded here via the 2-arg base {@link Identifier}.
     *
     * <p>Restores legacy {@code PaimonScanNode} parity: legacy set {@code history_schema_info} for ANY
     * paimon table (incl. {@code $ro}) in {@code doInitialize}, so BE always took the field-id path. The
     * SPI connector had gated the dict on {@code instanceof FileStoreTable} and so emitted nothing for
     * {@code $ro}; with no {@code history_schema_info} BE's {@code gen_table_info_node_by_field_id} fell
     * into the legacy name-matching branch {@code by_parquet_name(tuple_descriptor, ...)} and dereferenced
     * a still-null tuple descriptor ({@code table_schema_change_helper.cpp:94}) &rarr; a SIGSEGV that
     * aborted the whole BE.
     *
     * <p>Returns {@code null} for a table with no native data files (metadata system tables take the JNI
     * path and never consult the dict), preserving the prior "emit nothing" behavior for those.
     */
    private Table resolveSchemaDictTable(Table table, PaimonTableHandle handle) {
        if (table instanceof FileStoreTable) {
            return table;
        }
        if (table instanceof ReadOptimizedTable) {
            FileStoreTable pinnedSource = handle.getSysBaseTable();
            // A reloaded source still needs the bound schema and data selector; otherwise the
            // native dictionary can disagree with the wrapper after either cache or handle reload.
            return withBoundSchemaAuthentication(handle, () -> PaimonReaderOptions.runtimeSafeSystemSource(
                    pinnedSource == null ? reloadBaseTable(handle) : pinnedSource, effectiveScanOptions(handle)));
        }
        return null;
    }

    /**
     * Reloads the BASE data table for a system handle via the 2-arg base {@link Identifier}, under the
     * FE-injected authenticator (D-052) when a context is present — mirroring {@link #resolveTable}'s
     * reload. Used to obtain the underlying {@link FileStoreTable} of a {@code $ro} read so its schema
     * dictionary can be emitted.
     */
    private Table reloadBaseTable(PaimonTableHandle handle) {
        Identifier baseId = Identifier.create(handle.getDatabaseName(), handle.getTableName());
        try {
            if (context == null) {
                return catalogOps.getTable(baseId);
            }
            return context.executeAuthenticated(() -> catalogOps.getTable(baseId));
        } catch (Exception e) {
            throw new RuntimeException("Failed to load Paimon base table for schema dict: " + baseId, e);
        }
    }

    /**
     * Extracts the raw per-table vended credential token from a REST catalog table's
     * {@link RESTTokenFileIO} (port of legacy {@code PaimonVendedCredentialsProvider
     * .extractRawVendedCredentials}, paimon SDK only). Returns empty for a non-REST table (different
     * FileIO) or when no valid token is available — the gate is the table's FileIO type, equivalent
     * to legacy's "metastore is REST" check for the read path.
     */
    static Map<String, String> extractVendedToken(Table table) {
        if (table == null) {
            return Collections.emptyMap();
        }
        FileIO fileIO = table.fileIO();
        if (!(fileIO instanceof RESTTokenFileIO)) {
            return Collections.emptyMap();
        }
        RESTToken token = ((RESTTokenFileIO) fileIO).validToken();
        Map<String, String> raw = token == null ? null : token.token();
        return raw == null ? Collections.emptyMap() : new HashMap<>(raw);
    }

    private PaimonScanRange buildJniScanRange(Split split, String defaultFileFormat,
            Map<String, String> partitionValues, boolean isDataSplit, long weightDenominator) {
        long splitWeight = 0;
        if (isDataSplit) {
            splitWeight = computeSplitWeight((DataSplit) split);
        } else {
            splitWeight = split.rowCount();
        }

        String serializedSplit = encodeSplit(split);

        // Emit the real data-file format (orc/parquet/avro), not the reader transport name "jni".
        // JNI routing is gated by the paimon.split property. For a
        // DataSplit the format is the FIRST data-file suffix (falling back to the table default); a
        // non-DataSplit has no data file and falls back to the table default (legacy DUMMY_PATH -> orElse).
        String fileFormat = isDataSplit
                ? dataSplitFileFormat((DataSplit) split, defaultFileFormat)
                : defaultFileFormat;
        PaimonScanRange.Builder builder = new PaimonScanRange.Builder()
                .fileFormat(fileFormat)
                .paimonSplit(serializedSplit)
                .partitionValues(partitionValues)
                .selfSplitWeight(splitWeight)
                .targetSplitSize(weightDenominator);
        if (isDataSplit) {
            // Same bucket property as the native arm: which reader BE ends up using must not change
            // what a sibling connector can learn about the split (see PaimonScanRange's props).
            builder.bucket(((DataSplit) split).bucket());
        }
        return builder.build();
    }

    private PaimonScanRange buildRustScanRange(DataSplit split, String defaultFileFormat,
            Map<String, String> partitionValues, long weightDenominator, SplitEncoder encoder, boolean audit) {
        String payload = encodeRustSplit(encoder);
        PaimonScanRange.Builder builder = new PaimonScanRange.Builder();
        return (audit ? builder.rustAuditSplit(payload) : builder.rustSplit(payload))
                .fileFormat(dataSplitFileFormat(split, defaultFileFormat))
                .partitionValues(partitionValues)
                .selfSplitWeight(computeSplitWeight(split))
                .targetSplitSize(weightDenominator)
                .bucket(split.bucket())
                .build();
    }

    /**
     * Whether a {@link DataSplit} contributes a precomputed COUNT(*)-pushdown row count: true iff count
     * pushdown is active for this scan AND the split's merged (post-merge / post-deletion-vector) row
     * count is precomputed by the paimon SDK. Mirrors legacy {@code PaimonScanNode}'s count gate
     * ({@code applyCountPushdown && dataSplit.mergedRowCount().isPresent()}, the FIRST routing arm).
     * Extracted as a pure static so the correctness-critical count routing decision is unit-testable
     * with a real {@link DataSplit}, like {@link #shouldUseNativeReader}.
     */
    static boolean isCountPushdownSplit(boolean countPushdown, DataSplit dataSplit) {
        return countPushdown && dataSplit.mergedRowCount().isPresent();
    }

    /**
     * Builds the single collapsed COUNT(*)-pushdown range: a JNI-serialized {@link DataSplit} (legacy
     * {@code new PaimonSplit(dataSplit)}) carrying the summed merged row count via {@code paimon.row_count}
     * &rarr; BE's {@code table_level_row_count} &rarr; {@code CountReader}, so BE emits the count without
     * reading data. Uses the same Java-object split serialization as {@link #buildJniScanRange}.
     */
    private PaimonScanRange buildCountRange(DataSplit dataSplit, String defaultFileFormat,
            Map<String, String> partitionValues, long rowCount, long weightDenominator) {
        String serializedSplit = encodeSplit(dataSplit);
        // FIX-JNI-FILE-FORMAT (P7-1) + FIX-L11: real data-file format from the first data-file suffix, not
        // "jni" and not the bare table default (see buildJniScanRange / dataSplitFileFormat).
        return new PaimonScanRange.Builder()
                .fileFormat(dataSplitFileFormat(dataSplit, defaultFileFormat))
                .paimonSplit(serializedSplit)
                .partitionValues(partitionValues)
                .selfSplitWeight(computeSplitWeight(dataSplit))
                .targetSplitSize(weightDenominator)
                .rowCount(rowCount)
                .build();
    }

    /**
     * Slices a native data file into {@code [start, length]} sub-ranges for read parallelism
     * (FIX-NATIVE-SUBSPLIT), porting the specified-size branch of legacy {@code FileSplitter.splitFile}
     * (the connector has no block locations, so the block-based branch is never reached). Byte-identical
     * to {@code FileSplitter.java:129-144}, including the
     * <b>{@code > 1.1D} tail guard</b> — the LAST range absorbs a remainder of up to 1.1&times; the
     * target instead of emitting a tiny tail split (a naive {@code ceilDiv} would differ). The ranges
     * tile {@code [0, fileLength)} contiguously with no gap/overlap. A zero/negative file length yields
     * no range (legacy skips empty files); a non-positive target yields a single whole-file range —
     * used under COUNT(*) pushdown (see {@link #buildNativeRanges}, where legacy keeps the split whole
     * via {@code splittable=!applyCountPushdown}); {@link #determineTargetSplitSize} otherwise never
     * returns &le; 0. Pure static so the offset math is unit-testable against the fe-core source it ports.
     */
    static List<long[]> computeFileSplitOffsets(long fileLength, long targetSplitSize) {
        List<long[]> result = new ArrayList<>();
        if (fileLength <= 0) {
            return result;
        }
        if (targetSplitSize <= 0) {
            result.add(new long[] {0L, fileLength});
            return result;
        }
        long bytesRemaining;
        for (bytesRemaining = fileLength;
                (double) bytesRemaining / (double) targetSplitSize > 1.1D;
                bytesRemaining -= targetSplitSize) {
            result.add(new long[] {fileLength - bytesRemaining, targetSplitSize});
        }
        if (bytesRemaining != 0L) {
            result.add(new long[] {fileLength - bytesRemaining, bytesRemaining});
        }
        return result;
    }

    /**
     * Computes the native target file split size, porting legacy
     * {@code PaimonScanNode.determineTargetFileSplitSize} + {@code FileQueryScanNode.applyMaxFileSplitNumLimit}
     * with plain longs (the connector cannot import {@code SessionVariable}). The legacy
     * {@code isBatchMode -> 0} branch is omitted: paimon is never batch-mode on the plugin path. Pure
     * static so the heuristic is unit-testable.
     */
    static long determineTargetSplitSize(long fileSplitSize, long maxInitialSplitSize, long maxSplitSize,
            long maxInitialSplitNum, long maxFileSplitNum, long totalNativeFileSize) {
        if (fileSplitSize > 0) {
            return fileSplitSize;
        }
        long result = (totalNativeFileSize >= maxSplitSize * maxInitialSplitNum)
                ? maxSplitSize : maxInitialSplitSize;
        if (maxFileSplitNum > 0 && totalNativeFileSize > 0) {
            long minSplitSizeForMaxNum = (totalNativeFileSize + maxFileSplitNum - 1L) / maxFileSplitNum;
            result = Math.max(result, minSplitSizeForMaxNum);
        }
        return result;
    }

    /**
     * Reads the 5 file-split session vars (VariableMgr.toMap channel) and sums the native-eligible
     * file sizes across {@code dataSplits}, then delegates to the pure-static
     * {@link #determineTargetSplitSize}. Mirrors legacy {@code determineTargetFileSplitSize}'s
     * once-per-scan computation (summing every {@code supportNativeReader}-eligible RawFile, like
     * {@code PaimonScanNode.java:552-564}).
     */
    private long resolveTargetSplitSize(ConnectorSession session, List<DataSplit> dataSplits, long coarseSplitSize) {
        long totalNativeFileSize = 0;
        for (DataSplit dataSplit : dataSplits) {
            Optional<List<RawFile>> rawFiles = dataSplit.convertToRawFiles();
            if (!supportNativeReader(rawFiles)) {
                continue;
            }
            for (RawFile file : rawFiles.get()) {
                totalNativeFileSize += file.fileSize();
            }
        }
        long maxFileSplitNum = sessionLong(session, MAX_FILE_SPLIT_NUM, DEFAULT_MAX_FILE_SPLIT_NUM);
        if (coarseSplitSize > 0) {
            // The dedicated target replaces file_split_size, but keeps the count-derived bound.
            return maxFileSplitNum > 0 && totalNativeFileSize > 0
                    ? Math.max(coarseSplitSize, (totalNativeFileSize + maxFileSplitNum - 1L) / maxFileSplitNum)
                    : coarseSplitSize;
        }
        return determineTargetSplitSize(
                sessionLong(session, FILE_SPLIT_SIZE, 0L),
                sessionLong(session, MAX_INITIAL_FILE_SPLIT_SIZE, DEFAULT_MAX_INITIAL_FILE_SPLIT_SIZE),
                sessionLong(session, MAX_FILE_SPLIT_SIZE, DEFAULT_MAX_FILE_SPLIT_SIZE),
                sessionLong(session, MAX_INITIAL_FILE_SPLIT_NUM, DEFAULT_MAX_INITIAL_FILE_SPLIT_NUM),
                maxFileSplitNum,
                totalNativeFileSize);
    }

    /**
     * The proportional-weight denominator (FIX-A1) = legacy scan-level {@code targetSplitSize}
     * ({@code PaimonScanNode:497-500}): {@code file_split_size} when set ({@code > 0}), else
     * {@code max_file_split_size} (default 64 MB). Exact parity with legacy
     * {@code getFileSplitSize() > 0 ? getFileSplitSize() : getMaxSplitSize()}. This is DISTINCT from
     * {@link #resolveTargetSplitSize} (the native file-splitting granularity); it is the divisor for the FE
     * {@code FileSplit} proportional split weight and is applied to EVERY split type (native / JNI / count),
     * even under COUNT(*) pushdown where the file-splitting size is 0.
     */
    static long resolveSplitWeightDenominator(ConnectorSession session) {
        long fileSplitSize = sessionLong(session, FILE_SPLIT_SIZE, 0L);
        return fileSplitSize > 0
                ? fileSplitSize
                : sessionLong(session, MAX_FILE_SPLIT_SIZE, DEFAULT_MAX_FILE_SPLIT_SIZE);
    }

    /**
     * Reads a long session var from the SPI session properties (VariableMgr.toMap channel), falling
     * back to {@code defaultValue} when absent/blank/unparseable. Mirrors the null-tolerant
     * {@link #isForceJniScannerEnabled} pattern.
     */
    private static long sessionLong(ConnectorSession session, String key, long defaultValue) {
        if (session == null) {
            return defaultValue;
        }
        String value = session.getSessionProperties().get(key);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private long computeSplitWeight(DataSplit dataSplit) {
        List<DataFileMeta> metas = dataSplit.dataFiles();
        if (metas != null && !metas.isEmpty()) {
            return metas.stream().mapToLong(DataFileMeta::fileSize).sum();
        }
        return dataSplit.rowCount();
    }

    /**
     * Screens a {@link DataSplit} for JNI overrides and native file-format support.
     * The planner also checks that Avro splits have a single schema history and need no merging.
     *
     * <p>{@code forceJni} is the T19 name-force: {@code binlog} / {@code audit_log} system tables are
     * paimon {@code DataTable}s whose {@code DataSplit.convertToRawFiles()} may succeed, but the native
     * reader cannot reproduce their read semantics (binlog pack/merge + array materialization;
     * audit_log rowkind/sequence-number projection), so they would silently return wrong rows. Legacy
     * forces them to JNI ({@code PaimonScanNode.shouldForceJniForSystemTable}, captured by
     * {@link PaimonTableHandle#isForceJni()}). It must NOT over-force: metadata sys tables already go
     * JNI via the non-DataSplit path, and a non-forced {@code DataTable} like "ro" (forceJni=false)
     * must still be allowed native.
     *
     * <p>{@code forceJniScanner} is the user/session escape hatch ({@code SET force_jni_scanner=true},
     * read via {@link #isForceJniScannerEnabled}): when set, every native-eligible split is routed to JNI
     * to dodge native-reader bugs. Default false, so normal reads are unaffected.
     *
     * <p>Extracted as a pure static so the correctness-critical routing decision is unit-testable
     * with real {@link RawFile}s, without driving a full Paimon {@code ReadBuilder}/{@code TableScan}.
     */
    static boolean shouldUseNativeReader(boolean forceJni, boolean forceJniScanner,
            Optional<List<RawFile>> optRawFiles) {
        return shouldUseNativeReader(forceJni, forceJniScanner, false, optRawFiles);
    }

    static boolean shouldUseNativeReader(boolean forceJni, boolean forceJniScanner,
            boolean hasVariantProjection, Optional<List<RawFile>> optRawFiles) {
        Set<Long> physicalVariantSchemaIds = hasVariantProjection && optRawFiles.isPresent()
                ? optRawFiles.get().stream().map(RawFile::schemaId).collect(Collectors.toSet())
                : Collections.emptySet();
        return shouldUseNativeReader(forceJni, forceJniScanner, hasVariantProjection,
                physicalVariantSchemaIds, optRawFiles);
    }

    static boolean shouldUseNativeReader(boolean forceJni, boolean forceJniScanner,
            boolean hasVariantProjection, Set<Long> physicalVariantSchemaIds,
            Optional<List<RawFile>> optRawFiles) {
        // An ORC file is safe only when its historical physical schema predates the projected Variant
        // field; BE never needs to install a Variant schema override for that file. All JNI forcing remains
        // unconditional because the JNI scanner supports the Variant execution carrier.
        return !forceJni && !forceJniScanner && (hasVariantProjection
                ? supportNativeVariantReader(optRawFiles, physicalVariantSchemaIds)
                : supportNativeReader(optRawFiles));
    }

    private Set<Long> physicalVariantSchemaIds(Table table, PaimonTableHandle handle,
            RowType currentRowType, List<ConnectorColumnHandle> columns, List<DataSplit> dataSplits) {
        Set<Integer> projectedVariantFieldIds = columns.stream()
                .filter(PaimonColumnHandle.class::isInstance)
                .map(PaimonColumnHandle.class::cast)
                .map(column -> currentRowType.getFields().stream()
                        .filter(field -> field.name().equalsIgnoreCase(column.getName()))
                        .findFirst().orElse(null))
                .filter(Objects::nonNull)
                .filter(field -> containsVariant(field.type()))
                .map(DataField::id)
                .collect(Collectors.toSet());
        if (projectedVariantFieldIds.isEmpty()) {
            return Collections.emptySet();
        }

        Set<Long> rawSchemaIds = new HashSet<>();
        for (DataSplit split : dataSplits) {
            split.convertToRawFiles()
                    .ifPresent(files -> files.forEach(file -> rawSchemaIds.add(file.schemaId())));
        }
        // $ro wraps the pinned base FileStoreTable but reads that base table's schema ids. Using the
        // wrapper here would conservatively label every historical ORC schema as physical Variant.
        Table physicalSchemaTable = resolveSchemaDictTable(table, handle);
        if (!(physicalSchemaTable instanceof FileStoreTable)) {
            return rawSchemaIds;
        }

        Set<Long> physicalVariantSchemaIds = new HashSet<>();
        SchemaManager schemaManager = ((FileStoreTable) physicalSchemaTable).schemaManager();
        for (long schemaId : rawSchemaIds) {
            TableSchema physicalSchema = schemaManager.schema(schemaId);
            if (physicalSchema == null || physicalSchema.fields().stream()
                    .anyMatch(field -> projectedVariantFieldIds.contains(field.id())
                            && containsVariant(field.type()))) {
                physicalVariantSchemaIds.add(schemaId);
            }
        }
        return physicalVariantSchemaIds;
    }

    static boolean containsNanosecondTimestamp(DataType type) {
        if (type instanceof org.apache.paimon.types.TimestampType) {
            return ((org.apache.paimon.types.TimestampType) type).getPrecision() > 6;
        }
        switch (type.getTypeRoot()) {
            case ARRAY:
                return containsNanosecondTimestamp(((ArrayType) type).getElementType());
            case MAP:
                MapType map = (MapType) type;
                return containsNanosecondTimestamp(map.getKeyType())
                        || containsNanosecondTimestamp(map.getValueType());
            case ROW:
                return ((RowType) type).getFields().stream()
                        .anyMatch(field -> containsNanosecondTimestamp(field.type()));
            default:
                return false;
        }
    }

    private static boolean containsVariant(DataType type) {
        switch (type.getTypeRoot()) {
            case VARIANT:
                return true;
            case ARRAY:
                return containsVariant(((ArrayType) type).getElementType());
            case MAP:
                MapType map = (MapType) type;
                return containsVariant(map.getKeyType()) || containsVariant(map.getValueType());
            case ROW:
                return ((RowType) type).getFields().stream()
                        .anyMatch(field -> containsVariant(field.type()));
            default:
                return false;
        }
    }

    private static boolean projectsVariant(
            RowType rowType, List<ConnectorColumnHandle> columns) {
        List<String> fieldNames = rowType.getFieldNames().stream()
                .map(String::toLowerCase).collect(Collectors.toList());
        return columns.stream().filter(PaimonColumnHandle.class::isInstance)
                .map(PaimonColumnHandle.class::cast)
                .mapToInt(column -> fieldNames.indexOf(column.getName().toLowerCase()))
                .filter(index -> index >= 0)
                .anyMatch(index -> containsVariant(rowType.getTypeAt(index)));
    }

    private static Set<Integer> scanReadFieldIds(RowType rowType, List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter) {
        Set<String> names = columns.stream().filter(PaimonColumnHandle.class::isInstance)
                .map(PaimonColumnHandle.class::cast)
                .filter(column -> !column.isMetadataColumn())
                .map(column -> column.getName().toLowerCase(Locale.ROOT))
                .collect(Collectors.toSet());
        filter.ifPresent(expression -> collectFilterColumnNames(expression, names));
        return rowType.getFields().stream()
                .filter(field -> names.contains(field.name().toLowerCase(Locale.ROOT)))
                .map(DataField::id).collect(Collectors.toSet());
    }

    private static void collectFilterColumnNames(ConnectorExpression expression, Set<String> names) {
        if (expression instanceof ConnectorColumnRef) {
            names.add(((ConnectorColumnRef) expression).getColumnName().toLowerCase(Locale.ROOT));
        }
        expression.getChildren().forEach(child -> collectFilterColumnNames(child, names));
    }

    private static RowType branchReadType(RowType scanType, FileStoreTable branch, Set<Integer> readFieldIds) {
        // Fallback schemas agree positionally, but field IDs and names may evolve independently.
        RowType branchType = branch.rowType();
        List<DataField> fields = new ArrayList<>();
        for (int i = 0; i < scanType.getFieldCount(); i++) {
            if (readFieldIds.contains(scanType.getFields().get(i).id())) {
                // Keep the query name for logical paths, but match files by the branch's own ID.
                fields.add(branchType.getFields().get(i).newName(scanType.getFields().get(i).name()));
            }
        }
        return new RowType(fields);
    }

    static FileStoreTable legacyOrcSplitTable(FileStoreTable table, Split split) {
        FileStoreTable base = PaimonTableDecorators.unwrapToFallbackOrBase(table);
        if (base instanceof FallbackReadFileStoreTable) {
            FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) base;
            // The outer wrapper selects the branch. Unwrapping an index all the way
            // to its files would lose that marker and use unrelated schema IDs.
            while (split instanceof QueryAuthSplit auth) {
                split = auth.split();
            }
            if (!(split instanceof FallbackReadFileStoreTable.FallbackSplit)) {
                // A split planned through the pair's SnapshotReader (a file-creation-time read) comes from its
                // wrapped branch.
                return pair.wrapped();
            }
            boolean fallback = ((FallbackReadFileStoreTable.FallbackSplit) split).isFallback();
            // Match the SDK reader's branch selection before reading either options or historical schemas.
            return PaimonReaderOptions.isWrappedFirst(pair) != fallback ? pair.wrapped() : pair.other();
        }
        return base;
    }

    /** Positions in the partition row of the partition columns that hold binary values. */
    private static int[] binaryPartitionFields(Table table) {
        RowType partitionType = table.rowType().project(table.partitionKeys());
        return java.util.stream.IntStream.range(0, partitionType.getFieldCount()).filter(field -> {
            DataTypeRoot typeRoot = partitionType.getTypeAt(field).getTypeRoot();
            return typeRoot == DataTypeRoot.BINARY || typeRoot == DataTypeRoot.VARBINARY;
        }).toArray();
    }

    /**
     * Paimon finds the files of a partition under the directory its values name. With {@code partition.legacy-name}
     * = true, the default, it names a partition after the string of each value, which for a non-NULL binary value
     * is the Java array object ({@code [B@1b6d3586}) rather than its bytes, and every resolution of the name
     * differs. A file written under such a name, or looked up under one, is never found: Paimon's own read fails,
     * while the BE skips a missing file of an external table and would silently drop the partition's rows. A file
     * with an external path is found by the path its metadata records. A system wrapper reports the options of the
     * main branch while a fallback split is planned and read under its own branch, so the options and schemas come
     * from the branch that produced the split; for the wrappers read through JNI that branch is resolved from the
     * pinned source of the wrapper.
     *
     * <p>The schema a file refers to does not prove how the file was named, because dynamic options
     * ({@code spark.paimon.*}, Flink hints, {@code Table.copy}) keep the schema ID: a file whose schema uses legacy
     * names fails only if it is also missing at its planned path. With {@code index-file-in-data-file-dir} = true, a
     * deletion vector written without an external data path is looked up under the directory of its partition too,
     * whatever the path of its data file, and the BE skips the whole data file when it cannot open the deletion
     * vector, so every deletion vector must exist. Each path is checked once per scan.
     */
    private void checkBinaryPartitionFiles(PaimonTableHandle handle, Table table, DataSplit split,
            int[] binaryPartitionFields, Supplier<Table> schemaTable,
            Map<FileStoreTable, Map<Long, Boolean>> legacyPartitionNameSchemas, Map<String, Boolean> fileExistence) {
        BinaryRow partition = split.partition();
        OptionalInt nonNullField = Arrays.stream(binaryPartitionFields)
                .filter(field -> !partition.isNullAt(field)).findFirst();
        if (!nonNullField.isPresent()) {
            return;
        }
        int binaryField = nonNullField.getAsInt();
        FileStoreTable splitTable = schemaTable.get() == null
                ? null : legacyOrcSplitTable((FileStoreTable) schemaTable.get(), split);
        Table optionsTable = splitTable == null ? table : splitTable;
        CoreOptions options = CoreOptions.fromMap(optionsTable.options());
        boolean legacyLookup = options.legacyPartitionName();
        // Deletion vectors under the table's index directory do not depend on partition names. The option is
        // immutable, so every writer of the table used this value.
        List<DeletionFile> deletionFiles = options.indexFileInDataFileDir() ? split.deletionFiles().orElse(null) : null;
        List<DataFileMeta> files = split.dataFiles();
        for (int i = 0; i < files.size(); i++) {
            DataFileMeta file = files.get(i);
            if (!file.externalPath().isPresent()) {
                if (legacyLookup) {
                    throw binaryPartitionReadError(handle, "the table uses legacy partition names"
                            + " ('partition.legacy-name' = 'true'), under which Paimon names partition "
                            + binaryPartitionName(table, partition, binaryField) + " after a Java array object"
                            + " rather than its bytes, so the files of the partition are never found");
                }
                if (splitTable != null && legacyPartitionNameSchemas
                        .computeIfAbsent(splitTable, ignored -> new HashMap<>())
                        .computeIfAbsent(file.schemaId(), id -> withSchemaHistoryAuthentication(() -> CoreOptions
                                .fromMap(splitTable.schemaManager().schema(id).options()).legacyPartitionName()))
                        && !fileExists(optionsTable.fileIO(), split.bucketPath() + "/" + file.fileName(),
                                fileExistence)) {
                    throw binaryPartitionReadError(handle, "data file " + file.fileName() + " of partition "
                            + binaryPartitionName(table, partition, binaryField) + " was written while the table"
                            + " used legacy partition names ('partition.legacy-name' = 'true'), under which Paimon"
                            + " names the partition after a Java array object rather than its bytes, so the file is"
                            + " not under the directory of the partition");
                }
            }
            DeletionFile deletionFile = deletionFiles == null ? null : deletionFiles.get(i);
            if (deletionFile != null && !fileExists(optionsTable.fileIO(), deletionFile.path(), fileExistence)) {
                throw binaryPartitionReadError(handle, "deletion vector file "
                        + new Path(deletionFile.path()).getName() + " of data file " + file.fileName()
                        + " of partition " + binaryPartitionName(table, partition, binaryField)
                        + " does not exist: the table keeps index files with its data files"
                        + " ('index-file-in-data-file-dir' = 'true'), so a deletion vector written without an external"
                        + " path is looked up under the directory of its partition, and legacy partition names"
                        + " ('partition.legacy-name' = 'true') name the partition after a Java array object rather"
                        + " than its bytes");
            }
        }
    }

    private static String binaryPartitionName(Table table, BinaryRow partition, int binaryField) {
        return table.partitionKeys().get(binaryField) + " = 0x"
                + java.util.HexFormat.of().withUpperCase().formatHex(partition.getBinary(binaryField));
    }

    private static DorisConnectorException binaryPartitionReadError(PaimonTableHandle handle, String reason) {
        return new DorisConnectorException("Cannot read Paimon table " + handle.getDatabaseName() + "."
                + handle.getTableName() + ": " + reason + ". Paimon cannot read the partition either; a table with a"
                + " binary partition column needs 'partition.legacy-name' = 'false' before its data is written");
    }

    private boolean fileExists(FileIO fileIO, String path, Map<String, Boolean> fileExistence) {
        return fileExistence.computeIfAbsent(path, ignored -> withSchemaHistoryAuthentication(() -> {
            try {
                return fileIO.exists(new Path(path));
            } catch (IOException e) {
                throw new DorisConnectorException("Failed to check whether Paimon file " + path + " exists", e);
            }
        }));
    }

    private static Map<String, Map<List<String>, Boolean>> logicalReadPaths(
            List<ConnectorColumnHandle> columns) {
        Map<String, Map<List<String>, Boolean>> paths = new HashMap<>();
        for (ConnectorColumnHandle handle : columns) {
            if (handle instanceof PaimonColumnHandle column && !column.logicalReadPaths().isEmpty()) {
                paths.put(column.getName().toLowerCase(Locale.ROOT), column.logicalReadPaths());
            }
        }
        return paths;
    }

    // FormatReaderMapping prunes a struct recursively. Sharing a container ID alone
    // does not preserve its null bit or offsets if every physical leaf disappeared.
    static boolean missingPhysicalChild(DataType old, DataType current, List<String> path, int depth,
            boolean needsValue) {
        return new NestedProjection().missingPhysicalChild(old, current, path, depth, needsValue);
    }

    // Reuse the name index and validity checks across sibling paths. Structural hashes
    // would traverse the same wide types again on every lookup.
    private static final class NestedProjection {
        private final Map<RowType, Map<String, List<DataField>>> fields = new java.util.IdentityHashMap<>();
        private final Map<DataType, Map<DataType, Boolean>> leaves = new java.util.IdentityHashMap<>();

        private boolean hasPhysicalLeaf(DataType old, DataType current) {
            if (!current.is(DataTypeFamily.CONSTRUCTED)) {
                return true;
            }
            return leaves.computeIfAbsent(old, ignored -> new java.util.IdentityHashMap<>())
                    .computeIfAbsent(current, ignored -> findPhysicalLeaf(old, current));
        }

        private boolean findPhysicalLeaf(DataType old, DataType current) {
            if (old instanceof RowType source && current instanceof RowType target) {
                for (DataField field : target.getFields()) {
                    if (source.containsField(field.id())
                            && hasPhysicalLeaf(source.getField(field.id()).type(), field.type())) {
                        return true;
                    }
                }
                return false;
            }
            if (old instanceof ArrayType source && current instanceof ArrayType target) {
                return hasPhysicalLeaf(source.getElementType(), target.getElementType());
            }
            if (old instanceof MapType source && current instanceof MapType target) {
                return hasPhysicalLeaf(source.getKeyType(), target.getKeyType())
                        && hasPhysicalLeaf(source.getValueType(), target.getValueType());
            }
            return true;
        }

        boolean missingPhysicalChild(DataType old, DataType current, List<String> path, int depth,
                boolean needsValue) {
            if (!hasPhysicalLeaf(old, current)) {
                return true;
            }
            // A null test or length needs only the container. A whole value needs all its descendants.
            String child = depth < path.size() ? path.get(depth) : null;
            if (child == null && !needsValue) {
                return false;
            }
            if (old instanceof RowType source && current instanceof RowType target) {
                // Match the planner's normalized keys. Case-insensitive comparison also folds dotless i.
                List<DataField> children = child == null ? target.getFields()
                        : fields.computeIfAbsent(target, row -> row.getFields().stream()
                                .collect(Collectors.groupingBy(field -> field.name().toLowerCase(Locale.ROOT))))
                                .getOrDefault(child.toLowerCase(Locale.ROOT), List.of());
                for (DataField field : children) {
                    if (source.containsField(field.id())
                            && missingPhysicalChild(source.getField(field.id()).type(), field.type(),
                                    path, depth + 1, needsValue)) {
                        return true;
                    }
                }
            } else if (old instanceof ArrayType source && current instanceof ArrayType target) {
                return missingPhysicalChild(source.getElementType(), target.getElementType(), path,
                        depth + 1, needsValue);
            } else if (old instanceof MapType source && current instanceof MapType target) {
                // Element access (*) consumes keys for lookup and follows the remaining path on values.
                boolean lookup = "*".equals(child);
                return ((child == null || lookup || "KEYS".equals(child))
                        && missingPhysicalChild(source.getKeyType(), target.getKeyType(), path,
                                lookup ? path.size() : depth + 1, lookup || needsValue))
                        || ((child == null || lookup || "VALUES".equals(child))
                        && missingPhysicalChild(source.getValueType(), target.getValueType(), path,
                                depth + 1, needsValue));
            }
            return false;
        }
    }

    // One instance per branch per scan. Building a RowType validates every field name, so
    // rebuilding it for each split would make planning proportional to splits times table width.
    final class NativeCastChecks {
        private final PaimonTableHandle handle;
        private final FileStoreTable branch;
        private final long currentSchemaId;
        private final Supplier<RowType> projection;
        private final Supplier<Set<Integer>> fieldIds;
        private final Map<Long, Boolean> casts;
        private final Map<Long, Boolean> orcTimestamps = new HashMap<>();
        private final Set<Long> checkedFullSchemas = new HashSet<>();
        private final Map<Long, RowType> nestedSchemas = new HashMap<>();
        private final Map<Long, Set<Integer>> checkedNestedFields = new HashMap<>();
        private final Map<Boolean, Consumer<DataSplit>> mergeChecks = new HashMap<>();

        NativeCastChecks(PaimonTableHandle handle, FileStoreTable branch, Map<Long, Boolean> casts,
                Supplier<RowType> projection) {
            this.handle = handle;
            this.branch = branch;
            this.currentSchemaId = branch.schema().id();
            this.casts = casts;
            this.projection = com.google.common.base.Suppliers.memoize(projection::get);
            this.fieldIds = com.google.common.base.Suppliers.memoize(() -> this.projection.get().getFields().stream()
                    .map(DataField::id).collect(Collectors.toSet()));
        }

        void validateNestedProjection(Split split,
                Map<String, Map<List<String>, Boolean>> logicalPaths, int pathDepth) {
            if (split instanceof DataSplit data) {
                validateNestedProjection(data, logicalPaths, pathDepth);
            } else if (split instanceof IncrementalSplit diff
                    && !branch.coreOptions().dataEvolutionNestedFieldEnabled()) {
                // A diff merges two snapshots. A surviving file on either side can supply the result.
                for (DataFileMeta file : com.google.common.collect.Iterables.concat(
                        diff.beforeFiles(), diff.afterFiles())) {
                    validateNestedFile(file, null, logicalPaths, pathDepth);
                }
            }
        }

        private Consumer<DataSplit> mergeValidator(boolean retracts) {
            List<DataField> inputs = new ArrayList<>();
            Map<String, Map<List<String>, Boolean>> comparisons = new HashMap<>();
            CoreOptions options = branch.coreOptions();
            Set<String> required = new HashSet<>(branch.primaryKeys());
            Set<String> sequence = new HashSet<>(options.sequenceField());
            List<DataField> ordering = new ArrayList<>();
            Set<Integer> projected = fieldIds.get();
            boolean partial = options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE;
            if (partial) {
                // A shared sequence field has one effective comparator. Let the
                // same SDK factory as the reader resolve it and any delete groups.
                RowType read = new RowType(branch.rowType().getFields().stream()
                        .filter(field -> projected.contains(field.id()) || required.contains(field.name())
                                || sequence.contains(field.name())).toList());
                RowType adjusted = PrimaryKeyTableUtils.createMergeFunctionFactory(branch.schema())
                        .adjustReadType(read);
                Set<String> groupOrdering = branch.options().keySet().stream()
                        .filter(PartialUpdateMergeFunction::isSequenceGroupOption)
                        .flatMap(key -> PartialUpdateMergeFunction.sequenceGroupOrderingFields(key).stream())
                        .collect(Collectors.toSet());
                adjusted.getFieldNames().stream().filter(groupOrdering::contains).forEach(required::add);
            }
            for (DataField field : branch.rowType().getFields()) {
                if (!field.type().is(DataTypeFamily.CONSTRUCTED)) {
                    continue;
                }
                if (required.contains(field.name())) {
                    inputs.add(field);
                } else if (sequence.contains(field.name())) {
                    ordering.add(field);
                } else if (projected.contains(field.id())
                        && (partial || options.mergeEngine() == CoreOptions.MergeEngine.AGGREGATE)) {
                    Map<List<String>, Boolean> paths = comparisonPaths(field, options, retracts);
                    if (!paths.isEmpty()) {
                        inputs.add(field);
                        comparisons.put(field.name().toLowerCase(Locale.ROOT), paths);
                    }
                }
            }
            NativeCastChecks checks = new NativeCastChecks(handle, branch, casts, () -> new RowType(inputs));
            NativeCastChecks sequences = new NativeCastChecks(handle, branch, casts, () -> new RowType(ordering));
            Supplier<Comparator<InternalRow>> comparator = com.google.common.base.Suppliers.memoize(
                    () -> branch.store() instanceof KeyValueFileStore store ? store.newKeyComparator() : null);
            return split -> {
                if (!inputs.isEmpty()) {
                    for (DataFileMeta file : split.dataFiles()) {
                        checks.validateNestedFile(file, null, comparisons, 0);
                    }
                }
                // One split can pack disjoint sections. Only overlapping runs can compare a
                // hidden global sequence. Sequence groups and explicit reads are checked separately.
                if (ordering.isEmpty() || split.dataFiles().size() < 2) {
                    return;
                }
                if (comparator.get() == null) {
                    split.dataFiles().forEach(file -> sequences.validateNestedFile(file, null, Map.of(), 0));
                    return;
                }
                for (List<SortedRun> section : new IntervalPartition(split.dataFiles(), comparator.get()).partition()) {
                    if (section.size() > 1) {
                        for (SortedRun run : section) {
                            run.files().forEach(file -> sequences.validateNestedFile(file, null, Map.of(), 0));
                        }
                    }
                }
            };
        }

        private Map<List<String>, Boolean> comparisonPaths(DataField field, CoreOptions options, boolean retracts) {
            String name = field.name();
            String function = branch.options().getOrDefault("fields." + name + ".aggregate-function",
                    branch.options().getOrDefault("fields.default-aggregate-function", ""));
            // Keyless retractions compare entire elements. Keyed reducers inspect only
            // keys and ordering fields, so an unrelated payload may still be unreadable.
            // Partial updates can skip a persisted DELETE before invoking the
            // sequence-group reducer, even if the original files predate ignore-delete.
            boolean compareRetract = retracts && !options.fieldAggIgnoreRetract(name)
                    && !(options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE && options.ignoreDelete());
            Map<List<String>, Boolean> whole = Map.of(List.of(), true);
            switch (function) {
                case "collect":
                    return options.fieldCollectAggDistinct(name) || compareRetract ? whole : Map.of();
                case "nested_update":
                case "nested_partial_update":
                    List<String> keys = options.fieldNestedUpdateAggNestedKey(name);
                    if (keys.isEmpty()) {
                        return compareRetract ? whole : Map.of();
                    }
                    Map<List<String>, Boolean> paths = new HashMap<>();
                    for (String key : keys) {
                        paths.put(List.of("*", key), true);
                    }
                    if ("nested_update".equals(function)) {
                        for (String order : options.fieldNestedUpdateAggNestedSequenceField(name)) {
                            paths.put(List.of("*", order), true);
                        }
                    }
                    return paths;
                case "merge_map":
                    return Map.of(List.of("KEYS"), true);
                case "merge_map_with_keytime":
                    if (field.type() instanceof MapType map && map.getValueType() instanceof RowType row) {
                        String ts = options.fieldMergeMapTsField(name);
                        // A map lookup consumes its keys as well as the selected value field.
                        return Map.of(List.of("*", ts == null ? row.getFieldNames().get(row.getFieldCount() - 1) : ts),
                                true);
                    }
                    return whole;
                case "min":
                case "max":
                    return whole;
                default:
                    return Map.of();
            }
        }

        private void validateNestedProjection(DataSplit split,
                Map<String, Map<List<String>, Boolean>> logicalPaths, int pathDepth) {
            // These tables already read a hidden physical child to anchor the parent.
            if (branch.coreOptions().dataEvolutionNestedFieldEnabled()
                    || split.dataFiles().stream().allMatch(file -> file.schemaId() == currentSchemaId)) {
                return;
            }
            if (!split.isStreaming() && !split.rawConvertible() && !branch.primaryKeys().isEmpty()) {
                // A narrower raw read of the same schema cannot certify a merge input.
                boolean retracts = split.dataFiles().stream().anyMatch(f -> f.deleteRowCount().orElse(-1L) != 0);
                mergeChecks.computeIfAbsent(retracts, this::mergeValidator).accept(split);
            }
            if (branch.coreOptions().dataEvolutionEnabled() && split.dataFiles().size() > 1
                    && split.dataFiles().stream().allMatch(file -> file.firstRowId() != null)) {
                // Data evolution picks the newest writer of each column independently
                // in each row range. An obsolete field cannot invalidate its replacement.
                for (List<DataFileMeta> group : DataEvolutionSplitRead.mergeRangesAndSort(split.dataFiles())) {
                    Set<Integer> supplied = new HashSet<>();
                    for (DataFileMeta file : group) {
                        validateNestedFile(file, supplied, logicalPaths, pathDepth);
                    }
                }
            } else {
                for (DataFileMeta file : split.dataFiles()) {
                    validateNestedFile(file, null, logicalPaths, pathDepth);
                }
            }
        }

        private void validateNestedFile(DataFileMeta file, Set<Integer> supplied,
                Map<String, Map<List<String>, Boolean>> logicalPaths, int pathDepth) {
            long id = file.schemaId();
            // A full file outside a merge checks the entire projection once per schema.
            if (supplied == null && (id == currentSchemaId
                    || (file.writeCols() == null && !checkedFullSchemas.add(id)))) {
                return;
            }
            RowType old = nestedSchemas.computeIfAbsent(id, key -> key == currentSchemaId ? branch.rowType()
                    : withSchemaHistoryAuthentication(() -> historicalType(handle, branch, key)));
            // Repeated list membership would make wide partial updates quadratic.
            Set<String> written = file.writeCols() == null ? null : new HashSet<>(file.writeCols());
            Set<Integer> checked = checkedNestedFields.computeIfAbsent(id, key -> new HashSet<>());
            for (DataField field : projection.get().getFields()) {
                if (!field.type().is(DataTypeFamily.CONSTRUCTED) || !old.containsField(field.id())) {
                    continue;
                }
                DataField source = old.getField(field.id());
                if ((written != null && !written.contains(source.name()))
                        || (supplied != null && !supplied.add(field.id()))
                        || id == currentSchemaId || !checked.add(field.id())) {
                    continue;
                }
                // Dropping all original children loses parent validity and offsets in both SDKs.
                Map<List<String>, Boolean> paths = logicalPaths.getOrDefault(
                        field.name().toLowerCase(Locale.ROOT), Map.of(List.of(), true));
                NestedProjection nested = new NestedProjection();
                for (Map.Entry<List<String>, Boolean> path : paths.entrySet()) {
                    // A synthetic slot or the outer binlog array provides cardinality
                    // independently of the underlying field and its null flag.
                    if (path.getKey().size() < pathDepth && !path.getValue()) {
                        continue;
                    }
                    if (nested.missingPhysicalChild(source.type(), field.type(), path.getKey(), pathDepth,
                            path.getValue())) {
                        throw new DorisConnectorException("Cannot read Paimon column " + field.name()
                                + " because a nested struct has no common child with file schema " + id);
                    }
                }
            }
        }

        boolean requiresSdkCast(List<RawFile> files, boolean readsTimestamp) {
            for (RawFile file : files) {
                long id = file.schemaId();
                if (id != currentSchemaId && casts.computeIfAbsent(id, key -> withSchemaHistoryAuthentication(() ->
                        needsSdkCast(historicalType(handle, branch, key), projection.get())))) {
                    return true;
                }
                // Legacy ORC can require timezone conversion even for the current schema.
                if (readsTimestamp && file.path().endsWith(".orc")
                        && orcTimestamps.computeIfAbsent(id, key -> withSchemaHistoryAuthentication(() ->
                                needsOrcTimestampCast(branch, projection.get(), fieldIds.get(),
                                        () -> historicalType(handle, branch, key))))) {
                    return true;
                }
            }
            return false;
        }
    }

    static boolean requiresOrcTimestampReader(Table table, Optional<List<RawFile>> rawFiles,
            Set<Integer> readFieldIds, Map<Long, Boolean> schemaTimestamps) {
        if (readFieldIds.isEmpty() || !rawFiles.isPresent()
                || rawFiles.get().stream().noneMatch(f -> f.path().endsWith(".orc"))) {
            return false;
        }
        FileStoreTable branch = (FileStoreTable) table;
        RowType readType = new RowType(branch.rowType().getFields().stream()
                .filter(field -> readFieldIds.contains(field.id())).collect(Collectors.toList()));
        for (RawFile file : rawFiles.get()) {
            if (file.path().endsWith(".orc") && schemaTimestamps.computeIfAbsent(file.schemaId(),
                    id -> needsOrcTimestampCast(branch, readType, readFieldIds,
                            () -> branch.schemaManager().schema(id).logicalRowType()))) {
                return true;
            }
        }
        return false;
    }

    private static boolean needsOrcTimestampCast(FileStoreTable branch, RowType readType,
            Set<Integer> readFieldIds, Supplier<RowType> loadHistory) {
        boolean legacyLtz = new org.apache.paimon.options.Options(branch.options()).get(
                org.apache.paimon.format.OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE);
        if (!legacyLtz && !containsTimestampType(readType)) {
            return false;
        }
        RowType historicalType = loadHistory.get();
        // Only LTZ fields present in the file need timezone conversion. Native ORC also
        // rounds nanoseconds before the precision cast, potentially crossing a second.
        return (legacyLtz && readsTimestampLtz(historicalType, readFieldIds))
                || hasTimestampPrecisionNarrowing(historicalType, readType, 7);
    }

    // Keep the package-visible helper name used by tests added on the target branch.
    static boolean requiresLegacyOrcTimestampReader(Table table, Optional<List<RawFile>> rawFiles,
            Set<Integer> readFieldIds, Map<Long, Boolean> schemaTimestamps) {
        return requiresOrcTimestampReader(table, rawFiles, readFieldIds, schemaTimestamps);
    }

    private static boolean readsTimestampLtz(RowType rowType, Set<Integer> readFieldIds) {
        return rowType.getFields().stream().anyMatch(
                field -> readFieldIds.contains(field.id()) && containsTimestampLtz(field.type()));
    }

    private static boolean containsTimestampLtz(DataType type) {
        if (type instanceof org.apache.paimon.types.LocalZonedTimestampType) {
            return true;
        }
        if (type instanceof org.apache.paimon.types.ArrayType) {
            return containsTimestampLtz(((org.apache.paimon.types.ArrayType) type).getElementType());
        }
        if (type instanceof org.apache.paimon.types.MapType) {
            org.apache.paimon.types.MapType map = (org.apache.paimon.types.MapType) type;
            return containsTimestampLtz(map.getKeyType()) || containsTimestampLtz(map.getValueType());
        }
        if (type instanceof org.apache.paimon.types.MultisetType) {
            return containsTimestampLtz(((org.apache.paimon.types.MultisetType) type).getElementType());
        }
        return type instanceof RowType
                && ((RowType) type).getFieldTypes().stream().anyMatch(PaimonScanPlanProvider::containsTimestampLtz);
    }

    private static boolean isAvro(RawFile file) {
        return file.path().toLowerCase(Locale.ROOT).endsWith(".avro");
    }

    private static boolean supportNativeReader(Optional<List<RawFile>> optRawFiles) {
        if (!optRawFiles.isPresent() || optRawFiles.get().isEmpty()) {
            return false;
        }
        for (RawFile file : optRawFiles.get()) {
            String path = file.path().toLowerCase(Locale.ROOT);
            if (!path.endsWith(".orc") && !path.endsWith(".parquet") && !path.endsWith(".avro")) {
                return false;
            }
        }
        return true;
    }

    private static boolean supportNativeVariantReader(Optional<List<RawFile>> optRawFiles,
            Set<Long> physicalVariantSchemaIds) {
        return optRawFiles.isPresent() && !optRawFiles.get().isEmpty()
                && optRawFiles.get().stream()
                        .allMatch(file -> file.path().toLowerCase().endsWith(".parquet")
                                || (file.path().toLowerCase().endsWith(".orc")
                                && !physicalVariantSchemaIds.contains(file.schemaId())));
    }

    private Map<String, String> getPartitionInfoMap(Table table, BinaryRow partitionValue, String timeZone) {
        List<String> partitionKeys = table.partitionKeys();
        if (partitionKeys == null || partitionKeys.isEmpty()) {
            return Collections.emptyMap();
        }
        RowType partitionType = table.rowType().project(partitionKeys);
        RowDataToObjectArrayConverter converter =
                new RowDataToObjectArrayConverter(partitionType);
        Object[] values = converter.convert(partitionValue);

        Map<String, String> result = new LinkedHashMap<>();
        for (int i = 0; i < partitionKeys.size(); i++) {
            try {
                String value = serializePartitionValue(
                        partitionType.getFields().get(i).type(), values[i], timeZone);
                result.put(partitionKeys.get(i), value);
            } catch (UnsupportedOperationException e) {
                // Legacy parity (PaimonUtil.getPartitionInfoMap): an unsupported partition column
                // type drops the ENTIRE map — BE then materializes no
                // columnsFromPath for this split, rather than emitting non-deterministic [B@hash
                // garbage. Legacy returned null; the connector returns an empty map, which
                // PaimonScanRange.populateRangeParams treats identically (no columnsFromPath emitted).
                LOG.warn("Failed to serialize partition value for key {} of table {}: {}",
                        partitionKeys.get(i), table.name(), e.getMessage());
                return Collections.emptyMap();
            }
        }
        return result;
    }

    /**
     * Renders one Paimon partition value to the canonical string BE expects in columnsFromPath.
     * Pure static (no Table / ReadBuilder needed) so per-type rendering is testable offline.
     * Zoned timestamps carry an explicit UTC offset and binary keys carry lossless hex, independent
     * of the session time zone.
     *
     * <p>For native reads, partition columns can be absent from the files. BE
     * materializes them from this string. A raw {@code Object.toString()} corrupts several types:
     * DATE renders as epoch-days ("19723"), LTZ keeps the un-shifted UTC wall clock, BINARY becomes
     * a JVM-identity {@code [B@hash}. This per-type switch restores legacy correctness.
     */
    static String serializePartitionValue(DataType type, Object value, String timeZone) {
        switch (type.getTypeRoot()) {
            case BOOLEAN:
            case INTEGER:
            case BIGINT:
            case SMALLINT:
            case TINYINT:
            case DECIMAL:
            case VARCHAR:
            case CHAR:
                return value == null ? null : value.toString();
            case FLOAT:
                return value == null ? null : Float.toString((Float) value);
            case DOUBLE:
                return value == null ? null : Double.toString((Double) value);
            case BINARY:
            case VARBINARY:
                // Native files omit partition columns; the VARBINARY path decoder needs lossless hex.
                return value == null ? null : "0x" + java.util.HexFormat.of().withUpperCase().formatHex((byte[]) value);
            case DATE:
                return value == null ? null
                        : LocalDate.ofEpochDay((Integer) value).format(DateTimeFormatter.ISO_LOCAL_DATE);
            case TIME_WITHOUT_TIME_ZONE:
                if (value == null) {
                    return null;
                }
                return LocalTime.ofNanoOfDay(((Long) value) * 1000)
                        .format(DateTimeFormatter.ISO_LOCAL_TIME);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return value == null ? null
                        : ((Timestamp) value).toLocalDateTime().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                if (value == null) {
                    return null;
                }
                return ((Timestamp) value).toLocalDateTime()
                        .atOffset(java.time.ZoneOffset.UTC)
                        .format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
            default:
                throw new UnsupportedOperationException(
                        "Unsupported type for serializePartitionValue: " + type);
        }
    }

    // #65332: JNI IOManager backend options. Paimon primary-key merge reads (the most common
    // filesystem/hive-metastore case) need withIOManager to spill through the Paimon IOManager;
    // BE's PaimonJniScanner enables it only when FE ships these keys. Catalog properties carry the
    // connector "paimon." prefix (e.g. properties.get("paimon.catalog.type")); the prefix is stripped
    // so BE receives jni.enable_jni_io_manager etc. (BE re-adds the paimon. prefix).
    // #65955 moved this namespace from paimon.doris.* to paimon.jni.*, on BOTH sides at once
    // (paimon_jni_reader.cpp x2 + PaimonJniScanner), and dropped jni.enable_file_reader_async along
    // with the JNI scanner's table.copy(buildTableOptions(..)) that consumed it -- the equivalent knob
    // is now the catalog-level "paimon.table-option.file-reader-async-threshold" (PaimonTableOptions).
    private static final String PAIMON_PROPERTY_PREFIX = "paimon.";
    private static final String PAIMON_BINLOG_SYSTEM_TABLE = "binlog";

    // The one system table whose deferred BE-side plan must inherit the catalog's authorization —
    // see authorizeDeferredScan.
    private static final String PAIMON_FILES_SYSTEM_TABLE = "files";

    private static final List<String> BACKEND_PAIMON_JNI_OPTIONS = Arrays.asList(
            "jni.enable_jni_io_manager",
            "jni.io_manager.tmp_dir",
            "jni.io_manager.impl_class");

    // Package-private for direct unit testing (PaimonScanPlanProviderTest).
    Map<String, String> getBackendPaimonOptions() {
        Map<String, String> options = new HashMap<>();
        // Two wildcard namespaces the holder does not model, forwarded verbatim: the paimon.jni.* knobs
        // below and the jdbc.* / warehouse / uri / metastore / catalog-key set further down.
        Map<String, String> properties = catalogProps.getRaw();
        // #65332: forward the JNI IOManager options for ALL metastore flavors (mirrors upstream
        // PaimonScanNode.getBackendPaimonOptions returning them before the jdbc-only branch), so
        // non-jdbc catalogs are no longer silently stripped of the enable flag.
        for (String option : BACKEND_PAIMON_JNI_OPTIONS) {
            String prefixed = PAIMON_PROPERTY_PREFIX + option;
            if (properties.containsKey(prefixed)) {
                options.put(option, properties.get(prefixed));
            }
        }
        if (!PaimonCatalogProperties.JDBC.equals(catalogProps.getFlavor())) {
            return options;
        }
        // Forward relevant JDBC catalog properties for the BE Paimon JNI reader.
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith("jdbc.") || key.equals("warehouse")
                    || key.equals("uri") || key.equals("metastore")
                    || key.equals("catalog-key")) {
                options.put(key, entry.getValue());
            }
        }
        // FIX-JDBC-DRIVER-URL (B-8a): the loop above forwards driver_url RAW and only matches the
        // "jdbc.*" form, so a bare "jdbc.driver_url=mysql.jar" reaches BE unresolved (BE does
        // new URL(value) -> MalformedURLException, JdbcDriverUtils.registerDriver) and a
        // "paimon.jdbc.driver_url" alias is dropped entirely. Emit the canonical, RESOLVED keys the
        // BE reader accepts (PaimonJdbcDriverUtils reads both aliases): honor either alias and resolve
        // a bare jar name to a full file:// URL. Mirrors legacy
        // PaimonJdbcMetaStoreProperties.getBackendPaimonOptions (getFullDriverUrl + driver_class).
        PaimonJdbcMetaStoreProperties jdbc = PaimonJdbcMetaStoreProperties.of(catalogProps.getRaw());
        if (StringUtils.isNotBlank(jdbc.getDriverUrl())) {
            options.put("jdbc.driver_url", JdbcDriverSupport.resolveDriverUrl(jdbc.getDriverUrl(),
                    PaimonConf.driversDir(context),
                    PaimonConf.dorisHome(context)));
            if (StringUtils.isNotBlank(jdbc.getDriverClass())) {
                options.put("jdbc.driver_class", jdbc.getDriverClass());
            }
        }
        return options;
    }

    /**
     * The real data-file format of a {@link DataSplit}: the suffix of its FIRST data file (legacy
     * {@code PaimonSplit} path = {@code "/" + dataFiles().get(0).fileName()}), falling back to the table
     * default when the suffix is unrecognized or the split carries no data file. Ports legacy
     * {@code PaimonScanNode.getFileFormat(getPathString())} for the JNI/COUNT arms, where HEAD had regressed
     * to the bare table-level {@code file.format} default (wrong when the option differs from the on-disk
     * files, e.g. an altered/mixed-format table). Package-private static so the suffix-over-default decision
     * is unit-testable, like {@link #isCountPushdownSplit} / {@link #computeFileSplitOffsets}.
     */
    static String dataSplitFileFormat(DataSplit dataSplit, String defaultFileFormat) {
        List<DataFileMeta> files = dataSplit.dataFiles();
        if (files == null || files.isEmpty()) {
            return defaultFileFormat;
        }
        return getFileFormatBySuffix("/" + files.get(0).fileName()).orElse(defaultFileFormat);
    }

    private static Optional<String> getFileFormatBySuffix(String path) {
        if (path == null) {
            return Optional.empty();
        }
        String lower = path.toLowerCase();
        if (lower.endsWith(".avro")) {
            return Optional.of("avro");
        } else if (lower.endsWith(".orc")) {
            return Optional.of("orc");
        } else if (lower.endsWith(".parquet") || lower.endsWith(".parq")) {
            return Optional.of("parquet");
        }
        return Optional.empty();
    }

    @Override
    public void populateScanLevelParams(TFileScanRangeParams params,
            Map<String, String> properties) {
        // The paimon Table the BE JNI reader deserializes. Set here rather than through a dedicated SPI
        // method: this hook already receives the very TFileScanRangeParams the engine sends, and it runs
        // before generic split planning and producer publication. BE fails the scan outright
        // when the field is missing ("missing serialized_table"), so it must be emitted for every scan.
        String serializedTable = properties.get(PROP_SERIALIZED_TABLE);
        if (serializedTable != null) {
            params.setSerializedTable(serializedTable);
            params.setSerializedTableCacheKey(properties.get(PROP_SERIALIZED_TABLE_CACHE_KEY));
        }

        String tableDescriptor = properties.get("paimon.table_descriptor");
        if (tableDescriptor != null) {
            TPaimonTableDesc descriptor = new TPaimonTableDesc();
            try {
                new TDeserializer(new TBinaryProtocol.Factory()).deserialize(descriptor,
                        Base64.getDecoder().decode(tableDescriptor));
            } catch (org.apache.thrift.TException e) {
                throw new DorisConnectorException("Failed to deserialize Paimon table descriptor", e);
            }
            params.setPaimonTableDesc(descriptor);
        }

        String predicate = properties.get("paimon.predicate");
        if (predicate != null) {
            params.setPaimonPredicate(predicate);
        }

        String optionsJson = properties.get("paimon.options_json");
        if (optionsJson != null && !optionsJson.isEmpty()) {
            try {
                Map<String, String> options = OBJECT_MAPPER
                        .readValue(optionsJson, MAP_TYPE_REF);
                params.setPaimonOptions(options);
            } catch (Exception e) {
                LOG.warn("Failed to parse paimon.options_json", e);
            }
        }

        params.unsetBlobReadResources();
        String encodedBlobResource = properties.get(BLOB_READ_RESOURCE);
        if (encodedBlobResource != null) {
            // A nonempty JNI-only scan has no physical split path or file_type. Its BLOB resource
            // was resolved from the real table and catalog binding before split dispatch.
            TPaimonBlobResource paimonBlobResource = new TPaimonBlobResource();
            try {
                new TDeserializer(new TBinaryProtocol.Factory()).deserialize(paimonBlobResource,
                        Base64.getDecoder().decode(encodedBlobResource));
            } catch (org.apache.thrift.TException | IllegalArgumentException e) {
                throw new DorisConnectorException("Failed to deserialize Paimon BLOB read resource", e);
            }
            params.putToBlobReadResources("raw", new TBlobReadResource()
                    .setProvider(TBlobReadProvider.PAIMON).setPaimonResource(paimonBlobResource));
            params.putToBlobReadResources("raw.no-cache", new TBlobReadResource()
                    .setProvider(TBlobReadProvider.PAIMON)
                    .setPaimonResource(paimonBlobResource.deepCopy().setFileCacheAdmission(false)));
        }

        // FIX-SCHEMA-EVOLUTION (B-1a): apply the schema dictionary built in getScanNodeProperties. Fail
        // loud on a decode error — this prop is produced by us, so a failure is a real bug, and silently
        // dropping it would re-introduce the silent wrong-rows BLOCKER on schema-evolved native reads.
        String schemaEvolution = properties.get(SCHEMA_EVOLUTION_PROP);
        if (schemaEvolution != null && !schemaEvolution.isEmpty()) {
            applySchemaEvolutionParam(params, schemaEvolution);
        }
    }

    private String encodeBlobReadResource(Table table, PaimonTableHandle handle,
            Map<String, String> properties, Map<String, String> vendedToken) {
        Table source = table;
        if (handle.isSystemTable()) {
            source = handle.getSystemTableSource();
            if (source == null) {
                source = handle.getSysBaseTable();
            }
            if (source == null) {
                source = reloadBaseTable(handle);
            }
        }
        String location;
        if (source instanceof FileStoreTable) {
            location = ((FileStoreTable) source).location().toString();
        } else if (source instanceof FormatTable) {
            location = ((FormatTable) source).location();
        } else {
            throw new DorisConnectorException("Cannot resolve the table location for Paimon BLOB reads");
        }
        ConnectorStorageContext storageContext = context == null ? ConnectorStorageContext.NOOP : storage();
        TFileType fileType = TFileType.valueOf(storageContext.getBackendFileType(location, vendedToken));
        Map<String, String> backendProperties = new HashMap<>();
        properties.forEach((key, value) -> {
            if (key.startsWith(ScanNodePropertyKeys.LOCATION_PREFIX)) {
                backendProperties.put(key.substring(ScanNodePropertyKeys.LOCATION_PREFIX.length()), value);
            }
        });
        TPaimonBlobResource paimonBlobResource = new TPaimonBlobResource()
                .setFileType(fileType).setProperties(backendProperties);
        if (fileType == TFileType.FILE_HDFS || fileType == TFileType.FILE_BROKER) {
            paimonBlobResource.setHdfsParams(HdfsParams.fromProperties(backendProperties));
        }
        if (fileType == TFileType.FILE_BROKER) {
            List<ConnectorBrokerAddress> addresses = storageContext.getBrokerAddresses();
            if (addresses.isEmpty()) {
                throw new DorisConnectorException("No alive broker for Paimon BLOB reads");
            }
            for (ConnectorBrokerAddress address : addresses) {
                paimonBlobResource.addToBrokerAddresses(new TNetworkAddress(address.getHost(), address.getPort()));
            }
        }
        try {
            return Base64.getEncoder().encodeToString(
                    new TSerializer(new TBinaryProtocol.Factory()).serialize(paimonBlobResource));
        } catch (org.apache.thrift.TException e) {
            throw new DorisConnectorException("Failed to serialize Paimon BLOB read resource", e);
        }
    }

    @Override
    public void bindBlobReadResources(TFileRangeDesc range, Map<String, TBlobReadResource> resources) {
        TPaimonFileDesc split = range.getTableFormatParams().getPaimonParams();
        String key = "raw";
        if (range.isSetFileCacheAdmission() && !range.isFileCacheAdmission()) {
            key += ".no-cache";
        }
        TBlobReadResource resource = resources.get(key);
        if (resource == null || !resource.isSetSourceId() || resource.getSourceId() <= 0) {
            throw new DorisConnectorException("Missing Paimon FILE read resource: " + key);
        }
        split.setBlobReadSourceId(resource.getSourceId());
    }

    /**
     * FIX-E (explain gap): re-emits the legacy {@code PaimonScanNode} EXPLAIN line
     * {@code paimonNativeReadSplits=<raw>/<total>} (native ranges over all splits).
     * The generic {@code PluginDrivenScanNode} accumulates the counts from
     * {@link ConnectorScanRange#isNativeReadRange()} in {@code getSplits} and injects them into the
     * props map via the {@link ScanNodePropertyKeys#SYNTHETIC_NATIVE_READ_SPLITS} /
     * {@link ScanNodePropertyKeys#SYNTHETIC_TOTAL_READ_SPLITS} synthetic keys,
     * so this connector owns the paimon-specific string without an SPI signature change. Skipped when
     * the keys are absent (e.g. EXPLAIN rendered before any split accounting, or another connector's
     * props map) so the line never prints {@code 0/0} spuriously.
     */
    @Override
    public void appendExplainInfo(StringBuilder output, String prefix,
            Map<String, String> nodeProperties) {
        String nativeSplits = nodeProperties.get(ScanNodePropertyKeys.SYNTHETIC_NATIVE_READ_SPLITS);
        String totalSplits = nodeProperties.get(ScanNodePropertyKeys.SYNTHETIC_TOTAL_READ_SPLITS);
        if (nativeSplits != null && totalSplits != null) {
            output.append(prefix).append("paimonNativeReadSplits=")
                    .append(nativeSplits).append("/").append(totalSplits).append("\n");
            // FIX-A2 (explain gap): re-emit the legacy predicatesFromPaimon: block (the Paimon Predicate
            // objects actually pushed to the SDK, or NONE) BETWEEN paimonNativeReadSplits= and the VERBOSE
            // PaimonSplitStats block -- legacy order PaimonScanNode:657-671. It logically depends only on
            // paimon.predicate and is nested in this native-splits block SOLELY so the legacy ordering
            // holds (in a real EXPLAIN the synthetic split keys are always injected, so the gate always
            // passes). The pushed list is already serialized into paimon.predicate (getScanNodeProperties:
            // 579, always emitted), so deserialize+render it rather than re-converting (the filter is not
            // in the seam).
            String encodedPredicates = nodeProperties.get("paimon.predicate");
            if (encodedPredicates != null) {
                appendPredicatesFromPaimon(output, prefix, encodedPredicates);
            }
            if (nodeProperties.containsKey(ScanNodePropertyKeys.SYNTHETIC_EXPLAIN_VERBOSE)) {
                appendSplitStats(output, prefix,
                        Integer.parseInt(nativeSplits), Integer.parseInt(totalSplits));
            }
        }
    }

    /**
     * FIX-A2 (explain gap): renders the legacy {@code predicatesFromPaimon:} EXPLAIN block from the
     * {@code paimon.predicate} prop (the base64 {@link InstantiationUtil}-serialized
     * {@code List<Predicate>} pushed to the SDK by {@link #getScanNodeProperties}). Lists each pushed
     * predicate (double-prefix indented) or {@code  NONE} when the list is empty, byte-faithful to
     * {@code PaimonScanNode.java:660-668}. Diagnostic-only: surfaces a conjunct that
     * {@link PaimonPredicateConverter} silently dropped (LTZ / FLOAT / unsupported CAST), so this can list
     * fewer entries than the generic {@code PREDICATES:} line. A decode failure is logged and the line
     * skipped -- it must never break EXPLAIN.
     */
    @SuppressWarnings("unchecked")
    private static void appendPredicatesFromPaimon(StringBuilder output, String prefix, String encoded) {
        List<org.apache.paimon.predicate.Predicate> predicates;
        try {
            // paimon.predicate is standard-Base64 by construction (encodeObjectToString -> BASE64_ENCODER
            // = Base64.getEncoder()), so a standard decoder is the exact inverse. Decode with the paimon
            // SDK's own classloader (the plugin CL that loaded Predicate), independent of the TCCL.
            byte[] bytes = Base64.getDecoder().decode(encoded);
            predicates = InstantiationUtil.deserializeObject(
                    bytes, org.apache.paimon.predicate.Predicate.class.getClassLoader());
        } catch (Exception e) {
            // Diagnostic line only -- never break EXPLAIN. The prop is produced by us, so a decode failure
            // is a real bug; log + skip rather than render a misleading NONE.
            LOG.warn("Failed to decode paimon.predicate for EXPLAIN predicatesFromPaimon", e);
            return;
        }
        if (predicates == null) {
            // unexpected payload -- skip (do not render a misleading NONE), consistent with the catch path.
            return;
        }
        output.append(prefix).append("predicatesFromPaimon:");
        if (predicates.isEmpty()) {
            output.append(" NONE\n");
        } else {
            output.append("\n");
            for (org.apache.paimon.predicate.Predicate predicate : predicates) {
                output.append(prefix).append(prefix).append(predicate).append("\n");
            }
        }
    }

    /**
     * FIX-E (explain gap): re-emits the legacy {@code PaimonScanNode} VERBOSE {@code PaimonSplitStats:}
     * block — one {@code SplitStat [type=NATIVE|JNI]} line per split. The generic
     * {@code PluginDrivenScanNode} retains only the native/total counts (not the per-split objects), and
     * native files are re-split into multiple ranges on the SPI path, so exact per-{@code DataSplit}
     * parity (rowCount/mergedRowCount/hasDeletionVector) is not reconstructible; the split TYPE is, which
     * is what {@code paimon_data_system_table}'s assertNativePath/assertJniPath check. Lines are grouped
     * NATIVE-first ({@code [0, native)} NATIVE, {@code [native, total)} JNI). Truncates beyond 4 splits
     * exactly like legacy (first 3 + "... other N ..." + last) so VERBOSE output stays bounded.
     */
    private void appendSplitStats(StringBuilder output, String prefix, int nativeCount, int total) {
        output.append(prefix).append("PaimonSplitStats: \n");
        if (total <= 4) {
            for (int i = 0; i < total; i++) {
                output.append(prefix).append("  ").append(splitStatLine(i, nativeCount)).append("\n");
            }
        } else {
            for (int i = 0; i < 3; i++) {
                output.append(prefix).append("  ").append(splitStatLine(i, nativeCount)).append("\n");
            }
            output.append(prefix).append("  ... other ").append(total - 4)
                    .append(" paimon split stats ...\n");
            output.append(prefix).append("  ").append(splitStatLine(total - 1, nativeCount)).append("\n");
        }
    }

    private static String splitStatLine(int index, int nativeCount) {
        return "SplitStat [type=" + (index < nativeCount ? "NATIVE" : "JNI") + "]";
    }

    /**
     * FIX-E (explain gap): reads the deletion-vector file path carried by one scan range's
     * {@link TPaimonFileDesc}, for the VERBOSE per-backend EXPLAIN block
     * ({@code deleteFileNum}/{@code deleteSplitNum}). Verbatim port of legacy
     * {@code PaimonScanNode.getDeleteFiles} (reading {@code getPaimonParams().getDeletionFile()
     * .getPath()}); the generic {@code PluginDrivenScanNode.getDeleteFiles(TFileRangeDesc)} delegates
     * here. Returns empty when the range carries no paimon params or no deletion file.
     */
    @Override
    public List<String> getDeleteFiles(TTableFormatFileDesc tableFormatParams) {
        List<String> deleteFiles = new ArrayList<>();
        if (tableFormatParams == null || !tableFormatParams.isSetPaimonParams()) {
            return deleteFiles;
        }
        TPaimonFileDesc paimonParams = tableFormatParams.getPaimonParams();
        if (paimonParams == null || !paimonParams.isSetDeletionFile()) {
            return deleteFiles;
        }
        TPaimonDeletionFileDesc deletionFile = paimonParams.getDeletionFile();
        if (deletionFile != null && deletionFile.isSetPath()) {
            deleteFiles.add(deletionFile.getPath());
        }
        return deleteFiles;
    }

    /**
     * FIX-SCHEMA-EVOLUTION (B-1a): builds the native-reader schema dictionary
     * ({@code current_schema_id} + {@code history_schema_info}) for {@code table} and serializes it for
     * transport via the scan-node props (see {@link #SCHEMA_EVOLUTION_PROP}).
     *
     * <p>Returns empty for non-{@link FileStoreTable}s (paimon system tables such as {@code audit_log} /
     * {@code binlog} read via JNI and never consult {@code history_schema_info}). The carrier is a
     * throwaway {@link TFileScanRangeParams} (the exact thrift target), so
     * {@link #applySchemaEvolutionParam} only has to copy the two fields back.</p>
     *
     * <p>Parity with legacy {@code PaimonScanNode}: {@code current_schema_id = -1} and the current/target
     * schema is pushed under that sentinel. Crucially the -1 entry's top-level field set is built from the
     * REQUESTED {@code columns} — the authoritative Doris slot list fe-core also turns into BE's
     * {@code base_ctx->column_names} — NOT from an independent paimon-SDK schema read. This restores the
     * legacy invariant ({@code PaimonScanNode.doInitialize} -> {@code ExternalUtil.initSchemaInfo(-1,
     * getTargetTable().getColumns())}): the -1 entry's names == the scan-slot names BY CONSTRUCTION, so
     * BE's {@code by_table_field_id} / {@code children_column_exists} lookup
     * ({@code table_schema_change_helper.h:166}) can never miss when the FE-cached schema and the
     * scan-time paimon schema skew. (CI 969249: a column added after the last snapshot was present in the
     * FE slots but absent from the resolved {@code table.schema()} read, so the old "build the -1 entry
     * from {@code table.schema()}" tripped the BE DCHECK and aborted the whole BE.) Each column's field id
     * and nested type are matched BY NAME against the resolved (snapshot-pinned for time-travel, latest
     * for plain) schema, with the fresh latest schema as a fallback (see
     * {@link #resolveCurrentSchemaFields}). Per-schema historical entries are added for every committed
     * schema id ({@link SchemaManager#listAllIds()}) so any native file's {@code schema_id} is covered (BE
     * fails loud — {@code "miss table/file schema info"} — if a referenced id is absent). Schema reads
     * that throw are allowed to propagate (fail loud, mirroring legacy {@code putHistorySchemaInfo}).</p>
     */
    private Optional<String> buildSchemaEvolutionParam(PaimonTableHandle handle, Table table,
            List<ConnectorColumnHandle> columns) {
        if (!(table instanceof FileStoreTable)) {
            return Optional.empty();
        }
        FileStoreTable fileStoreTable = (FileStoreTable) table;
        SchemaManager schemaManager = fileStoreTable.schemaManager();

        List<TSchema> history = new ArrayList<>();
        // Current/target schema under the -1 sentinel, keyed off the REQUESTED columns (see javadoc). Its
        // top-level names are case-preserved (paimon-cased): BE keys the table-side StructNode by these names
        // VERBATIM and the native reader looks them up by the case-preserved Doris slot name (#65094 read-path
        // alignment — the slots from getColumnHandles now keep their paimon case). Nested + historical names
        // stay paimon-cased (legacy PaimonUtil.getSchemaInfo). NOT memoized: it reads the LIVE
        // table.schema()/latest() and is keyed off the requested columns, not a committed schema id.
        history.add(buildSchemaInfo(CURRENT_SCHEMA_ID,
                resolveCurrentSchemaFields(fileStoreTable, schemaManager, columns), false));
        // One entry per committed schema id so every native file's schema_id resolves. The EMISSION is
        // unchanged (still every listAllIds() id -> the dict always covers any file's schema_id -> no
        // BE-crash risk); only the per-id field READ is memoized (FIX-B-R2-be). A committed schemaId's
        // schema-<id> file is write-once, so the (handle, schemaId) cache value is immutable; the loader
        // keeps the DIRECT read (not catalogOps.schemaAt) and a read that throws propagates uncached
        // (fail-loud, mirroring legacy putHistorySchemaInfo).
        for (Long schemaId : schemaManager.listAllIds()) {
            List<DataField> fields = committedFields(handle, schemaManager, schemaId);
            history.add(buildSchemaInfo(schemaId, fields, false));
        }
        return Optional.of(encodeSchemaEvolution(CURRENT_SCHEMA_ID, history));
    }

    /**
     * Resolves the current/target (-1 entry) field list from the requested {@code columns}, matching each
     * to a paimon {@link DataField} BY NAME (case-insensitive). The resolved (snapshot-pinned) schema wins
     * on a name collision so a time-travel read keys the pinned column names (and a renamed column resolves
     * its pinned id before ever reaching the fallback); the fresh latest schema is consulted as a fallback
     * so a column added after the last snapshot — present in the FE slots but lagging the resolved table
     * instance (CI 969249) — is still carried with its real field id (an add-only column is then absent
     * from older files and BE fills it NULL, the correct result). Keying off the requested columns rather
     * than a paimon schema read is what guarantees the -1 entry's names equal BE's scan-slot names, the
     * legacy invariant the field-id matcher relies on. When {@code columns} is empty (e.g. a count-only
     * scan with no projected slots) there is nothing to mismatch, so it falls back to the resolved
     * schema's fields. Fails loud if a requested column is in neither schema (a genuine FE/connector
     * inconsistency) rather than silently dropping it.
     */
    private static List<DataField> resolveCurrentSchemaFields(FileStoreTable table,
            SchemaManager schemaManager, List<ConnectorColumnHandle> columns) {
        List<String> columnNames = new ArrayList<>(columns == null ? 0 : columns.size());
        if (columns != null) {
            for (ConnectorColumnHandle handle : columns) {
                PaimonColumnHandle paimonColumn = (PaimonColumnHandle) handle;
                if (!paimonColumn.isMetadataColumn()) {
                    columnNames.add(paimonColumn.getName());
                }
            }
        }
        List<DataField> latestFields = schemaManager.latest()
                .map(TableSchema::fields).orElse(Collections.emptyList());
        return selectCurrentSchemaFields(table.schema().fields(), latestFields, columnNames);
    }

    /**
     * Pure field-selection core of {@link #resolveCurrentSchemaFields} (package-private for unit testing).
     * Returns one {@link DataField} per requested {@code columnNames}, matched case-insensitively against
     * {@code resolvedFields} first (so the snapshot-pinned schema wins, keeping time-travel + rename
     * correct) then {@code latestFields} (so an add-column-after-snapshot column the resolved instance lags
     * is still carried with its real field id). Empty {@code columnNames} (count-only scan) -> the resolved
     * fields unchanged. Throws if a requested column is in neither schema (fail loud, not silent drop).
     */
    static List<DataField> selectCurrentSchemaFields(List<DataField> resolvedFields,
            List<DataField> latestFields, List<String> columnNames) {
        if (columnNames == null || columnNames.isEmpty()) {
            return resolvedFields;
        }
        Map<String, DataField> byName = new HashMap<>();
        // Latest first, resolved second so the resolved (snapshot-pinned) field wins on a name collision.
        for (DataField f : latestFields) {
            byName.put(f.name().toLowerCase(Locale.ROOT), f);
        }
        for (DataField f : resolvedFields) {
            byName.put(f.name().toLowerCase(Locale.ROOT), f);
        }
        List<DataField> currentFields = new ArrayList<>(columnNames.size());
        for (String name : columnNames) {
            DataField field = byName.get(name.toLowerCase(Locale.ROOT));
            if (field == null) {
                throw new RuntimeException("paimon schema-evolution: requested column '" + name
                        + "' not found in the resolved or latest schema");
            }
            currentFields.add(field);
        }
        return currentFields;
    }

    private static boolean requiresMetadataColumns(List<ConnectorColumnHandle> columns) {
        return columns.stream()
                .filter(PaimonColumnHandle.class::isInstance)
                .map(PaimonColumnHandle.class::cast)
                .anyMatch(PaimonColumnHandle::isMetadataColumn);
    }

    /**
     * Serializes the schema dictionary into a base64 TBinaryProtocol blob, carried by a throwaway
     * {@link TFileScanRangeParams} (the exact thrift target so {@link #applySchemaEvolutionParam} only
     * copies the two fields back). Package-private static for round-trip unit testing.
     */
    static String encodeSchemaEvolution(long currentSchemaId, List<TSchema> history) {
        TFileScanRangeParams carrier = new TFileScanRangeParams();
        carrier.setCurrentSchemaId(currentSchemaId);
        carrier.setHistorySchemaInfo(history);
        try {
            byte[] bytes = new TSerializer(new TBinaryProtocol.Factory()).serialize(carrier);
            return BASE64_ENCODER.encodeToString(bytes);
        } catch (Exception | LinkageError e) {
            // Catch LinkageError (e.g. IncompatibleClassChangeError from a thrift classloader split) too:
            // wrapped as a RuntimeException it surfaces as a clean per-query failure instead of escaping
            // the connection handler as an uncaught Error and killing the whole mysql session.
            throw new RuntimeException("Failed to serialize paimon schema-evolution info", e);
        }
    }

    static void applySchemaEvolutionParam(TFileScanRangeParams params, String encoded) {
        try {
            byte[] bytes = Base64.getDecoder().decode(encoded);
            TFileScanRangeParams carrier = new TFileScanRangeParams();
            new TDeserializer(new TBinaryProtocol.Factory()).deserialize(carrier, bytes);
            if (carrier.isSetCurrentSchemaId()) {
                params.setCurrentSchemaId(carrier.getCurrentSchemaId());
            }
            if (carrier.isSetHistorySchemaInfo()) {
                params.setHistorySchemaInfo(carrier.getHistorySchemaInfo());
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to apply paimon schema-evolution info to scan params", e);
        }
    }

    /**
     * Builds one {@link TSchema} (schema id + root struct) from a paimon schema's top-level fields.
     * Port of legacy {@code PaimonUtil.getSchemaInfo(TableSchema)} that emits only what BE's field-id
     * matcher consumes ({@code TField.id} / {@code name} / a nested-vs-scalar {@code type.type} tag) —
     * no Doris {@code Type} / {@code toColumnTypeThrift} needed (verified against
     * {@code be/src/format/table/table_schema_change_helper.cpp}).
     *
     * <p>{@code lowercaseTopLevelNames} lowercases ONLY the top-level field names (not nested struct
     * fields) when set. Post-#65094 (read-path case alignment) both the current/target (-1) and historical
     * entries pass {@code false}: top-level names stay case-preserved (paimon-cased) to byte-match the
     * case-preserving Doris slot names BE keys by (the {@code getColumnHandles} slots + {@code parseSchema}
     * now keep their remote case), while nested struct field names are always paimon-cased
     * ({@code PaimonUtil.paimonTypeToDorisType} keeps them).</p>
     */
    static TSchema buildSchemaInfo(long schemaId, List<DataField> fields, boolean lowercaseTopLevelNames) {
        TSchema tSchema = new TSchema();
        tSchema.setSchemaId(schemaId);
        tSchema.setRootField(buildStructField(fields, lowercaseTopLevelNames));
        return tSchema;
    }

    private static TStructField buildStructField(List<DataField> fields, boolean lowercaseNames) {
        TStructField structField = new TStructField();
        for (DataField field : fields) {
            // Field id + name are the join keys BE uses to match file<->table columns (rename-safe).
            // Nested structs are always built paimon-cased (legacy parity) — only this level's names are
            // optionally lowercased.
            TField tField = buildField(field.type());
            // When lowercaseNames is set, lowercase the top-level name with the DEFAULT locale (NOT
            // Locale.ROOT — that would diverge from the slot names under a non-ROOT JVM default locale).
            // Post-#65094 production passes false, so the name is emitted case-preserved to byte-match the
            // Doris slot names BE looks up (same casing PaimonConnectorMetadata column mapping produces).
            tField.setName(lowercaseNames ? field.name().toLowerCase() : field.name());
            tField.setId(field.id());
            TFieldPtr fieldPtr = new TFieldPtr();
            fieldPtr.setFieldPtr(tField);
            structField.addToFields(fieldPtr);
        }
        return structField;
    }

    private static TField buildField(DataType dataType) {
        TField field = new TField();
        field.setIsOptional(dataType.isNullable());
        // Paimon uses the same unannotated INT96 encoding for high-precision TIMESTAMP and
        // TIMESTAMP_LTZ, so the table schema is the only reliable discriminator.
        switch (dataType.getTypeRoot()) {
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                field.setTimestampIsAdjustedToUtc(false);
                break;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                field.setTimestampIsAdjustedToUtc(true);
                break;
            default:
                break;
        }
        TColumnType columnType = new TColumnType();
        TNestedField nestedField = new TNestedField();
        switch (dataType.getTypeRoot()) {
            case ARRAY: {
                columnType.setType(TPrimitiveType.ARRAY);
                TArrayField arrayField = new TArrayField();
                TFieldPtr itemPtr = new TFieldPtr();
                itemPtr.setFieldPtr(buildField(((ArrayType) dataType).getElementType()));
                arrayField.setItemField(itemPtr);
                nestedField.setArrayField(arrayField);
                field.setNestedField(nestedField);
                break;
            }
            case MAP: {
                columnType.setType(TPrimitiveType.MAP);
                MapType mapType = (MapType) dataType;
                TMapField mapField = new TMapField();
                TFieldPtr keyPtr = new TFieldPtr();
                keyPtr.setFieldPtr(buildField(mapType.getKeyType()));
                mapField.setKeyField(keyPtr);
                TFieldPtr valuePtr = new TFieldPtr();
                valuePtr.setFieldPtr(buildField(mapType.getValueType()));
                mapField.setValueField(valuePtr);
                nestedField.setMapField(mapField);
                field.setNestedField(nestedField);
                break;
            }
            case ROW: {
                columnType.setType(TPrimitiveType.STRUCT);
                // Nested struct field names stay paimon-cased (legacy PaimonUtil.paimonTypeToDorisType).
                nestedField.setStructField(buildStructField(((RowType) dataType).getFields(), false));
                field.setNestedField(nestedField);
                break;
            }
            default:
                // Scalar: BE reads type.type only as a nested-vs-scalar discriminator (it never inspects
                // the specific scalar tag in the field-id path), so a single placeholder is sufficient and
                // avoids replicating the full paimon->Doris primitive mapping.
                columnType.setType(TPrimitiveType.STRING);
                break;
        }
        field.setType(columnType);
        return field;
    }

    /**
     * Serializes a paimon {@link Split} for the BE JNI reader using Java object serialization, which is
     * what {@code PaimonJniScanner} deserializes. The native-binary
     * ({@code DataSplit.serialize}) encoding is not part of this wire path.
     */
    static String encodeSplit(Split split) {
        return encodeObjectToString(split);
    }

    @FunctionalInterface
    private interface SplitEncoder {
        void serialize(DataOutputViewStreamWrapper output) throws IOException;
    }

    static String encodeDataSplit(DataSplit split) {
        return encodeRustSplit(split::serialize);
    }

    private static String encodeRustSplit(SplitEncoder split) {
        try {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            split.serialize(new DataOutputViewStreamWrapper(output));
            return Base64.getEncoder().encodeToString(output.toByteArray());
        } catch (IOException e) {
            throw new DorisConnectorException("Failed to serialize Paimon DataSplit", e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> String encodeObjectToString(T obj) {
        try {
            byte[] bytes = InstantiationUtil.serializeObject(obj);
            return new String(BASE64_ENCODER.encode(bytes), StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize object: " + e.getMessage(), e);
        }
    }

    private static String escapeJson(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    /** This catalog's engine-owned storage services (see {@link ConnectorContext#getStorageContext()}). */
    private ConnectorStorageContext storage() {
        return context.getStorageContext();
    }

    Map<String, String> rustStorageProperties() {
        Map<String, String> properties = backendStorageProperties();
        // Backend serialization loses the provider identity. Preserve it for normal and ANN routing.
        if (context != null && storage().getStorageProperties().stream()
                .anyMatch(storage -> "OSS_HDFS".equals(storage.providerName()))) {
            properties.put("fs.oss-hdfs.support", "true");
        }
        return properties;
    }

    private Map<String, String> backendStorageProperties() {
        if (context == null) {
            return Collections.emptyMap();
        }
        Map<String, String> properties = new HashMap<>();
        for (StorageProperties storageProperties : storage().getStorageProperties()) {
            storageProperties.toBackendProperties()
                    .ifPresent(backend -> properties.putAll(backend.toMap()));
        }
        return properties;
    }

    /** Full identity used to resolve one statement-scoped Paimon {@link Table}. */
    static final class PaimonTableResolutionKey {
        private final String databaseName;
        private final String tableName;
        private final String systemTableName;
        private final String branchName;
        private final Map<String, String> scanOptions;

        PaimonTableResolutionKey(PaimonTableHandle handle, Map<String, String> effectiveScanOptions) {
            this.databaseName = handle.getDatabaseName();
            this.tableName = handle.getTableName();
            this.systemTableName = handle.getSysTableName();
            this.branchName = handle.getBranchName();
            this.scanOptions = effectiveScanOptions == null
                    ? Collections.emptyMap()
                    : Collections.unmodifiableMap(new HashMap<>(effectiveScanOptions));
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof PaimonTableResolutionKey)) {
                return false;
            }
            PaimonTableResolutionKey that = (PaimonTableResolutionKey) object;
            return Objects.equals(databaseName, that.databaseName)
                    && Objects.equals(tableName, that.tableName)
                    && Objects.equals(systemTableName, that.systemTableName)
                    && Objects.equals(branchName, that.branchName)
                    && Objects.equals(scanOptions, that.scanOptions);
        }

        @Override
        public int hashCode() {
            return Objects.hash(databaseName, tableName, systemTableName, branchName, scanOptions);
        }
    }

    /**
     * Statement-scoped cache key for one Paimon scan.
     *
     * <p>Includes every input that changes the planned split list: table identity, the branch pin,
     * the whole scan-options map (snapshot / tag / incremental / options pins), the resolved scan
     * generation (the pinned snapshot for fixed identities, or live latest for latest-dependent
     * selectors), the projected columns in order, the pushed filter, the limit and the COUNT
     * pushdown flag. The generation fences latest-dependent scans against same-path table
     * recreation or schema change between two aliases: without it, alias A's ranges (from
     * generation A) could be paired with alias B's serialized table (from generation B). Nested
     * projection shape and the common BE Rust capability are included because both change JNI/Rust
     * routing even when the projected root-column names are identical. System tables are excluded
     * upstream, and session variables are statement-constant, so both stay out of the key.
     */
    static long coarseSplitSizeForRawFile(String path, String defaultFileFormat, long coarseSize) {
        if (coarseSize <= 0) {
            return -1;
        }
        String format = getFileFormatBySuffix(path).orElse(defaultFileFormat);
        return "parquet".equals(format) || "orc".equals(format) ? coarseSize : -1;
    }

    private static final class PaimonScanReuseKey {
        private final String databaseName;
        private final String tableName;
        private final String branchName;
        private final Map<String, String> scanOptions;
        private final long generation;
        private final List<String> columnNames;
        private final List<Boolean> nestedProjections;
        private final Map<String, Map<List<String>, Boolean>> logicalPaths;
        private final boolean rustBackendCapable;
        private final Optional<ConnectorExpression> filter;
        private final long limit;
        private final boolean countPushdown;
        private final boolean aggregatePushdown;
        private final long coarseSplitSize;

        private PaimonScanReuseKey(PaimonTableHandle handle, ConnectorScanRequest request,
                long generation) {
            // Catalog and query isolation are provided by the statement-scope memo key. System
            // tables are bypassed in planScan before this key is built, so sysTableName is always
            // null here; if the system-table bypass is ever relaxed, add it back.
            this.databaseName = handle.getDatabaseName();
            this.tableName = handle.getTableName();
            this.branchName = handle.getBranchName();
            this.scanOptions = handle.getScanOptions() == null
                    ? Collections.emptyMap()
                    : Collections.unmodifiableMap(new HashMap<>(handle.getScanOptions()));
            this.generation = generation;
            this.columnNames = request.getColumns().stream()
                    .map(PaimonScanReuseKey::toPaimonColumnName)
                    .collect(Collectors.toList());
            // Two aliases can read the same physical column but require different historical children.
            this.logicalPaths = logicalReadPaths(request.getColumns());
            this.nestedProjections = request.getColumns().stream()
                    .map(PaimonScanReuseKey::hasNestedProjection)
                    .collect(Collectors.toList());
            this.rustBackendCapable = request.allBackendsSupport(
                    PaimonRustReaderSelector.BACKEND_CAPABILITY);
            this.filter = request.getFilter();
            this.limit = request.getLimit();
            this.countPushdown = request.isCountPushdown();
            this.aggregatePushdown = request.isAggregatePushdown();
            this.coarseSplitSize = request.getCoarseSplitSize();
        }

        private static String toPaimonColumnName(ConnectorColumnHandle column) {
            return asPaimonColumn(column).getName().toLowerCase(Locale.ROOT);
        }

        private static boolean hasNestedProjection(ConnectorColumnHandle column) {
            return asPaimonColumn(column).hasNestedProjection();
        }

        private static PaimonColumnHandle asPaimonColumn(ConnectorColumnHandle column) {
            if (column instanceof PaimonColumnHandle) {
                return (PaimonColumnHandle) column;
            }
            throw new IllegalArgumentException(
                    "Paimon scan reuse key requires PaimonColumnHandle, got: " + column.getClass().getName());
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof PaimonScanReuseKey)) {
                return false;
            }
            PaimonScanReuseKey that = (PaimonScanReuseKey) object;
            return generation == that.generation
                    && limit == that.limit
                    && countPushdown == that.countPushdown
                    && aggregatePushdown == that.aggregatePushdown
                    && coarseSplitSize == that.coarseSplitSize
                    && rustBackendCapable == that.rustBackendCapable
                    && Objects.equals(databaseName, that.databaseName)
                    && Objects.equals(tableName, that.tableName)
                    && Objects.equals(branchName, that.branchName)
                    && Objects.equals(scanOptions, that.scanOptions)
                    && Objects.equals(columnNames, that.columnNames)
                    && Objects.equals(nestedProjections, that.nestedProjections)
                    && Objects.equals(logicalPaths, that.logicalPaths)
                    && Objects.equals(filter, that.filter);
        }

        @Override
        public int hashCode() {
            return Objects.hash(databaseName, tableName, branchName,
                    scanOptions, generation, columnNames, nestedProjections, logicalPaths,
                    rustBackendCapable, filter, limit, countPushdown, aggregatePushdown, coarseSplitSize);
        }

        @Override
        public String toString() {
            return "PaimonScanReuseKey{table=" + databaseName + "." + tableName
                    + ", generation=" + generation + "}";
        }
    }
}
