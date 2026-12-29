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

package org.apache.doris.paimon;

import org.apache.doris.jni.spi.JniScanner;
import org.apache.doris.jni.spi.vec.ColumnType;
import org.apache.doris.jni.toolkit.vec.JniSchemaParams;
import org.apache.doris.kerberos.PreExecutionAuthenticator;
import org.apache.doris.kerberos.PreExecutionAuthenticatorCache;

import com.google.common.base.Preconditions;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction;
import org.apache.paimon.mergetree.compact.aggregate.AggregateMergeFunction;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.ChainGroupReadTable;
import org.apache.paimon.table.DelegatedFileStoreTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FallbackReadFileStoreTable.FallbackSplit;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.system.AuditLogTable;
import org.apache.paimon.table.system.BinlogTable;
import org.apache.paimon.table.system.ReadOptimizedTable;
import org.apache.paimon.table.system.RowTrackingTable;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.VariantType;
import org.apache.paimon.utils.ChainTableUtils;
import org.apache.paimon.utils.NestedProjectedRow;
import org.apache.paimon.utils.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

public class PaimonJniScanner extends JniScanner {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonJniScanner.class);
    private static final String HADOOP_OPTION_PREFIX = "hadoop.";
    private static final String PAIMON_OPTION_PREFIX = "paimon.";
    private static final String ASYNC_READER_THREAD_NAME_PREFIX = "paimon-reader-async-thread";
    private static final String FILE_READER_ASYNC_THRESHOLD = "file-reader-async-threshold";
    private static final String SERIALIZED_TABLE = "serialized_table";
    private static final String PAIMON_SPLIT = "paimon_split";
    private static final String PAIMON_PREDICATE = "paimon_predicate";
    private static final String SERIALIZED_TABLE_CACHE_KEY = "serialized_table_cache_key";
    private static final String PAIMON_BLOB_MAX_SIZE = "paimon_blob_max_size";
    private static final String TIME_ZONE = "time_zone";
    private static final String VARIANT_ACCESS_PATH_PREFIX = "variant_access_path.";
    private static final int MAX_MANIFEST_PARALLELISM = 256;
    static final String DORIS_MANIFEST_PARALLELISM_CAP =
            "doris.scan.manifest.parallelism-cap";
    static final String DORIS_SERIALIZED_SYSTEM_SOURCE = "doris.serialized-system-source";
    static final String DORIS_SYSTEM_TABLE_TYPE = "doris.system-table-type";
    static final String DORIS_TIMESTAMP_PRECISION_REPAIR = "doris.timestamp-precision-repair";
    private static final String SERIALIZED_SYSTEM_SOURCE =
            PAIMON_OPTION_PREFIX + DORIS_SERIALIZED_SYSTEM_SOURCE;
    static final String ENABLE_JNI_IO_MANAGER = "paimon.jni.enable_jni_io_manager";
    static final String JNI_IO_MANAGER_TMP_DIR = "paimon.jni.io_manager.tmp_dir";
    static final String JNI_IO_MANAGER_IMPL_CLASS = "paimon.jni.io_manager.impl_class";
    private static final AtomicInteger ACTIVE_SCANNERS = new AtomicInteger();
    // Scanner profiles are collected per split, but the asynchronous reader pool is JVM-global.
    // Share one sample so profile collection does not allocate ThreadInfo for every scanner.
    private static final CachedThreadCounter ASYNC_READER_THREAD_COUNTER = new CachedThreadCounter(
            TimeUnit.SECONDS.toNanos(1L), System::nanoTime,
            () -> countThreadsByNamePrefix(ASYNC_READER_THREAD_NAME_PREFIX));

    private final Map<String, String> params;
    private final Map<String, String> hadoopOptionParams;
    private final String paimonSplit;
    private final String paimonPredicate;
    private final String tableCacheKey;
    private final String timeZone;
    private final List<List<List<String>>> variantAccessPathsByColumn;
    private Table table;
    private PaimonTableCache.TableCacheEntry tableCacheEntry;
    private RecordReader<InternalRow> reader;
    private IOManager ioManager;
    private String ioManagerTempDirs;
    private final PaimonColumnValue columnValue = new PaimonColumnValue();
    private List<String> paimonAllFieldNames;
    private List<DataType> paimonDataTypeList;
    private int[] outputToReadIndex;
    private List<PaimonVariantProjection> variantProjections;
    private RecordReader.RecordIterator<InternalRow> recordIterator = null;
    private final ClassLoader classLoader;
    private PreExecutionAuthenticator preExecutionAuthenticator;
    private boolean scannerCounted;
    private boolean requiresDatetimeV2PrecisionRepair;
    private long openTimeNanos;
    private long readBatchTimeNanos;
    private long readBatchCalls;
    private long emptyReadBatchCalls;
    private long rowsRead;

    public PaimonJniScanner(int batchSize, Map<String, String> params) {
        this.classLoader = this.getClass().getClassLoader();
        this.params = params;
        boolean encodedSchema = usesEncodedSchema(params);
        String[] requiredFields = requiredFields(params);
        String[] requiredTypes = requiredTypes(params);
        Preconditions.checkArgument(requiredFields.length == requiredTypes.length,
                "required_fields size %s does not match columns_types size %s",
                requiredFields.length, requiredTypes.length);
        ColumnType[] columnTypes = new ColumnType[requiredTypes.length];
        for (int i = 0; i < requiredTypes.length; i++) {
            columnTypes[i] = encodedSchema
                    ? ColumnType.parseTypeWithEncodedStructFields(requiredFields[i], requiredTypes[i])
                    : ColumnType.parseType(requiredFields[i], requiredTypes[i]);
        }
        if (LOG.isDebugEnabled()) {
            // The raw map may carry storage or JDBC credentials; diagnostics must only use
            // values derived from a fixed non-sensitive whitelist.
            LOG.debug(buildDebugSummary(batchSize, requiredFields.length));
        }
        paimonSplit = params.get(PAIMON_SPLIT);
        paimonPredicate = params.get(PAIMON_PREDICATE);
        tableCacheKey = params.get(SERIALIZED_TABLE_CACHE_KEY);
        Preconditions.checkState(tableCacheKey != null && !tableCacheKey.isEmpty(),
                "Missing required Paimon scanner parameter: serialized_table_cache_key");
        timeZone = params.getOrDefault(TIME_ZONE, TimeZone.getDefault().getID());
        columnValue.setTimeZone(timeZone);
        columnValue.setBlobMaxSize(Long.parseLong(params.getOrDefault(PAIMON_BLOB_MAX_SIZE,
                Long.toString(PaimonColumnValue.DEFAULT_BLOB_MAX_SIZE))));
        variantAccessPathsByColumn = variantAccessPathsByColumn(params, requiredFields.length);
        initTableInfo(columnTypes, requiredFields, batchSize);
        hadoopOptionParams = params.entrySet().stream()
                .filter(kv -> kv.getKey().startsWith(HADOOP_OPTION_PREFIX))
                .collect(Collectors
                        .toMap(kv1 -> kv1.getKey().substring(HADOOP_OPTION_PREFIX.length()), kv1 -> kv1.getValue()));
        this.preExecutionAuthenticator = PreExecutionAuthenticatorCache.getAuthenticator(hadoopOptionParams);
    }

    @Override
    protected void openInternal() throws IOException {
        markScannerOpenedForMetrics();
        long startTime = System.nanoTime();
        try {
            // Paimon reads hive-site.xml off the context classloader when the user does not name
            // one (org.apache.paimon.hive.HiveCatalog.createHiveConf), and would NPE without it.
            // JniScanner.open() has already installed this plugin's loader as the context
            // classloader and restores the caller's on the way out, so there is nothing to pin
            // here - the previous pin never restored anything, which is what left BE's own
            // threads carrying a plugin loader after a scan.
            preExecutionAuthenticator.execute(() -> {
                PaimonJdbcDriverUtils.registerDriverIfNeeded(params, classLoader);
                initTableAndReader();
                return null;
            });
        } catch (Throwable e) {
            closeAfterFailure(e);
            LOG.warn("Failed to open paimon_scanner: " + e.getMessage(), e);
            throw new RuntimeException(e);
        } finally {
            openTimeNanos += System.nanoTime() - startTime;
        }
    }

    private void closeAfterFailure(Throwable failure) {
        // The SDK may rethrow the same exception on close. Never replace the original
        // open or read failure with a cleanup error or a self-suppression exception.
        try {
            close();
        } catch (IOException | RuntimeException cleanup) {
            if (cleanup != failure) {
                failure.addSuppressed(cleanup);
            }
        }
    }

    private void initReader() throws IOException {
        // Read the effective option on cache hits and relation overrides as well.
        columnValue.setBlobAsDescriptor(new Options(table.options()).get(CoreOptions.BLOB_AS_DESCRIPTOR));
        Split split = getSplit();
        QueryAuthSplit authSplit = PaimonTimestampQueryAuth.findAuthSplit(split);
        Table dataSource = dataSource(table);
        RowType policyTableType = policyRowType(dataSource, split);
        if (authSplit != null && authSplit.authResult() != null
                && Boolean.parseBoolean(params.getOrDefault(
                        PAIMON_OPTION_PREFIX + DORIS_TIMESTAMP_PRECISION_REPAIR, "true"))
                && PaimonTimestampQueryAuth.readsTimestamp(authSplit.authResult(), policyTableType,
                        Arrays.stream(fields).filter(field -> !isFileMetadataField(field))
                                .collect(Collectors.toList()))) {
            requiresDatetimeV2PrecisionRepair = true;
        }
        if (Arrays.stream(fields).filter(field -> !isFileMetadataField(field)).count() > paimonAllFieldNames.size()) {
            throw new IOException(
                    String.format(
                            "The jni reader fields' size {%s} is not matched with paimon fields' size {%s}."
                                    + " Please refresh table and try again",
                            fields.length, paimonAllFieldNames.size()));
        }
        int[] projected = getProjected();
        List<DataField> readFields = new ArrayList<>(projected.length);
        List<DataField> currentFields = new ArrayList<>(projected.length);
        variantProjections = new ArrayList<>(projected.length);
        boolean hasReadTypeProjection = false;
        outputToReadIndex = new int[fields.length];
        Arrays.fill(outputToReadIndex, -1);
        int outputIndex = 0;
        for (int readIndex = 0; readIndex < projected.length; readIndex++) {
            while (isFileMetadataField(fields[outputIndex])) {
                outputIndex++;
            }
            outputToReadIndex[outputIndex] = readIndex;
            DataField tableField = table.rowType().getFields().get(projected[readIndex]);
            if (requiresDatetimeV2PrecisionRepair && dataSource instanceof FallbackReadFileStoreTable
                    && !SpecialFields.isSystemField(tableField.name())) {
                // Fallback schemas agree positionally, but their names and field IDs are independent.
                // Resolve positions in the data schema, not a system wrapper's rowkind-prefixed schema.
                int dataIndex = dataSource.rowType().getFieldIndex(tableField.name());
                Preconditions.checkState(dataIndex >= 0, "Data field %s not found in schema", tableField.name());
                tableField = policyTableType.getFields().get(dataIndex);
                if (table instanceof BinlogTable) {
                    // Binlog exposes each data field as an array, even when its branch field is scalar.
                    // Preserve that wrapper while binding the branch ID, as BinlogTable.rowType() does.
                    tableField = tableField.newType(new ArrayType(tableField.type().nullable()));
                }
            }
            PaimonVariantProjection variantProjection = tableField.type() instanceof VariantType
                    ? PaimonVariantProjection.create(
                            variantAccessPathsByColumn.get(outputIndex), timeZone)
                    : null;
            variantProjections.add(variantProjection);
            if (variantProjection == null) {
                DataType projectedType =
                        PaimonReadTypeProjection.project(tableField.type(), types[outputIndex]);
                // ColumnType retains the logical precision, independently of the widened physical read type.
                resetTimestampPrecision(types[outputIndex], projectedType);
                currentFields.add(tableField.newType(projectedType));
                if (requiresDatetimeV2PrecisionRepair) {
                    projectedType = createSafeTimestampReadType(projectedType);
                }
                if (projectedType != tableField.type()) {
                    hasReadTypeProjection = true;
                }
                readFields.add(tableField.newType(projectedType));
            } else {
                hasReadTypeProjection = true;
                readFields.add(tableField.newType(
                        variantProjection.readType().copy(tableField.type().isNullable())));
                currentFields.add(readFields.get(readFields.size() - 1));
            }
            outputIndex++;
        }
        boolean repairPolicy = requiresDatetimeV2PrecisionRepair && authSplit != null
                && authSplit.authResult() != null;
        List<DataField> outputReadFields = new ArrayList<>(readFields);
        RowType outputType = new RowType(currentFields);
        Split physical = authSplit == null ? split : authSplit.split();
        boolean merge = physical instanceof DataSplit && !((DataSplit) physical).isStreaming()
                && !((DataSplit) physical).rawConvertible() && dataSource instanceof FileStoreTable
                && !(dataSource instanceof FallbackReadFileStoreTable)
                && !((FileStoreTable) dataSource).primaryKeys().isEmpty();
        boolean projectMerge = merge && hasReadTypeProjection
                && restoreMergeInputs((FileStoreTable) dataSource, (DataSplit) physical,
                        currentFields, readFields, outputReadFields);
        if (repairPolicy) {
            PaimonTimestampQueryAuth.addPolicyFields(
                    authSplit.authResult(), policyTableType, readFields, currentFields);
            split = PaimonTimestampQueryAuth.repairPolicy(split, new RowType(currentFields));
            hasReadTypeProjection = true;
        }
        Table readTable = table;
        if (readFields.stream().anyMatch(field -> PaimonTypeUtils.containsBlob(field.type()))) {
            // The SDK otherwise allocates each managed BLOB before returning its row. Request
            // references so PaimonColumnValue can enforce the size limit before reading inline.
            // Keep this copy scanner-local: cached table options still describe the output mode.
            Map<String, String> blobReadOptions = Collections.singletonMap(
                    CoreOptions.BLOB_AS_DESCRIPTOR.key(), "true");
            readTable = table instanceof FileStoreTable
                    ? ((FileStoreTable) table).copyWithoutTimeTravel(blobReadOptions)
                    : table.copy(blobReadOptions);
        }
        if (merge && (readTable instanceof AuditLogTable || readTable instanceof FileStoreTable)) {
            readTable = withBinaryMapKeys(readTable, readFields);
        }
        ReadBuilder readBuilder = readTable.newReadBuilder();
        if (hasReadTypeProjection) {
            readBuilder.withReadType(new RowType(readFields));
        } else {
            readBuilder.withProjection(projected);
        }
        // FE removes only predicates that depend on timestamp values being repaired. Safe
        // non-timestamp predicates remain useful for Paimon file and row pruning.
        readBuilder.withFilter(getPredicates());
        reader = newReadWithOptionalIOManager(readBuilder).executeFilter().createReader(split);
        if (projectMerge) {
            // Project by field ID without rebuilding maps: Parquet ROW keys do not support hashCode().
            NestedProjectedRow projection = NestedProjectedRow.create(
                    new RowType(repairPolicy ? currentFields : readFields),
                    repairPolicy ? outputType : new RowType(outputReadFields));
            if (projection != null) {
                reader = reader.transform(projection::replaceRow);
            }
        } else if (repairPolicy) {
            reader = PaimonTimestampQueryAuth.projectOutput(reader, new RowType(currentFields), outputType);
        }
        // Decode with the types that were REQUESTED, not the table's: a pruned nested column comes back
        // narrow, and taking table.rowType() here would misalign every one of them.
        paimonDataTypeList = outputReadFields.stream().map(DataField::type).collect(Collectors.toList());
    }

    private static Table withBinaryMapKeys(Table table, List<DataField> fields) {
        if (fields.stream().noneMatch(field -> field.type() instanceof MapType)) {
            return table;
        }
        FileStoreTable source = table instanceof FileStoreTable ? (FileStoreTable) table
                : hiddenSystemSource(table).orElseThrow(IllegalStateException::new);
        CoreOptions options = source.coreOptions();
        boolean partial = options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE;
        if (!partial && options.mergeEngine() != CoreOptions.MergeEngine.AGGREGATE) {
            return table;
        }
        // Partial updates use the same map reducer on grouped values, never on the ordering fields.
        List<String> sequence = mergeSequenceFields(options);
        Map<String, String> overrides = new HashMap<>();
        for (DataField field : fields) {
            if (field.type() instanceof MapType && ((MapType) field.type()).getKeyType()
                    .is(DataTypeFamily.CONSTRUCTED)
                    && "merge_map".equals(AggregateMergeFunction.getAggFuncName(field.name(), options,
                            source.primaryKeys(), sequence))) {
                overrides.put("fields." + field.name() + ".aggregate-function", PaimonJniMapFactory.IDENTIFIER);
            }
        }
        if (overrides.isEmpty()) {
            return table;
        }
        // Keep the pinned schema and cached table intact. Only this JNI merge needs binary keys.
        FileStoreTable copy = source.copyWithoutTimeTravel(overrides);
        return table instanceof AuditLogTable ? new AuditLogTable(copy) : copy;
    }

    private static List<String> mergeSequenceFields(CoreOptions options) {
        List<String> sequence = new ArrayList<>(options.sequenceField());
        if (options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            options.toMap().keySet().stream().filter(PartialUpdateMergeFunction::isSequenceGroupOption)
                    .forEach(key -> sequence.addAll(PartialUpdateMergeFunction.sequenceGroupOrderingFields(key)));
        }
        return sequence;
    }

    private static boolean restoreMergeInputs(FileStoreTable source, DataSplit data,
            List<DataField> currentFields, List<DataField> readFields, List<DataField> outputReadFields) {
        // On Rust fallback, Java adds missing sequence columns but keeps partially projected ones.
        // Merge complete values first: pruning can change ordering, equality and even parent nullness.
        CoreOptions options = source.coreOptions();
        RowType tableType = source.rowType();
        List<String> sequence = mergeSequenceFields(options);
        boolean partial = options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE;
        List<RowType> history = null;
        boolean changed = false;
        for (int i = 0; i < currentFields.size(); i++) {
            DataField field = currentFields.get(i);
            if (!tableType.containsField(field.name())) {
                continue;
            }
            DataField full = tableType.getField(field.name());
            boolean widened = !field.type().equals(readFields.get(i).type());
            if (!field.type().is(DataTypeFamily.CONSTRUCTED) || !field.isPrunedFrom(full)
                    || (!widened && field.type().equals(full.type()))) {
                continue;
            }
            boolean preserveParent = false;
            if (!sequence.contains(field.name())) {
                if (!partial && options.mergeEngine() != CoreOptions.MergeEngine.AGGREGATE) {
                    continue;
                }
                String function = AggregateMergeFunction.getAggFuncName(
                        field.name(), options, source.primaryKeys(), sequence);
                if ("collect".equals(function) || "nested_update".equals(function)) {
                    // Concatenation needs no siblings. Equality for DISTINCT and retractions does.
                    boolean compare = "collect".equals(function) ? options.fieldCollectAggDistinct(field.name())
                            : source.options().containsKey("fields." + field.name() + ".nested-key");
                    if (!compare && data.dataFiles().stream()
                            .allMatch(file -> file.deleteRowCount().orElse(-1L) == 0)) {
                        continue;
                    }
                } else if ("first_non_null_value".equals(function) || "last_non_null_value".equals(function)
                        || "first_not_null_value".equals(function)) {
                    preserveParent = true;
                } else {
                    continue;
                }
            }
            if (history == null) {
                history = data.dataFiles().stream().map(DataFileMeta::schemaId).distinct()
                        .map(id -> id == source.schema().id() ? tableType
                                : source.schemaManager().schema(id).logicalRowType()).collect(Collectors.toList());
            }
            DataField input = mergeInput(field, full, history, preserveParent);
            if (input != field) {
                // Scan-wide precision repair must not cast a stable nested ordering key.
                // The SDK can reuse one converted ROW across runs, changing the winner.
                currentFields.set(i, input);
                if (preserveParent && widened) {
                    readFields.set(i, input.newType(createSafeTimestampReadType(input.type())));
                } else {
                    readFields.set(i, input);
                    outputReadFields.set(i, field);
                }
                changed = true;
            }
        }
        return changed;
    }

    private static DataField mergeInput(DataField field, DataField full,
            List<RowType> history, boolean preserveParent) {
        List<DataType> oldTypes = history.stream().filter(row -> row.containsField(field.id()))
                .map(row -> row.getField(field.id()).type()).collect(Collectors.toList());
        if (!preserveParent && oldTypes.stream().allMatch(type -> type.equalsIgnoreNullable(full.type()))) {
            return full;
        }
        if (!(field.type() instanceof RowType) || oldTypes.stream().anyMatch(type -> !(type instanceof RowType))) {
            return field;
        }
        RowType requested = (RowType) field.type();
        List<RowType> rows = oldTypes.stream().map(RowType.class::cast).collect(Collectors.toList());
        if (!preserveParent) {
            List<DataField> inputs = new ArrayList<>();
            for (DataField child : ((RowType) full.type()).getFields()) {
                // Keep the projection if adding a sibling would introduce a historical cast.
                if (rows.stream().anyMatch(row -> row.containsField(child.id())
                        && !row.getField(child.id()).type().equalsIgnoreNullable(child.type()))) {
                    return field;
                }
                // An absent child cannot break ties. Synthesizing it can make the SDK
                // compare two runs through the same mutable projected row.
                if (requested.containsField(child.id())
                        || rows.stream().anyMatch(row -> row.containsField(child.id()))) {
                    inputs.add(child);
                }
            }
            return field.newType(new RowType(requested.isNullable(), inputs));
        }
        // A ROW survives pruning only if at least one physical leaf survives in each file.
        // Restore nested children first, since a matching ROW id alone is insufficient.
        RowType current = (RowType) full.type();
        List<DataField> fields = new ArrayList<>();
        for (DataField child : requested.getFields()) {
            fields.add(child.type() instanceof RowType
                    ? mergeInput(child, current.getField(child.id()), rows, true) : child);
        }
        if (rows.stream().anyMatch(row -> fields.stream().noneMatch(f -> row.containsField(f.id())))) {
            for (DataField child : current.getFields()) {
                if (rows.stream().allMatch(row -> row.containsField(child.id())
                        && canReadSibling(row.getField(child.id()).type(), child.type()))) {
                    fields.add(child);
                    break;
                }
            }
        }
        return fields.equals(requested.getFields()) ? field
                : field.newType(new RowType(requested.isNullable(), fields));
    }

    private static boolean canReadSibling(DataType stored, DataType current) {
        // An unrelated multi-step evolution may have no direct cast from the oldest file.
        return stored.equalsIgnoreNullable(current) || (!stored.is(DataTypeFamily.CONSTRUCTED)
                && !current.is(DataTypeFamily.CONSTRUCTED) && CastExecutors.resolve(stored, current) != null);
    }

    private static Table dataSource(Table source) {
        if (source instanceof FileStoreTable) {
            return unwrapSystemPlanningSource((FileStoreTable) source);
        }
        if (!(source instanceof AuditLogTable || source instanceof ReadOptimizedTable
                || source instanceof RowTrackingTable)) {
            return source;
        }
        // A row-backed system wrapper synthesizes its system fields outside the data reader.
        // Resolve the pinned data source, without reopening the catalog.
        Optional<FileStoreTable> systemSource = hiddenSystemSource(source);
        return systemSource.isPresent() ? dataSource(systemSource.get()) : source;
    }

    private static RowType policyRowType(Table source, Split split) {
        source = dataSource(source);
        if (source instanceof ChainGroupReadTable) {
            // ChainSplit has no fallback flag: the SDK always reads it through the delta table.
            // Using the snapshot schema here can turn a stored delta ts#2 into a missing ts#3.
            return policyRowType(((ChainGroupReadTable) source).other(), split);
        }
        if (source instanceof FallbackReadFileStoreTable) {
            FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) source;
            boolean readFallback = split instanceof FallbackSplit && ((FallbackSplit) split).isFallback();
            FileStoreTable branch = isWrappedFirst(pair) != readFallback ? pair.wrapped() : pair.other();
            // Mirror the SDK reader's branch dispatch. Hidden policy fields belong to that
            // branch's schema, not the outer table's independently named columns.
            return policyRowType(branch, readFallback ? ((FallbackSplit) split).wrapped() : split);
        }
        return source.rowType();
    }

    static RowType createSafeTimestampReadType(RowType tableType) {
        List<DataField> fields = tableType.getFields().stream()
                .map(field -> field.newType(createSafeTimestampReadType(field.type())))
                .collect(Collectors.toList());
        return tableType.copy(fields);
    }

    static DataType createSafeTimestampReadType(DataType dataType) {
        if (dataType instanceof TimestampType) {
            return new TimestampType(dataType.isNullable(), TimestampType.MAX_PRECISION);
        }
        if (dataType instanceof LocalZonedTimestampType) {
            return new LocalZonedTimestampType(dataType.isNullable(), LocalZonedTimestampType.MAX_PRECISION);
        }
        if (dataType instanceof RowType) {
            RowType rowType = (RowType) dataType;
            List<DataField> fields = rowType.getFields().stream()
                    .map(field -> field.newType(createSafeTimestampReadType(field.type())))
                    .collect(Collectors.toList());
            return rowType.copy(fields);
        }
        if (dataType instanceof ArrayType) {
            ArrayType arrayType = (ArrayType) dataType;
            return arrayType.newElementType(createSafeTimestampReadType(arrayType.getElementType()));
        }
        if (dataType instanceof MapType) {
            MapType mapType = (MapType) dataType;
            // Paimon 1.3.1 cannot cast MAP keys during schema evolution. Timestamp keys are
            // already part of the map identity and widening them makes reader construction fail.
            return mapType.newKeyValueType(mapType.getKeyType(),
                    createSafeTimestampReadType(mapType.getValueType()));
        }
        return dataType;
    }

    private TableRead newReadWithOptionalIOManager(ReadBuilder readBuilder) throws IOException {
        TableRead tableRead = readBuilder.newRead();
        if (!isIOManagerEnabled(params)) {
            return tableRead;
        }
        ioManagerTempDirs = getIOManagerTempDirs(params);
        ioManager = createIOManager(ioManagerTempDirs, getIOManagerImplClass(params));
        LOG.info("Enable Paimon JNI IOManager with temp dirs: {}, implementation: {}",
                ioManagerTempDirs, ioManager.getClass().getName());
        return tableRead.withIOManager(ioManager);
    }

    static boolean isIOManagerEnabled(Map<String, String> params) {
        return Boolean.parseBoolean(params.getOrDefault(ENABLE_JNI_IO_MANAGER, "false"));
    }

    static String getIOManagerTempDirs(Map<String, String> params) throws IOException {
        String tempDirs = params.get(JNI_IO_MANAGER_TMP_DIR);
        if (tempDirs == null || tempDirs.trim().isEmpty()) {
            throw new IOException("Paimon JNI IOManager is enabled but " + JNI_IO_MANAGER_TMP_DIR + " is not set");
        }
        return tempDirs.trim();
    }

    static String getIOManagerImplClass(Map<String, String> params) {
        String implClass = params.get(JNI_IO_MANAGER_IMPL_CLASS);
        return implClass == null || implClass.trim().isEmpty() ? null : implClass.trim();
    }

    static IOManager createIOManager(String tempDirs) throws IOException {
        return createIOManager(tempDirs, null);
    }

    static IOManager createIOManager(String tempDirs, String implClassName) throws IOException {
        String[] splitDirs = IOManagerImpl.splitPaths(tempDirs);
        if (splitDirs.length == 0) {
            throw new IOException("Paimon JNI IOManager temp dirs are empty");
        }
        for (String splitDir : splitDirs) {
            Files.createDirectories(Paths.get(splitDir));
        }
        if (implClassName == null) {
            return IOManager.create(splitDirs);
        }
        return createCustomIOManager(implClassName, splitDirs, tempDirs);
    }

    private static IOManager createCustomIOManager(String implClassName, String[] splitDirs, String tempDirs)
            throws IOException {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = PaimonJniScanner.class.getClassLoader();
        }
        try {
            Class<?> implClass = Class.forName(implClassName, true, loader);
            if (!IOManager.class.isAssignableFrom(implClass)) {
                throw new IOException("Paimon JNI IOManager implementation " + implClassName
                        + " does not implement " + IOManager.class.getName());
            }
            return (IOManager) instantiateCustomIOManager(implClass, splitDirs, tempDirs);
        } catch (ClassNotFoundException e) {
            throw new IOException("Failed to find Paimon JNI IOManager implementation: " + implClassName, e);
        } catch (ReflectiveOperationException e) {
            throw new IOException("Failed to create Paimon JNI IOManager implementation: " + implClassName, e);
        }
    }

    private static Object instantiateCustomIOManager(Class<?> implClass, String[] splitDirs, String tempDirs)
            throws ReflectiveOperationException {
        try {
            Constructor<?> constructor = implClass.getConstructor(String[].class);
            return constructor.newInstance((Object) splitDirs);
        } catch (NoSuchMethodException e) {
            try {
                Constructor<?> constructor = implClass.getConstructor(String.class);
                return constructor.newInstance(tempDirs);
            } catch (NoSuchMethodException stringConstructorMissing) {
                Constructor<?> constructor = implClass.getConstructor();
                return constructor.newInstance();
            }
        } catch (InvocationTargetException e) {
            throw e;
        }
    }

    private int[] getProjected() {
        return Arrays.stream(fields).filter(field -> !isFileMetadataField(field)).mapToInt(fieldName -> {
            int index = getFieldIndex(paimonAllFieldNames, fieldName);
            Preconditions.checkArgument(index >= 0, "RequiredField %s not found in schema", fieldName);
            return index;
        }).toArray();
    }

    private static boolean isFileMetadataField(String name) {
        return "__paimon_file_path".equalsIgnoreCase(name) || "__paimon_row_index".equalsIgnoreCase(name);
    }

    static int getFieldIndex(List<String> fieldNames, String fieldName) {
        for (int i = 0; i < fieldNames.size(); i++) {
            if (fieldNames.get(i).equalsIgnoreCase(fieldName)) {
                return i;
            }
        }
        return -1;
    }

    private List<Predicate> getPredicates() {
        // Backstop for a missing paimon_predicate param (scan with no pushed-down filter): a null here means
        // "no filter", not an error. Guard the unconditional deserialize so the JNI reader never NPEs on
        // deserialize(null) ("encodedStr is null"). The FE producer also always emits an (empty) predicate now.
        if (paimonPredicate == null) {
            return Collections.emptyList();
        }
        List<Predicate> predicates = PaimonUtils.deserialize(paimonPredicate);
        if (requiresDatetimeV2PrecisionRepair
                && !params.containsKey(PAIMON_OPTION_PREFIX + DORIS_TIMESTAMP_PRECISION_REPAIR)) {
            // Legacy FE did not classify its predicate list. Preserve independent AND siblings,
            // but keep timestamp-dependent subtrees (including mixed OR) for the Doris residual.
            java.util.Set<String> timestamps = table.rowType().getFields().stream()
                    .filter(field -> containsTimestampType(field.type()))
                    .map(DataField::name).collect(Collectors.toSet());
            predicates = predicates.stream().flatMap(predicate -> PredicateBuilder.splitAnd(predicate).stream())
                    .filter(predicate -> PredicateVisitor.collectFieldNames(predicate).stream()
                            .noneMatch(timestamps::contains))
                    .collect(Collectors.toList());
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("predicates:{}", predicates);
        }
        return predicates;
    }

    private Split getSplit() {
        Split split = PaimonUtils.deserialize(paimonSplit);
        if (LOG.isDebugEnabled()) {
            LOG.debug("split:{}", split);
        }
        return split;
    }

    private void initTimestampPrecisionRepair() {
        boolean repairHistoricalPrecision = Boolean.parseBoolean(
                params.getOrDefault(PAIMON_OPTION_PREFIX + DORIS_TIMESTAMP_PRECISION_REPAIR, "true"));
        for (ColumnType type : types) {
            if (repairHistoricalPrecision && containsTimestampType(type)) {
                requiresDatetimeV2PrecisionRepair = true;
            }
        }
    }

    static void resetTimestampPrecision(ColumnType outputType, DataType currentType) {
        if (currentType instanceof TimestampType || currentType instanceof LocalZonedTimestampType) {
            outputType.setPrecision(DataTypeChecks.getPrecision(currentType));
        } else if (currentType instanceof ArrayType) {
            resetTimestampPrecision(outputType.getChildTypes().get(0), ((ArrayType) currentType).getElementType());
        } else if (currentType instanceof MapType) {
            MapType map = (MapType) currentType;
            resetTimestampPrecision(outputType.getChildTypes().get(0), map.getKeyType());
            resetTimestampPrecision(outputType.getChildTypes().get(1), map.getValueType());
        } else if (currentType instanceof RowType) {
            RowType row = (RowType) currentType;
            for (int i = 0; i < row.getFieldCount(); i++) {
                resetTimestampPrecision(outputType.getChildTypes().get(i), row.getTypeAt(i));
            }
        }
    }

    static boolean containsTimestampType(ColumnType type) {
        if (type.isDateTimeV2() || type.getType() == ColumnType.Type.TIMESTAMPTZ
                || type.getType() == ColumnType.Type.TIMESTAMP_NS) {
            return true;
        }
        List<ColumnType> children = type.getChildTypes();
        return children != null && children.stream().anyMatch(PaimonJniScanner::containsTimestampType);
    }

    static boolean containsTimestampType(DataType type) {
        if (type instanceof TimestampType || type instanceof LocalZonedTimestampType) {
            return true;
        }
        if (type instanceof RowType) {
            return ((RowType) type).getFields().stream().anyMatch(field -> containsTimestampType(field.type()));
        }
        if (type instanceof ArrayType) {
            return containsTimestampType(((ArrayType) type).getElementType());
        }
        if (type instanceof MapType) {
            MapType map = (MapType) type;
            return containsTimestampType(map.getKeyType()) || containsTimestampType(map.getValueType());
        }
        return false;
    }

    @Override
    protected void closeInternal() throws IOException {
        IOException exception = null;
        try {
            try {
                releaseRecordIterator();
            } catch (RuntimeException e) {
                exception = new IOException("Failed to release Paimon record iterator", e);
            }
            if (reader != null) {
                try {
                    reader.close();
                    reader = null;
                } catch (IOException | RuntimeException e) {
                    // An unchecked SDK failure must not skip spill cleanup or prevent a close retry.
                    if (exception == null) {
                        exception = e instanceof IOException ? (IOException) e : new IOException(e);
                    } else if (exception != e) {
                        exception.addSuppressed(e);
                    }
                }
            }
            if (ioManager != null) {
                try {
                    ioManager.close();
                    ioManager = null;
                } catch (Exception e) {
                    LOG.warn("Failed to close Paimon JNI IOManager, temp dirs: {}", ioManagerTempDirs, e);
                    if (exception == null) {
                        exception = new IOException(e);
                    } else if (exception != e) {
                        exception.addSuppressed(e);
                    }
                }
            }
        } finally {
            releaseCachedTable();
            markScannerClosedForMetrics();
        }
        if (exception != null) {
            throw exception;
        }
    }

    private void releaseRecordIterator() {
        if (recordIterator != null) {
            recordIterator.releaseBatch();
            recordIterator = null;
        }
    }

    private int readAndProcessNextBatch() throws IOException {
        int rows = 0;
        try {
            if (recordIterator == null) {
                recordIterator = readBatchWithMetrics();
            }

            while (recordIterator != null) {
                long startTime = System.nanoTime();

                InternalRow record;
                while ((record = recordIterator.next()) != null) {
                    rows++;
                    columnValue.setOffsetRow(record);
                    for (int i = 0; i < fields.length; i++) {
                        int readIndex = outputToReadIndex[i];
                        if (readIndex < 0) {
                            // Physical positions come from the SDK, so filtering/deletion vectors cannot
                            // turn a returned-row counter into an incorrect file row index.
                            if (!(recordIterator instanceof FileRecordIterator)) {
                                throw new IOException("Paimon metadata columns require a physical file iterator");
                            }
                            FileRecordIterator<InternalRow> fileRows = (FileRecordIterator<InternalRow>) recordIterator;
                            if ("__paimon_file_path".equalsIgnoreCase(fields[i])) {
                                vectorTable.getColumn(i).appendStringAndOffset(fileRows.filePath().toString());
                            } else {
                                vectorTable.getColumn(i).appendLong(fileRows.returnedPosition());
                            }
                        } else {
                            columnValue.setIdx(readIndex, types[i], paimonDataTypeList.get(readIndex),
                                    variantProjections.get(readIndex));
                            appendData(i, columnValue);
                        }
                    }
                    if (rows >= batchSize) {
                        if (fields.length == 0) {
                            vectorTable.appendVirtualData(rows);
                        }
                        appendDataTime += System.nanoTime() - startTime;
                        rowsRead += rows;
                        return rows;
                    }
                }
                appendDataTime += System.nanoTime() - startTime;

                releaseRecordIterator();
                recordIterator = readBatchWithMetrics();
            }
            if (fields.length == 0 && rows > 0) {
                vectorTable.appendVirtualData(rows);
            }
            rowsRead += rows;
        } catch (Exception e) {
            closeAfterFailure(e);
            // Deserializing a failed split again for logging could obscure the original error.
            LOG.warn("Failed to read a Paimon batch. Required fields: {}, table fields: {}, types: {}",
                    params.get("required_fields"), paimonAllFieldNames, paimonDataTypeList, e);
            throw new IOException(e);
        }
        return rows;
    }

    private RecordReader.RecordIterator<InternalRow> readBatchWithMetrics() throws IOException {
        long startTime = System.nanoTime();
        try {
            RecordReader.RecordIterator<InternalRow> iterator = reader.readBatch();
            if (iterator == null) {
                emptyReadBatchCalls++;
            }
            return iterator;
        } finally {
            readBatchCalls++;
            readBatchTimeNanos += System.nanoTime() - startTime;
        }
    }

    @Override
    protected int getNext() {
        try {
            return preExecutionAuthenticator.execute(this::readAndProcessNextBatch);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    protected Map<String, String> collectStatistics() {
        Map<String, String> statistics = new HashMap<>();
        statistics.put("gauge:PaimonJniIOManagerEnabled", ioManager != null ? "1" : "0");
        statistics.put("gauge:PaimonJniActiveScannerCount", String.valueOf(ACTIVE_SCANNERS.get()));
        statistics.put("gauge:PaimonJniAsyncReaderThreadCount",
                String.valueOf(currentAsyncReaderThreadCount()));
        statistics.put("gauge:PaimonJniRequiredFieldCount", String.valueOf(fields.length));
        statistics.put("counter:PaimonJniSplitEncodedLength", String.valueOf(lengthOfParam("paimon_split")));
        statistics.put("counter:PaimonJniPredicateEncodedLength", String.valueOf(lengthOfParam("paimon_predicate")));
        statistics.put("gauge:PaimonJniAsyncThresholdConfigured",
                hasPaimonOption(FILE_READER_ASYNC_THRESHOLD) ? "1" : "0");
        parseDataSizeBytes(paimonOption(FILE_READER_ASYNC_THRESHOLD)).ifPresent(
                bytes -> statistics.put("bytes_gauge:PaimonJniAsyncThresholdBytes", String.valueOf(bytes)));
        statistics.put("counter:PaimonJniReadBatchCalls", String.valueOf(readBatchCalls));
        statistics.put("counter:PaimonJniEmptyReadBatchCalls", String.valueOf(emptyReadBatchCalls));
        statistics.put("counter:PaimonJniRowsRead", String.valueOf(rowsRead));
        statistics.put("timer:PaimonJniScannerOpenTime", String.valueOf(openTimeNanos));
        statistics.put("timer:PaimonJniReadBatchTime", String.valueOf(readBatchTimeNanos));
        putMemoryStatistics(statistics);
        return statistics;
    }

    private int lengthOfParam(String key) {
        String value = params.get(key);
        return value == null ? 0 : value.length();
    }

    private boolean hasPaimonOption(String key) {
        return paimonOption(key) != null;
    }

    private String paimonOption(String key) {
        if (table != null) {
            String tableOption = table.options().get(key);
            if (tableOption != null) {
                return tableOption;
            }
        }
        return params.get(PAIMON_OPTION_PREFIX + key);
    }

    private static void putMemoryStatistics(Map<String, String> statistics) {
        MemoryMXBean memoryMXBean = ManagementFactory.getMemoryMXBean();
        MemoryUsage heapUsage = memoryMXBean.getHeapMemoryUsage();
        MemoryUsage nonHeapUsage = memoryMXBean.getNonHeapMemoryUsage();
        statistics.put("bytes_gauge:PaimonJniJvmHeapUsed", String.valueOf(nonNegative(heapUsage.getUsed())));
        statistics.put("bytes_gauge:PaimonJniJvmHeapCommitted", String.valueOf(nonNegative(heapUsage.getCommitted())));
        statistics.put("bytes_gauge:PaimonJniJvmHeapMax", String.valueOf(nonNegative(heapUsage.getMax())));
        statistics.put("bytes_gauge:PaimonJniJvmNonHeapUsed", String.valueOf(nonNegative(nonHeapUsage.getUsed())));
        statistics.put("bytes_gauge:PaimonJniJvmNonHeapCommitted",
                String.valueOf(nonNegative(nonHeapUsage.getCommitted())));
        statistics.put("bytes_gauge:PaimonJniJvmNonHeapMax", String.valueOf(nonNegative(nonHeapUsage.getMax())));
    }

    private static long nonNegative(long value) {
        return Math.max(value, 0L);
    }

    private static int currentAsyncReaderThreadCount() {
        return ASYNC_READER_THREAD_COUNTER.get();
    }

    static String buildDebugSummary(int batchSize, int requiredFieldCount) {
        return "Paimon JNI scanner configuration: batchSize=" + batchSize
                + ", requiredFieldCount=" + requiredFieldCount;
    }

    static String[] requiredFields(Map<String, String> params) {
        return JniSchemaParams.requiredFields(params);
    }

    static String[] requiredTypes(Map<String, String> params) {
        return JniSchemaParams.requiredTypes(params);
    }

    private static boolean usesEncodedSchema(Map<String, String> params) {
        return JniSchemaParams.usesEncodedSchema(params);
    }

    static List<List<List<String>>> variantAccessPathsByColumn(
            Map<String, String> params, int requiredFieldCount) {
        List<List<List<String>>> result = new ArrayList<>(requiredFieldCount);
        for (int columnIndex = 0; columnIndex < requiredFieldCount; columnIndex++) {
            List<List<String>> columnPaths = new ArrayList<>();
            for (int pathIndex = 0; ; pathIndex++) {
                String encodedPath = params.get(
                        VARIANT_ACCESS_PATH_PREFIX + columnIndex + "." + pathIndex);
                if (encodedPath == null) {
                    break;
                }
                columnPaths.add(Arrays.asList(decodeStringList(encodedPath)));
            }
            result.add(columnPaths);
        }
        return result;
    }

    private static String[] decodeStringList(String encodedValues) {
        if (encodedValues.isEmpty()) {
            return new String[0];
        }
        return Arrays.stream(encodedValues.split(",", -1))
                .map(encoded -> {
                    Preconditions.checkArgument(encoded.startsWith("$"),
                            "Encoded JNI schema token is missing its version marker");
                    return new String(
                            Base64.getDecoder().decode(encoded.substring(1)),
                            StandardCharsets.UTF_8);
                })
                .toArray(String[]::new);
    }

    static int countThreadsByNamePrefix(String threadNamePrefix) {
        int count = 0;
        ThreadMXBean threadMXBean = ManagementFactory.getThreadMXBean();
        ThreadInfo[] threadInfos = threadMXBean.getThreadInfo(threadMXBean.getAllThreadIds(), 0);
        for (ThreadInfo threadInfo : threadInfos) {
            if (threadInfo != null && threadInfo.getThreadName().startsWith(threadNamePrefix)) {
                count++;
            }
        }
        return count;
    }

    static final class CachedThreadCounter {
        private final long ttlNanos;
        private final LongSupplier ticker;
        private final IntSupplier sampler;
        private volatile long lastSampleNanos = Long.MIN_VALUE;
        private volatile int cachedValue;

        CachedThreadCounter(long ttlNanos, LongSupplier ticker, IntSupplier sampler) {
            this.ttlNanos = ttlNanos;
            this.ticker = ticker;
            this.sampler = sampler;
        }

        int get() {
            long now = ticker.getAsLong();
            long sampledAt = lastSampleNanos;
            if (sampledAt != Long.MIN_VALUE && now - sampledAt < ttlNanos) {
                return cachedValue;
            }
            synchronized (this) {
                now = ticker.getAsLong();
                if (lastSampleNanos == Long.MIN_VALUE || now - lastSampleNanos >= ttlNanos) {
                    cachedValue = sampler.getAsInt();
                    lastSampleNanos = now;
                }
                return cachedValue;
            }
        }
    }

    private void markScannerOpenedForMetrics() {
        if (!scannerCounted) {
            scannerCounted = true;
            ACTIVE_SCANNERS.incrementAndGet();
        }
    }

    private void markScannerClosedForMetrics() {
        if (scannerCounted) {
            scannerCounted = false;
            ACTIVE_SCANNERS.decrementAndGet();
        }
    }

    static Optional<Long> parseDataSizeBytes(String value) {
        if (value == null || value.trim().isEmpty()) {
            return Optional.empty();
        }
        try {
            // Keep the BE guard's accepted grammar identical to the Paimon option parser that will
            // consume this value; accepting a superset lets invalid serialized options reach scans.
            return Optional.of(MemorySize.parse(value).getBytes());
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    private void initTable() {
        Preconditions.checkState(params.containsKey(SERIALIZED_TABLE));
        table = PaimonUtils.deserialize(params.get(SERIALIZED_TABLE));
        params.remove(SERIALIZED_TABLE);
        String encodedSystemSource = params.get(SERIALIZED_SYSTEM_SOURCE);
        FileStoreTable systemSource = encodedSystemSource == null
                ? null : PaimonUtils.deserialize(encodedSystemSource);
        params.remove(SERIALIZED_SYSTEM_SOURCE);
        table = applyBackendManifestParallelism(table,
                params.get(PAIMON_OPTION_PREFIX + DORIS_MANIFEST_PARALLELISM_CAP),
                Runtime.getRuntime().availableProcessors(), systemSource,
                params.get(PAIMON_OPTION_PREFIX + DORIS_SYSTEM_TABLE_TYPE));
        validateSerializedReaderOptions(table);
        paimonAllFieldNames = PaimonUtils.getFieldNames(this.table.rowType());
        if (LOG.isDebugEnabled()) {
            LOG.debug("paimonAllFieldNames:{}", paimonAllFieldNames);
        }
    }

    static Table applyBackendManifestParallelism(
            Table table, String feParallelismCap, int localCapacity) {
        return applyBackendManifestParallelism(
                table, feParallelismCap, localCapacity, null, null);
    }

    static Table applyBackendManifestParallelism(
            Table table, String feParallelismCap, int localCapacity,
            FileStoreTable systemSource, String systemTableType) {
        // Old FEs do not send a cap, so the BE must still preserve the hardware-independent
        // ceiling that prevents one scan from growing Paimon's JVM-global executor beyond 256.
        int requestedBound = Math.min(localCapacity, MAX_MANIFEST_PARALLELISM);
        if (feParallelismCap != null) {
            requestedBound = Math.min(parsePositiveManifestParallelism(feParallelismCap), requestedBound);
        }
        final int safeBound = requestedBound;
        boolean materializeAbsent = localCapacity > safeBound;
        if (systemSource != null && systemTableType != null) {
            FileStoreTable cappedSource =
                    applyManifestParallelismBound(systemSource, safeBound, materializeAbsent);
            FileStoreTable planningSource = unwrapSystemPlanningSource(cappedSource);
            // Read-only wrappers hide the data table's option map. Rebuild from the transported
            // exact source so a smaller BE can lower that hidden planner without rewinding schema.
            Table rebuilt = SystemTableLoader.load(systemTableType, planningSource);
            if (rebuilt == null) {
                throw new IllegalArgumentException(
                        "Unsupported Paimon system table '" + systemTableType + "'");
            }
            return rebuilt;
        }
        return applyManifestParallelismBound(table, safeBound, materializeAbsent);
    }

    private static Table applyManifestParallelismBound(
            Table table, int safeBound, boolean materializeAbsent) {
        if (table instanceof FallbackReadFileStoreTable) {
            FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) table;
            FileStoreTable main = applyManifestParallelismBound(
                    pair.wrapped(), safeBound, materializeAbsent);
            FileStoreTable other = applyManifestParallelismBound(
                    pair.other(), safeBound, materializeAbsent);
            if (main == pair.wrapped() && other == pair.other()) {
                return table;
            }
            // Each branch owns an independent planner setting; a smaller sibling is not an
            // execution ceiling and must never throttle the other branch.
            if (pair instanceof ChainGroupReadTable) {
                // A chain table nests this group over its snapshot and delta branches. The group plans
                // and reads the chain itself and is the only pair Paimon lets one nest inside another.
                return new ChainGroupReadTable(main, other);
            }
            return new FallbackReadFileStoreTable(main, other, isWrappedFirst(pair));
        }

        if (table instanceof DelegatedFileStoreTable) {
            FileStoreTable wrapped = ((DelegatedFileStoreTable) table).wrapped();
            FileStoreTable normalized = applyManifestParallelismBound(
                    wrapped, safeBound, materializeAbsent);
            if (normalized == wrapped) {
                return table;
            }
            // An outer delegate would hide the fallback tree and force a single copied cap onto
            // branches with independent values.
            return normalized;
        }

        Optional<FileStoreTable> hiddenSource = hiddenSystemSource(table);
        if (hiddenSource.isPresent()) {
            FileStoreTable normalized = applyManifestParallelismBound(
                    hiddenSource.get(), safeBound, materializeAbsent);
            FileStoreTable planningSource = unwrapSystemPlanningSource(normalized);
            return planningSource == hiddenSource.get()
                    ? table : rebuildHiddenSystemTable(table, planningSource);
        }

        if (!(table instanceof FileStoreTable)) {
            return table;
        }

        String configured = table.options().get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key());
        if (configured == null && !materializeAbsent) {
            return table;
        }
        if (configured != null && parsePositiveManifestParallelism(configured) <= safeBound) {
            return table;
        }
        // An absent option inherits Paimon's processor-count default, so materialize the stable
        // bound instead of assuming that an empty option map is already safe on large hosts.
        Map<String, String> cap = Collections.singletonMap(
                CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), String.valueOf(safeBound));
        return ((FileStoreTable) table).copyWithoutTimeTravel(cap);
    }

    private static Table rebuildHiddenSystemTable(Table wrapper, FileStoreTable normalizedSource) {
        try {
            // Old FE payloads have no type/source side channel. Every Paimon 1.3 system wrapper
            // owns a FileStoreTable constructor, which preserves the exact wrapper without a
            // broadcast copy that would flatten fallback branch preferences.
            Constructor<?> constructor = wrapper.getClass().getDeclaredConstructor(FileStoreTable.class);
            constructor.setAccessible(true);
            return (Table) constructor.newInstance(normalizedSource);
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new IllegalArgumentException(
                    "Unable to rebuild serialized Paimon system table "
                            + wrapper.getClass().getName(), e);
        }
    }

    private static FileStoreTable applyManifestParallelismBound(
            FileStoreTable table, int safeBound, boolean materializeAbsent) {
        return (FileStoreTable) applyManifestParallelismBound(
                (Table) table, safeBound, materializeAbsent);
    }

    static boolean isWrappedFirst(FallbackReadFileStoreTable table) {
        Map<String, String> options = table.options();
        // Mirror Paimon 1.4.2 FileStoreTableFactory. There is no public accessor for the wrapper's
        // private ordering flag, so reconstruction must recover the factory decision from options.
        if (ChainTableUtils.isChainTable(options)) {
            return true;
        }
        if (!StringUtils.isNullOrWhitespaceOnly(
                options.get(CoreOptions.SCAN_FALLBACK_BRANCH.key()))) {
            return true;
        }
        return StringUtils.isNullOrWhitespaceOnly(
                options.get(CoreOptions.SCAN_PRIMARY_BRANCH.key()));
    }

    private static FileStoreTable unwrapSystemPlanningSource(FileStoreTable table) {
        FileStoreTable current = table;
        // System wrappers dispatch fallback reads only when the fallback pair is their direct
        // source; outer delegates must not hide the fallback pair from the system wrapper.
        while (current instanceof DelegatedFileStoreTable
                && !(current instanceof FallbackReadFileStoreTable)) {
            current = ((DelegatedFileStoreTable) current).wrapped();
        }
        return current;
    }

    private static int parsePositiveManifestParallelism(String value) {
        try {
            int parsed = Integer.parseInt(value);
            if (parsed < 1) {
                throw new IllegalArgumentException("Paimon manifest parallelism cap must be positive.");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Paimon manifest parallelism cap must be an integer.", e);
        }
    }

    private static void validateSerializedReaderOptions(Table table) {
        validateSerializedReadBatchSize(table.options().get(CoreOptions.READ_BATCH_SIZE.key()));
        validateSerializedAsyncThreshold(table.options().get(CoreOptions.FILE_READER_ASYNC_THRESHOLD.key()));
        validateSerializedSplitTargetSize(table.options().get(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key()));
        if (table instanceof FallbackReadFileStoreTable) {
            validateSerializedReaderOptions(((FallbackReadFileStoreTable) table).other());
        }
        if (table instanceof DelegatedFileStoreTable) {
            validateSerializedReaderOptions(((DelegatedFileStoreTable) table).wrapped());
            return;
        }
        hiddenSystemSource(table).ifPresent(PaimonJniScanner::validateSerializedReaderOptions);
    }

    private static Optional<FileStoreTable> hiddenSystemSource(Table table) {
        for (Class<?> type = table.getClass(); type != null; type = type.getSuperclass()) {
            for (Field field : type.getDeclaredFields()) {
                if (!FileStoreTable.class.isAssignableFrom(field.getType())) {
                    continue;
                }
                try {
                    // Old FE system-table payloads carry no source side channel, while Paimon
                    // intentionally hides the planner table behind a private wrapper field.
                    field.setAccessible(true);
                    return Optional.ofNullable((FileStoreTable) field.get(table));
                } catch (IllegalAccessException | RuntimeException e) {
                    throw new IllegalArgumentException(
                            "Unable to validate the serialized Paimon system table source", e);
                }
            }
        }
        return Optional.empty();
    }

    private static void validateSerializedSplitTargetSize(String value) {
        if (value == null) {
            return;
        }
        Optional<Long> bytes = parseDataSizeBytes(value);
        // Old FE payloads bypass the allowlist validator; zero disables bin packing and can turn
        // one deferred system-table plan into one split per data file.
        if (!bytes.isPresent() || bytes.get() < 1L) {
            throw new IllegalArgumentException("Paimon option '"
                    + CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key()
                    + "' must be positive, but was " + value);
        }
    }

    private static void validateSerializedAsyncThreshold(String value) {
        if (value == null) {
            return;
        }
        Optional<Long> bytes = parseDataSizeBytes(value);
        // A serialized table can come from an older FE, so enforce the reader-allocation contract
        // again before an unsafe threshold reaches Paimon's asynchronous read path.
        if (!bytes.isPresent() || bytes.get() < 1024L * 1024L
                || bytes.get() > 1024L * 1024L * 1024L) {
            throw new IllegalArgumentException("Paimon option '"
                    + CoreOptions.FILE_READER_ASYNC_THRESHOLD.key()
                    + "' must be between 1 MB and 1 GB, but was " + value);
        }
    }

    private static void validateSerializedReadBatchSize(String value) {
        if (value == null) {
            return;
        }
        try {
            int batchSize = Integer.parseInt(value);
            if (batchSize < 1 || batchSize > 65536) {
                throw new IllegalArgumentException("Paimon option '" + CoreOptions.READ_BATCH_SIZE.key()
                        + "' must be between 1 and 65536, but was " + value);
            }
        } catch (NumberFormatException e) {
            // Serialized tables can come from an older FE that did not validate reader options;
            // fail fast instead of allowing an invalid batch size to reach Paimon's read loop.
            throw new IllegalArgumentException("Paimon option '" + CoreOptions.READ_BATCH_SIZE.key()
                    + "' must be an integer between 1 and 65536, but was " + value, e);
        }
    }

    private boolean initTableFromCache() {
        PaimonTableCache.TableCacheEntry cachedEntry = PaimonTableCache.acquire(tableCacheKey);
        if (cachedEntry == null) {
            return false;
        }
        tableCacheEntry = cachedEntry;
        table = cachedEntry.table();
        paimonAllFieldNames = cachedEntry.fieldNames();
        params.remove(SERIALIZED_TABLE);
        params.remove(SERIALIZED_SYSTEM_SOURCE);
        return true;
    }

    private void initTableAndReader() throws IOException {
        if (initTableFromCache()) {
            initTimestampPrecisionRepair();
            initReader();
            return;
        }
        initTable();
        initTimestampPrecisionRepair();
        initReader();
        PaimonTableCache.TableCacheEntry candidate =
                new PaimonTableCache.TableCacheEntry(table, paimonAllFieldNames);
        if (PaimonTableCache.publish(tableCacheKey, candidate)) {
            tableCacheEntry = candidate;
        }
    }

    private void releaseCachedTable() {
        if (tableCacheEntry != null) {
            PaimonTableCache.release(tableCacheKey, tableCacheEntry);
            tableCacheEntry = null;
        }
    }

}
