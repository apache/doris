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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.spi.ConnectorBrokerAddress;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.write.ConnectorSinkPlan;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.foundation.format.ParquetTimestampUtils;
import org.apache.doris.thrift.TDataSink;
import org.apache.doris.thrift.TDataSinkType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.THiveBucket;
import org.apache.doris.thrift.THiveColumn;
import org.apache.doris.thrift.THiveColumnType;
import org.apache.doris.thrift.THiveLocationParams;
import org.apache.doris.thrift.THivePartition;
import org.apache.doris.thrift.THiveTableSink;
import org.apache.doris.thrift.TNetworkAddress;

import com.google.common.base.Strings;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

/**
 * Write plan provider for hive non-ACID INSERT / INSERT OVERWRITE.
 *
 * <p>Builds the opaque {@link THiveTableSink} for a bound write and binds the write to the current
 * {@link HiveConnectorTransaction}: it loads the table under the catalog auth context, opens the write via
 * {@link HiveConnectorTransaction#beginWrite} (which applies the begin-guards, incl. the transactional-table
 * reject), then assembles the sink Thrift from the same loaded table. The Thrift structure is unchanged from
 * the legacy fe-core {@code planner.HiveTableSink.bindDataSink} (zero BE change), so the BE writer is
 * unaffected by the migration. The existing-partition list is semantically equivalent, but a fully static
 * string write may carry only its target partition instead of the full listing.</p>
 *
 * <p><b>Scope.</b> INSERT / OVERWRITE only ({@code THiveTableSink}); an overwriting INSERT is promoted to the
 * OVERWRITE operation in {@link #buildWriteContext}. The write distribution capability
 * {@link #requiresPartitionHashWrite()} (hash-by-partition, no local sort) matches the legacy
 * {@code PhysicalHiveTableSink}.</p>
 *
 * <p><b>Live since the hms flip.</b> An {@code hms} catalog is served by this connector plugin, so a
 * type=hms INSERT routes
 * here via {@code PhysicalPlanTranslator} &rarr; {@code getWritePlanProvider} &rarr; {@link #planWrite};
 * {@link #planWrite} requires the executor-bound connector transaction and fails loud if absent.</p>
 */
public class HiveWritePlanProvider implements ConnectorWritePlanProvider {

    private static final Logger LOG = LogManager.getLogger(HiveWritePlanProvider.class);
    private static final String WRITE_METADATA_SCOPE_PREFIX = "hive-write-metadata:";

    private final HmsClient hmsClient;
    private final HiveCatalogProperties properties;
    private final ConnectorContext context;

    public HiveWritePlanProvider(HmsClient hmsClient, HiveCatalogProperties properties,
            ConnectorContext context) {
        this.hmsClient = hmsClient;
        this.properties = properties;
        this.context = context;
    }

    @Override
    public ConnectorSinkPlan planWrite(ConnectorSession session, ConnectorWriteHandle handle) {
        HiveTableHandle tableHandle = (HiveTableHandle) handle.getTableHandle();
        HiveConnectorTransaction transaction = currentTransaction(session);

        // One fresh table generation drives validation, transaction state, location resolution, and sink
        // assembly. Reloading in beginWrite would reopen a TOCTOU window after the schema fence.
        HiveWriteMetadataSnapshot writeMetadata = loadWriteMetadata(session, tableHandle);
        HmsTableInfo table = writeMetadata.getTable();
        validateBoundWriteMetadata(writeMetadata, handle);
        HiveWriteContext writeContext = buildWriteContext(session, tableHandle, table, handle);
        transaction.beginWrite(session, tableHandle.getDbName(), tableHandle.getTableName(), writeContext,
                table, writeMetadata.getIdentity(), writeMetadata.getNotificationEventId());

        THiveTableSink sink = buildSink(session, tableHandle, table, handle, writeContext);
        TDataSink dataSink = new TDataSink(TDataSinkType.HIVE_TABLE_SINK);
        dataSink.setHiveTableSink(sink);
        return new ConnectorSinkPlan(dataSink);
    }

    @Override
    public Optional<List<ConnectorColumn>> getWriteColumns(ConnectorSession session,
            ConnectorTableHandle handle, Optional<String> branchName) {
        HiveWriteMetadataSnapshot snapshot = loadWriteMetadata(session, (HiveTableHandle) handle);
        List<ConnectorColumn> columns = new ArrayList<>(
                snapshot.getDataColumns().size() + snapshot.getPartitionColumns().size());
        columns.addAll(snapshot.getDataColumns());
        columns.addAll(snapshot.getPartitionColumns());
        return Optional.of(Collections.unmodifiableList(columns));
    }

    @Override
    public String getWriteMetadataIdentity(ConnectorSession session, ConnectorTableHandle handle) {
        return loadWriteMetadata(session, (HiveTableHandle) handle).getIdentity();
    }

    private static void validateBoundWriteMetadata(
            HiveWriteMetadataSnapshot writeMetadata, ConnectorWriteHandle handle) {
        String boundIdentity = handle.getBoundWriteMetadataIdentity();
        if (boundIdentity != null && !boundIdentity.equals(writeMetadata.getIdentity())) {
            // Bound expressions and live THiveTableSink ordinals must describe one HMS schema generation;
            // accepting a reorder here silently writes each value under another column name.
            throw new DorisConnectorException(
                    "Hive write metadata changed after the write was bound; retry the statement");
        }

        List<ConnectorColumn> boundColumns = handle.getBoundTargetColumns();
        List<ConnectorColumn> dataColumns = writeMetadata.getDataColumns();
        List<ConnectorColumn> partitionColumns = writeMetadata.getPartitionColumns();
        int liveColumnCount = dataColumns.size() + partitionColumns.size();
        if (boundColumns.isEmpty()) {
            return;
        }
        if (boundColumns.size() != liveColumnCount) {
            throw schemaChangedException();
        }
        for (int i = 0; i < boundColumns.size(); i++) {
            ConnectorColumn live = i < dataColumns.size()
                    ? dataColumns.get(i)
                    : partitionColumns.get(i - dataColumns.size());
            if (!boundColumns.get(i).getName().equalsIgnoreCase(live.getName())) {
                throw schemaChangedException();
            }
        }
    }

    private static DorisConnectorException schemaChangedException() {
        return new DorisConnectorException(
                "Hive table schema changed after the write was bound; retry the statement");
    }

    static String writeMetadataIdentity(HmsTableInfo table) {
        return HiveWriteMetadataSnapshot.of(table, Collections.emptyMap()).getIdentity();
    }

    @Override
    public void appendExplainInfo(StringBuilder output, String prefix,
            ConnectorSession session, ConnectorWriteHandle handle) {
        // Surface the connector-specific write detail the generic plugin-driven sink line cannot (mirrors the
        // legacy HiveTableSink.getExplainString "HIVE TABLE SINK" block).
        HiveTableHandle tableHandle = (HiveTableHandle) handle.getTableHandle();
        output.append(prefix).append("  HIVE TABLE: ")
                .append(tableHandle.getDbName()).append(".").append(tableHandle.getTableName()).append("\n");
    }

    @Override
    public Set<WriteOperation> supportedOperations() {
        return EnumSet.of(WriteOperation.INSERT, WriteOperation.OVERWRITE);
    }

    @Override
    public boolean requiresParallelWrite() {
        return true;
    }

    @Override
    public boolean requiresFullSchemaWriteOrder() {
        return true;
    }

    @Override
    public boolean requiresPartitionHashWrite() {
        return true;
    }

    /**
     * Hive needs the {@code PARTITION(col='val')} literal materialized into the row, so the engine must NOT
     * NULL-fill a static-partition column. Unlike iceberg, hive's data files do not retain partition columns
     * ({@link #buildColumns} marks them {@code PARTITION_KEY} and the BE drops them from the written file) —
     * but the BE derives the partition DIRECTORY from that row value, and a NULL there becomes the literal
     * {@code __HIVE_DEFAULT_PARTITION__}. There is no static-partition field on {@code THiveTableSink} to
     * carry the value out of band, so the row is the only channel. Returning {@code false} here would make
     * {@code INSERT [OVERWRITE] ... PARTITION(dt='x')} silently write to {@code dt=__HIVE_DEFAULT_PARTITION__}.
     */
    @Override
    public boolean requiresMaterializeStaticPartitionValues() {
        return true;
    }

    /**
     * Builds the op-context threaded into {@link HiveConnectorTransaction#beginWrite}. Port of the legacy
     * {@code HiveTableSink.bindDataSink} location block: resolves the BE file type from the raw table
     * location and the write path (an in-place normalized path for an object store, or a staging temp path
     * for HDFS/local/broker). An overwriting INSERT is promoted to the OVERWRITE operation. Package-private so
     * the promotion is directly assertable.
     */
    HiveWriteContext buildWriteContext(ConnectorSession session, HiveTableHandle tableHandle,
            HmsTableInfo table, ConnectorWriteHandle handle) {
        String rawLocation = table.getLocation();
        TFileType fileType = TFileType.valueOf(storage().getBackendFileType(rawLocation, Collections.emptyMap()));
        String writePath = fileType == TFileType.FILE_S3
                ? storage().normalizeStorageUri(rawLocation, Collections.emptyMap())
                : createTempPath(session, rawLocation);
        WriteOperation op = handle.getWriteOperation();
        if (op == WriteOperation.INSERT && handle.isOverwrite()) {
            op = WriteOperation.OVERWRITE;
        }
        return new HiveWriteContext(op, handle.isOverwrite(), handle.getStaticPartitionSpec(),
                session.getQueryId(), fileType, writePath);
    }

    // Re-impl of legacy HiveTableSink.createTempPath + LocationPath.getTempWritePath (pure hadoop Path + UUID):
    // <rawLoc>/<stagingBaseDir>/<user>/<uuid>. A relative stagingBaseDir resolves under rawLoc; an absolute one
    // keeps rawLoc's scheme/authority.
    private String createTempPath(ConnectorSession session, String rawLocation) {
        String user = session.getUser();
        String stagingBaseDir = properties.getStagingDir();
        Path prefix = new Path(stagingBaseDir, user);
        Path temp = new Path(new Path(rawLocation, prefix), UUID.randomUUID().toString().replace("-", ""));
        return temp.toString();
    }

    private THiveTableSink buildSink(ConnectorSession session, HiveTableHandle tableHandle,
            HmsTableInfo table, ConnectorWriteHandle handle, HiveWriteContext writeContext) {
        THiveTableSink tSink = new THiveTableSink();
        tSink.setDbName(tableHandle.getDbName());
        tSink.setTableName(tableHandle.getTableName());

        // Columns: data columns tagged REGULAR first, then partition keys tagged PARTITION_KEY (HMS order).
        tSink.setColumns(buildColumns(table));

        // Existing partitions (partitioned table only; empty otherwise).
        tSink.setPartitions(buildExistingPartitions(table, handle));

        // Bucket info.
        THiveBucket bucketInfo = new THiveBucket();
        bucketInfo.setBucketedBy(table.getBucketCols());
        bucketInfo.setBucketCount(table.getNumBuckets());
        tSink.setBucketInfo(bucketInfo);

        // File format (ports the LZO reject + supported-set validation) + compression.
        TFileFormatType formatType = HiveSinkHelper.getTFileFormatType(table.getInputFormat());
        tSink.setFileFormat(formatType);
        setCompressType(tSink, formatType, table, session);

        // SerDe delimiters.
        tSink.setSerdeProperties(HiveSinkHelper.buildSerDeProperties(table));

        // Location: an object-store write goes in-place (write == target == normalized, original == raw); an
        // HDFS/local/broker write goes to a staging temp path (write == original == staging, target == raw).
        THiveLocationParams locationParams = new THiveLocationParams();
        String rawLocation = table.getLocation();
        if (writeContext.getFileType() == TFileType.FILE_S3) {
            locationParams.setWritePath(writeContext.getWritePath());
            locationParams.setOriginalWritePath(rawLocation);
            locationParams.setTargetPath(writeContext.getWritePath());
        } else {
            locationParams.setWritePath(writeContext.getWritePath());
            locationParams.setOriginalWritePath(writeContext.getWritePath());
            locationParams.setTargetPath(rawLocation);
        }
        locationParams.setFileType(writeContext.getFileType());
        tSink.setLocation(locationParams);

        // Broker addresses only for a broker backend (fails loud when empty, mirroring legacy).
        if (writeContext.getFileType() == TFileType.FILE_BROKER) {
            tSink.setBrokerAddresses(resolveBrokerAddresses());
        }

        // Hadoop config (BE-canonical static creds; hive has no vended overlay).
        tSink.setHadoopConfig(buildHadoopConfig());
        // Empty explicitly selects wall-clock INT96; absence identifies an old FE using the session zone.
        tSink.setHiveParquetTimeZone(ParquetTimestampUtils.parseHiveTimeZone(
                properties.getRaw().getOrDefault(ParquetTimestampUtils.HIVE_TIME_ZONE, "")));

        // New coordinators publish Azure's exact staged block IDs after BE writers finish.
        tSink.setSupportsDeferredAzureMultipart(true);
        tSink.setOverwrite(handle.isOverwrite());
        return tSink;
    }

    private static List<THiveColumn> buildColumns(HmsTableInfo table) {
        List<THiveColumn> columns = new ArrayList<>();
        for (ConnectorColumn col : table.getColumns()) {
            THiveColumn tHiveColumn = new THiveColumn();
            tHiveColumn.setName(col.getName());
            tHiveColumn.setColumnType(THiveColumnType.REGULAR);
            columns.add(tHiveColumn);
        }
        for (ConnectorColumn col : table.getPartitionKeys()) {
            THiveColumn tHiveColumn = new THiveColumn();
            tHiveColumn.setName(col.getName());
            tHiveColumn.setColumnType(THiveColumnType.PARTITION_KEY);
            columns.add(tHiveColumn);
        }
        return columns;
    }

    // Load only the target of a fully static string-partition write. Other writes retain the full listing.
    // Missing partitions are omitted by getExistingPartitions and classified as NEW by BE.
    private List<THivePartition> buildExistingPartitions(HmsTableInfo table, ConnectorWriteHandle handle) {
        List<THivePartition> partitions = new ArrayList<>();
        if (table.getPartitionKeys().isEmpty()) {
            return partitions;
        }
        Optional<String> staticPartitionName = fullyStaticPartitionName(table, handle);
        List<String> partitionNames = staticPartitionName.map(Collections::singletonList)
                .orElseGet(() -> hmsClient.listPartitionNames(table.getDbName(), table.getTableName(), -1));
        // A cached partition object can outlive an external drop; the static target needs a live HMS answer.
        List<HmsPartitionInfo> hmsPartitions = staticPartitionName.isPresent()
                ? hmsClient.getExistingPartitionsFresh(table.getDbName(), table.getTableName(), partitionNames)
                : hmsClient.getExistingPartitions(table.getDbName(), table.getTableName(), partitionNames);
        for (HmsPartitionInfo partition : hmsPartitions) {
            THivePartition hivePartition = new THivePartition();
            hivePartition.setValues(partition.getValues());
            hivePartition.setFileFormat(HiveSinkHelper.getTFileFormatType(partition.getInputFormat()));
            THiveLocationParams locationParams = new THiveLocationParams();
            String location = partition.getLocation();
            // The write and target path of an existing partition are the same (BE reads it in place).
            locationParams.setWritePath(location);
            locationParams.setTargetPath(location);
            locationParams.setFileType(TFileType.valueOf(
                    storage().getBackendFileType(location, Collections.emptyMap())));
            hivePartition.setLocation(locationParams);
            partitions.add(hivePartition);
        }
        return partitions;
    }

    private static Optional<String> fullyStaticPartitionName(HmsTableInfo table, ConnectorWriteHandle handle) {
        // Non-string target types can render differently in FE planning and the BE writer.
        // Only string targets whose source values are also string literals are eligible.
        for (ConnectorColumn column : table.getPartitionKeys()) {
            String type = column.getType().getTypeName();
            if (!"STRING".equalsIgnoreCase(type) && !"VARCHAR".equalsIgnoreCase(type)
                    && !"CHAR".equalsIgnoreCase(type)) {
                return Optional.empty();
            }
        }
        // Decide completeness from the literal spec BEFORE asking the handle to cast it: a partially specified
        // write can carry a literal whose FE cast fails even though another partition key is dynamic and the
        // full listing would be used. A missing or SQL NULL key is not a fully static write.
        Map<String, String> literalSpec = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        literalSpec.putAll(handle.getStaticPartitionSpec());
        Set<String> nullKeys = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        nullKeys.addAll(handle.getStaticPartitionNullKeys());
        for (ConnectorColumn column : table.getPartitionKeys()) {
            String literal = literalSpec.get(column.getName());
            if (literal == null || nullKeys.contains(column.getName())) {
                return Optional.empty();
            }
        }
        // A non-string source literal can render differently in FE and BE even when the cast succeeds.
        if (!handle.hasOnlyStringStaticPartitionLiterals()) {
            return Optional.empty();
        }
        // The cast is only for the lookup optimization. If the FE cannot evaluate it, keep the full
        // listing and leave the row value to BE, as the existing row path does.
        Map<String, String> castValues;
        try {
            castValues = handle.getCastStaticPartitionSpec();
        } catch (RuntimeException e) {
            // These indicate a binding or connector implementation bug, not an uncastable literal.
            if (e instanceof NullPointerException
                    || e instanceof IllegalStateException
                    || e instanceof ClassCastException) {
                throw e;
            }
            LOG.debug("Falling back to full partition listing for {}.{}: static partition cast failed ({})",
                    table.getDbName(), table.getTableName(), e.getClass().getSimpleName());
            return Optional.empty();
        }
        Map<String, String> castSpec = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        castSpec.putAll(castValues);
        List<String> names = new ArrayList<>(table.getPartitionKeys().size());
        List<String> values = new ArrayList<>(table.getPartitionKeys().size());
        for (ConnectorColumn column : table.getPartitionKeys()) {
            String value = castSpec.get(column.getName());
            if (value == null) {
                // The cast spec may omit a key that names no column; fall back to the full listing.
                return Optional.empty();
            }
            names.add(column.getName());
            values.add(value);
        }
        return Optional.of(HiveWriteUtils.makePartName(names, values));
    }

    // Port of legacy HiveTableSink.setCompressType: the compression codec is read from the table parameters by
    // format (orc.compress / parquet.compression / text.compression, the text one falling back to the session
    // default), then mapped to the BE compress type.
    private void setCompressType(THiveTableSink tSink, TFileFormatType formatType,
            HmsTableInfo table, ConnectorSession session) {
        Map<String, String> params = table.getParameters();
        String compressType;
        switch (formatType) {
            case FORMAT_ORC:
                compressType = params.get("orc.compress");
                break;
            case FORMAT_PARQUET:
                compressType = params.get("parquet.compression");
                break;
            case FORMAT_CSV_PLAIN:
            case FORMAT_TEXT:
                compressType = params.get("text.compression");
                if (Strings.isNullOrEmpty(compressType)) {
                    compressType = HiveConnectorMetadata.resolveTextCompressionDefault(session);
                }
                break;
            default:
                compressType = "plain";
                break;
        }
        tSink.setCompressionType(HiveSinkHelper.getTFileCompressType(compressType));
    }

    // Mirror iceberg buildHadoopConfig: BE-canonical static catalog creds (AWS_* for object stores, dfs/hadoop
    // for HDFS). Hive has no vended overlay.
    private Map<String, String> buildHadoopConfig() {
        Map<String, String> merged = new HashMap<>();
        if (context != null) {
            // Backend properties from the catalog's parsed storage map, the SAME source the hive READ path uses
            // (HiveScanPlanProvider.getBackendStorageProperties) and legacy HiveTableSink emitted. It carries the
            // resolved hadoop./dfs./fs./juicefs.* passthrough, so it is the sole source of fs.<scheme>.impl for
            // schemes whose fe-filesystem plugin has no typed bind() (jfs, oss-hdfs) — without it a jfs write ships
            // the BE writer a config with no fs.jfs.impl and libhdfs fails "No FileSystem for scheme jfs". Emitted
            // first so the typed getStorageProperties() overlay still wins wherever it produces a value (object
            // stores / HDFS), keeping their behavior byte-identical.
            merged.putAll(storage().getBackendStorageProperties());
            for (StorageProperties sp : storage().getStorageProperties()) {
                sp.toBackendProperties().ifPresent(b -> merged.putAll(b.toMap()));
            }
        }
        return merged;
    }

    // Resolve the broker backend addresses through the neutral SPI; fail loud when none is resolved (the same
    // message legacy BaseExternalTableDataSink.getBrokerAddresses threw), so a broker write never ships BE an
    // empty broker list.
    private List<TNetworkAddress> resolveBrokerAddresses() {
        List<ConnectorBrokerAddress> addresses = storage().getBrokerAddresses();
        if (addresses.isEmpty()) {
            throw new DorisConnectorException("No alive broker.");
        }
        List<TNetworkAddress> result = new ArrayList<>(addresses.size());
        for (ConnectorBrokerAddress address : addresses) {
            result.add(new TNetworkAddress(address.getHost(), address.getPort()));
        }
        return result;
    }

    private HiveWriteMetadataSnapshot loadWriteMetadata(
            ConnectorSession session, HiveTableHandle tableHandle) {
        String scopeKey = WRITE_METADATA_SCOPE_PREFIX + session.getCatalogId() + ":"
                + tableHandle.getDbName() + "." + tableHandle.getTableName();
        return session.getStatementScope().computeIfAbsent(scopeKey,
                () -> loadWriteMetadataFresh(tableHandle));
    }

    private HiveWriteMetadataSnapshot loadWriteMetadataFresh(HiveTableHandle tableHandle) {
        try {
            return context.executeAuthenticated(() -> HiveWriteMetadataSnapshot.loadFresh(
                    hmsClient, tableHandle.getDbName(), tableHandle.getTableName()));
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to load hive table "
                    + tableHandle.getDbName() + "." + tableHandle.getTableName() + ": " + e.getMessage(), e);
        }
    }

    private HiveConnectorTransaction currentTransaction(ConnectorSession session) {
        Optional<ConnectorTransaction> transaction = session.getCurrentTransaction();
        if (!transaction.isPresent()) {
            throw new DorisConnectorException(
                    "Hive write requires an active connector transaction bound to the session; none is "
                            + "present. The executor must open it via beginTransaction and bind it to the "
                            + "session (wired at the hive cutover).");
        }
        return (HiveConnectorTransaction) transaction.get();
    }

    /** This catalog's engine-owned storage services (see {@link ConnectorContext#getStorageContext()}). */
    private ConnectorStorageContext storage() {
        return context.getStorageContext();
    }
}
