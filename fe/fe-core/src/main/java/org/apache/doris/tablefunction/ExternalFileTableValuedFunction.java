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

package org.apache.doris.tablefunction;

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.HdfsResource;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.VariantType;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.FileFormatConstants;
import org.apache.doris.common.util.FileFormatUtils;
import org.apache.doris.common.util.NetUtils;
import org.apache.doris.common.util.S3Util;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.ConnectorBackendCapabilities;
import org.apache.doris.connector.ConnectorFactory;
import org.apache.doris.connector.PluginFileFormat;
import org.apache.doris.connector.spi.ConnectorFileSource;
import org.apache.doris.connector.spi.ConnectorFileSourceOps;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.datasource.plugin.PluginDrivenMetadata;
import org.apache.doris.datasource.property.fileformat.CsvFileFormatProperties;
import org.apache.doris.datasource.property.fileformat.FileFormatProperties;
import org.apache.doris.datasource.property.fileformat.PluginFileFormatProperties;
import org.apache.doris.datasource.property.fileformat.TextFileFormatProperties;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.datasource.tvf.source.TVFScanNode;
import org.apache.doris.filesystem.FileEntry;
import org.apache.doris.filesystem.Location;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.InternalService.PFetchTableSchemaRequest;
import org.apache.doris.proto.Types.PScalarType;
import org.apache.doris.proto.Types.PStructField;
import org.apache.doris.proto.Types.PTypeDesc;
import org.apache.doris.proto.Types.PTypeNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.resource.computegroup.ComputeGroupMgr;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TBrokerFileStatus;
import org.apache.doris.thrift.TFileAttributes;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRange;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.THdfsParams;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TVariantSerializeType;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.protobuf.ByteString;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

/**
 * ExternalFileTableValuedFunction is used for S3/HDFS/LOCAL/HTTP_STREAM/GROUP_COMMIT table-valued-function
 */
public abstract class ExternalFileTableValuedFunction extends TableValuedFunctionIf {
    public static final Logger LOG = LogManager.getLogger(ExternalFileTableValuedFunction.class);
    protected static final String URI_KEY = "uri";

    public static final String PROP_TABLE_ID = "table_id";

    // Columns got from file and path(if has)
    protected List<Column> columns = null;
    // User specified csv columns, it will override columns got from file
    private final List<Column> csvSchema = Lists.newArrayList();

    // Partition columns from path, e.g. /path/to/columnName=columnValue.
    private List<String> pathPartitionKeys;

    protected List<TBrokerFileStatus> fileStatuses = Lists.newArrayList();
    protected Map<String, String> backendConnectProperties = Maps.newHashMap();
    protected StorageAdapter storageAdapter;
    // Processed parameters derived from user input; includes normalization and default value filling.
    Map<String, String> processedParams;
    protected String filePath;

    protected Optional<String> resourceName = Optional.empty();

    public FileFormatProperties fileFormatProperties;
    private String hiveParquetTimeZone = "";
    private long tableId;
    /** The reader of this table function's format when a connector plugin claims it; null for the engine's own. */
    private PluginFileFormat pluginFormat;
    /** What that plugin resolved {@link #filePath} to; see {@link #readPluginFormat}. */
    private ConnectorTableHandle pluginTableHandle;

    public abstract TFileType getTFileType();

    public abstract String getFilePath();

    public abstract BrokerDesc getBrokerDesc();

    public TFileFormatType getTFileFormatType() {
        return fileFormatProperties.getFileFormatType();
    }

    public TFileCompressType getTFileCompressType() {
        return fileFormatProperties.getCompressionType();
    }

    public Map<String, String> getBackendConnectProperties() {
        return backendConnectProperties;
    }

    public List<String> getPathPartitionKeys() {
        return pathPartitionKeys;
    }

    protected void parseFile() throws AnalysisException {
        parseFile(null);
    }

    protected void parseFile(List<TBrokerFileStatus> files) throws AnalysisException {
        long startAt = System.currentTimeMillis();
        String path = getFilePath();
        BrokerDesc brokerDesc = getBrokerDesc();
        try {
            validateEndpoint(brokerDesc);
            if (files != null) {
                fileStatuses.addAll(files);
                return;
            }
            try (org.apache.doris.filesystem.FileSystem fs = FileSystemFactory.getFileSystem(brokerDesc)) {
                List<FileEntry> entries;
                // Always prefer glob semantics: for exact paths it ensures precise matching
                // (prevents S3 prefix-based listing from including unintended files like
                // "file.csv.bz2" when listing "file.csv"). Fall back to listFiles only
                // when the filesystem does not support glob.
                try {
                    entries = fs.globListWithLimit(Location.of(path), "", 0, 0).getFiles();
                } catch (UnsupportedOperationException ex) {
                    entries = fs.listFiles(Location.of(path));
                }
                for (FileEntry e : entries) {
                    TBrokerFileStatus status = new TBrokerFileStatus(
                            e.location().uri(), e.isDirectory(), e.length(), !e.isDirectory());
                    // BE keys cached blocks of external files by path and modification time, so a
                    // file overwritten in place must arrive with its new mtime, not as mtime 0.
                    status.setModificationTime(e.modificationTime());
                    fileStatuses.add(status);
                }
            } catch (IOException e) {
                throw new UserException("list files failed for path " + path + ": " + e.getMessage(), e);
            }
        } catch (UserException e) {
            throw new AnalysisException("parse file failed, err: " + e.getMessage(), e);
        } finally {
            SummaryProfile profile = SummaryProfile.getSummaryProfile(ConnectContext.get());
            if (profile != null) {
                profile.addExternalTvfInitTime(System.currentTimeMillis() - startAt);
            }
        }
    }


    /**
     * The endpoint white list and SSRF check of an object-storage location, which the FE reaches before any BE
     * does: listing its files, or a plugin reading the data set there.
     */
    private static void validateEndpoint(BrokerDesc brokerDesc) throws UserException {
        // "Object storage" here means an S3-compatible binding (S3/OSS/OBS/COS/GCS/MinIO/
        // Ozone) — the exact implementor set of the legacy object-storage marker interface;
        // Azure deliberately stays excluded, matching the legacy instanceof check.
        StorageAdapter storageAdapter = brokerDesc.getStorageAdapter();
        if (storageAdapter != null
                && storageAdapter.getSpiProperties() instanceof S3CompatibleFileSystemProperties) {
            S3Util.validateAndTestEndpoint(
                    ((S3CompatibleFileSystemProperties) storageAdapter.getSpiProperties()).getEndpoint());
        }
    }

    /** Whether a connector plugin reads this table function's format; see {@link #readPluginFormat}. */
    public boolean isPluginFormat() {
        return pluginFormat != null;
    }

    /**
     * Hands the location to the plugin that reads this table function's format, after the endpoint check a listing
     * gets, and takes the columns from what the plugin resolved. The plugin interprets the data set as a whole, so
     * nothing is listed, and it pins what the statement reads.
     */
    protected void readPluginFormat() throws AnalysisException {
        // s3() reports FILE_S3 whatever it binds, Azure included, and rewrites an Azure location to
        // s3://container/path, which a plugin would read with no S3 storage at all.
        if (!(storageAdapter.getSpiProperties() instanceof S3CompatibleFileSystemProperties)) {
            throw pluginFormatOutsideS3(pluginFormat.getFormat());
        }
        long startAt = System.currentTimeMillis();
        try {
            validateEndpoint(getBrokerDesc());
            ConnectorFileSource source = new ConnectorFileSource(pluginFormat.getFormat(), filePath,
                    Collections.singletonList(storageAdapter.getSpiProperties()), backendConnectProperties);
            ConnectorSession session = pluginFormat.buildSession();
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, pluginFormat.getConnector());
            pluginTableHandle = ((ConnectorFileSourceOps) metadata).getFileTableHandle(session, source);
            List<Column> pluginColumns = ConnectorColumnConverter.convertColumns(
                    metadata.getTableSchema(session, pluginTableHandle).getColumns());
            // Kept in the plugin's spelling; names that differ only in case are refused, as a file's are.
            Set<String> columnLowerNames = new HashSet<>();
            for (Column column : pluginColumns) {
                addColumnLowerName(columnLowerNames, column.getName());
            }
            columns = pluginColumns;
        } catch (UserException e) {
            throw new AnalysisException("parse file failed, err: " + e.getMessage(), e);
        } catch (DorisConnectorException e) {
            throw new AnalysisException(e.getMessage(), e);
        } finally {
            SummaryProfile profile = SummaryProfile.getSummaryProfile(ConnectContext.get());
            if (profile != null) {
                profile.addExternalTvfInitTime(System.currentTimeMillis() - startAt);
            }
        }
    }

    /** A plugin reads its data set from object storage by the S3 vocabulary, which only s3() hands over. */
    private static AnalysisException pluginFormatOutsideS3(String format) {
        return new AnalysisException("Format " + format + " is read only by the s3() table function,"
                + " or by file() over S3-compatible storage");
    }

    /**
     * Records a column's name in lower case and returns it, refusing a name another column already took: Doris
     * resolves column names regardless of case, so two columns whose names differ only in case cannot be told apart.
     */
    private static String addColumnLowerName(Set<String> columnLowerNames, String columnName) {
        String colLowerName = columnName.toLowerCase();
        if (!columnLowerNames.add(colLowerName)) {
            throw new NotSupportedException("Repeated lowercase column names: " + colLowerName);
        }
        return colLowerName;
    }

    // The keys in properties map need to be lowercase.
    protected Map<String, String> parseCommonProperties(Map<String, String> properties) throws AnalysisException {
        Map<String, String> mergedProperties = Maps.newHashMap();
        if (properties.containsKey("resource")) {
            String name = properties.get("resource");
            ConnectContext ctx = ConnectContext.get();
            StatementContext statement = ctx == null ? null : ctx.getStatementContext();
            // Use the planner's view-level authorization inside a persisted view privilege boundary.
            if (statement == null || !statement.isInViewPrivilegeBoundary()) {
                checkResourceUsage(ctx, name);
            }
            Resource resource = Env.getCurrentEnv().getResourceMgr().getResource(name);
            if (resource == null) {
                throw new AnalysisException("Can not find resource: " + name);
            }
            this.resourceName = Optional.of(name);
            mergedProperties = resource.getCopiedProperties();
        }
        mergedProperties.putAll(properties);
        // Copy the properties, because we will remove the key from properties.
        Map<String, String> copiedProps = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        copiedProps.putAll(mergedProperties);

        tableId = Long.valueOf(getOrDefaultAndRemove(copiedProps, PROP_TABLE_ID, "-1"));

        String formatString = getOrDefaultAndRemove(copiedProps, FileFormatConstants.PROP_FORMAT, "").toLowerCase();
        pluginFormat = ConnectorFactory.getFileFormat(formatString).orElse(null);
        if (pluginFormat != null) {
            // No other table function hands a data set over, and file() reaches here through s3() for object
            // storage. readPluginFormat checks the binding, which may be Azure.
            if (getTFileType() != TFileType.FILE_S3) {
                throw pluginFormatOutsideS3(formatString);
            }
            fileFormatProperties = new PluginFileFormatProperties(formatString);
        } else {
            fileFormatProperties = FileFormatProperties.createFileFormatProperties(formatString);
        }

        // Logical file types retain binary bytes and instant semantics regardless of legacy flags.
        copiedProps.remove(FileFormatConstants.PROP_ENABLE_MAPPING_VARBINARY);
        copiedProps.remove(FileFormatConstants.PROP_ENABLE_MAPPING_TIMESTAMP_TZ);
        fileFormatProperties.enableMappingVarbinary = true;
        fileFormatProperties.enableMappingTimestampTz = true;

        String hiveParquetTimeZone = getOrDefaultAndRemove(copiedProps,
                FileFormatConstants.PROP_HIVE_PARQUET_TIME_ZONE, "");
        try {
            this.hiveParquetTimeZone = FileFormatUtils.parseHiveParquetTimeZone(hiveParquetTimeZone);
        } catch (DdlException e) {
            throw new AnalysisException(e.getMessage(), e);
        }

        fileFormatProperties.analyzeFileFormatProperties(copiedProps, true);

        if (fileFormatProperties instanceof CsvFileFormatProperties
                || fileFormatProperties instanceof TextFileFormatProperties) {
            FileFormatUtils.parseCsvSchema(csvSchema, getOrDefaultAndRemove(copiedProps,
                    CsvFileFormatProperties.PROP_CSV_SCHEMA, ""));
            if (LOG.isDebugEnabled()) {
                LOG.debug("get csv schema: {}", csvSchema);
            }
        }

        pathPartitionKeys = Optional.ofNullable(
                        getOrDefaultAndRemove(copiedProps, FileFormatConstants.PROP_PATH_PARTITION_KEYS, null))
                .map(str -> Arrays.stream(str.split(","))
                        .map(String::trim)
                        .collect(Collectors.toList()))
                .orElse(Lists.newArrayList());
        if (pluginFormat != null && !pathPartitionKeys.isEmpty()) {
            throw new AnalysisException("'" + FileFormatConstants.PROP_PATH_PARTITION_KEYS
                    + "' is not supported for format " + formatString);
        }
        if (getTFileType() == TFileType.FILE_HDFS) {
            copiedProps = StorageAdapter.remainingHdfsProperties(mergedProperties, copiedProps);
        }
        this.processedParams = new HashMap<>(copiedProps);
        return copiedProps;
    }

    protected String getOrDefaultAndRemove(Map<String, String> props, String key, String defaultValue) {
        String value = props.getOrDefault(key, defaultValue);
        props.remove(key);
        return value;
    }

    public List<TBrokerFileStatus> getFileStatuses() {
        return fileStatuses;
    }

    @Override
    public String getHiveParquetTimeZone() {
        return hiveParquetTimeZone;
    }

    public TFileAttributes getFileAttributes() {
        return fileFormatProperties.toTFileAttributes();
    }

    @Override
    public ScanNode getScanNode(PlanNodeId id, TupleDescriptor desc, SessionVariable sv) {
        if (pluginFormat != null) {
            // Planned by the plugin through the connector scan interfaces, as the query() table function is.
            return new PluginDrivenScanNode(id, desc, false, sv,
                    ScanContext.builder().clusterName(sv.resolveCloudClusterName())
                            .beExecVersion(ConnectContext.get().getStatementContext().getBeExecVersion())
                            .build(),
                    pluginFormat.getConnector(), pluginFormat.buildSession(), pluginTableHandle);
        }
        return new TVFScanNode(id, desc, false, sv,
                ScanContext.builder().clusterName(sv.resolveCloudClusterName()).build());
    }

    @Override
    public List<Column> getTableColumns() throws AnalysisException {
        if (!csvSchema.isEmpty()) {
            return csvSchema;
        }
        // if (FeConstants.runningUnitTest) {
        //     Object mockedUtObj = FeConstants.unitTestConstant;
        //     if (mockedUtObj instanceof List) {
        //         return ((List<Column>) mockedUtObj);
        //     }
        //     return new ArrayList<>();
        // }
        if (this.columns != null) {
            return columns;
        }
        // get one BE address
        Backend be = getBackend();
        if (be == null) {
            String computeGroupHints = "";
            if (Config.isCloudMode()) {
                // null: computeGroupNotFoundPromptMsg select cluster for hint msg
                computeGroupHints = ComputeGroupMgr.computeGroupNotFoundPromptMsg(null);
            }
            throw new AnalysisException("No Alive backends" + computeGroupHints);
        }

        // Schema inference precedes split assignment and can use a pinned backend.
        if (getTFileFormatType() == TFileFormatType.FORMAT_AVRO) {
            ConnectorBackendCapabilities.requireNativeAvro(Collections.singleton(be));
        }
        if (fileFormatProperties.getFileFormatType() == TFileFormatType.FORMAT_WAL) {
            List<Column> fileColumns = new ArrayList<>();
            Table table = Env.getCurrentInternalCatalog().getTableByTableId(tableId);
            List<Column> tableColumns = table.getBaseSchema(true);
            for (int i = 0; i < tableColumns.size(); i++) {
                Column column = new Column(tableColumns.get(i).getName(), tableColumns.get(i).getType(), true);
                column.setUniqueId(tableColumns.get(i).getUniqueId());
                column.setIsAllowNull(true);
                fileColumns.add(column);
            }
            return fileColumns;
        }

        TNetworkAddress address = new TNetworkAddress(be.getHost(), be.getBrpcPort());
        try {
            if (getTFileType() == TFileType.FILE_STREAM) {
                fileStatuses.add(new TBrokerFileStatus("", false, -1, true));
            }
            Iterator<TBrokerFileStatus> files = fileStatuses.iterator();
            PFetchTableSchemaRequest request = getFetchTableStructureRequest(files);
            InternalService.PFetchTableSchemaResult result = null;

            // `request == null` means we don't need to get schemas from BE,
            // and we fill a dummy col for this table.
            while (request != null) {
                Future<InternalService.PFetchTableSchemaResult> future = BackendServiceProxy.getInstance()
                        .fetchTableStructureAsync(address, request);

                result = future.get();
                TStatusCode code = TStatusCode.findByValue(result.getStatus().getStatusCode());
                if (code == TStatusCode.NOT_FOUND) {
                    request = getFetchTableStructureRequest(files);
                    if (request != null) {
                        continue;
                    }
                }
                String errMsg;
                if (code != TStatusCode.OK) {
                    if (!result.getStatus().getErrorMsgsList().isEmpty()) {
                        errMsg = result.getStatus().getErrorMsgsList().get(0);
                    } else {
                        errMsg = "fetchTableStructureAsync failed. backend address: "
                                + NetUtils
                                .getHostPortInAccessibleFormat(address.getHostname(), address.getPort());
                    }
                    throw new AnalysisException(errMsg);
                }
                break;
            }
            columns = Lists.newArrayList();
            fillColumns(result);
        } catch (RpcException e) {
            throw new AnalysisException("fetchTableStructureResult rpc exception", e);
        } catch (InterruptedException e) {
            throw new AnalysisException("fetchTableStructureResult interrupted exception", e);
        } catch (ExecutionException e) {
            throw new AnalysisException("fetchTableStructureResult exception", e);
        } catch (TException e) {
            throw new AnalysisException("getFetchTableStructureRequest exception", e);
        }
        return columns;
    }

    protected Backend getBackend() {
        // For the http stream task, we should obtain the be for processing the task
        ImmutableMap<Long, Backend> beIdToBe;
        try {
            beIdToBe = Env.getCurrentSystemInfo().getBackendsByCurrentCluster();
        } catch (AnalysisException e) {
            LOG.warn("get backend failed, ", e);
            return null;
        }

        if (getTFileType() == TFileType.FILE_STREAM) {
            long backendId = ConnectContext.get().getBackendId();
            Backend be = beIdToBe.get(backendId);
            if (be == null || !be.isAlive()) {
                LOG.warn("Backend {} is not alive", backendId);
                return null;
            } else {
                return be;
            }
        }
        Backend fallback = null;
        for (Backend be : beIdToBe.values()) {
            if (be.isAlive()) {
                if (getTFileFormatType() != TFileFormatType.FORMAT_AVRO
                        || be.getConnectorCapabilities().contains("native-avro-reader")) {
                    return be;
                }
                fallback = be;
            }
        }
        // Preserve the capability diagnostic when all live backends are too old.
        return fallback;
    }

    /**
     * Convert PTypeDesc into doris column type
     *
     * @param typeNodes list PTypeNodes in PTypeDesc
     * @param start the start index of typeNode to parse
     * @return column type and the number of parsed PTypeNodes
     */
    private Pair<Type, Integer> getColumnType(List<PTypeNode> typeNodes, int start) {
        PTypeNode typeNode = typeNodes.get(start);
        PScalarType columnType = typeNode.getScalarType();
        TPrimitiveType tPrimitiveType = TPrimitiveType.findByValue(columnType.getType());
        Type type;
        int parsedNodes;
        if (tPrimitiveType == TPrimitiveType.GEOMETRY || tPrimitiveType == TPrimitiveType.GEOGRAPHY) {
            throw new NotSupportedException("Spatial Parquet columns are only supported through an Iceberg catalog");
        } else if (tPrimitiveType == TPrimitiveType.ARRAY) {
            Pair<Type, Integer> itemType = getColumnType(typeNodes, start + 1);
            type = ArrayType.create(itemType.key(), true);
            parsedNodes = 1 + itemType.value();
        } else if (tPrimitiveType == TPrimitiveType.MAP) {
            Pair<Type, Integer> keyType = getColumnType(typeNodes, start + 1);
            Pair<Type, Integer> valueType = getColumnType(typeNodes, start + 1 + keyType.value());
            type = new MapType(keyType.key(), valueType.key());
            parsedNodes = 1 + keyType.value() + valueType.value();
        } else if (tPrimitiveType == TPrimitiveType.STRUCT) {
            parsedNodes = 1;
            ArrayList<StructField> fields = new ArrayList<>();
            Set<String> fieldLowerNames = new HashSet<>();

            for (int i = 0; i < typeNodes.get(start).getStructFieldsCount(); ++i) {
                Pair<Type, Integer> fieldType = getColumnType(typeNodes, start + parsedNodes);
                PStructField structField = typeNodes.get(start).getStructFields(i);
                String originalFieldName = structField.getName();
                String fieldName = originalFieldName.toLowerCase(Locale.ROOT);
                if (fieldLowerNames.contains(fieldName)) {
                    throw new NotSupportedException("Repeated lowercase field names: " + fieldName);
                } else {
                    fieldLowerNames.add(fieldName);
                    // File readers return the external schema spelling, which must survive CTAS metadata writes;
                    // only the runtime lookup key and duplicate detection are normalized.
                    fields.add(new StructField(fieldName, originalFieldName, fieldType.key(), structField.getComment(),
                            structField.getContainsNull(), !structField.getComment().isEmpty()));
                }
                parsedNodes += fieldType.value();
            }
            type = new StructType(fields);
        } else if (tPrimitiveType == TPrimitiveType.VARIANT) {
            // Preserve VARIANT-specific properties from PTypeNode, especially variant_max_subcolumns_count.
            int maxSubcolumns = typeNode.getVariantMaxSubcolumnsCount();
            boolean enableDocMode = typeNode.hasVariantEnableDocMode()
                    ? typeNode.getVariantEnableDocMode() : false;
            // Currently no predefined fields are carried in PTypeNode for VARIANT, so use empty list and default
            // values for other properties.
            type = new VariantType(new ArrayList<>(), maxSubcolumns,
                    /*enableTypedPathsToSparse*/ false,
                    /*variantMaxSparseColumnStatisticsSize*/ 10000,
                    /*variantSparseHashShardCount*/ 0,
                    /*variantEnableDocMode*/ enableDocMode,
                    /*variantDocMaterializationMinRows*/ 0,
                    /*variantDocShardCount*/ 0,
                    /*enableNestedGroup*/ false,
                    /*variantSerializeType*/ TVariantSerializeType.V1);
            parsedNodes = 1;
        } else {
            type = ScalarType.createType(PrimitiveType.fromThrift(tPrimitiveType),
                    columnType.getLen(), columnType.getPrecision(), columnType.getScale());
            parsedNodes = 1;
        }
        return Pair.of(type, parsedNodes);
    }

    private void fillColumns(InternalService.PFetchTableSchemaResult result) {
        // `result == null` means we don't need to get schemas from BE,
        // and we fill a dummy col for this table.
        if (result == null) {
            columns.add(new Column("__dummy_col", ScalarType.createStringType(), true));
            return;
        }
        // add fetched file columns
        Set<String> columnLowerNames = new HashSet<>();
        boolean preserveColumnCase = fileFormatProperties.getFileFormatType() == TFileFormatType.FORMAT_JSON;
        for (int idx = 0; idx < result.getColumnNums(); ++idx) {
            PTypeDesc type = result.getColumnTypes(idx);
            String originalColName = result.getColumnNames(idx);
            String colLowerName = addColumnLowerName(columnLowerNames, originalColName);
            String colName = preserveColumnCase ? originalColName : colLowerName;
            columns.add(new Column(colName, getColumnType(type.getTypesList(), 0).key(), true));
        }
        // add path columns
        // HACK(tsy): path columns are all treated as STRING type now, after BE supports reading all columns
        //  types by all format readers from file meta, maybe reading path columns types from BE then.
        for (String colName : pathPartitionKeys) {
            String colLowerName = colName.toLowerCase();
            if (columnLowerNames.contains(colLowerName)) {
                throw new NotSupportedException(
                        "Path partition column conflicts with an existing column: " + colName);
            }
            columnLowerNames.add(colLowerName);
            columns.add(new Column(colName, ScalarType.createVarcharType(ScalarType.MAX_VARCHAR_LENGTH), false));
        }
        if (columns.isEmpty() && fileFormatProperties.getFileFormatType() == TFileFormatType.FORMAT_AVRO) {
            // Zero-field records still have rows; a nullable missing column carries COUNT(*) batches.
            columns.add(new Column("__dummy_col", ScalarType.createStringType(), true));
        }
    }

    private PFetchTableSchemaRequest getFetchTableStructureRequest(Iterator<TBrokerFileStatus> files)
            throws TException {
        // set TFileScanRangeParams
        TFileScanRangeParams fileScanRangeParams = new TFileScanRangeParams();
        fileScanRangeParams.setFormatType(fileFormatProperties.getFileFormatType());
        Map<String, String> beProperties = new HashMap<>();
        beProperties.putAll(backendConnectProperties);
        fileScanRangeParams.setProperties(beProperties);
        fileScanRangeParams.setFileAttributes(getFileAttributes());
        ConnectContext ctx = ConnectContext.get();
        fileScanRangeParams.setLoadId(ctx.queryId());
        // table function fetch schema, whether to enable mapping varbinary
        fileScanRangeParams.setEnableMappingVarbinary(fileFormatProperties.enableMappingVarbinary);
        fileScanRangeParams.setEnableMappingTimestampTz(fileFormatProperties.enableMappingTimestampTz);
        fileScanRangeParams.setParquetTimestampSemanticsVersion(
                FileFormatUtils.PARQUET_TIMESTAMP_SEMANTICS_VERSION);
        String hiveParquetTimeZone = getHiveParquetTimeZone();
        if (!hiveParquetTimeZone.isEmpty()) {
            fileScanRangeParams.setHiveParquetTimeZone(hiveParquetTimeZone);
        }

        if (getTFileType() == TFileType.FILE_STREAM) {
            fileScanRangeParams.setFileType(getTFileType());
        }

        if (getTFileType() == TFileType.FILE_HDFS) {
            THdfsParams tHdfsParams = HdfsResource.generateHdfsParam(
                    storageAdapter.getBackendConfigProperties());
            String fsName = storageAdapter.getBackendConfigProperties().get(HdfsResource.HADOOP_FS_NAME);
            tHdfsParams.setFsName(fsName);
            fileScanRangeParams.setHdfsParams(tHdfsParams);
        }

        // get first file, used to parse table schema
        TBrokerFileStatus firstFile = null;
        while (files.hasNext()) {
            TBrokerFileStatus fileStatus = files.next();
            if (isFileContentEmpty(fileStatus)) {
                continue;
            }
            firstFile = fileStatus;
            break;
        }

        // `firstFile == null` means:
        // 1. No matching file path exists
        // 2. All matched files have a size of 0
        // For these two situations, we don't need to get schema from BE
        if (firstFile == null) {
            return null;
        }

        // set TFileRangeDesc
        TFileRangeDesc fileRangeDesc = new TFileRangeDesc();
        fileRangeDesc.setLoadId(ctx.queryId());
        fileRangeDesc.setFileType(getTFileType());
        fileRangeDesc.setCompressType(Util.getOrInferCompressType(
                fileFormatProperties.getCompressionType(), firstFile.getPath()));
        fileRangeDesc.setPath(firstFile.getPath());
        fileRangeDesc.setStartOffset(0);
        fileRangeDesc.setSize(firstFile.getSize());
        fileRangeDesc.setFileSize(firstFile.getSize());
        fileRangeDesc.setModificationTime(firstFile.getModificationTime());
        // set TFileScanRange
        TFileScanRange fileScanRange = new TFileScanRange();
        fileScanRange.addToRanges(fileRangeDesc);
        fileScanRange.setParams(fileScanRangeParams);
        return InternalService.PFetchTableSchemaRequest.newBuilder()
                .setFileScanRange(ByteString.copyFrom(new TSerializer().serialize(fileScanRange))).build();
    }

    private boolean isFileContentEmpty(TBrokerFileStatus fileStatus) {
        if (fileStatus.isIsDir() || fileStatus.size == 0) {
            return true;
        }
        if (Util.isCsvFormat(fileFormatProperties.getFileFormatType())
                || fileFormatProperties.getFileFormatType() == TFileFormatType.FORMAT_JSON) {
            int magicNumberBytes = 0;
            switch (fileFormatProperties.getCompressionType()) {
                case GZ:
                    magicNumberBytes = 20;
                    break;
                case LZO:
                case LZOP:
                    magicNumberBytes = 42;
                    break;
                case DEFLATE:
                    magicNumberBytes = 8;
                    break;
                case SNAPPYBLOCK:
                case LZ4BLOCK:
                case LZ4FRAME:
                    magicNumberBytes = 4;
                    break;
                case BZ2:
                    magicNumberBytes = 14;
                    break;
                case UNKNOWN:
                case PLAIN:
                default:
                    break;
            }
            // fileStatus.size may be -1 in http_stream
            if (fileStatus.size >= 0 && fileStatus.size <= magicNumberBytes) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void checkAuth(ConnectContext ctx) {
        resourceName.ifPresent(name -> checkResourceUsage(ctx, name));
    }

    private static void checkResourceUsage(ConnectContext ctx, String name) {
        if (ctx == null || !Env.getCurrentEnv().getAccessManager().checkResourcePriv(ctx, name, PrivPredicate.USAGE)) {
            String message = ErrorCode.ERR_RESOURCE_ACCESS_DENIED_ERROR.formatErrorMsg(
                    PrivPredicate.USAGE.getPrivs().toString(), name);
            throw new org.apache.doris.nereids.exceptions.AnalysisException(message);
        }
    }
}
