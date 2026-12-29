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
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.rpc.HdfsParams;
import org.apache.doris.thrift.TBlobReadProvider;
import org.apache.doris.thrift.TBlobReadResource;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPaimonBlobResource;
import org.apache.doris.thrift.TPaimonFileDesc;
import org.apache.doris.thrift.TPaimonTableDesc;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Table;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

/** Builds the shared scan properties and translates them into backend parameters. */
final class PaimonScanProperties {
    private static final Logger LOG = LogManager.getLogger(PaimonScanProperties.class);

    static final String BLOB_READ_RESOURCE = "paimon.blob.read_resource";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, String>> MAP_TYPE_REF =
            new TypeReference<Map<String, String>>() {};

    // FIX-SCHEMA-EVOLUTION (B-1a): scan-level prop carrying the base64 TBinaryProtocol-serialized
    // schema dictionary (a throwaway TFileScanRangeParams holding current_schema_id +
    // history_schema_info). getScanNodeProperties builds it from the live table; populateScanLevelParams
    // applies it to the real params. Transport via the props map because getScanPlanProvider() returns a
    // fresh provider per call (no shared instance state between the two SPI methods).
    private static final String SCHEMA_EVOLUTION_PROP = "paimon.schema_evolution";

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

    private static final List<String> BACKEND_PAIMON_JNI_OPTIONS = Arrays.asList(
            "jni.enable_jni_io_manager",
            "jni.io_manager.tmp_dir",
            "jni.io_manager.impl_class");

    private final PaimonScanTableResolver tables;
    private final PaimonCatalogProperties catalogProps;
    private final ConnectorContext context;
    final PaimonSchemaAtMemo schemaAtMemo;

    PaimonScanProperties(PaimonScanTableResolver tables, PaimonCatalogProperties catalogProps,
            ConnectorContext context, PaimonSchemaAtMemo schemaAtMemo) {
        this.tables = tables;
        this.catalogProps = catalogProps;
        this.context = context;
        this.schemaAtMemo = schemaAtMemo;
    }

    Map<String, String> getScanNodeProperties(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter) {

        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        // Keep properties on the same physical generation as the scan plan. Data tables use the
        // statement memo shared with planScan; system tables keep their handle-local wrapper and
        // source pair because their split planning deliberately bypasses reuse.
        Table table = tables.resolveScanTableConsistent(session, paimonHandle);

        Map<String, String> props = new LinkedHashMap<>();

        List<ConnectorColumnHandle> planningColumns =
                PaimonScanProjection.planningColumns(table.rowType(), columns, paimonHandle);
        boolean hasBlobProjection = table.rowType().getFields().stream().anyMatch(field ->
                PaimonBlobScanPlanner.containsBlob(field.type()) && planningColumns.stream().anyMatch(column ->
                        ((PaimonColumnHandle) column).getName().equalsIgnoreCase(field.name())));
        boolean blobDescriptorReading = hasBlobProjection
                && new Options(table.options()).get(CoreOptions.BLOB_AS_DESCRIPTOR);
        if (hasBlobProjection && !paimonHandle.requiresPaimonSdkReader()
                && !PaimonScanUtils.isForceJniScannerEnabled(session)) {
            props.put("paimon.blob.reading", "true");
        }
        if (PaimonScanUtils.requiresMetadataColumns(columns) || hasBlobProjection) {
            props.put(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS,
                    hasBlobProjection ? "Paimon BLOB reading" : "Current Paimon metadata column semantics");
        }

        // File format type (default)
        props.put(ScanNodePropertyKeys.FILE_FORMAT_TYPE, "jni");
        props.put("table_format_type", "paimon");

        // Path columns are supplied by the range and must not be decoded a second time.
        List<String> partitionKeys = table.partitionKeys();
        if (partitionKeys != null && !partitionKeys.isEmpty()) {
            props.put(ScanNodePropertyKeys.PATH_PARTITION_KEYS, String.join(",", partitionKeys));
        }

        // Serialized table for BE's JNI reader, stripped of its catalog loader (see
        // tables.tableForBackend) so the BE never has to deserialize the Hive metastore stack.
        Table backendTable = tables.tableForBackend(paimonHandle, table);
        String serializedTable = PaimonScanUtils.encodeObjectToString(backendTable);
        props.put(PROP_SERIALIZED_TABLE, serializedTable);
        props.put(PROP_SERIALIZED_TABLE_CACHE_KEY, UUID.randomUUID().toString());

        // JNI always deserializes this field, even when no filter could be pushed.
        List<Predicate> predicates = tables.predicates(session, table, paimonHandle, filter);
        props.put("paimon.predicate", PaimonScanUtils.encodeObjectToString(predicates));

        Map<String, String> backendOptions = buildReaderOptions(session, paimonHandle, table, planningColumns, filter);
        putBackendOptions(props, backendOptions);
        putStorageProperties(props, table, paimonHandle, hasBlobProjection, blobDescriptorReading);
        putNativeSchema(props, session, paimonHandle, table, planningColumns);
        putRustDescriptor(props, session, paimonHandle, table, backendOptions);
        return props;
    }

    private Map<String, String> buildReaderOptions(ConnectorSession session, PaimonTableHandle paimonHandle,
            Table table, List<ConnectorColumnHandle> columns, Optional<ConnectorExpression> filter) {
        Map<String, String> backendOptions = new LinkedHashMap<>(getBackendPaimonOptions());
        backendOptions.put(CoreOptions.BLOB_AS_DESCRIPTOR.key(),
                String.valueOf(new Options(table.options()).get(CoreOptions.BLOB_AS_DESCRIPTOR)));
        Set<Integer> readFieldIds = PaimonScanProjection.scanReadFieldIds(table.rowType(), columns, filter);
        boolean readsTimestamp = PaimonScanProjection.readsTimestamp(table.rowType(), readFieldIds);
        backendOptions.put(DORIS_TIMESTAMP_PRECISION_REPAIR, String.valueOf(
                (readsTimestamp || hasTimestampPolicy(table, paimonHandle))
                        && tables.requiresTimestampPrecisionRepair(session, table, paimonHandle)));
        OptionalInt backendManifestCap = tables.backendManifestParallelism(paimonHandle, table);
        backendManifestCap.ifPresent(cap -> backendOptions.put(
                DORIS_MANIFEST_PARALLELISM_CAP, String.valueOf(cap)));
        if (paimonHandle.isSystemTable() && backendManifestCap.isPresent()) {
            Table source = paimonHandle.getSystemTableSource();
            if (source == null) {
                source = paimonHandle.getSysBaseTable();
            }
            Table effectiveSource = source == null ? null
                    : tables.prepareSystemSource(paimonHandle, source);
            if (effectiveSource instanceof FileStoreTable) {
                // A system wrapper can hide its physical option map. Ship the exact catalog-less
                // source so a smaller BE can cap it and rebuild without reopening catalog state.
                backendOptions.put(DORIS_SERIALIZED_SYSTEM_SOURCE,
                        PaimonScanUtils.encodeObjectToString(
                                PaimonScanTableResolver.dropCatalogLoader((FileStoreTable) effectiveSource)));
                backendOptions.put(DORIS_SYSTEM_TABLE_TYPE, paimonHandle.getSysTableName());
            }
        }
        return backendOptions;
    }

    private static void putBackendOptions(Map<String, String> props, Map<String, String> backendOptions) {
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
    }

    private void putStorageProperties(Map<String, String> props, Table table, PaimonTableHandle paimonHandle,
            boolean hasBlobProjection, boolean blobDescriptorReading) {
        // Use BE storage keys and let snapshot credentials override catalog defaults.
        if (context != null) {
            for (Map.Entry<String, String> e : PaimonScanUtils.backendStorageProperties(context).entrySet()) {
                props.put(ScanNodePropertyKeys.LOCATION_PREFIX + e.getKey(), e.getValue());
            }
            if (hasBlobProjection && context.getStorageContext().getStorageProperties().stream()
                    .anyMatch(storageProperties -> "OSS".equals(storageProperties.providerName()))) {
                // Canonical AWS_* properties lose the provider identity. Preserve it for BLOB
                // descriptors, whose embedded URIs cannot pass through FE path normalization.
                props.put(ScanNodePropertyKeys.LOCATION_PREFIX + "doris.paimon.blob.oss_uri", "true");
            }
        }
        Map<String, String> vendedToken = context == null
                ? Collections.emptyMap() : PaimonScanUtils.extractVendedToken(table);
        if (context != null) {
            Map<String, String> vendedBeProps = context.getStorageContext().vendStorageCredentials(vendedToken);
            for (Map.Entry<String, String> e : vendedBeProps.entrySet()) {
                props.put(ScanNodePropertyKeys.LOCATION_PREFIX + e.getKey(), e.getValue());
            }
        }

        if (blobDescriptorReading) {
            props.put(BLOB_READ_RESOURCE, encodeBlobReadResource(table, paimonHandle, props, vendedToken));
        }
    }

    private void putNativeSchema(Map<String, String> props, ConnectorSession session,
            PaimonTableHandle paimonHandle, Table table, List<ConnectorColumnHandle> columns) {
        // Native readers match renamed or reordered columns by field ID.
        if (!paimonHandle.requiresPaimonSdkReader() && !PaimonScanUtils.isForceJniScannerEnabled(session)) {
            // The schema dict must be built from a FileStoreTable. A normal data table IS one; a $ro
            // (read-optimized) system table is a ReadOptimizedTable that WRAPS a FileStoreTable and reads
            // its data files with its field ids, so resolve the underlying base FileStoreTable here.
            Table schemaDictTable = tables.resolveSchemaDictTable(table, paimonHandle);
            if (schemaDictTable != null) {
                PaimonSchemaEvolution.buildSchemaEvolutionParam(schemaAtMemo, paimonHandle, schemaDictTable, columns)
                        .ifPresent(v -> props.put(SCHEMA_EVOLUTION_PROP, v));
            }
        }
    }

    private void putRustDescriptor(Map<String, String> props, ConnectorSession session,
            PaimonTableHandle paimonHandle, Table table, Map<String, String> backendOptions) {
        // Offline metadata callers have no session and cannot select a Rust split.
        if (!PaimonRustReadChecks.isEnabled(session)) {
            return;
        }
        FileStoreTable source = tables.rustSource(table, paimonHandle);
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
    }

    private boolean hasTimestampPolicy(Table table, PaimonTableHandle handle) {
        // SQL projections may omit timestamp fields required by a secondary branch's catalog policy.
        return PaimonScanTableResolver.containsTimestampType(table.rowType()) && tables.withSchemaHistoryAuthentication(
                () -> queryAuthEnabled(tables.resolveTimestampHistoryTable(table, handle)));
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

    void populateScanLevelParams(TFileScanRangeParams params,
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
            PaimonSchemaEvolution.applySchemaEvolutionParam(params, schemaEvolution);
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
                source = tables.reloadBaseTable(handle);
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
        ConnectorStorageContext storageContext = context == null
                ? ConnectorStorageContext.NOOP : context.getStorageContext();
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

    void bindBlobReadResources(TFileRangeDesc range, Map<String, TBlobReadResource> resources) {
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

    private static String escapeJson(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
