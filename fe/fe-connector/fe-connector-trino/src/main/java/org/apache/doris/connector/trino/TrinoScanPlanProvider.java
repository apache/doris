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

package org.apache.doris.connector.trino;

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.trinoconnector.TrinoColumnMetadata;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.airlift.concurrent.BoundedExecutor;
import io.airlift.concurrent.MoreFutures;
import io.airlift.concurrent.Threads;
import io.trino.Session;
import io.trino.spi.HostAddress;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.split.BufferingSplitSource;
import io.trino.split.ConnectorAwareSplitSource;
import io.trino.split.SplitSource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

/**
 * Scan plan provider for Trino connectors.
 *
 * <p>Delegates to the Trino connector's own {@link ConnectorSplitManager} to obtain
 * splits, applies filter/limit/projection pushdown via Trino's ConnectorMetadata,
 * and serializes all Trino SPI objects to JSON for BE consumption.</p>
 *
 * <p>Ported from {@code TrinoConnectorScanNode.getSplits()} and
 * {@code setScanParams()} in fe-core.</p>
 */
public class TrinoScanPlanProvider implements ConnectorScanPlanProvider {

    private static final Logger LOG = LogManager.getLogger(TrinoScanPlanProvider.class);
    private static final int SPLIT_BATCH_SIZE = 1000;
    private static final int MIN_SCHEDULE_SPLIT_BATCH_SIZE = 10;

    private final TrinoDorisConnector dorisConnector;

    public TrinoScanPlanProvider(TrinoDorisConnector dorisConnector) {
        this.dorisConnector = dorisConnector;
    }

    @Override
    public List<ConnectorScanRange> planScan(ConnectorSession session, ConnectorScanRequest request) {
        List<ConnectorColumnHandle> columns = request.getColumns();
        Optional<ConnectorExpression> filter = request.getFilter();
        long limit = request.getLimit();
        TrinoTableHandle trinoHandle = (TrinoTableHandle) request.getTableHandle();

        Connector connector = dorisConnector.getTrinoConnector();
        Session trinoSession = dorisConnector.getTrinoSession();
        io.trino.spi.connector.CatalogHandle catalogHandle = dorisConnector.getTrinoCatalogHandle();

        io.trino.spi.connector.ConnectorSession connSession =
                trinoSession.toConnectorSession(catalogHandle);

        io.trino.spi.connector.ConnectorTransactionHandle txnHandle =
                connector.beginTransaction(IsolationLevel.READ_UNCOMMITTED, true, true);
        ConnectorMetadata metadata = connector.getMetadata(connSession, txnHandle);

        io.trino.spi.connector.ConnectorTableHandle currentTrinoHandle =
                trinoHandle.getTrinoTableHandle();

        try {
            metadata.beginQuery(connSession);

            // Build constraint from filter expression
            Constraint constraint = buildConstraint(filter, trinoHandle);

            // Trino's applyFilter contract excludes an unsatisfiable constraint.
            if (constraint.getSummary().isNone()) {
                return Collections.emptyList();
            }

            // Apply filter pushdown
            Optional<ConstraintApplicationResult<io.trino.spi.connector.ConnectorTableHandle>>
                    filterResult = metadata.applyFilter(connSession, currentTrinoHandle, constraint);
            if (filterResult.isPresent()) {
                currentTrinoHandle = filterResult.get().getHandle();
            }

            // A TupleDomain may be a widened approximation of the Doris predicate, and the embedded
            // connector may retain part of it. Applying LIMIT before Doris evaluates the residual can
            // permanently discard matching rows. With no filter, the ordering is unambiguous and safe.
            if (shouldApplyLimit(limit, filter)) {
                Optional<LimitApplicationResult<io.trino.spi.connector.ConnectorTableHandle>>
                        limitResult = metadata.applyLimit(connSession, currentTrinoHandle, limit);
                if (limitResult.isPresent()) {
                    currentTrinoHandle = limitResult.get().getHandle();
                }
            }

            // Apply projection pushdown. The returned handle carries the projected column
            // list (e.g. JdbcTableHandle.getColumns()); it MUST be the handle serialized to BE.
            // Otherwise Trino's JdbcRecordSetProvider.getRecordSet() fails its verify() because
            // the handle's columns won't match the column handles passed to the scanner.
            currentTrinoHandle = applyProjection(metadata, connSession, trinoHandle, currentTrinoHandle, columns);

            // Get splits
            return getSplitsFromTrino(
                    connector, trinoSession, catalogHandle, connSession,
                    txnHandle, metadata, currentTrinoHandle, constraint,
                    trinoHandle, columns, session);
        } finally {
            metadata.cleanupQuery(connSession);
        }
    }

    private io.trino.spi.connector.ConnectorTableHandle applyProjection(
            ConnectorMetadata metadata,
            io.trino.spi.connector.ConnectorSession connSession,
            TrinoTableHandle trinoHandle,
            io.trino.spi.connector.ConnectorTableHandle currentHandle,
            List<ConnectorColumnHandle> columns) {
        Map<String, ColumnHandle> colHandleMap = trinoHandle.getColumnHandleMap();
        Map<String, ColumnMetadata> colMetaMap = trinoHandle.getColumnMetadataMap();

        // Preserve projection order (matches the serialized column handles below and the legacy
        // TrinoConnectorScanNode). A plain HashMap would scramble JdbcTableHandle's column order
        // and break the engine-vs-handle column verify on the BE scanner.
        Map<String, ColumnHandle> assignments = new LinkedHashMap<>();
        List<io.trino.spi.expression.ConnectorExpression> projections = new ArrayList<>();

        for (ConnectorColumnHandle col : columns) {
            TrinoColumnHandle trinoCol = (TrinoColumnHandle) col;
            String colName = trinoCol.getColumnName();
            if (colHandleMap.containsKey(colName) && colMetaMap.containsKey(colName)) {
                assignments.put(colName, colHandleMap.get(colName));
                projections.add(new io.trino.spi.expression.Variable(
                        colName, colMetaMap.get(colName).getType()));
            }
        }

        Optional<ProjectionApplicationResult<io.trino.spi.connector.ConnectorTableHandle>>
                result = metadata.applyProjection(connSession, currentHandle, projections, assignments);
        if (result.isPresent()) {
            return result.get().getHandle();
        }
        return currentHandle;
    }

    private List<ConnectorScanRange> getSplitsFromTrino(
            Connector connector,
            Session trinoSession,
            io.trino.spi.connector.CatalogHandle catalogHandle,
            io.trino.spi.connector.ConnectorSession connSession,
            io.trino.spi.connector.ConnectorTransactionHandle txnHandle,
            ConnectorMetadata metadata,
            io.trino.spi.connector.ConnectorTableHandle tableHandle,
            Constraint constraint,
            TrinoTableHandle dorisHandle,
            List<ConnectorColumnHandle> columns,
            ConnectorSession dorisSession) {

        ConnectorSplitManager splitManager = connector.getSplitManager();
        ConnectorSplitSource connSplitSource = splitManager.getSplits(
                txnHandle, connSession, tableHandle,
                DynamicFilter.EMPTY, constraint);

        SplitSource splitSource = new ConnectorAwareSplitSource(catalogHandle, connSplitSource);
        if (MIN_SCHEDULE_SPLIT_BATCH_SIZE > 1) {
            ExecutorService executor = Executors.newCachedThreadPool(
                    Threads.daemonThreadsNamed("TrinoScanPlanProvider-%s"));
            splitSource = new BufferingSplitSource(splitSource,
                    new BoundedExecutor(executor, 10), MIN_SCHEDULE_SPLIT_BATCH_SIZE);
        }

        // Prepare JSON serializer. The bootstrap singleton was already initialized when the
        // catalog was created, so reuse it instead of re-resolving the plugin directory.
        TrinoBootstrap bootstrap = TrinoBootstrap.getInstance();
        TrinoJsonSerializer serializer = new TrinoJsonSerializer(
                bootstrap.getHandleResolver(), bootstrap.getTypeRegistry());

        // Pre-serialize shared fields (same for all splits)
        String tableHandleJson = serializer.toJson(tableHandle);
        String txnHandleJson = serializer.toJson(txnHandle);
        String columnHandlesJson = serializeColumnHandles(dorisHandle, columns, serializer);
        String columnMetadataJson = serializeColumnMetadata(dorisHandle, columns, serializer);
        String optionsJson = serializeOptions(dorisSession);
        String catalogName = dorisSession.getCatalogName();

        List<ConnectorScanRange> ranges = new ArrayList<>();
        try (SplitSource ss = splitSource) {
            while (!ss.isFinished()) {
                List<io.trino.metadata.Split> batch =
                        MoreFutures.getFutureValue(ss.getNextBatch(SPLIT_BATCH_SIZE))
                                .getSplits();
                for (io.trino.metadata.Split split : batch) {
                    io.trino.spi.connector.ConnectorSplit connSplit = split.getConnectorSplit();
                    String splitJson = serializer.toJson(connSplit);

                    List<String> hosts = connSplit.getAddresses().stream()
                            .map(HostAddress::getHostText)
                            .collect(Collectors.toList());

                    TrinoScanRange range = new TrinoScanRange.Builder()
                            .split(splitJson)
                            .catalogName(catalogName)
                            .dbName(dorisHandle.getDbName())
                            .tableName(dorisHandle.getTableName())
                            .options(optionsJson)
                            .tableHandle(tableHandleJson)
                            .columnHandles(columnHandlesJson)
                            .columnMetadata(columnMetadataJson)
                            .transactionHandle(txnHandleJson)
                            .hosts(hosts)
                            .build();
                    ranges.add(range);
                }
            }
        }
        return ranges;
    }

    private Constraint buildConstraint(Optional<ConnectorExpression> filter,
            TrinoTableHandle trinoHandle) {
        if (!filter.isPresent()) {
            return Constraint.alwaysTrue();
        }
        TrinoPredicateConverter converter = new TrinoPredicateConverter(
                trinoHandle.getColumnHandleMap(),
                trinoHandle.getColumnMetadataMap());
        TupleDomain<ColumnHandle> tupleDomain = converter.convert(filter.get());
        return new Constraint(tupleDomain);
    }

    static boolean shouldApplyLimit(long limit, Optional<ConnectorExpression> filter) {
        return limit > 0 && !filter.isPresent();
    }

    // Serialize only the projected columns, in the same order (and with the same filter)
    // applyProjection used, so the column handles passed to the BE scanner match
    // JdbcTableHandle.getColumns() exactly (Trino's getRecordSet verifies handles.equals(columns)).
    private String serializeColumnHandles(TrinoTableHandle handle,
            List<ConnectorColumnHandle> columns, TrinoJsonSerializer serializer) {
        Map<String, ColumnHandle> colHandleMap = handle.getColumnHandleMap();
        Map<String, ColumnMetadata> colMetaMap = handle.getColumnMetadataMap();
        List<ColumnHandle> handles = new ArrayList<>();
        for (ConnectorColumnHandle col : columns) {
            String colName = ((TrinoColumnHandle) col).getColumnName();
            if (colHandleMap.containsKey(colName) && colMetaMap.containsKey(colName)) {
                handles.add(colHandleMap.get(colName));
            }
        }
        return serializer.toJson(handles);
    }

    private String serializeColumnMetadata(TrinoTableHandle handle,
            List<ConnectorColumnHandle> columns, TrinoJsonSerializer serializer) {
        Map<String, ColumnHandle> colHandleMap = handle.getColumnHandleMap();
        Map<String, ColumnMetadata> colMetaMap = handle.getColumnMetadataMap();
        List<TrinoColumnMetadata> metadataList = new ArrayList<>();
        for (ConnectorColumnHandle col : columns) {
            String colName = ((TrinoColumnHandle) col).getColumnName();
            if (colHandleMap.containsKey(colName) && colMetaMap.containsKey(colName)) {
                ColumnMetadata m = colMetaMap.get(colName);
                metadataList.add(new TrinoColumnMetadata(
                        m.getName(), m.getType(), m.isNullable(),
                        m.getComment(), m.getExtraInfo(), m.isHidden(),
                        m.getProperties()));
            }
        }
        return serializer.toJson(metadataList);
    }

    private String serializeOptions(ConnectorSession session) {
        // BE re-adds the "trino." prefix to every option key (TRINO_CONNECTOR_OPTION_PREFIX),
        // then strips it back off and reads "connector.name" from the result. So the options
        // map must carry the *stripped* trino.* properties (connector.name, <connector>.*),
        // matching the legacy TrinoConnectorScanNode. Sending the full prefixed catalog
        // properties here would double the prefix and make BE read a null connector.name.
        Map<String, String> props = new HashMap<>(dorisConnector.getTrinoProperties());
        // BE also needs create_time; it is part of the BE-side connector cache key, so
        // preserve the catalog's value rather than minting a new one per scan.
        String createTime = session.getCatalogProperties().get("create_time");
        if (createTime == null || createTime.isEmpty()) {
            createTime = String.valueOf(System.currentTimeMillis() / 1000);
        }
        props.put("create_time", createTime);
        try {
            return new ObjectMapper().writeValueAsString(props);
        } catch (JsonProcessingException e) {
            LOG.warn("Failed to serialize Trino connector options", e);
            return "{}";
        }
    }
}
