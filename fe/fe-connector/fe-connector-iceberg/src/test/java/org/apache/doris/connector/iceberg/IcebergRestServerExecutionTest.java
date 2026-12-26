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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.iceberg.IcebergStatementScopeTest.ScopeSession;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.scan.ConnectorScanContext;
import org.apache.doris.connector.spi.scan.ConnectorScanProfile;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TIcebergResidualOp;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SupportsDistributedScanPlanning;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.requests.PlanTableScanRequestParser;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ConfigResponseParser;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadTableResponseParser;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** Exercises actual SDK RESTTable / RESTTableScan server-side planning across Doris boundaries. */
public class IcebergRestServerExecutionTest {
    private static final TableIdentifier ID = TableIdentifier.of("db", "t");
    private static final Set<String> RESIDUAL_CAPS = Set.of(IcebergScanPlanProvider.BE_CAPABILITY_ICEBERG_SCAN_RESIDUAL);

    @Test
    public void readViewPinsMetadataAndPreservesServerPlanningCapability() throws Exception {
        for (boolean serverOverride : new boolean[] {false, true}) {
            try (RestFixture fixture = new RestFixture(serverOverride, PlanMode.FAIL_500, table -> {})) {
                Table table = fixture.load();
                Assertions.assertInstanceOf(BaseTable.class, table);
                Assertions.assertFalse(((SupportsDistributedScanPlanning) table).allowDistributedPlanning());

                TestStatementScope scope = new TestStatementScope();
                ConnectorSession session = new ScopeSession(1L, "q1", scope);
                Table view1 = IcebergStatementScope.sharedTable(session, "db", "t", () -> table);
                Table view2 = IcebergStatementScope.sharedTable(session, "db", "t", () -> {
                    throw new AssertionError("same statement must reuse pinned read view");
                });
                Assertions.assertSame(view1, view2);
                Assertions.assertInstanceOf(IcebergServerPlannedReadView.class, view1);
                Assertions.assertTrue(IcebergScanPlanning.requiresServerSideScanPlanning(view1));
                Assertions.assertThrows(UnsupportedOperationException.class, view1::newAppend);
                view1.refresh();
                Assertions.assertSame(view1.currentSnapshot(), view2.currentSnapshot());
                scope.closeAll();

                // Cache retains SDK table, borrows pinned read views, and releases leases cleanly.
                for (CacheSpec spec : List.of(CacheSpec.ofConnectorTtl(100, 10),
                        CacheSpec.ofWeight(true, 100, 1000, 1000000))) {
                    AtomicInteger tableCleanups = new AtomicInteger();
                    AtomicInteger catalogCleanups = new AtomicInteger();
                    IcebergCatalogResourceTracker tracker = new IcebergCatalogResourceTracker();
                    try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
                        IcebergTableCache cache = new IcebergTableCache(owner, spec,
                                ignored -> tableCleanups::incrementAndGet, tracker);
                        try (IcebergTableCache.TableLease lease = cache.borrow(ID, () -> table)) {
                            Table cachedView = lease.snapshotReadTable();
                            Assertions.assertInstanceOf(IcebergServerPlannedReadView.class, cachedView);
                            Assertions.assertTrue(IcebergScanPlanning.requiresServerSideScanPlanning(cachedView));
                        }
                        cache.close();
                        tracker.close(catalogCleanups::incrementAndGet);
                        Assertions.assertEquals(1, tableCleanups.get());
                        Assertions.assertEquals(1, catalogCleanups.get());
                    }
                }
                Assertions.assertEquals(0, fixture.io(table).reads.get());
                Assertions.assertEquals(0, fixture.planRequests.get());
            }
        }
    }

    @Test
    public void synchronousCompletedPlanWithResidualAndHiddenColumn() throws Exception {
        String completedBody = """
                {"status":"completed","plan-id":"plan-sync-1","file-scan-tasks":[
                  {"data-file":{"content":"data","file-path":"s3://bucket/db/t/f1.parquet",
                    "file-format":"PARQUET","spec-id":0,"record-count":4,"file-size-in-bytes":100},
                    "residual-filter":{"type":"lt-eq","term":"id","value":2}},
                  {"data-file":{"content":"data","file-path":"s3://bucket/db/t/f2.parquet",
                    "file-format":"PARQUET","spec-id":0,"record-count":4,"file-size-in-bytes":100},
                    "residual-filter":false},
                  {"data-file":{"content":"data","file-path":"s3://bucket/db/t/f3.parquet",
                    "file-format":"PARQUET","spec-id":1,"partition":[0],"record-count":4,"file-size-in-bytes":100},
                    "residual-filter":true}]}
                """;
        try (RestFixture fixture = new RestFixture(true, PlanMode.custom(completedBody),
                table -> table.updateSpec().addField("id").commit())) {
            Table table = fixture.load();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of()), ignored -> ops, null, null, null);
            TestStatementScope scope = new TestStatementScope();
            ConnectorSession session = new ScopeSession(1L, "q-sync", scope);
            IcebergTableHandle handle = new IcebergTableHandle("db", "t");

            // Scan properties and streaming estimate must not read local manifests.
            Assertions.assertEquals(-1L, provider.streamingSplitEstimate(session, handle, Optional.empty(), false));
            Map<String, String> props = provider.getScanNodeProperties(session, handle, List.of(), Optional.empty());
            Assertions.assertEquals("server", props.get(IcebergScanPlanProvider.SERVER_PLANNING_MODE_PROP));
            StringBuilder explain = new StringBuilder();
            provider.appendExplainInfo(explain, "  ", props);
            Assertions.assertTrue(explain.toString().contains("scanPlanningMode=server"));

            ConnectorType integer = ConnectorType.of("INT");
            ConnectorComparison predicate = new ConnectorComparison(ConnectorComparison.Operator.GT,
                    new ConnectorColumnRef("id", integer), new ConnectorLiteral(integer, 0L));
            List<ConnectorScanRange> ranges = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, List.of(new IcebergColumnHandle("name", 2)))
                            .filter(Optional.of(predicate))
                            .backendCapabilities(RESIDUAL_CAPS)
                            .build());
            PlanTableScanRequest submitted = PlanTableScanRequestParser.fromJson(fixture.lastPlanRequest);
            Assertions.assertEquals(table.currentSnapshot().snapshotId(), submitted.snapshotId());
            Assertions.assertEquals(List.of("name"), submitted.select());
            Assertions.assertEquals("true", submitted.filter().toString());
            // f1 lacks metrics and keeps its residual. The server rejects f2. Only SQL id > 0 prunes f3.
            Assertions.assertEquals(1, ranges.size());
            IcebergScanRange range = (IcebergScanRange) ranges.get(0);
            Assertions.assertEquals("s3://bucket/db/t/f1.parquet", range.getPath().orElseThrow());
            Assertions.assertNotNull(range.getResidualExpr());
            Assertions.assertEquals(1, range.getResidualExpr().getNodes().size());
            Assertions.assertEquals(TIcebergResidualOp.LT_EQ, range.getResidualExpr().getNodes().get(0).getOp());
            Assertions.assertEquals(1, range.getResidualExpr().getNodes().get(0).getFieldId());
            Assertions.assertEquals(2, range.getResidualExpr().getNodes().get(0).getLiterals().get(0).getIntVal());

            // Profile must expose server planning metrics without leaking rest-scan-plan-id.
            List<ConnectorScanProfile> profiles = provider.collectScanProfiles(session);
            Assertions.assertEquals(1, profiles.size());
            Map<String, String> metrics = profiles.get(0).getMetrics();
            Assertions.assertEquals("server", metrics.get("planning_mode"));
            Assertions.assertEquals("3", metrics.get("file_scan_tasks"));
            Assertions.assertEquals("1", metrics.get("sql_filter_pruned_tasks"));
            Assertions.assertEquals("1", metrics.get("residual_tasks"));
            Assertions.assertEquals("1", metrics.get("splits"));
            Assertions.assertEquals("false", metrics.get("scan_scoped_credentials"));
            Assertions.assertFalse(metrics.containsKey(IcebergScanCredentialResolver.REST_SCAN_PLAN_ID_KEY));

            Assertions.assertEquals(1, fixture.planRequests.get());
            Assertions.assertEquals(0, fixture.io(table).reads.get());
            scope.closeAll();
        }
    }

    @Test
    public void missingBackendCapabilityRejectsResidualExecutionButAllowsExplainOnly() throws Exception {
        String completedBody = "{"
                + "\"status\":\"completed\","
                + "\"file-scan-tasks\":["
                + "{\"data-file\":{\"content\":\"data\",\"file-path\":\"s3://bucket/db/t/f1.parquet\","
                + "\"file-format\":\"PARQUET\",\"spec-id\":0,\"record-count\":4,\"file-size-in-bytes\":100},"
                + "\"residual-filter\":{\"type\":\"lt-eq\",\"term\":\"id\",\"value\":2}}"
                + "]}";
        try (RestFixture fixture = new RestFixture(PlanMode.custom(completedBody))) {
            Table table = fixture.load();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of()), ignored -> ops, null, null, null);
            IcebergTableHandle handle = new IcebergTableHandle("db", "t");

            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(null, ConnectorScanRequest.builder(handle, List.of()).build()));
            Assertions.assertTrue(failure.getMessage().contains(
                    IcebergScanPlanProvider.BE_CAPABILITY_ICEBERG_SCAN_RESIDUAL), failure.getMessage());

            List<ConnectorScanRange> explainRanges = provider.planScan(null,
                    ConnectorScanRequest.builder(handle, List.of()).explainOnly(true).build());
            Assertions.assertEquals(1, explainRanges.size());
            Assertions.assertEquals(0, fixture.io(table).reads.get());
        }
    }

    @Test
    public void unsupportedResidualFailsLoudWithoutLocalFallback() throws Exception {
        String startsWithBody = "{"
                + "\"status\":\"completed\","
                + "\"file-scan-tasks\":["
                + "{\"data-file\":{\"content\":\"data\",\"file-path\":\"s3://bucket/db/t/f1.parquet\","
                + "\"file-format\":\"PARQUET\",\"spec-id\":0,\"record-count\":4,\"file-size-in-bytes\":100},"
                + "\"residual-filter\":{\"type\":\"starts-with\",\"term\":\"name\",\"value\":\"ab\"}}"
                + "]}";
        try (RestFixture fixture = new RestFixture(PlanMode.custom(startsWithBody))) {
            Table table = fixture.load();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of()), ignored -> ops, null, null, null);
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(null, ConnectorScanRequest.builder(
                            new IcebergTableHandle("db", "t"), List.of())
                            .backendCapabilities(RESIDUAL_CAPS).build()));
            Assertions.assertTrue(failure.getMessage().contains("Unsupported Iceberg server-side scan residual"),
                    failure.getMessage());
            Assertions.assertEquals(0, fixture.io(table).reads.get());
        }
    }

    @Test
    public void asyncSubmittedPollingAndBatchedTasksCloseAndCancelCleanly() throws Exception {
        try (RestFixture fixture = new RestFixture(PlanMode.ASYNC_AND_BATCHED)) {
            Table table = fixture.load();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of()), ignored -> ops, null, null, null);

            List<ConnectorScanRange> ranges = provider.planScan(null,
                    ConnectorScanRequest.builder(new IcebergTableHandle("db", "t"), List.of())
                            .backendCapabilities(RESIDUAL_CAPS).build());
            Assertions.assertEquals(2, ranges.size());
            Assertions.assertTrue(fixture.fetchPlanRequests.get() >= 1);
            Assertions.assertTrue(fixture.fetchTasksRequests.get() >= 1);
            Assertions.assertTrue(fixture.cancelPlanRequests.get() >= 1);
            Assertions.assertEquals(0, fixture.io(table).reads.get());

            // Pre-cancelled context must fail with CancellationException without reading local manifests.
            ConnectorScanContext cancelledCtx = new ConnectorScanContext();
            cancelledCtx.cancel();
            Assertions.assertThrows(CancellationException.class,
                    () -> provider.planScan(null, ConnectorScanRequest.builder(
                            new IcebergTableHandle("db", "t"), List.of())
                            .backendCapabilities(RESIDUAL_CAPS)
                            .scanContext(cancelledCtx).build()));
            Assertions.assertEquals(0, fixture.io(table).reads.get());
        }
    }

    @Test
    public void cancellationDuringPollingClosesThePlanBeforeReturning() throws Exception {
        try (RestFixture fixture = new RestFixture(PlanMode.ASYNC_AND_BATCHED)) {
            ConnectorScanContext context = new ConnectorScanContext();
            fixture.onPoll = context::cancel;
            IcebergScanPlanProvider provider = fixture.provider(null);
            ConnectorScanRequest request = ConnectorScanRequest.builder(new IcebergTableHandle("db", "t"), List.of())
                    .scanContext(context).backendCapabilities(RESIDUAL_CAPS).build();
            Assertions.assertThrows(CancellationException.class, () -> provider.planScan(null, request));
            Assertions.assertEquals(1, fixture.cancelPlanRequests.get());
            Assertions.assertTrue(context.getStorageCredentialOverrides().isEmpty());
        }
    }

    @Test
    public void timedOutPlanIsCancelledWithoutReadingManifests() throws Exception {
        try (RestFixture fixture = new RestFixture(PlanMode.TIMEOUT)) {
            Table table = fixture.load();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of()), ignored -> ops, null, null, null);
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(null, ConnectorScanRequest.builder(
                            new IcebergTableHandle("db", "t"), List.of()).backendCapabilities(RESIDUAL_CAPS).build()));
            Assertions.assertTrue(failure.getMessage().contains("timeout"), failure.getMessage());
            Assertions.assertFalse(failure.getMessage().contains("async-1"));
            Assertions.assertNull(failure.getCause());
            Assertions.assertEquals(1, fixture.fetchPlanRequests.get());
            Assertions.assertEquals(1, fixture.cancelPlanRequests.get());
            Assertions.assertEquals(0, fixture.io(table).reads.get());
        }
    }

    @Test
    public void onlyRefinableTasksCoalesceStoredOffsets() throws Exception {
        String plan = """
                {"status":"completed","file-scan-tasks":[
                  {"data-file":{"content":"data","file-path":"s3://bucket/db/t/plain.parquet",
                    "file-format":"PARQUET","spec-id":0,"record-count":4,"file-size-in-bytes":33554432,
                    "split-offsets":[4,16777216]},"residual-filter":true},
                  {"data-file":{"content":"data","file-path":"s3://bucket/db/t/filtered.parquet",
                    "file-format":"PARQUET","spec-id":0,"record-count":4,"file-size-in-bytes":33554432,
                    "split-offsets":[4,16777216]},"residual-filter":{"type":"lt-eq","term":"id","value":2}}]}
                """;
        try (RestFixture fixture = new RestFixture(PlanMode.custom(plan))) {
            long mb = 1L << 20;
            List<ConnectorScanRange> ranges = fixture.provider(null).planScan(null,
                    ConnectorScanRequest.builder(new IcebergTableHandle("db", "t"), List.of())
                            .coarseSplitSize(64 * mb).backendCapabilities(RESIDUAL_CAPS).build());
            Assertions.assertEquals(3, ranges.size());
            // REST task workers may deliver files in either order.
            ranges = ranges.stream().sorted(Comparator.comparingLong(ConnectorScanRange::getStart)).toList();
            Assertions.assertEquals(0L, ranges.get(0).getStart());
            Assertions.assertEquals(32 * mb, ranges.get(0).getLength());
            Assertions.assertTrue(ranges.get(0).supportsBeSplitRefinement());
            Assertions.assertEquals(4L, ranges.get(1).getStart());
            Assertions.assertEquals(16 * mb, ranges.get(2).getStart());
            for (ConnectorScanRange split : ranges.subList(1, 3)) {
                Assertions.assertNotNull(((IcebergScanRange) split).getResidualExpr());
                Assertions.assertFalse(split.supportsBeSplitRefinement());
                Assertions.assertEquals(32 * mb, split.getTargetSplitSize());
            }
        }
    }

    @Test
    public void relativePathsUseTheTableLocationForCredentialsAndPhysicalReads() throws Exception {
        String plan = """
                {"status":"completed","storage-credentials":[{"prefix":"s3://bucket/db/t/",
                  "config":{"s3.access-key-id":"scan-ak","s3.secret-access-key":"scan-sk"}}],
                 "file-scan-tasks":[{"data-file":{"content":"data","file-path":"data/part.parquet",
                    "file-format":"PARQUET","spec-id":0,"record-count":4,"file-size-in-bytes":100},
                    "delete-file-references":[0],"residual-filter":true}],
                 "delete-files":[{"spec-id":0,"content":"position-deletes","file-path":"deletes/pos.parquet",
                    "file-format":"PARQUET","record-count":1,"file-size-in-bytes":50}]}
                """;
        try (RestFixture fixture = new RestFixture(true, PlanMode.custom(plan), table -> {
            table.updateLocation().setLocation("s3://bucket/db/t").commit();
            table.updateProperties().set("format-version", "4").commit();
        })) {
            RecordingConnectorContext ctx = new RecordingConnectorContext();
            ctx.vendedBeProps = Map.of("AWS_ACCESS_KEY", "scan-ak", "AWS_SECRET_KEY", "scan-sk");
            ConnectorScanRequest request = ConnectorScanRequest.builder(new IcebergTableHandle("db", "t"),
                    List.of()).backendCapabilities(RESIDUAL_CAPS).build();
            List<ConnectorScanRange> ranges = fixture.provider(ctx).planScan(null, request);
            Assertions.assertEquals("scan-ak", request.getScanContext().getStorageCredentialOverrides()
                    .get("AWS_ACCESS_KEY"));
            IcebergScanRange range = (IcebergScanRange) ranges.get(0);
            Assertions.assertEquals("s3://bucket/db/t/data/part.parquet", range.getPath().orElseThrow());
            TTableFormatFileDesc desc = new TTableFormatFileDesc();
            range.populateRangeParams(desc, new TFileRangeDesc());
            Assertions.assertEquals("data/part.parquet", desc.getIcebergParams().getOriginalFilePath());
            Assertions.assertEquals("s3://bucket/db/t/deletes/pos.parquet",
                    desc.getIcebergParams().getDeleteFiles().get(0).getPath());
        }
    }

    @Test
    public void rejectsAmbiguousRootedV4PathsWithoutManifestProvenance() throws Exception {
        String plan = """
                {"status":"completed","file-scan-tasks":[{"data-file":{"content":"data",
                 "file-path":"/data/part.parquet","file-format":"PARQUET","spec-id":0,
                 "record-count":4,"file-size-in-bytes":100},"residual-filter":true}]}
                """;
        try (RestFixture fixture = new RestFixture(true, PlanMode.custom(plan), table -> {
            table.updateLocation().setLocation("s3://bucket/db/t").commit();
            table.updateProperties().set("format-version", "4").commit();
        })) {
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> fixture.provider(null).planScan(null, ConnectorScanRequest.builder(
                            new IcebergTableHandle("db", "t"), List.of()).build()));
            Assertions.assertTrue(error.getMessage().contains("Ambiguous rooted"), error.getMessage());
        }
    }

    @Test
    public void branchAndLatestReadCurrentSchemaWhileTagUsesSnapshotSchema() throws Exception {
        PlanMode empty = PlanMode.custom("{\"status\":\"completed\",\"file-scan-tasks\":[]}");
        try (RestFixture fixture = new RestFixture(true, empty, table -> {
            long id = table.currentSnapshot().snapshotId();
            table.manageSnapshots().createBranch("stable", id).createTag("original", id).commit();
            table.updateSchema().renameColumn("name", "new_name").commit();
        })) {
            Table table = fixture.load();
            long id = table.currentSnapshot().snapshotId();
            int oldSchema = table.currentSnapshot().schemaId();
            int currentSchema = table.schema().schemaId();
            Assertions.assertNotEquals(oldSchema, currentSchema);
            IcebergTableHandle handle = new IcebergTableHandle("db", "t");
            fixture.assertProjection(handle.withSnapshot(id, "stable", currentSchema), "new_name", false);
            fixture.assertProjection(handle.withSnapshot(id, null, currentSchema), "new_name", false);
            fixture.assertProjection(handle.withSnapshot(id, "original", oldSchema), "name", true);
            fixture.assertProjection(handle.withSnapshot(id, null, oldSchema), "name", true);
        }
    }

    @Test
    public void historicalFilterStaysLocalAndServerPolicyUsesTheHistoricalFieldId() throws Exception {
        String plan = """
                {"status":"completed","file-scan-tasks":[{"data-file":{"content":"data",
                  "file-path":"s3://bucket/db/t/tagged.parquet","file-format":"PARQUET","spec-id":1,
                  "partition":[1],"record-count":4,"file-size-in-bytes":100},
                  "residual-filter":{"type":"eq","term":"name","value":"allowed"}}]}
                """;
        try (RestFixture fixture = new RestFixture(true, PlanMode.custom(plan), table -> {
            table.updateSpec().addField("id").commit();
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPartitionPath("id=1")
                    .withPath("s3://bucket/db/t/tagged.parquet").withRecordCount(4).withFileSizeInBytes(100).build())
                    .commit();
            table.updateSchema().renameColumn("name", "old_name").commit();
            table.updateSchema().renameColumn("id", "name").commit();
        })) {
            Table table = fixture.load();
            IcebergTableHandle handle = new IcebergTableHandle("db", "t").withSnapshot(
                    table.currentSnapshot().snapshotId(), null, table.currentSnapshot().schemaId());
            ConnectorType string = ConnectorType.of("STRING");
            ConnectorComparison filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("name", string), new ConnectorLiteral(string, "allowed"));
            List<ConnectorScanRange> ranges = fixture.provider(null).planScan(null,
                    ConnectorScanRequest.builder(handle, List.of(new IcebergColumnHandle("id", 1)))
                            .filter(Optional.of(filter)).backendCapabilities(RESIDUAL_CAPS).build());
            PlanTableScanRequest submitted = PlanTableScanRequestParser.fromJson(fixture.lastPlanRequest);
            Assertions.assertEquals("true", submitted.filter().toString());
            Assertions.assertEquals(1, ranges.size());
            IcebergScanRange range = (IcebergScanRange) ranges.get(0);
            Assertions.assertEquals(2, range.getResidualExpr().getNodes().get(0).getFieldId());
        }
    }

    @Test
    public void serverTasksValidateEqualityDeleteKeysAgainstTheSelectedSchema() throws Exception {
        String plan = """
                {"status":"completed","file-scan-tasks":[
                  {"data-file":{"content":"data","file-path":"s3://bucket/db/t/a.parquet",
                    "file-format":"PARQUET","spec-id":0,"record-count":4,"file-size-in-bytes":100},
                    "delete-file-references":[0],"residual-filter":true}],
                 "delete-files":[
                  {"spec-id":0,"content":"equality-deletes","file-path":"s3://bucket/db/t/eq.parquet",
                    "file-format":"PARQUET","record-count":1,"file-size-in-bytes":50,"equality-ids":[3]}]}
                """;
        try (RestFixture fixture = new RestFixture(true, PlanMode.custom(plan), table -> {
            table.updateSchema().addColumn("ts", Types.TimestampNanoType.withZone()).commit();
            table.newAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath("s3://bucket/db/t/a.parquet").withRecordCount(4).withFileSizeInBytes(100).build())
                    .commit();
            table.updateSchema().deleteColumn("ts").commit();
        })) {
            Table table = fixture.load();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of()), ignored -> ops, null, null, null);
            IcebergTableHandle handle = new IcebergTableHandle("db", "t");
            IcebergTableHandle historical = handle.withSnapshot(
                    table.currentSnapshot().snapshotId(), null, table.currentSnapshot().schemaId());
            ConnectorScanRequest request = ConnectorScanRequest.builder(historical,
                    List.of(new IcebergColumnHandle("id", 1))).backendCapabilities(RESIDUAL_CAPS).build();
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(null, request));
            Assertions.assertTrue(error.getMessage().contains("equality deletes on timestamptz_ns"),
                    error.getMessage());
            Assertions.assertTrue(error.getMessage().contains("field ID 3"), error.getMessage());

            ConnectorScanRequest latest = ConnectorScanRequest.builder(handle,
                    List.of(new IcebergColumnHandle("id", 1))).backendCapabilities(RESIDUAL_CAPS).build();
            DorisConnectorException missing = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(null, latest));
            Assertions.assertTrue(missing.getMessage().contains("not present in the pinned schema"),
                    missing.getMessage());
            Assertions.assertEquals(2, fixture.planRequests.get());
            Assertions.assertEquals(0, fixture.io(table).reads.get());
        }
    }

    @Test
    public void serverTasksPreserveDeleteReferencesByFile() throws Exception {
        String plan = """
                {"status":"completed","file-scan-tasks":[
                  {"data-file":{"content":"data","file-path":"s3://bucket/db/t/a.parquet",
                    "file-format":"PARQUET","spec-id":0,"record-count":4,"file-size-in-bytes":100},
                    "delete-file-references":[0,1],"residual-filter":{"type":"lt-eq","term":"id","value":2}},
                  {"data-file":{"content":"data","file-path":"s3://bucket/db/t/b.parquet",
                    "file-format":"PARQUET","spec-id":0,"record-count":4,"file-size-in-bytes":100},
                    "delete-file-references":[2],"residual-filter":true}],
                 "delete-files":[
                  {"spec-id":0,"content":"position-deletes","file-path":"s3://bucket/db/t/pos.parquet",
                    "file-format":"PARQUET","record-count":1,"file-size-in-bytes":50},
                  {"spec-id":0,"content":"equality-deletes","file-path":"s3://bucket/db/t/eq.parquet",
                    "file-format":"PARQUET","record-count":1,"file-size-in-bytes":50,"equality-ids":[1]},
                  {"spec-id":0,"content":"position-deletes","file-path":"s3://bucket/db/t/dv.puffin",
                    "file-format":"PUFFIN","record-count":1,"file-size-in-bytes":60,
                    "referenced-data-file":"s3://bucket/db/t/b.parquet","content-offset":4,"content-size-in-bytes":40}]}
                """;
        try (RestFixture fixture = new RestFixture(PlanMode.custom(plan))) {
            Table table = fixture.load();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of()), ignored -> ops, null, null, null);
            List<ConnectorScanRange> ranges = provider.planScan(null, ConnectorScanRequest.builder(
                    new IcebergTableHandle("db", "t"), List.of()).backendCapabilities(RESIDUAL_CAPS).build());
            Assertions.assertEquals(2, ranges.size());
            ranges = ranges.stream().sorted(Comparator.comparing(r -> r.getPath().orElseThrow())).toList();
            Assertions.assertTrue(ranges.get(0).getPath().orElseThrow().endsWith("/a.parquet"));
            Assertions.assertTrue(ranges.get(1).getPath().orElseThrow().endsWith("/b.parquet"));
            TTableFormatFileDesc first = new TTableFormatFileDesc();
            TTableFormatFileDesc second = new TTableFormatFileDesc();
            ((IcebergScanRange) ranges.get(0)).populateRangeParams(first, new TFileRangeDesc());
            ((IcebergScanRange) ranges.get(1)).populateRangeParams(second, new TFileRangeDesc());
            Assertions.assertTrue(first.getIcebergParams().isSetResidualExpr());
            Assertions.assertEquals(2, first.getIcebergParams().getDeleteFilesSize());
            Assertions.assertEquals(1, first.getIcebergParams().getDeleteFiles().get(0).getContent());
            Assertions.assertEquals(List.of(1), first.getIcebergParams().getDeleteFiles().get(1).getFieldIds());
            Assertions.assertFalse(second.getIcebergParams().isSetResidualExpr());
            Assertions.assertEquals(1, second.getIcebergParams().getDeleteFilesSize());
            Assertions.assertEquals(3, second.getIcebergParams().getDeleteFiles().get(0).getContent());
            Assertions.assertEquals(4, second.getIcebergParams().getDeleteFiles().get(0).getContentOffset());
            Assertions.assertEquals(40, second.getIcebergParams().getDeleteFiles().get(0).getContentSizeInBytes());
            Assertions.assertEquals(0, fixture.io(table).reads.get());
        }
    }

    @Test
    public void tableCredentialsAreReadOnlyForExecutablePlansWithoutScanCredentials() throws Exception {
        String task = """
                {"data-file":{"content":"data","file-path":"s3://bucket/db/t/f.parquet",
                 "file-format":"PARQUET","spec-id":0,"record-count":4,"file-size-in-bytes":100},
                 "residual-filter":true}
                """;
        for (boolean empty : List.of(false, true)) {
            String plan = """
                    {"status":"completed","file-scan-tasks":[%s]}
                    """.formatted(empty ? "" : task);
            try (RestFixture fixture = new RestFixture(PlanMode.custom(plan))) {
                Table table = fixture.load();
                RecordingFileIO io = fixture.io(table);
                RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
                ops.table = table;
                RecordingConnectorContext ctx = new RecordingConnectorContext();
                ctx.vendConverter = raw -> Map.of("AWS_TOKEN", raw.get("s3.session-token"));
                IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                        vendedRestProperties(), ignored -> ops, ctx, null, null);
                IcebergTableHandle handle = new IcebergTableHandle("db", "t");
                io.setCredentials(List.of(StorageCredential.create("s3://bucket/", Map.of("s3.session-token", "old"))));
                provider.getScanNodeProperties(null, handle, List.of(), Optional.empty());
                Assertions.assertEquals(0, io.credentialReads.get());
                io.setCredentials(List.of(StorageCredential.create("s3://bucket/",
                        Map.of("s3.session-token", "renewed"))));
                ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of())
                        .backendCapabilities(RESIDUAL_CAPS).build();
                Assertions.assertEquals(empty ? 0 : 1, provider.planScan(null, request).size());
                Assertions.assertEquals(empty ? 0 : 1, io.credentialReads.get());
                Assertions.assertEquals(empty ? Map.of() : Map.of("AWS_TOKEN", "renewed"),
                        request.getScanContext().getStorageCredentialOverrides());
            }
        }
    }

    private static IcebergCatalogProperties vendedRestProperties() {
        return IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "rest", "rest.auth.type", "none",
                "iceberg.rest.vended-credentials-enabled", "true"));
    }

    @Test
    public void scanScopedCredentialsOverrideParamsAndSurviveSelfJoinReuse() throws Exception {
        String credBody = "{"
                + "\"status\":\"completed\","
                + "\"plan-id\":\"plan-cred-1\","
                + "\"storage-credentials\":[{"
                + "\"prefix\":\"s3://bucket/db/t\","
                + "\"config\":{\"s3.access-key-id\":\"scan-ak\",\"s3.secret-access-key\":\"scan-sk\"}"
                + "}],"
                + "\"file-scan-tasks\":["
                + "{\"data-file\":{\"content\":\"data\",\"file-path\":\"s3://bucket/db/t/f1.parquet\","
                + "\"file-format\":\"PARQUET\",\"spec-id\":0,\"record-count\":4,\"file-size-in-bytes\":100},"
                + "\"residual-filter\":true}"
                + "]}";
        try (RestFixture fixture = new RestFixture(PlanMode.custom(credBody))) {
            Table table = fixture.load();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            RecordingConnectorContext ctx = new RecordingConnectorContext();
            ctx.vendedBeProps = Map.of("AWS_ACCESS_KEY", "scan-ak", "AWS_SECRET_KEY", "scan-sk");
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    vendedRestProperties(), ignored -> ops, ctx, null, null);
            TestStatementScope scope = new TestStatementScope();
            ConnectorSession session = new ConnectorSession() {
                @Override
                public long getCatalogId() {
                    return 1L;
                }

                @Override
                public String getQueryId() {
                    return "q-cred";
                }

                @Override
                public String getUser() {
                    return "test";
                }

                @Override
                public String getTimeZone() {
                    return "UTC";
                }

                @Override
                public String getLocale() {
                    return "en_US";
                }

                @Override
                public String getCatalogName() {
                    return "iceberg_rest";
                }

                @Override
                public <T> T getProperty(String name, Class<T> type) {
                    return null;
                }

                @Override
                public Map<String, String> getCatalogProperties() {
                    return Map.of();
                }

                @Override
                public org.apache.doris.connector.spi.ConnectorStatementScope getStatementScope() {
                    return scope;
                }

                @Override
                public boolean isExternalScanTaskReuseEnabled() {
                    return true;
                }
            };
            IcebergTableHandle handle = new IcebergTableHandle("db", "t");
            Map<String, String> nodeProps = provider.getScanNodeProperties(session, handle, List.of(),
                    Optional.empty());

            // Simulate two scan nodes in a self-join reusing the same statement plan memo.
            for (int scanIdx = 0; scanIdx < 2; scanIdx++) {
                TFileScanRangeParams params = new TFileScanRangeParams();
                provider.populateScanLevelParams(params, nodeProps);
                ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of())
                        .backendCapabilities(RESIDUAL_CAPS).build();
                Assertions.assertTrue(request.getScanContext().getStorageCredentialOverrides().isEmpty());
                Assertions.assertEquals(1, provider.planScan(session, request).size());
                Map<String, String> overrides = request.getScanContext().getStorageCredentialOverrides();
                Assertions.assertEquals("scan-ak", overrides.get("AWS_ACCESS_KEY"));
                Assertions.assertEquals("scan-sk", overrides.get("AWS_SECRET_KEY"));
                Assertions.assertEquals("", overrides.get("AWS_TOKEN"));
                Assertions.assertFalse(overrides.containsKey(IcebergScanCredentialResolver.REST_SCAN_PLAN_ID_KEY));
            }
            ConnectorScanRequest cancelled = ConnectorScanRequest.builder(handle, List.of())
                    .backendCapabilities(RESIDUAL_CAPS).build();
            cancelled.getScanContext().cancel();
            Assertions.assertThrows(CancellationException.class, () -> provider.planScan(session, cancelled));
            Assertions.assertTrue(cancelled.getScanContext().getStorageCredentialOverrides().isEmpty());
            Assertions.assertEquals(1, fixture.planRequests.get(), "self-join should reuse planned tasks once");
            Assertions.assertEquals(0, fixture.io(table).reads.get());
            Assertions.assertEquals(0, fixture.io(table).credentialReads.get());
            Map<String, String> metrics = provider.collectScanProfiles(session).get(0).getMetrics();
            Assertions.assertTrue(metrics.get("plan_fingerprint").matches("[0-9a-f]{16}"));
            Assertions.assertFalse(metrics.toString().contains("plan-cred-1"));
            Assertions.assertFalse(metrics.toString().contains("scan-sk"));
            scope.closeAll();
        }
    }

    @Test
    public void serverFailureSystemTablesAndWritesFailExplicitlyWithoutLocalFallback() throws Exception {
        try (RestFixture fixture = new RestFixture(PlanMode.FAIL_500)) {
            Table table = fixture.load();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of()), ignored -> ops, null, null, null);

            // HTTP 500 on /plan must fail explicitly with 0 local manifest reads.
            DorisConnectorException planErr = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(null, ConnectorScanRequest.builder(
                            new IcebergTableHandle("db", "t"), List.of()).build()));
            Assertions.assertTrue(planErr.getMessage().contains("server-side scan planning failed"),
                    planErr.getMessage());
            Assertions.assertFalse(planErr.getMessage().contains("private-error-text"));
            Assertions.assertNull(planErr.getCause());
            Assertions.assertEquals(1, fixture.planRequests.get());

            // System tables must remain rejected before calling /plan.
            reject(() -> provider.planScan(null, ConnectorScanRequest.builder(
                    IcebergTableHandle.forSystemTable("db", "t", "files", -1L, null, -1L), List.of()).build()));
            Assertions.assertEquals(1, fixture.planRequests.get());

            // Write path must remain rejected before calling /plan.
            IcebergWritePlanProvider writeProvider = new IcebergWritePlanProvider(
                    IcebergCatalogProperties.of(Map.of()), ignored -> ops, null, null);
            reject(() -> writeProvider.getWriteMetadataIdentity(null, new IcebergTableHandle("db", "t")));
            Assertions.assertEquals(1, fixture.planRequests.get());
            Assertions.assertEquals(0, fixture.io(table).reads.get());
        }
    }

    private static void reject(Executable action) {
        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, action);
        Assertions.assertEquals("Iceberg server-side scan planning is not supported for table db.t; "
                + "configure the REST catalog to use client-side scan planning", failure.getMessage());
    }

    private static final class PlanMode {
        static final PlanMode FAIL_500 = new PlanMode(500, """
                {"error":{"message":"private-error-text","type":"InternalServerError","code":500}}
                """, false);
        static final PlanMode TIMEOUT = new PlanMode(200, "", true);
        static final PlanMode ASYNC_AND_BATCHED = new PlanMode(200, "", true);

        private final int status;
        private final String body;
        private final boolean asyncAndBatched;

        private PlanMode(int status, String body, boolean asyncAndBatched) {
            this.status = status;
            this.body = body;
            this.asyncAndBatched = asyncAndBatched;
        }

        static PlanMode custom(String jsonBody) {
            return new PlanMode(200, jsonBody, false);
        }
    }

    /** A minimal real HTTP catalog; any attempt to read local manifests fails immediately. */
    private static final class RestFixture implements AutoCloseable {
        private final HttpServer server;
        private final RESTCatalog catalog = new RESTCatalog();
        private final AtomicInteger planRequests = new AtomicInteger();
        private volatile String lastPlanRequest;
        private volatile Runnable onPoll = () -> {};

        private final AtomicInteger fetchPlanRequests = new AtomicInteger();
        private final AtomicInteger fetchTasksRequests = new AtomicInteger();
        private final AtomicInteger cancelPlanRequests = new AtomicInteger();

        private RestFixture(PlanMode planMode) throws IOException {
            this(true, planMode, table -> {});
        }

        private RestFixture(boolean serverOverride, PlanMode planMode, Consumer<Table> configure) throws IOException {
            byte[] loadResponse;
            try (InMemoryCatalog storage = new InMemoryCatalog()) {
                storage.initialize("storage", Map.of());
                storage.createNamespace(Namespace.of("db"));
                Table table = storage.createTable(ID,
                        new Schema(
                                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                                Types.NestedField.optional(2, "name", Types.StringType.get())));
                table.updateProperties().set("format-version", "3").commit();
                table.newAppend().appendFile(DataFiles.builder(PartitionSpec.unpartitioned())
                        .withPath("s3://bucket/db/t/data.parquet").withRecordCount(4)
                        .withFileSizeInBytes(100).build())
                        .commit();
                configure.accept(table);
                LoadTableResponse.Builder response = LoadTableResponse.builder()
                        .withTableMetadata(((BaseTable) table).operations().current());
                if (serverOverride) {
                    response.addConfig("scan-planning-mode", "server");
                }
                loadResponse = LoadTableResponseParser.toJson(response.build()).getBytes(StandardCharsets.UTF_8);
            }
            byte[] config = ConfigResponseParser.toJson(ConfigResponse.builder()
                    .withEndpoints(List.of(
                            Endpoint.V1_LOAD_TABLE,
                            Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN,
                            Endpoint.V1_FETCH_TABLE_SCAN_PLAN,
                            Endpoint.V1_CANCEL_TABLE_SCAN_PLAN,
                            Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS))
                    .build())
                    .getBytes(StandardCharsets.UTF_8);
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/v1/", exchange -> {
                String method = exchange.getRequestMethod();
                String path = exchange.getRequestURI().getPath();
                byte[] response;
                int status = 200;
                if (path.equals("/v1/config")) {
                    response = config;
                } else if (path.equals("/v1/namespaces/db/tables/t")) {
                    response = loadResponse;
                } else if (path.equals("/v1/namespaces/db/tables/t/plan") && "POST".equals(method)) {
                    lastPlanRequest = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                    planRequests.incrementAndGet();
                    if (planMode.asyncAndBatched) {
                        response = "{\"status\":\"submitted\",\"plan-id\":\"async-1\"}"
                                .getBytes(StandardCharsets.UTF_8);
                    } else {
                        status = planMode.status;
                        response = planMode.body.getBytes(StandardCharsets.UTF_8);
                    }
                } else if (path.equals("/v1/namespaces/db/tables/t/plan/async-1") && "GET".equals(method)) {
                    int attempt = fetchPlanRequests.incrementAndGet();
                    onPoll.run();
                    if (attempt == 1) {
                        response = "{\"status\":\"submitted\",\"plan-id\":\"async-1\"}"
                                .getBytes(StandardCharsets.UTF_8);
                    } else {
                        response = ("{\"status\":\"completed\",\"plan-id\":\"async-1\","
                                + "\"plan-tasks\":[\"batch-1\"],"
                                + "\"file-scan-tasks\":[{"
                                + "\"data-file\":{\"content\":\"data\",\"file-path\":\"s3://bucket/db/t/a1.parquet\","
                                + "\"file-format\":\"PARQUET\",\"spec-id\":0,\"record-count\":2,"
                                + "\"file-size-in-bytes\":100},\"residual-filter\":true}]}")
                                .getBytes(StandardCharsets.UTF_8);
                    }
                } else if (path.equals("/v1/namespaces/db/tables/t/tasks") && "POST".equals(method)) {
                    fetchTasksRequests.incrementAndGet();
                    response = ("{\"file-scan-tasks\":[{"
                            + "\"data-file\":{\"content\":\"data\",\"file-path\":\"s3://bucket/db/t/a2.parquet\","
                            + "\"file-format\":\"PARQUET\",\"spec-id\":0,\"record-count\":2,"
                            + "\"file-size-in-bytes\":100},\"residual-filter\":true}]}")
                            .getBytes(StandardCharsets.UTF_8);
                } else if (path.startsWith("/v1/namespaces/db/tables/t/plan/") && "DELETE".equals(method)) {
                    cancelPlanRequests.incrementAndGet();
                    status = 204;
                    response = new byte[0];
                } else {
                    status = 404;
                    response = new byte[0];
                }
                if (status != 204) {
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(status, response.length);
                    try (var out = exchange.getResponseBody()) {
                        out.write(response);
                    }
                } else {
                    exchange.sendResponseHeaders(204, -1);
                    exchange.close();
                }
            });
            server.start();
            catalog.initialize("rest", Map.of(
                    "uri", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "scan-planning-mode", serverOverride ? "client" : "server",
                    "rest.auth.type", "none",
                    "rest-scan-planning.poll-num-retries", planMode == PlanMode.TIMEOUT ? "0" : "3",
                    "io-impl", RecordingFileIO.class.getName()));
        }

        private IcebergScanPlanProvider provider(RecordingConnectorContext context) {
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = load();
            return new IcebergScanPlanProvider(IcebergCatalogProperties.of(Map.of()),
                    ignored -> ops, context, null, null);
        }

        private void assertProjection(IcebergTableHandle handle, String name, boolean snapshotSchema) {
            provider(null).planScan(null, ConnectorScanRequest.builder(handle,
                    List.of(new IcebergColumnHandle(name, 2))).backendCapabilities(RESIDUAL_CAPS).build());
            PlanTableScanRequest submitted = PlanTableScanRequestParser.fromJson(lastPlanRequest);
            Assertions.assertEquals(handle.getSnapshotId(), submitted.snapshotId());
            Assertions.assertEquals(List.of(name), submitted.select());
            Assertions.assertEquals(snapshotSchema, submitted.useSnapshotSchema(), lastPlanRequest);
        }

        private Table load() {
            return catalog.loadTable(ID);
        }

        private RecordingFileIO io(Table table) {
            return (RecordingFileIO) table.io();
        }

        @Override
        public void close() throws IOException {
            try {
                catalog.close();
            } finally {
                server.stop(0);
            }
        }
    }

    /** FileIO that forbids any local metadata reads and records scan-scoped credentials from the SDK. */
    public static class RecordingFileIO implements FileIO, SupportsStorageCredentials {
        private final AtomicInteger reads = new AtomicInteger();
        private final AtomicInteger credentialReads = new AtomicInteger();
        private Map<String, String> properties = Collections.emptyMap();
        private List<StorageCredential> credentials = Collections.emptyList();

        @Override
        public void initialize(Map<String, String> props) {
            this.properties = props == null ? Collections.emptyMap() : new HashMap<>(props);
        }

        @Override
        public Map<String, String> properties() {
            return properties;
        }

        @Override
        public void setCredentials(List<StorageCredential> creds) {
            this.credentials = creds == null ? Collections.emptyList() : new ArrayList<>(creds);
        }

        @Override
        public List<StorageCredential> credentials() {
            credentialReads.incrementAndGet();
            return credentials;
        }

        @Override
        public InputFile newInputFile(String path) {
            reads.incrementAndGet();
            throw new AssertionError("Unexpected local metadata read: " + path);
        }

        @Override
        public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFile(String path) {
            throw new UnsupportedOperationException();
        }
    }
}
