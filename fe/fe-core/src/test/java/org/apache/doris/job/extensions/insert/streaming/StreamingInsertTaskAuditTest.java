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

package org.apache.doris.job.extensions.insert.streaming;

import org.apache.doris.analysis.StmtType;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.insert.InsertTask;
import org.apache.doris.job.offset.Offset;
import org.apache.doris.job.offset.SourceOffsetProvider;
import org.apache.doris.job.offset.jdbc.JdbcTvfSourceOffsetProvider;
import org.apache.doris.job.offset.s3.S3EventOffset;
import org.apache.doris.job.offset.s3.S3EventSourceOffsetProvider;
import org.apache.doris.job.offset.s3.S3Offset;
import org.apache.doris.job.offset.s3.S3SourceOffsetProvider;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundTVFRelation;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.trees.expressions.functions.table.S3;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.qe.AuditLogHelper;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.resource.workloadschedpolicy.WorkloadRuntimeStatusMgr;
import org.apache.doris.thrift.TBrokerFileStatus;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

public class StreamingInsertTaskAuditTest {
    private ConnectContext previousContext;

    @BeforeEach
    public void setUp() {
        previousContext = ConnectContext.get();
        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        ctx.setStatementContext(new StatementContext());
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
        if (previousContext != null) {
            previousContext.setThreadLocalInfo();
        }
    }

    private static final String ORIGIN_URI = "s3://bucket/input/*.csv";
    private static final String RESOLVED_URI = "s3://bucket/input/{1.csv,2.csv}";
    private static final String S3_SQL = "insert into target_table select * from s3("
            + "\"uri\" = \"" + ORIGIN_URI + "\", "
            + "\"s3.secret_key\" = \"private-value\", "
            + "\"enclose\" = \"\\\"\")";

    @Test
    public void testCdcTaskDisablesInPlaceRetry() {
        StreamingInsertTask cdcTask = new StreamingInsertTask(
                1L, 2L, "", new JdbcTvfSourceOffsetProvider(), "test_db", null,
                Collections.emptyMap(), UserIdentity.ROOT, null);
        StreamingInsertTask s3Task = new StreamingInsertTask(
                1L, 3L, "", new S3SourceOffsetProvider(), "test_db", null,
                Collections.emptyMap(), UserIdentity.ROOT, null);

        Assertions.assertTrue(cdcTask.isNoRetry());
        Assertions.assertFalse(s3Task.isNoRetry());
    }

    @Test
    public void testCommitRetryRevalidatesNotificationReceipts() throws Exception {
        S3EventSourceOffsetProvider provider = Mockito.mock(S3EventSourceOffsetProvider.class);
        Mockito.when(provider.getSourceType()).thenReturn("s3");
        S3EventOffset offset = new S3EventOffset(Collections.singletonList("input/a.csv"));
        String offsetJson = offset.toSerializedJson();
        Mockito.when(provider.getCommitOffsetJson(offset, 2L, Collections.emptyList()))
                .thenReturn(offsetJson)
                .thenThrow(new IllegalStateException("S3 EVENT batch receipts expired before commit"));
        StreamingInsertTask task = new StreamingInsertTask(1L, 2L, "", provider, "test_db", null,
                Collections.emptyMap(), UserIdentity.ROOT, null);
        Deencapsulation.setField(task, "runningOffset", offset);

        Assertions.assertEquals(offsetJson, task.getCommitOffsetJson());
        Assertions.assertThrows(IllegalStateException.class, task::getCommitOffsetJson);
        Mockito.verify(provider, Mockito.times(2)).getCommitOffsetJson(offset, 2L, Collections.emptyList());
    }

    @Test
    public void testS3RunSubmitsAuditEvent() throws Exception {
        AuditEvent auditEvent = runS3Task(null);

        Assertions.assertEquals(AuditEvent.EventType.AFTER_QUERY, auditEvent.type);
        Assertions.assertEquals(StmtType.INSERT.name(), auditEvent.stmtType);
        assertResolvedBatchUri(auditEvent.stmt);
        Assertions.assertFalse(auditEvent.stmt.contains("WITH LABEL"));
        Assertions.assertFalse(auditEvent.stmt.contains("private-value"));
        Assertions.assertEquals("OK", auditEvent.state);
        Assertions.assertTrue(auditEvent.isInternal);
    }

    @Test
    public void testFailedS3RunSubmitsErrorAuditEvent() throws Exception {
        AuditEvent auditEvent = runS3Task(new RuntimeException("insert failed"));

        Assertions.assertEquals(AuditEvent.EventType.AFTER_QUERY, auditEvent.type);
        Assertions.assertEquals(StmtType.INSERT.name(), auditEvent.stmtType);
        Assertions.assertEquals("ERR", auditEvent.state);
        Assertions.assertTrue(auditEvent.errorMessage.contains("insert failed"));
        assertResolvedBatchUri(auditEvent.stmt);
        Assertions.assertFalse(auditEvent.stmt.contains("WITH LABEL"));
        Assertions.assertTrue(auditEvent.isInternal);
    }

    @Test
    public void testAuditPreservesOriginalInsertClauses() throws Exception {
        for (String target : new String[] {
                "target_table(c1)",
                "`db`.`target table` PARTITION (p0) (c1)",
                "target_table WITH LABEL old_label (c1)",
                "target_table [shuffle]",
                "target_table /* target comment */ (c1)"}) {
            AuditEvent event = runTask(null, S3_SQL.replace("target_table", target),
                    new S3SourceOffsetProvider(), new S3Offset(), true);
            Assertions.assertTrue(event.stmt.contains(target));
            Assertions.assertFalse(event.stmt.contains("WITH LABEL `1_2`"));
            assertResolvedBatchUri(event.stmt);
            Assertions.assertFalse(event.stmt.contains("private-value"));
        }
    }

    @Test
    public void testCdcRunDoesNotSubmitAuditEvent() throws Exception {
        String sql = "insert into target_table select * from cdc_stream("
                + "\"type\" = \"mysql\", \"jdbc_url\" = \"jdbc:mysql://127.0.0.1:3306\", "
                + "\"table\" = \"source_table\", \"offset\" = \"latest\")";
        runTask(null, sql, Mockito.mock(JdbcTvfSourceOffsetProvider.class), Mockito.mock(Offset.class), false);
    }

    @Test
    public void testAuditParsingFailureDoesNotFailInsert() throws Exception {
        runWithAuditPreparationFailure(true);
    }

    @Test
    public void testAuditRangeFailureDoesNotFailInsert() throws Exception {
        runWithAuditPreparationFailure(false);
    }

    private void runWithAuditPreparationFailure(boolean parserFailure) throws Exception {
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        QueryState state = new QueryState();
        Mockito.when(ctx.getState()).thenReturn(state);
        StreamingJobProperties properties = Mockito.mock(StreamingJobProperties.class);
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Mockito.when(provider.getSourceType()).thenReturn("s3");
        S3Offset offset = new S3Offset();
        Mockito.when(provider.getNextOffset(Mockito.eq(properties), Mockito.anyMap())).thenReturn(offset);
        InsertIntoTableCommand baseCommand = Mockito.mock(InsertIntoTableCommand.class);
        InsertIntoTableCommand taskCommand = Mockito.mock(InsertIntoTableCommand.class);
        Mockito.when(taskCommand.getLogicalQuery()).thenReturn(auditRelation());
        offset.setFileStatuses(batchFiles());
        Mockito.when(provider.rewriteTvfParams(Mockito.eq(baseCommand), Mockito.eq(offset), Mockito.anyLong()))
                .thenReturn(taskCommand);
        Mockito.doAnswer(invocation -> {
            state.setOk();
            return null;
        }).when(taskCommand).run(Mockito.eq(ctx), Mockito.any(StmtExecutor.class));

        try (MockedStatic<InsertTask> insertTask = Mockito.mockStatic(InsertTask.class);
                MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class);
                MockedConstruction<NereidsParser> parsers = Mockito.mockConstruction(NereidsParser.class,
                        (parser, construction) -> {
                            Mockito.when(parser.parseSingle(S3_SQL)).thenReturn(baseCommand);
                            if (parserFailure) {
                                Mockito.when(parser.parseForEncryption(Mockito.eq(S3_SQL), Mockito.anyMap()))
                                        .thenThrow(new IllegalStateException("audit parsing failed"));
                            }
                            // Otherwise leave replacements empty to exercise the range assertion.
                        });
                MockedStatic<AuditLogHelper> audit = Mockito.mockStatic(AuditLogHelper.class)) {
            insertTask.when(() -> InsertTask.makeConnectContext(UserIdentity.ROOT, "test_db")).thenReturn(ctx);
            StreamingInsertTask task = new StreamingInsertTask(1L, 2L, S3_SQL, provider, "test_db", properties,
                    ImmutableMap.of("URI", ORIGIN_URI), UserIdentity.ROOT, null);
            // A retry must not audit files from an earlier attempt after preparation fails.
            Deencapsulation.setField(task, "auditSql", "stale audit SQL from a previous attempt");
            task.before();
            Assertions.assertNull(task.getAuditSql());
            Assertions.assertEquals(2, parsers.constructed().size());
            Mockito.verify(parsers.constructed().get(0)).parseSingle(S3_SQL);
            Mockito.verify(parsers.constructed().get(1)).parseForEncryption(Mockito.eq(S3_SQL), Mockito.anyMap());
            task.run();
            Assertions.assertEquals(QueryState.MysqlStateType.OK, state.getStateType());
            Assertions.assertEquals(1, executors.constructed().size());
            Mockito.verify(baseCommand, Mockito.never()).initPlan(Mockito.any(), Mockito.any(), Mockito.anyBoolean());
            Mockito.verify(taskCommand).run(ctx, executors.constructed().get(0));
            audit.verifyNoInteractions();
        }
    }

    @Test
    public void testRewriteS3UriCaseInsensitive() {
        Map<String, String> originProperties = new HashMap<>();
        originProperties.put("URI", ORIGIN_URI);
        UnboundTVFRelation originTvf = new UnboundTVFRelation(
                new RelationId(1), "s3", new Properties(originProperties));

        S3Offset offset = new S3Offset();
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.isMaster()).thenReturn(false);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            InsertIntoTableCommand originCommand = new InsertIntoTableCommand(originTvf,
                    Optional.of("original_label"), Optional.empty(), Optional.empty());
            originCommand.setJobId(42L);
            offset.setFileStatuses(batchFiles());
            InsertIntoTableCommand rewritten = new S3SourceOffsetProvider()
                    .rewriteTvfParams(originCommand, offset, 1L);

            Map<String, String> rewrittenProperties =
                    ((LogicalTVFRelation) rewritten.getLogicalQuery()).getFunction().getTVFProperties().getMap();
            Assertions.assertEquals(Optional.of("original_label"), rewritten.getLabelName());
            Assertions.assertEquals(42L, rewritten.getJobId());
            Assertions.assertEquals(1, rewrittenProperties.size());
            Assertions.assertEquals(RESOLVED_URI, rewrittenProperties.get("URI"));
        }
    }

    @Test
    public void testExactFileRewritePreservesWithClause() {
        ConnectContext.get().setDatabase("test_db");
        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalogMgr.getCatalog(Mockito.anyString())).thenReturn(catalog);
        Mockito.when(catalog.getName()).thenReturn("internal");
        Mockito.when(env.isMaster()).thenReturn(false);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            InsertIntoTableCommand command = (InsertIntoTableCommand) new NereidsParser().parseSingle(
                    "with input as (select 1 as c) insert into target_table select * from s3(\"uri\"=\""
                            + ORIGIN_URI + "\") cross join input");
            S3Offset offset = new S3Offset();
            offset.setFileStatuses(batchFiles());
            InsertIntoTableCommand rewritten = new S3SourceOffsetProvider().rewriteTvfParams(command, offset, 1L);
            Optional<?> originalCte = Deencapsulation.getField(command, "cte");
            Optional<?> rewrittenCte = Deencapsulation.getField(rewritten, "cte");
            Assertions.assertTrue(originalCte.isPresent());
            Assertions.assertEquals(originalCte, rewrittenCte);
            List<LogicalTVFRelation> relations = rewritten.getLogicalQuery()
                    .collectToList(LogicalTVFRelation.class::isInstance);
            Assertions.assertEquals(1, relations.size());
            Assertions.assertEquals(RESOLVED_URI,
                    relations.get(0).getFunction().getTVFProperties().getMap().get("uri"));
            Assertions.assertEquals(batchFiles(),
                    Deencapsulation.getField(relations.get(0).getFunction(), "fileStatuses"));
        }
    }

    @Test
    public void testNotificationAuditUsesExactBatch() throws Exception {
        SourceOffsetProvider provider = Mockito.mock(SourceOffsetProvider.class);
        Mockito.when(provider.getSourceType()).thenReturn("s3");
        AuditEvent event = runTask(null, S3_SQL, provider,
                new S3EventOffset(Arrays.asList("input/1.csv", "input/2.csv"), batchFiles()), true);
        assertResolvedBatchUri(event.stmt);
        Assertions.assertFalse(event.stmt.contains("private-value"));
    }

    @Test
    public void testCanceledRunReleasesPreparedAuditSnapshots() throws Exception {
        StreamingInsertTask task = new StreamingInsertTask(1L, 2L, S3_SQL, new S3SourceOffsetProvider(),
                "test_db", null, Collections.emptyMap(), UserIdentity.ROOT, null);
        Deencapsulation.setField(task, "auditTvfProperties", ImmutableMap.of("uri", RESOLVED_URI));
        Deencapsulation.setField(task, "auditFileUris", Arrays.asList(batchFiles().get(0).getPath()));
        task.getIsCanceled().set(true);
        task.run();
        assertAuditSnapshotsReleased(task);
    }

    @Test
    public void testSingleFileRemainsVisibleInFinalAudit() throws Exception {
        AuditEvent event = runTask(null, S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true,
                Arrays.asList(batchFiles().get(0)), () -> { });
        Assertions.assertTrue(event.stmt.contains("s3://bucket/input/{1.csv}"), event.stmt);
        Assertions.assertFalse(event.stmt.contains("private-value"), event.stmt);
    }

    @Test
    public void testNativeQuerySuffixSpellingsRemainDistinctInFinalAudit() throws Exception {
        for (List<String> names : Arrays.asList(Arrays.asList("data?x=1;y=2.csv", "data?x=1&y=2.csv"),
                Arrays.asList("data?x=1&&y=2.csv", "data?x=1&y=2.csv"),
                Arrays.asList("data?;x=1;&y=2.csv&", "data?x=1&y=2.csv"),
                Arrays.asList("data?tag=100%.csv", "data?tag=101%.csv"),
                Arrays.asList("data?tag=literal%252F.csv", "data?tag=other%252F.csv"),
                Arrays.asList("data?tag=plus+percent%.csv", "data?tag=other+percent%.csv"),
                Arrays.asList("data?tag=space value.csv", "data?tag=space  value.csv"))) {
            List<TBrokerFileStatus> files = Arrays.asList(
                    new TBrokerFileStatus("s3://bucket/logs/" + names.get(0), false, 10, true),
                    new TBrokerFileStatus("s3://bucket/logs/" + names.get(1), false, 20, true));
            for (List<TBrokerFileStatus> batch : Arrays.asList(Arrays.asList(files.get(0)), files)) {
                for (boolean fail : Arrays.asList(false, true)) {
                    AuditEvent event = runTask(fail ? new RuntimeException("insert failed") : null,
                            S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true, batch, () -> { });
                    Assertions.assertTrue(event.stmt.contains(names.get(0).split("\\?", 2)[1]), event.stmt);
                    if (batch.size() > 1) {
                        Assertions.assertTrue(event.stmt.contains(names.get(1).split("\\?", 2)[1]), event.stmt);
                    }
                    Assertions.assertFalse(event.stmt.contains("private-value"), event.stmt);
                }
            }
        }
    }

    @Test
    public void testNotificationPreservesNativeQuerySuffixInFinalAudit() throws Exception {
        List<String> keys = Arrays.asList("logs/data?x=1;y=2.csv", "logs/data?x=1&y=2.csv");
        List<TBrokerFileStatus> files = Arrays.asList(
                new TBrokerFileStatus("s3://bucket/" + keys.get(0), false, 10, true),
                new TBrokerFileStatus("s3://bucket/" + keys.get(1), false, 20, true));
        S3EventSourceOffsetProvider provider = Mockito.mock(S3EventSourceOffsetProvider.class);
        Mockito.when(provider.getSourceType()).thenReturn("s3");
        for (boolean fail : Arrays.asList(false, true)) {
            AuditEvent event = runTask(fail ? new RuntimeException("insert failed") : null,
                    S3_SQL, provider, new S3EventOffset(keys, files), true, files, () -> { });
            Assertions.assertTrue(event.stmt.contains("x=1;y=2.csv"), event.stmt);
            Assertions.assertTrue(event.stmt.contains("x=1&y=2.csv"), event.stmt);
        }
    }

    @Test
    public void testNativeQueryCannotHideJdbcBehindFormSpaces() throws Exception {
        for (String prefix : Arrays.asList("+", "%2B", "%252B", "%25252B", "%2525252B")) {
            String path = "s3://bucket/logs/data?redirect=" + prefix
                    + "jdbc:oracle:thin:fixture/fixture-password@host";
            List<TBrokerFileStatus> files = Arrays.asList(new TBrokerFileStatus(path, false, 10, true));
            AuditEvent event = runTask(null, S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true,
                    files, () -> { });
            Assertions.assertTrue(event.stmt.contains("\"uri\" = \"*XXX\""), event.stmt);
            Assertions.assertFalse(event.stmt.contains("fixture-password"), event.stmt);
        }
    }

    @Test
    public void testNativeQueryCredentialsPreserveNonsecretSyntax() throws Exception {
        String path = "s3://fixture:fixture-userinfo@bucket/logs/data?;%74oken=fixture-token&&x=1;y=2.csv;";
        List<TBrokerFileStatus> files = Arrays.asList(new TBrokerFileStatus(path, false, 10, true));
        AuditEvent event = runTask(null, S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true,
                files, () -> { });
        // The batch renders the mask as literal glob text before SQL quoting.
        Assertions.assertTrue(event.stmt.contains(";%74oken=\\\\*XXX&&x=1;y=2.csv;"), event.stmt);
        for (String secret : Arrays.asList("fixture-userinfo", "fixture-token", "private-value")) {
            Assertions.assertFalse(event.stmt.contains(secret), event.stmt);
        }
        Assertions.assertEquals(path, files.get(0).getPath());
    }

    @Test
    public void testLiteralPercentNamesRemainDistinctInFinalAudit() throws Exception {
        for (List<String> names : Arrays.asList(Arrays.asList("100%.csv", "101%.csv"),
                Arrays.asList("literal%GG.csv", "other%GG.csv"), Arrays.asList("literal%2F.csv", "other%2F.csv"),
                Arrays.asList("literal%252F.csv", "other%252F.csv"), Arrays.asList("plus+percent%.csv", "other+percent%.csv"))) {
            List<TBrokerFileStatus> files = Arrays.asList(
                    new TBrokerFileStatus("s3://bucket/logs/" + names.get(0), false, 10, true),
                    new TBrokerFileStatus("s3://bucket/logs/" + names.get(1), false, 20, true));
            for (List<TBrokerFileStatus> batch : Arrays.asList(Arrays.asList(files.get(0)), files)) {
                for (boolean fail : Arrays.asList(false, true)) {
                    AuditEvent event = runTask(fail ? new RuntimeException("insert failed") : null,
                            S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true, batch, () -> { });
                    Assertions.assertTrue(event.stmt.contains(names.get(0)), event.stmt);
                    if (batch.size() > 1) {
                        Assertions.assertTrue(event.stmt.contains(names.get(1)), event.stmt);
                    }
                    Assertions.assertFalse(event.stmt.contains("private-value"), event.stmt);
                }
            }
        }
    }

    @Test
    public void testNotificationRetainsLiteralPercentInFinalAudit() throws Exception {
        List<TBrokerFileStatus> files = Arrays.asList(
                new TBrokerFileStatus("s3://bucket/logs/100%.csv", false, 10, true));
        S3EventSourceOffsetProvider provider = Mockito.mock(S3EventSourceOffsetProvider.class);
        Mockito.when(provider.getSourceType()).thenReturn("s3");
        for (boolean fail : Arrays.asList(false, true)) {
            AuditEvent event = runTask(fail ? new RuntimeException("insert failed") : null, S3_SQL, provider,
                    new S3EventOffset(Arrays.asList("logs/100%.csv"), files), true, files, () -> { });
            Assertions.assertTrue(event.stmt.contains("100%.csv"), event.stmt);
            Assertions.assertFalse(event.stmt.contains("private-value"), event.stmt);
        }
    }

    @Test
    public void testLiteralHashesRemainDistinctInFinalAudit() throws Exception {
        for (String stem : Arrays.asList("file", "file?version=x")) {
            List<TBrokerFileStatus> files = Arrays.asList(
                    new TBrokerFileStatus("s3://bucket/logs/" + stem + "#1.csv", false, 10, true),
                    new TBrokerFileStatus("s3://bucket/logs/" + stem + "#2.csv", false, 20, true));
            for (List<TBrokerFileStatus> batch : Arrays.asList(Arrays.asList(files.get(0)), files)) {
                for (boolean fail : Arrays.asList(false, true)) {
                    AuditEvent event = runTask(fail ? new RuntimeException("insert failed") : null,
                            S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true, batch, () -> { });
                    Assertions.assertTrue(event.stmt.contains("#1.csv"), event.stmt);
                    if (batch.size() > 1) {
                        Assertions.assertTrue(event.stmt.contains("#2.csv"), event.stmt);
                    }
                    Assertions.assertFalse(event.stmt.contains("private-value"), event.stmt);
                }
            }
        }
    }

    @Test
    public void testNotificationRetainsLiteralHashInFinalAudit() throws Exception {
        List<TBrokerFileStatus> files = Arrays.asList(
                new TBrokerFileStatus("s3://bucket/logs/file#1.csv", false, 10, true));
        S3EventSourceOffsetProvider provider = Mockito.mock(S3EventSourceOffsetProvider.class);
        Mockito.when(provider.getSourceType()).thenReturn("s3");
        AuditEvent event = runTask(null, S3_SQL, provider,
                new S3EventOffset(Arrays.asList("logs/file#1.csv"), files), true, files, () -> { });
        Assertions.assertTrue(event.stmt.contains("file#1.csv"), event.stmt);
        Assertions.assertFalse(event.stmt.contains("private-value"), event.stmt);
    }

    @Test
    public void testSelectedFileCredentialsAreMaskedInFinalAudit() throws Exception {
        List<TBrokerFileStatus> files = Arrays.asList(
                new TBrokerFileStatus("s3://fixture:fixture-userinfo@bucket/input/file#1.csv?token=fixture-token",
                        false, 10, true),
                new TBrokerFileStatus("s3://fixture:fixture-userinfo@bucket/input/file#2.csv?token=fixture-token",
                        false, 20, true));
        List<String> originalPaths = files.stream().map(TBrokerFileStatus::getPath).collect(Collectors.toList());
        AuditEvent event = runTask(null, S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true,
                files, () -> { });
        Assertions.assertTrue(event.stmt.contains("file#1.csv"), event.stmt);
        Assertions.assertTrue(event.stmt.contains("file#2.csv"), event.stmt);
        for (String secret : Arrays.asList("fixture-userinfo", "fixture-token", "private-value")) {
            Assertions.assertFalse(event.stmt.contains(secret), event.stmt);
        }
        Assertions.assertEquals(originalPaths,
                files.stream().map(TBrokerFileStatus::getPath).collect(Collectors.toList()));
    }

    @Test
    public void testSignedSelectedFileRemainsMasked() throws Exception {
        List<TBrokerFileStatus> files = Arrays.asList(new TBrokerFileStatus(
                "s3://bucket/input/file#1.csv?X-Amz-Signature=fixture-signature", false, 10, true));
        AuditEvent event = runTask(null, S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true,
                files, () -> { });
        Assertions.assertFalse(event.stmt.contains("fixture-signature"), event.stmt);
        Assertions.assertTrue(event.stmt.contains("\"uri\" = \"*XXX\""), event.stmt);
    }

    @Test
    public void testLiteralSelectedFileNamesRemainVisible() throws Exception {
        List<TBrokerFileStatus> files = Arrays.asList(
                new TBrokerFileStatus("s3://bucket/input/comma,a.csv", false, 10, true),
                new TBrokerFileStatus("s3://bucket/input/brace{b}.csv", false, 20, true),
                new TBrokerFileStatus("s3://bucket/input/bracket[b].csv", false, 30, true),
                new TBrokerFileStatus("s3://bucket/input/back\\slash.csv", false, 40, true),
                new TBrokerFileStatus("s3://bucket/input/with space.csv", false, 50, true));
        for (List<TBrokerFileStatus> batch : Arrays.asList(Arrays.asList(files.get(0)), files)) {
            AuditEvent event = runTask(null, S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true,
                    batch, () -> { });
            Assertions.assertTrue(event.stmt.contains("comma"), event.stmt);
            if (batch.size() > 1) {
                for (String part : Arrays.asList("brace", "bracket", "back", "slash.csv", "with space.csv")) {
                    Assertions.assertTrue(event.stmt.contains(part), event.stmt);
                }
            }
            Assertions.assertFalse(event.stmt.contains("private-value"), event.stmt);
        }
    }

    @Test
    public void testUnreliableSelectedLocationsRemainMasked() throws Exception {
        for (String path : Arrays.asList("unknown://fixture:fixture-password@host/file.csv",
                "s3://bucket/input/file.csv,https://fixture:fixture-password@host/other.csv",
                "s3://bucket/input/file.csv,//fixture:fixture-password@host/other.csv",
                "s3://bucket/input/file.csv?redirect=https%3A%2F%2Ffixture%3Afixture-password%40host",
                "s3://bucket/input/file.csv?redirect=https%3A%2F%2Ffixture:fixture-password@host%",
                "s3://bucket/input/file.csv?redirect=https%253A%252F%252Ffixture:fixture-password%2540host%",
                "s3://bucket/input/file.csv?redirect=https%2525253A%2525252F%2525252Ffixture:fixture-password@host",
                "s3://bucket/input/file.csv?;x=1&&X-Amz-Signature=fixture-password;")) {
            List<TBrokerFileStatus> files = Arrays.asList(new TBrokerFileStatus(path, false, 10, true));
            AuditEvent event = runTask(null, S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true,
                    files, () -> { });
            Assertions.assertTrue(event.stmt.contains("\"uri\" = \"*XXX\""), event.stmt);
            Assertions.assertFalse(event.stmt.contains("fixture-password"), event.stmt);
        }
    }

    @Test
    public void testFinalAuditUsesTheLatestNamePolicy() throws Exception {
        String original = Config.datasource_sensitive_property_pattern;
        try {
            Config.datasource_sensitive_property_pattern = "(?!)";
            AuditEvent event = runTask(null, S3_SQL, new S3SourceOffsetProvider(), new S3Offset(), true,
                    batchFiles(), () -> Config.datasource_sensitive_property_pattern = "uri|enclose");
            Assertions.assertTrue(event.stmt.contains("\"uri\" = \"*XXX\""), event.stmt);
            Assertions.assertTrue(event.stmt.contains("\"enclose\" = \"*XXX\""), event.stmt);
            Assertions.assertFalse(event.stmt.contains("private-value"), event.stmt);
        } finally {
            Config.datasource_sensitive_property_pattern = original;
        }
    }

    private static LogicalTVFRelation auditRelation() {
        return auditRelation(batchFiles());
    }

    private static LogicalTVFRelation auditRelation(List<TBrokerFileStatus> files) {
        Map<String, String> properties = ImmutableMap.of(
                "uri", S3SourceOffsetProvider.buildFileListUri(files),
                "s3.secret_key", "private-value", "enclose", "\"");
        return new LogicalTVFRelation(new RelationId(1), S3.withFiles(new Properties(properties), files),
                ImmutableList.of());
    }

    private void assertResolvedBatchUri(String stmt) {
        // Final audit events must retain the selected files, after sanitizing each location independently.
        Assertions.assertTrue(stmt.contains(RESOLVED_URI), stmt);
        Assertions.assertFalse(stmt.contains(ORIGIN_URI), stmt);
    }

    private static void assertAuditSnapshotsReleased(StreamingInsertTask task) {
        // Task history outlives the attempt and must not retain its temporary audit batch.
        Assertions.assertNull(Deencapsulation.getField(task, "auditTvfProperties"));
        Assertions.assertNull(Deencapsulation.getField(task, "auditFileUris"));
    }

    private static List<TBrokerFileStatus> batchFiles() {
        return Arrays.asList(new TBrokerFileStatus("s3://bucket/input/1.csv", false, 10, true),
                new TBrokerFileStatus("s3://bucket/input/2.csv", false, 20, true));
    }

    private AuditEvent runS3Task(RuntimeException commandFailure) throws Exception {
        S3Offset offset = new S3Offset();
        return runTask(commandFailure, S3_SQL, new S3SourceOffsetProvider(), offset, true);
    }

    private AuditEvent runTask(RuntimeException commandFailure, String sql,
            SourceOffsetProvider offsetProvider, Offset offset, boolean expectAudit) throws Exception {
        return runTask(commandFailure, sql, offsetProvider, offset, expectAudit, batchFiles(), () -> { });
    }

    private AuditEvent runTask(RuntimeException commandFailure, String sql,
            SourceOffsetProvider offsetProvider, Offset offset, boolean expectAudit,
            List<TBrokerFileStatus> files, Runnable beforeRun) throws Exception {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getSqlCacheManager()).thenReturn(new NereidsSqlCacheManager());
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        WorkloadRuntimeStatusMgr statusMgr = Mockito.mock(WorkloadRuntimeStatusMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalogMgr.getCatalog(Mockito.anyString())).thenReturn(catalog);
        Mockito.when(catalog.getName()).thenReturn("internal");
        Mockito.when(env.getWorkloadRuntimeStatusMgr()).thenReturn(statusMgr);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            ConnectContext ctx = InsertTask.makeConnectContext(UserIdentity.ROOT, "test_db");
            ctx.getState().setOk();
            InsertIntoTableCommand command = Mockito.mock(InsertIntoTableCommand.class);
            if (expectAudit) {
                Mockito.when(command.getLogicalQuery()).thenReturn(auditRelation(files));
            }
            AtomicLong commandStartTime = new AtomicLong();
            Mockito.doAnswer(invocation -> {
                commandStartTime.set(ctx.getStartTime());
                if (commandFailure != null) {
                    throw commandFailure;
                }
                return null;
            }).when(command).run(Mockito.eq(ctx), Mockito.any(StmtExecutor.class));

            LogicalPlanAdapter parsedStmt = new LogicalPlanAdapter(
                    new NereidsParser().parseSingle(sql), new StatementContext());
            StmtExecutor executor = Mockito.mock(StmtExecutor.class);
            Mockito.when(executor.getAuditStatisticsBackendIds()).thenReturn(java.util.Collections.emptySet());
            Mockito.when(executor.getParsedStmt()).thenReturn(parsedStmt);
            Mockito.when(executor.getSummaryProfile()).thenReturn(Mockito.mock(SummaryProfile.class));
            ctx.setExecutor(executor);

            StreamingInsertTask task = new StreamingInsertTask(
                    1L, 2L, sql, offsetProvider, "test_db", null,
                    ImmutableMap.of("URI", ORIGIN_URI, "s3.secret_key", "private-value", "enclose", "\""),
                    UserIdentity.ROOT, null);
            Deencapsulation.setField(task, "ctx", ctx);
            Deencapsulation.setField(task, "taskCommand", command);
            Deencapsulation.setField(task, "stmtExecutor", executor);
            Deencapsulation.setField(task, "runningOffset", offset);
            if (expectAudit) {
                String preparedAuditSql = Deencapsulation.invoke(task, "buildAuditSql");
                Deencapsulation.setField(task, "auditSql", preparedAuditSql);
            }

            beforeRun.run();
            if (commandFailure == null) {
                task.run();
            } else {
                Assertions.assertThrows(JobException.class, task::run);
            }
            assertAuditSnapshotsReleased(task);

            if (!expectAudit) {
                Mockito.verify(statusMgr, Mockito.never())
                        .submitFinishQueryToAudit(Mockito.any(AuditEvent.class));
                return null;
            }
            ArgumentCaptor<AuditEvent> auditEventCaptor = ArgumentCaptor.forClass(AuditEvent.class);
            Mockito.verify(statusMgr).submitFinishQueryToAudit(auditEventCaptor.capture());
            AuditEvent auditEvent = auditEventCaptor.getValue();
            Assertions.assertTrue(commandStartTime.get() > 0);
            Assertions.assertEquals(commandStartTime.get(), auditEvent.timestamp);
            return auditEvent;
        } finally {
            ConnectContext.remove();
        }
    }
}
