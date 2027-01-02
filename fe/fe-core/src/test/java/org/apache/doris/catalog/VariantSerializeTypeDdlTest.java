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

package org.apache.doris.catalog;

import org.apache.doris.common.Config;
import org.apache.doris.common.io.Text;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.types.ConnectorComputeVariantType;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.persist.CreateTableInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.TableAddOrDropColumnsInfo;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.proto.OlapFile.VariantSerializeTypePB;
import org.apache.doris.thrift.TVariantSerializeType;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;

/**
 * The serialize type is internal: DDL creates V2 variant columns and cannot state it, and only metadata older than
 * the field is V1. MODIFY COLUMN keeps what a column is stored with; a created column does not inherit it.
 */
public class VariantSerializeTypeDdlTest extends TestWithFeService {
    private static final String COUNT_ZERO = "VARIANT<PROPERTIES(\"variant_max_subcolumns_count\" = \"0\")>";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("variant_serialize_type");
        connectContext.setDatabase("variant_serialize_type");
    }

    // DDL cannot create a V1 column, so the metadata is rewritten to what an old image reads as.
    private OlapTable createTableWithOldColumn(String name) throws Exception {
        createTable("CREATE TABLE variant_serialize_type." + name + " (k INT, v " + COUNT_ZERO + ") "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException(name);
        Column column = table.getColumn("v");
        Assertions.assertEquals(TVariantSerializeType.V2, column.getVariantSerializeType());
        column.setType(((VariantType) column.getType()).withSerializeType(TVariantSerializeType.V1));
        return table;
    }

    @Test
    public void testOldJournalDefaultsVariantSerializeTypeToV1() throws Exception {
        OlapTable table = createTableWithOldColumn("t_old_journal_variant");
        OlapTable restored = readLegacyCreateTableJournal(table);
        assertStorageSerializeType(restored.getColumn("v"), TVariantSerializeType.V1,
                VariantSerializeTypePB.VARIANT_SERIALIZE_V1);
        Assertions.assertNull(restored.getColumn("new_v"));
    }

    @Test
    public void testAddColumnJournalReplayKeepsOldAndNewVariantSerializeTypes() throws Exception {
        OlapTable table = createTableWithOldColumn("t_add_column_journal_variant");
        OlapTable legacyTable = readLegacyCreateTableJournal(table);
        String sql = "ALTER TABLE t_add_column_journal_variant ADD COLUMN new_v " + COUNT_ZERO;
        alterTableSync(sql);
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("variant_serialize_type");
        TableAddOrDropColumnsInfo info = new TableAddOrDropColumnsInfo(
                sql, db.getId(), table.getId(), table.getBaseIndexId(),
                Collections.singletonMap(table.getBaseIndexId(),
                        new LinkedList<>(table.getSchemaByIndexId(table.getBaseIndexId()))),
                Collections.singletonMap(legacyTable.getBaseIndexId(),
                        legacyTable.getSchemaByIndexId(legacyTable.getBaseIndexId())),
                table.getIndexNameToId(), table.getIndexes(), Env.getCurrentEnv().getNextId());
        JournalEntity journal = new JournalEntity();
        journal.setOpCode(OperationType.OP_MODIFY_TABLE_LIGHT_SCHEMA_CHANGE);
        journal.setData(info);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            journal.write(out);
        }
        JournalEntity restoredJournal = new JournalEntity();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            restoredJournal.readFields(in);
        }

        // Replay the post-upgrade ADD COLUMN record against the table loaded from the old journal.
        db.unregisterTable(table.getId());
        Assertions.assertTrue(db.registerTable(legacyTable));
        Assertions.assertNull(legacyTable.getColumn("new_v"));
        EditLog.loadJournal(Env.getCurrentEnv(), 1L, restoredJournal);
        assertStorageSerializeType(legacyTable.getColumn("v"), TVariantSerializeType.V1,
                VariantSerializeTypePB.VARIANT_SERIALIZE_V1);
        assertStorageSerializeType(legacyTable.getColumn("new_v"), TVariantSerializeType.V2,
                VariantSerializeTypePB.VARIANT_SERIALIZE_V2);
    }

    private OlapTable readLegacyCreateTableJournal(OlapTable table) throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("variant_serialize_type");
        String json = GsonUtils.GSON.toJson(new CreateTableInfo(db.getFullName(), db.getId(), table));
        String v1 = "\"variantSerializeType\":\"V1\"";
        Assertions.assertTrue(json.contains(v1));
        // The old record predates this field and contains no post-upgrade V2 column.
        String oldJson = json.replace("," + v1, "").replace(v1 + ",", "");
        Assertions.assertFalse(oldJson.contains("variantSerializeType"));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            Text.writeString(out, oldJson);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (OlapTable) CreateTableInfo.read(in).getTable();
        }
    }

    private void assertStorageSerializeType(Column column, TVariantSerializeType thrift,
            VariantSerializeTypePB proto) throws Exception {
        Assertions.assertEquals(0, column.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(thrift, column.getVariantSerializeType());
        Assertions.assertEquals(thrift, ColumnToThrift.toThrift(column).getVariantSerializeType());
        Assertions.assertEquals(proto,
                ColumnToProtobuf.toPb(column, Collections.emptySet(), Collections.emptyList())
                        .getVariantSerializeType());
    }

    @Test
    public void testPrintedDdlReplaysOldColumnAsV2() throws Exception {
        OlapTable table = createTableWithOldColumn("t_replay");
        List<String> createTableStmt = Lists.newArrayList();
        Env.getDdlStmt(table, createTableStmt, null, null, false, true, -1L);
        // the DDL shows the stored serialize type in a comment, which the parser skips
        Assertions.assertTrue(createTableStmt.get(0).contains("> /* variant_serialize_type = v1 */ NULL"),
                createTableStmt.get(0));
        List<ColumnDefinition> columns = ((CreateTableCommand) new NereidsParser().parseSingle(createTableStmt.get(0)))
                .getCreateTableInfo().getColumnDefinitions();
        Assertions.assertEquals(TVariantSerializeType.V2,
                ((org.apache.doris.nereids.types.VariantType) columns.get(1).getType()).getVariantSerializeType());
    }

    @Test
    public void testPrintedDdlShowsSerializeTypeOfNewColumn() throws Exception {
        createTable("CREATE TABLE variant_serialize_type.t_print_v2 (k INT, v " + COUNT_ZERO + ") "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_print_v2");
        List<String> createTableStmt = Lists.newArrayList();
        Env.getDdlStmt(table, createTableStmt, null, null, false, true, -1L);
        Assertions.assertTrue(createTableStmt.get(0).contains("> /* variant_serialize_type = v2 */ NULL"),
                createTableStmt.get(0));
    }

    @Test
    public void testModifyColumnKeepsStoredSerializeType() throws Exception {
        OlapTable table = createTableWithOldColumn("t_modify");
        // the restated definition parses as V2
        alterTableSync("ALTER TABLE t_modify MODIFY COLUMN v " + COUNT_ZERO + " COMMENT 'kept'");
        Assertions.assertEquals("kept", table.getColumn("v").getComment());
        Assertions.assertEquals(TVariantSerializeType.V1, table.getColumn("v").getVariantSerializeType());
    }

    @Test
    public void testModifyColumnKeepsTypedPathsToSparse() throws Exception {
        // variant_enable_typed_paths_to_sparse = true comes only from the internal session variable, which the
        // parser reads with debug points enabled, and a restated definition cannot state it
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        try {
            Config.enable_debug_points = true;
            connectContext.getSessionVariable().defaultEnableTypedPathsToSparse = true;
            createTable("CREATE TABLE variant_serialize_type.t_typed_sparse (k INT, v VARIANT) "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        } finally {
            Config.enable_debug_points = originalEnableDebugPoints;
            connectContext.getSessionVariable().defaultEnableTypedPathsToSparse = false;
        }
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_typed_sparse");
        Assertions.assertTrue(table.getColumn("v").getVariantEnableTypedPathsToSparse());
        alterTableSync("ALTER TABLE t_typed_sparse MODIFY COLUMN v VARIANT COMMENT 'kept'");
        Assertions.assertEquals("kept", table.getColumn("v").getComment());
        Assertions.assertTrue(table.getColumn("v").getVariantEnableTypedPathsToSparse());
    }

    // The variant column that CTAS creates from the query.
    private org.apache.doris.nereids.types.VariantType ctasVariantType(String sql) {
        CreateTableCommand command = (CreateTableCommand) new NereidsParser().parseSingle(sql);
        connectContext.setStatementContext(new StatementContext());
        command.validateCreateTableAsSelect(connectContext, command.getCtasQuery().get());
        List<ColumnDefinition> columns = command.getCreateTableInfo().getColumnDefinitions();
        return (org.apache.doris.nereids.types.VariantType) columns.get(1).getType();
    }

    @Test
    public void testCtasOfOldColumnCreatesV2() throws Exception {
        createTableWithOldColumn("t_ctas_source");
        org.apache.doris.nereids.types.VariantType type = ctasVariantType(
                "CREATE TABLE t_ctas DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT * FROM t_ctas_source");
        Assertions.assertEquals(TVariantSerializeType.V2, type.getVariantSerializeType());
        // the new column keeps the count, so its 0 extracts no dynamic path
        Assertions.assertEquals(0, type.getVariantMaxSubcolumnsCount());
    }

    @Test
    public void testCtasOfVariantExpressionUsesDefaultCount() {
        // an unbound VARIANT compute expression adopts the default subcolumn limit alongside V2
        org.apache.doris.nereids.types.VariantType type = ctasVariantType(
                "CREATE TABLE t_ctas_expr DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT 1 AS k, parse_to_variant('{\"a\": 1}') AS v");
        Assertions.assertEquals(TVariantSerializeType.V2, type.getVariantSerializeType());
        Assertions.assertEquals(2048, type.getVariantMaxSubcolumnsCount());

        // an explicit CAST to count=0 keeps count=0
        org.apache.doris.nereids.types.VariantType explicitZero = ctasVariantType(
                "CREATE TABLE t_ctas_expr_zero DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT 1 AS k, CAST('{\"a\": 1}' AS " + COUNT_ZERO + ") AS v");
        Assertions.assertEquals(TVariantSerializeType.V2, explicitZero.getVariantSerializeType());
        Assertions.assertEquals(0, explicitZero.getVariantMaxSubcolumnsCount());
    }

    @Test
    public void testCtasOfNewColumnKeepsCountZero() throws Exception {
        createTable("CREATE TABLE variant_serialize_type.t_ctas_new_source (k INT, v " + COUNT_ZERO + ") "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        // a count of 0 that a new column states means no dynamic path, and the copy keeps it
        org.apache.doris.nereids.types.VariantType type = ctasVariantType(
                "CREATE TABLE t_ctas_new DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT * FROM t_ctas_new_source");
        Assertions.assertEquals(TVariantSerializeType.V2, type.getVariantSerializeType());
        Assertions.assertEquals(0, type.getVariantMaxSubcolumnsCount());
    }

    @Test
    public void testCtasOfNestedGroupAndDocSubPathUsesFreshDefaults() throws Exception {
        // Whole-column CTAS from a NestedGroup source preserves NestedGroup (count=0, V2),
        // whereas pruned or unpruned sub-path extraction resets to fresh default storage properties
        // without leaking parent NestedGroup, docMode, shardCount, or templates.
        createTable("CREATE TABLE variant_serialize_type.t_ng_src "
                + "(k INT, v VARIANT<PROPERTIES(\"variant_enable_nested_group\"=\"true\")>) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1', 'variant_escape_dots_in_keys'='false')");
        createTable("CREATE TABLE variant_serialize_type.t_doc_src "
                + "(k INT, v VARIANT<'t':INT, PROPERTIES(\"variant_enable_doc_mode\"=\"true\", "
                + "\"variant_max_subcolumns_count\"=\"0\", \"variant_doc_hash_shard_count\"=\"8\", "
                + "\"variant_doc_materialization_min_rows\"=\"50\")>) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1', 'variant_escape_dots_in_keys'='false')");
        OlapTable docTable = (OlapTable) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_doc_src");
        SlotReference prunedDocSubPath = SlotReference.fromColumn(
                new ExprId(1), docTable, docTable.getColumn("v"), ImmutableList.of("t_doc_src"))
                .withSubPath(ImmutableList.of("profile"));
        org.apache.doris.nereids.types.VariantType prunedResolved =
                (org.apache.doris.nereids.types.VariantType) org.apache.doris.nereids.types.VariantType
                        .resolveForNewColumn(prunedDocSubPath, connectContext, false);
        Assertions.assertEquals(2048, prunedResolved.getVariantMaxSubcolumnsCount());
        Assertions.assertFalse(prunedResolved.getEnableVariantDocMode());
        Assertions.assertEquals(0, prunedResolved.getVariantDocShardCount());
        Assertions.assertEquals(0L, prunedResolved.getvariantDocMaterializationMinRows());
        Assertions.assertTrue(prunedResolved.getPredefinedFields().isEmpty());
        Assertions.assertEquals(TVariantSerializeType.V2, prunedResolved.getVariantSerializeType());

        String prevDisableRules = String.join(",", connectContext.getSessionVariable().getDisableNereidsRuleNames());
        try {
            connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
            org.apache.doris.nereids.types.VariantType wholeNg = ctasVariantType(
                    "CREATE TABLE t_ng_whole DISTRIBUTED BY HASH(k) BUCKETS 1 "
                            + "PROPERTIES ('replication_num'='1') "
                            + "AS SELECT k, v FROM t_ng_src");
            Assertions.assertTrue(wholeNg.getEnableNestedGroup());
            Assertions.assertEquals(0, wholeNg.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(TVariantSerializeType.V2, wholeNg.getVariantSerializeType());

            org.apache.doris.nereids.types.VariantType ngSubPath = ctasVariantType(
                    "CREATE TABLE t_ng_subpath DISTRIBUTED BY HASH(k) BUCKETS 1 "
                            + "PROPERTIES ('replication_num'='1') "
                            + "AS SELECT k, v['profile'] AS pv FROM t_ng_src");
            Assertions.assertFalse(ngSubPath.getEnableNestedGroup());
            Assertions.assertEquals(2048, ngSubPath.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(TVariantSerializeType.V2, ngSubPath.getVariantSerializeType());

            createTable("CREATE TABLE variant_serialize_type.t_ng_dst "
                    + "(k INT, pv " + ngSubPath.toSql() + ", ng_v " + wholeNg.toSql() + ") "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
            alterTableSync("ALTER TABLE t_ng_dst MODIFY COLUMN pv " + ngSubPath.toSql() + " COMMENT 'updated'");
            alterTableSync("ALTER TABLE t_ng_dst MODIFY COLUMN ng_v " + wholeNg.toSql() + " COMMENT 'updated'");
        } finally {
            connectContext.getSessionVariable().setDisableNereidsRules(prevDisableRules);
        }
    }

    private MTMV createMvOfOldColumn(String name) throws Exception {
        createTableWithOldColumn(name + "_source");
        createMvByNereids("CREATE MATERIALIZED VIEW " + name + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                + "AS SELECT k, v, v['a'] AS va, parse_to_variant(CAST(v AS STRING)) AS pv FROM " + name + "_source");
        return (MTMV) Env.getCurrentInternalCatalog().getDbOrMetaException("variant_serialize_type")
                .getTableOrMetaException(name);
    }

    @Test
    public void testMvStoresComputedVariantAsV2() throws Exception {
        MTMV mv = createMvOfOldColumn("mv_columns");
        // a direct managed-table VARIANT column keeps its type
        Assertions.assertEquals(TVariantSerializeType.V1, mv.getColumn("v").getVariantSerializeType());
        // both a subpath and an unbound compute expression adopt fresh default storage properties (2048, V2)
        Assertions.assertEquals(TVariantSerializeType.V2, mv.getColumn("va").getVariantSerializeType());
        Assertions.assertEquals(2048, ((VariantType) mv.getColumn("va").getType()).getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(TVariantSerializeType.V2, mv.getColumn("pv").getVariantSerializeType());
        Assertions.assertEquals(2048, ((VariantType) mv.getColumn("pv").getType()).getVariantMaxSubcolumnsCount());
    }

    @Test
    public void testUnifiedDerivedColumnInferenceAcrossCtasSyncMvMtmvAndTvf() throws Exception {
        // 1. Unpruned ElementAt in CTAS (parse_to_variant['a'], coalesce['a']) gets default 2048, V2.
        createTable("CREATE TABLE variant_serialize_type.t_unified_src ("
                + "k INT, s STRING, "
                + "a VARIANT<'x':INT, PROPERTIES(\"variant_max_subcolumns_count\"=\"0\")>, "
                + "b VARIANT<'y':INT, PROPERTIES(\"variant_max_subcolumns_count\"=\"0\")>) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        org.apache.doris.nereids.types.VariantType parseSub = ctasVariantType(
                "CREATE TABLE t_parse_sub DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT k, parse_to_variant(s)['a'] AS v FROM t_unified_src");
        Assertions.assertEquals(2048, parseSub.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(TVariantSerializeType.V2, parseSub.getVariantSerializeType());

        org.apache.doris.nereids.types.VariantType coalesceSub = ctasVariantType(
                "CREATE TABLE t_coalesce_sub DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT k, coalesce(a, b)['a'] AS v FROM t_unified_src");
        Assertions.assertEquals(2048, coalesceSub.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(TVariantSerializeType.V2, coalesceSub.getVariantSerializeType());

        // 2. ConnectorComputeVariantType (external catalog) and non-managed TVF SlotReference (e.g. local/s3 TVF
        // whose catalog VariantType has count=0, V1) both resolve to default 2048, V2, including under ElementAt
        // and Coalesce.
        SlotReference extSlot = SlotReference.of("ext_v", ConnectorComputeVariantType.INSTANCE);
        Expression extSub = TypeCoercionUtils.processBoundFunction(
                new ElementAt(extSlot, new VarcharLiteral("a")));
        for (Expression expr : List.of(extSlot, extSub)) {
            org.apache.doris.nereids.types.VariantType resolved =
                    (org.apache.doris.nereids.types.VariantType) org.apache.doris.nereids.types.VariantType
                            .resolveForNewColumn(expr, connectContext, false);
            Assertions.assertEquals(2048, resolved.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(TVariantSerializeType.V2, resolved.getVariantSerializeType());
        }

        TableIf tvfTable = Mockito.mock(TableIf.class);
        Mockito.when(tvfTable.isManagedTable()).thenReturn(false);
        Column tvfCol = new Column("tvf_v", new VariantType(
                Lists.newArrayList(), 0, false, 10000, 0, false, 0L, 0, false, TVariantSerializeType.V1));
        SlotReference tvfSlot = SlotReference.fromColumn(new ExprId(2), tvfTable, tvfCol, ImmutableList.of("tvf"));
        Expression tvfCoalesce = TypeCoercionUtils.processBoundFunction(new Coalesce(tvfSlot, tvfSlot));
        for (Expression expr : List.of(tvfSlot, tvfCoalesce)) {
            org.apache.doris.nereids.types.VariantType resolved =
                    (org.apache.doris.nereids.types.VariantType) org.apache.doris.nereids.types.VariantType
                            .resolveForNewColumn(expr, connectContext, true);
            Assertions.assertEquals(2048, resolved.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(TVariantSerializeType.V2, resolved.getVariantSerializeType());
        }

        // 3. Same-property coalesce / CASE WHEN / UNION ALL and pruned CTE / UNION ALL sub-paths all resolve
        // to fresh default 2048, V2 without leaking count=0, templates, or impersonating managed root columns.
        createTable("CREATE TABLE variant_serialize_type.t_pruned_src ("
                + "k INT, "
                + "a VARIANT<'x':INT, PROPERTIES(\"variant_max_subcolumns_count\"=\"0\")>, "
                + "b VARIANT<'x':INT, PROPERTIES(\"variant_max_subcolumns_count\"=\"0\")>) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1', 'variant_escape_dots_in_keys'='false')");
        String prevDisableRules = String.join(",", connectContext.getSessionVariable().getDisableNereidsRuleNames());
        try {
            connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
            for (String sql : List.of(
                    "CREATE TABLE t_same_coalesce DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                            + "AS SELECT k, coalesce(a, b) AS v FROM t_pruned_src",
                    "CREATE TABLE t_same_case DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                            + "AS SELECT k, CASE WHEN k > 0 THEN a ELSE b END AS v FROM t_pruned_src",
                    "CREATE TABLE t_same_union DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                            + "AS SELECT k, a AS v FROM t_pruned_src UNION ALL SELECT k, b AS v FROM t_pruned_src",
                    "CREATE TABLE t_cte_sub DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                            + "AS WITH cte AS (SELECT k, a['sub'] AS va FROM t_pruned_src) "
                            + "SELECT c1.k, c1.va FROM cte c1 JOIN cte c2 ON c1.k = c2.k",
                    "CREATE TABLE t_union_sub DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                            + "AS SELECT u.k, u.a['sub'] AS va FROM "
                            + "(SELECT k, a FROM t_pruned_src UNION ALL SELECT k, b FROM t_pruned_src) u")) {
                org.apache.doris.nereids.types.VariantType inferred = ctasVariantType(sql);
                Assertions.assertEquals(2048, inferred.getVariantMaxSubcolumnsCount(), sql);
                Assertions.assertTrue(inferred.getPredefinedFields().isEmpty(), sql);
                Assertions.assertEquals(TVariantSerializeType.V2, inferred.getVariantSerializeType(), sql);
            }
        } finally {
            connectContext.getSessionVariable().setDisableNereidsRules(prevDisableRules);
        }

        // 4. Sync MV and Async MTMV agree with CTAS: direct managed column keeps source type (including templates),
        // v['a'] gets 2048 + empty predefinedFields, and explicit CAST(... AS VARIANT<'t':INT, count=5>) preserves
        // both count=5 and its SQL-declared 't':INT template across CTAS, Sync MV, and Async MTMV.
        org.apache.doris.nereids.types.VariantType ctasCast = ctasVariantType(
                "CREATE TABLE t_ctas_cast DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') AS "
                        + "SELECT k, CAST(s AS VARIANT<'t':INT, PROPERTIES(\"variant_max_subcolumns_count\"=\"5\")>)"
                        + " AS v_cast FROM t_unified_src");
        Assertions.assertEquals(5, ctasCast.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(1, ctasCast.getPredefinedFields().size());
        Assertions.assertEquals(TVariantSerializeType.V2, ctasCast.getVariantSerializeType());

        createMv("CREATE MATERIALIZED VIEW sync_mv_unified AS "
                + "SELECT k as k1, a as va_root, a['sub'] as va_sub, "
                + "CAST(s AS VARIANT<'t':INT, PROPERTIES(\"variant_max_subcolumns_count\"=\"5\")>) as v_cast "
                + "FROM t_unified_src ORDER BY k");
        OlapTable baseTbl = (OlapTable) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_unified_src");
        long syncMvIdxId = baseTbl.getIndexIdByName("sync_mv_unified");
        List<Column> syncCols = baseTbl.getSchemaByIndexId(syncMvIdxId);
        VariantType syncRoot = (VariantType) syncCols.get(1).getType();
        VariantType syncSub = (VariantType) syncCols.get(2).getType();
        VariantType syncCast = (VariantType) syncCols.get(3).getType();
        Assertions.assertEquals(0, syncRoot.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(1, syncRoot.getPredefinedFields().size());
        Assertions.assertEquals(2048, syncSub.getVariantMaxSubcolumnsCount());
        Assertions.assertTrue(syncSub.getPredefinedFields().isEmpty());
        Assertions.assertEquals(TVariantSerializeType.V2, syncSub.getVariantSerializeType());
        Assertions.assertEquals(5, syncCast.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(1, syncCast.getPredefinedFields().size());
        Assertions.assertEquals(TVariantSerializeType.V2, syncCast.getVariantSerializeType());

        createMvByNereids("CREATE MATERIALIZED VIEW async_mv_unified BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') AS "
                + "SELECT k, a AS va_root, a['sub'] AS va_sub, "
                + "CAST(s AS VARIANT<'t':INT, PROPERTIES(\"variant_max_subcolumns_count\"=\"5\")>) AS v_cast "
                + "FROM t_unified_src");
        MTMV asyncMv = (MTMV) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("async_mv_unified");
        VariantType asyncRoot = (VariantType) asyncMv.getColumn("va_root").getType();
        VariantType asyncSub = (VariantType) asyncMv.getColumn("va_sub").getType();
        VariantType asyncCast = (VariantType) asyncMv.getColumn("v_cast").getType();
        Assertions.assertEquals(0, asyncRoot.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(1, asyncRoot.getPredefinedFields().size());
        Assertions.assertEquals(2048, asyncSub.getVariantMaxSubcolumnsCount());
        Assertions.assertTrue(asyncSub.getPredefinedFields().isEmpty());
        Assertions.assertEquals(5, asyncCast.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(1, asyncCast.getPredefinedFields().size());
        try {
            Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(asyncMv,
                    MTMVPlanUtil.createMTMVContext(asyncMv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        // 5. V2-forwarding window/aggregate/scalar expressions (first_value, last_value, any_value, 1-arg coalesce)
        // over a count=0 + template V2 column reset to default storage properties (2048, V2, empty templates) in
        // both CTAS and Async MTMV, while CTE forwarding of a direct column or explicit CAST keeps its intent.
        for (String sql : List.of(
                "CREATE TABLE t_win_fv DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT k, first_value(a) OVER (ORDER BY k) AS fv FROM t_unified_src",
                "CREATE TABLE t_win_lv DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT k, last_value(a) OVER (ORDER BY k) AS lv FROM t_unified_src",
                "CREATE TABLE t_agg_any DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT k, any_value(a) AS av FROM t_unified_src GROUP BY k",
                "CREATE TABLE t_coalesce_1 DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT k, coalesce(a) AS cv FROM t_unified_src")) {
            org.apache.doris.nereids.types.VariantType inferred = ctasVariantType(sql);
            Assertions.assertEquals(2048, inferred.getVariantMaxSubcolumnsCount(), sql);
            Assertions.assertTrue(inferred.getPredefinedFields().isEmpty(), sql);
            Assertions.assertEquals(TVariantSerializeType.V2, inferred.getVariantSerializeType(), sql);
        }
        org.apache.doris.nereids.types.VariantType winFvType = ctasVariantType(
                "CREATE TABLE t_win_modify DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT k, first_value(a) OVER (ORDER BY k) AS fv FROM t_unified_src");
        createTable("CREATE TABLE variant_serialize_type.t_win_modify (k INT, fv " + winFvType.toSql() + ") "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        alterTableSync("ALTER TABLE t_win_modify MODIFY COLUMN fv " + winFvType.toSql() + " COMMENT 'updated'");

        org.apache.doris.nereids.types.VariantType cteRoot = ctasVariantType(
                "CREATE TABLE t_cte_root DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS WITH cte AS (SELECT k, a AS va FROM t_unified_src) "
                        + "SELECT c1.k, c1.va FROM cte c1 JOIN cte c2 ON c1.k = c2.k");
        Assertions.assertEquals(0, cteRoot.getVariantMaxSubcolumnsCount());
        Assertions.assertTrue(cteRoot.getPredefinedFields().isEmpty());
        Assertions.assertEquals(TVariantSerializeType.V2, cteRoot.getVariantSerializeType());

        org.apache.doris.nereids.types.VariantType cteCast = ctasVariantType(
                "CREATE TABLE t_cte_cast DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS WITH cte AS (SELECT k, CAST(s AS VARIANT<'t':INT, "
                        + "PROPERTIES(\"variant_max_subcolumns_count\"=\"5\")>) AS vc FROM t_unified_src) "
                        + "SELECT c1.k, c1.vc FROM cte c1 JOIN cte c2 ON c1.k = c2.k");
        Assertions.assertEquals(5, cteCast.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(1, cteCast.getPredefinedFields().size());
        Assertions.assertEquals(TVariantSerializeType.V2, cteCast.getVariantSerializeType());

        createMvByNereids("CREATE MATERIALIZED VIEW async_mv_window BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') AS "
                + "SELECT k, first_value(a) OVER (ORDER BY k) AS fv, coalesce(a) AS cv FROM t_unified_src");
        MTMV asyncMvWindow = (MTMV) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("async_mv_window");
        for (String col : List.of("fv", "cv")) {
            VariantType mvColType = (VariantType) asyncMvWindow.getColumn(col).getType();
            Assertions.assertEquals(2048, mvColType.getVariantMaxSubcolumnsCount(), col);
            Assertions.assertTrue(mvColType.getPredefinedFields().isEmpty(), col);
            Assertions.assertEquals(TVariantSerializeType.V2, mvColType.getVariantSerializeType(), col);
        }
        try {
            Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(asyncMvWindow,
                    MTMVPlanUtil.createMTMVContext(asyncMvWindow,
                            MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        String cteMvBody = "WITH cte AS (SELECT k, a AS va, CAST(s AS VARIANT<'t':INT, "
                + "PROPERTIES(\"variant_max_subcolumns_count\"=\"5\")>) AS vc FROM t_unified_src) "
                + "SELECT c1.k, c1.va, c1.vc FROM cte c1 JOIN cte c2 ON c1.k = c2.k";
        createMvByNereids("CREATE MATERIALIZED VIEW async_mv_cte_mat BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') AS " + cteMvBody);
        boolean prevCteMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        try {
            connectContext.getSessionVariable().enableCTEMaterialize = false;
            createMvByNereids("CREATE MATERIALIZED VIEW async_mv_cte_inline BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                    + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') AS " + cteMvBody);
        } finally {
            connectContext.getSessionVariable().enableCTEMaterialize = prevCteMaterialize;
        }
        MTMV asyncMvCteMat = (MTMV) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("async_mv_cte_mat");
        MTMV asyncMvCteInline = (MTMV) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("async_mv_cte_inline");
        for (MTMV cteMv : List.of(asyncMvCteMat, asyncMvCteInline)) {
            VariantType mvVa = (VariantType) cteMv.getColumn("va").getType();
            VariantType mvVc = (VariantType) cteMv.getColumn("vc").getType();
            Assertions.assertEquals(0, mvVa.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(1, mvVa.getPredefinedFields().size());
            Assertions.assertEquals(5, mvVc.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(1, mvVc.getPredefinedFields().size());
            Assertions.assertEquals(TVariantSerializeType.V2, mvVc.getVariantSerializeType());
            cteMv.getStatus().setState(MTMVState.NORMAL);
            try {
                Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(cteMv,
                        MTMVPlanUtil.createMTMVContext(cteMv,
                                MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
            } finally {
                connectContext.setThreadLocalInfo();
            }
        }
        alterTableSync("ALTER TABLE t_unified_src ADD COLUMN extra_col INT");
        Assertions.assertEquals(MTMVState.NORMAL, asyncMvCteMat.getStatus().getState());
        Assertions.assertEquals(MTMVState.NORMAL, asyncMvCteInline.getStatus().getState());

        boolean prevEnableTableStream = Config.enable_table_stream;
        try {
            Config.enable_table_stream = true;
            createTableWithChangelog("CREATE TABLE variant_serialize_type.t_ivm_src (k INT, s STRING) "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                    + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')");
            createMvByNereids("CREATE MATERIALIZED VIEW async_mv_ivm_variant "
                    + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL "
                    + "DISTRIBUTED BY RANDOM BUCKETS 1 "
                    + "PROPERTIES ('ivm_force_mow' = 'true', 'replication_num' = '1') AS "
                    + "SELECT k, parse_to_variant(s) AS pv, CAST(s AS VARIANT<'t':INT, "
                    + "PROPERTIES(\"variant_max_subcolumns_count\"=\"5\")>) AS vc FROM t_ivm_src");
            MTMV asyncMvIvm = (MTMV) Env.getCurrentInternalCatalog()
                    .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("async_mv_ivm_variant");
            VariantType ivmPv = (VariantType) asyncMvIvm.getColumn("pv").getType();
            Assertions.assertEquals(2048, ivmPv.getVariantMaxSubcolumnsCount());
            Assertions.assertTrue(ivmPv.getPredefinedFields().isEmpty());
            Assertions.assertEquals(TVariantSerializeType.V2, ivmPv.getVariantSerializeType());
            VariantType ivmVc = (VariantType) asyncMvIvm.getColumn("vc").getType();
            Assertions.assertEquals(5, ivmVc.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(1, ivmVc.getPredefinedFields().size());
            Assertions.assertEquals(TVariantSerializeType.V2, ivmVc.getVariantSerializeType());
            asyncMvIvm.getStatus().setState(MTMVState.NORMAL);
            try {
                Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(asyncMvIvm,
                        MTMVPlanUtil.createMTMVContext(asyncMvIvm,
                                MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
            } finally {
                connectContext.setThreadLocalInfo();
            }
            alterTableSync("ALTER TABLE t_ivm_src ADD COLUMN extra_col INT");
            Assertions.assertEquals(MTMVState.NORMAL, asyncMvIvm.getStatus().getState());
        } finally {
            Config.enable_table_stream = prevEnableTableStream;
        }

        // 6. Upgraded pre-4.2 MTMVs whose pruned sub-path column persisted parent templates or NestedGroup as V1
        // remain usable under 4.2 reanalysis.
        for (VariantType legacySubType : List.of(
                new VariantType(Lists.newArrayList(new VariantField("x", Type.INT, "")),
                        0, false, 10000, 0, false, 0L, 0, false, TVariantSerializeType.V1),
                new VariantType(Lists.newArrayList(),
                        0, false, 0, 0, false, 0L, 0, true, TVariantSerializeType.V1))) {
            asyncMv.getColumn("va_sub").setType(legacySubType);
            try {
                Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(asyncMv,
                        MTMVPlanUtil.createMTMVContext(asyncMv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
            } finally {
                connectContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testRefreshAcceptsMvThatStoresComputedVariantAsV1() throws Exception {
        MTMV mv = createMvOfOldColumn("mv_refresh");
        // an older version stored the non-doc VARIANT the query computes as V1 (count=0) with inactive
        // variantDocShardCount=64, while 4.2 analyses it as V2 (count=2048) with variantDocShardCount=0
        for (String name : new String[] {"va", "pv"}) {
            Column column = mv.getColumn(name);
            column.setType(new VariantType(Lists.newArrayList(), 0, false, 10000, 0, false, 0L, 64,
                    false, TVariantSerializeType.V1));
        }
        try {
            Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(mv,
                    MTMVPlanUtil.createMTMVContext(mv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            // the context of the MV replaced the one of this thread, which the other tests analyse with
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testMvReanalysisIgnoresStorageLayoutKnobDifferences() throws Exception {
        // 1. Upgraded MV over coalesce(a, b) with differing active stats sizes (111 vs 222):
        // old VariantType.equals treated a and b as equal and persisted v with stats=111 (V1),
        // whereas reanalysis now falls back to default stats=10000 (V2).
        createTable("CREATE TABLE variant_serialize_type.mv_coalesce_src ("
                + "k INT, "
                + "a VARIANT<PROPERTIES(\"variant_max_subcolumns_count\"=\"2048\","
                + "\"variant_max_sparse_column_statistics_size\"=\"111\")>, "
                + "b VARIANT<PROPERTIES(\"variant_max_subcolumns_count\"=\"2048\","
                + "\"variant_max_sparse_column_statistics_size\"=\"222\")>) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        createMvByNereids("CREATE MATERIALIZED VIEW mv_coalesce BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                + "AS SELECT k, coalesce(a, b) AS v FROM mv_coalesce_src");
        MTMV mvCoalesce = (MTMV) Env.getCurrentInternalCatalog().getDbOrMetaException("variant_serialize_type")
                .getTableOrMetaException("mv_coalesce");
        mvCoalesce.getStatus().setState(MTMVState.NORMAL);
        mvCoalesce.getColumn("v").setType(new VariantType(
                Lists.newArrayList(), 2048, false, 111, 0, false, 0L, 0, false, TVariantSerializeType.V1));
        try {
            alterTableSync("ALTER TABLE mv_coalesce_src ADD COLUMN unused INT");
            Assertions.assertEquals(MTMVState.NORMAL, mvCoalesce.getStatus().getState());
            Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(mvCoalesce,
                    MTMVPlanUtil.createMTMVContext(mvCoalesce, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        // 2. V2 MV created under debug_variant_max_subcolumns_count=3 stays NORMAL across unrelated ALTER
        // when internal reanalysis uses a fresh ConnectContext with default 2048.
        boolean prevDebug = Config.enable_debug_points;
        int prevCount = connectContext.getSessionVariable().defaultVariantMaxSubcolumnsCount;
        try {
            Config.enable_debug_points = true;
            connectContext.getSessionVariable().defaultVariantMaxSubcolumnsCount = 3;
            createTable("CREATE TABLE variant_serialize_type.mv_debug_count_src (k INT, s STRING) "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
            createMvByNereids("CREATE MATERIALIZED VIEW mv_debug_count BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                    + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                    + "AS SELECT k, parse_to_variant(s) AS pv FROM mv_debug_count_src");
        } finally {
            Config.enable_debug_points = prevDebug;
            connectContext.getSessionVariable().defaultVariantMaxSubcolumnsCount = prevCount;
        }
        MTMV mvDebugCount = (MTMV) Env.getCurrentInternalCatalog().getDbOrMetaException("variant_serialize_type")
                .getTableOrMetaException("mv_debug_count");
        mvDebugCount.getStatus().setState(MTMVState.NORMAL);
        Assertions.assertEquals(3,
                ((VariantType) mvDebugCount.getColumn("pv").getType()).getVariantMaxSubcolumnsCount());
        try {
            alterTableSync("ALTER TABLE mv_debug_count_src ADD COLUMN unused INT");
            Assertions.assertEquals(MTMVState.NORMAL, mvDebugCount.getStatus().getState());
            Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(mvDebugCount,
                    MTMVPlanUtil.createMTMVContext(mvDebugCount,
                            MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        // 3. Logical VARIANT differences (predefined typed fields or NestedGroup) still trigger SCHEMA_CHANGE
        // and reject usability.
        mvCoalesce.getColumn("v").setType(new VariantType(
                Lists.newArrayList(new VariantField("x", Type.INT, "")), 2048, false, 10000, 0, false, 0L, 0,
                false, TVariantSerializeType.V2));
        try {
            alterTableSync("ALTER TABLE mv_coalesce_src ADD COLUMN unused2 INT");
            Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, mvCoalesce.getStatus().getState());
            Assertions.assertThrows(JobException.class, () -> MTMVPlanUtil.ensureMTMVQueryUsable(mvCoalesce,
                    MTMVPlanUtil.createMTMVContext(mvCoalesce, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            connectContext.setThreadLocalInfo();
        }
        mvCoalesce.getColumn("v").setType(new VariantType(
                Lists.newArrayList(), 0, false, 0, 0, false, 0L, 0, true, TVariantSerializeType.V2));
        try {
            Assertions.assertThrows(JobException.class, () -> MTMVPlanUtil.ensureMTMVQueryUsable(mvCoalesce,
                    MTMVPlanUtil.createMTMVContext(mvCoalesce, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testVariantTypeEqualsAndHashCodeConsistency() {
        org.apache.doris.nereids.types.VariantType ngV2 = new org.apache.doris.nereids.types.VariantType(
                Lists.newArrayList(), 0, false, 0, 0, false, 0L, 0, true, TVariantSerializeType.V2);
        org.apache.doris.nereids.types.VariantType plainV1 = new org.apache.doris.nereids.types.VariantType(
                Lists.newArrayList(), 0, false, 0, 0, false, 0L, 0, false, TVariantSerializeType.V1);
        org.apache.doris.nereids.types.VariantType plainV2 = new org.apache.doris.nereids.types.VariantType(
                Lists.newArrayList(), 0, false, 0, 0, false, 0L, 0, false, TVariantSerializeType.V2);
        Assertions.assertFalse(ngV2.equals(plainV1));
        Assertions.assertFalse(plainV1.equals(ngV2));
        Assertions.assertFalse(ngV2.equals(plainV2));
        Assertions.assertFalse(plainV2.equals(ngV2));

        org.apache.doris.nereids.types.VariantType n2048V1 = new org.apache.doris.nereids.types.VariantType(2048);
        org.apache.doris.nereids.types.VariantType n2048V2 = n2048V1.withSerializeType(TVariantSerializeType.V2);
        Assertions.assertEquals(n2048V1, n2048V2);
        Assertions.assertEquals(n2048V1.hashCode(), n2048V2.hashCode());
        Assertions.assertEquals(0, n2048V1.getVariantDocShardCount());

        VariantType cBase = new VariantType();
        Assertions.assertEquals(0, cBase.getVariantDocShardCount());
        VariantType cDiffShard = new VariantType(Lists.newArrayList(), 0, false, 10000, 4, false, 0L, 0,
                false, TVariantSerializeType.V1);
        Assertions.assertNotEquals(cBase, cDiffShard);
        VariantType c2048V1 = cBase.withMaxSubcolumnsCount(2048);
        VariantType c2048V2 = c2048V1.withSerializeType(TVariantSerializeType.V2);
        Assertions.assertEquals(c2048V1, c2048V2);
        Assertions.assertEquals(c2048V1.hashCode(), c2048V2.hashCode());
        // Inactive docShardCount=64 on a non-doc column does not affect equality, while active docShardCount does
        VariantType cLegacyNonDoc = new VariantType(Lists.newArrayList(), 0, false, 10000, 0, false, 0L, 64,
                false, TVariantSerializeType.V1);
        Assertions.assertEquals(cBase, cLegacyNonDoc);
        Assertions.assertEquals(cBase.hashCode(), cLegacyNonDoc.hashCode());
        VariantType cDoc64 = new VariantType(Lists.newArrayList(), 2048, false, 0, 0, true, 0L, 64,
                false, TVariantSerializeType.V2);
        VariantType cDoc8 = new VariantType(Lists.newArrayList(), 2048, false, 0, 0, true, 0L, 8,
                false, TVariantSerializeType.V2);
        Assertions.assertNotEquals(cDoc64, cDoc8);
        // Shard count 0 (default/legacy) and 1 both mean a single shard in either mode.
        VariantType cNonDocShard1 = new VariantType(Lists.newArrayList(), 0, false, 10000, 1, false, 0L, 0,
                false, TVariantSerializeType.V1);
        Assertions.assertEquals(cBase, cNonDocShard1);
        Assertions.assertEquals(cBase.hashCode(), cNonDocShard1.hashCode());
        VariantType cDocShard0 = new VariantType(Lists.newArrayList(), 2048, false, 0, 0, true, 0L, 0,
                false, TVariantSerializeType.V2);
        VariantType cDocShard1 = new VariantType(Lists.newArrayList(), 2048, false, 0, 0, true, 0L, 1,
                false, TVariantSerializeType.V2);
        Assertions.assertEquals(cDocShard0, cDocShard1);
        Assertions.assertEquals(cDocShard0.hashCode(), cDocShard1.hashCode());
        Assertions.assertNotEquals(cDocShard1, cDoc8);

        // Independently converted nonempty templates create distinct catalog VariantField instances
        // that must still hash identically by value.
        org.apache.doris.nereids.types.VariantType nWithTemplate = new org.apache.doris.nereids.types.VariantType(
                Lists.newArrayList(
                        new org.apache.doris.nereids.types.VariantField(
                                "x", org.apache.doris.nereids.types.IntegerType.INSTANCE, ""),
                        new org.apache.doris.nereids.types.VariantField(
                                "arr", org.apache.doris.nereids.types.ArrayType.of(
                                        org.apache.doris.nereids.types.DecimalV3Type.createDecimalV3Type(10, 2)),
                                "")),
                2048, false, 10000, 1, false, 0L, 0, false, TVariantSerializeType.V2);
        VariantType cWithTemplate1 = (VariantType) nWithTemplate.toCatalogDataType();
        VariantType cWithTemplate2 = (VariantType) nWithTemplate.toCatalogDataType();
        Assertions.assertNotSame(
                cWithTemplate1.getPredefinedFields().get(0), cWithTemplate2.getPredefinedFields().get(0));
        Assertions.assertEquals(cWithTemplate1, cWithTemplate2);
        Assertions.assertEquals(cWithTemplate1.hashCode(), cWithTemplate2.hashCode());
        HashSet<VariantType> set = new HashSet<>();
        set.add(cWithTemplate1);
        Assertions.assertTrue(set.contains(cWithTemplate2));
    }

    @Test
    public void testColumnCheckSchemaChangeRejectsSerializeTypeOrTypedPathsChange() {
        Column v1 = new Column("v", new VariantType(), false, null, true, null, "");
        Column v2 = new Column("v", ((VariantType) v1.getType()).withSerializeType(TVariantSerializeType.V2),
                false, null, true, null, "");
        Assertions.assertThrows(Exception.class, () -> v1.checkSchemaChangeAllowed(v2));

        Column typedSparse = new Column("v",
                ((VariantType) v1.getType()).withEnableTypedPathsToSparse(true), false, null, true, null, "");
        Assertions.assertThrows(Exception.class, () -> v1.checkSchemaChangeAllowed(typedSparse));
    }

    @Test
    public void testDocAndLegacyShardPrintedDdlModifyRoundtrip() throws Exception {
        // Default DOC column stores docShardCount=0 while SHOW CREATE / DESC prints "1";
        // explicit "0" does the same. Restating the printed type in MODIFY COLUMN must succeed,
        // while changing to 4 shards must still be rejected.
        for (String tableName : new String[] {"t_doc_default_shard", "t_doc_zero_shard"}) {
            String extra = tableName.endsWith("zero_shard") ? ", \"variant_doc_hash_shard_count\" = \"0\"" : "";
            createTable("CREATE TABLE variant_serialize_type." + tableName
                    + " (k INT, v VARIANT<PROPERTIES(\"variant_enable_doc_mode\" = \"true\"" + extra + ")>) "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
            OlapTable table = (OlapTable) Env.getCurrentInternalCatalog()
                    .getDbOrMetaException("variant_serialize_type").getTableOrMetaException(tableName);
            Assertions.assertEquals(0, ((VariantType) table.getColumn("v").getType()).getVariantDocShardCount());
            String printedType = table.getColumn("v").getOriginType().toSql();
            Assertions.assertTrue(printedType.contains("\"variant_doc_hash_shard_count\" = \"1\""), printedType);
            alterTableSync("ALTER TABLE " + tableName + " MODIFY COLUMN v " + printedType + " COMMENT 'doc_ok'");
            Assertions.assertEquals("doc_ok", table.getColumn("v").getComment());
            String fourShards = printedType.replace(
                    "\"variant_doc_hash_shard_count\" = \"1\"", "\"variant_doc_hash_shard_count\" = \"4\"");
            Assertions.assertThrows(Exception.class, () ->
                    alterTableSync("ALTER TABLE " + tableName + " MODIFY COLUMN v " + fourShards));
        }

        // Upgraded 4.1 non-DOC column with inactive docShardCount=64 also accepts its printed type in MODIFY COLUMN.
        createTable("CREATE TABLE variant_serialize_type.t_legacy_inactive_doc_shard (k INT, v VARIANT) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        OlapTable legacyTable = (OlapTable) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_legacy_inactive_doc_shard");
        legacyTable.getColumn("v").setType(new VariantType(
                Lists.newArrayList(), 2048, false, 10000, 0, false, 0L, 64, false, TVariantSerializeType.V1));
        String legacyPrinted = legacyTable.getColumn("v").getOriginType().toSql();
        alterTableSync("ALTER TABLE t_legacy_inactive_doc_shard MODIFY COLUMN v "
                + legacyPrinted + " COMMENT 'legacy_ok'");
        Assertions.assertEquals("legacy_ok", legacyTable.getColumn("v").getComment());
    }

    @Test
    public void testUpgradedMvOverAlteredViewKeepsDirectColumnTemplateCheck() throws Exception {
        createTable("CREATE TABLE variant_serialize_type.t_view_old_src (k INT, v VARIANT<'x': INT>) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        createTable("CREATE TABLE variant_serialize_type.t_view_new_src (k INT, v VARIANT, s STRING) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
        createView("CREATE VIEW variant_serialize_type.vw_mv_direct AS "
                + "SELECT k, v FROM variant_serialize_type.t_view_old_src");
        createMvByNereids("CREATE MATERIALIZED VIEW mv_over_view BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                + "AS SELECT k, v FROM vw_mv_direct");

        OlapTable oldSrc = (OlapTable) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_view_old_src");
        oldSrc.getColumn("v").setType(new VariantType(
                Lists.newArrayList(new VariantField("x", Type.INT, "")),
                0, false, 10000, 0, false, 0L, 0, false, TVariantSerializeType.V1));
        MTMV mvOverView = (MTMV) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("mv_over_view");
        mvOverView.getColumn("v").setType(new VariantType(
                Lists.newArrayList(new VariantField("x", Type.INT, "")),
                0, false, 10000, 0, false, 0L, 0, false, TVariantSerializeType.V1));
        mvOverView.getStatus().setState(MTMVState.NORMAL);
        try {
            Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(mvOverView,
                    MTMVPlanUtil.createMTMVContext(mvOverView, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        executeSql("ALTER VIEW variant_serialize_type.vw_mv_direct AS "
                + "SELECT k, v FROM variant_serialize_type.t_view_new_src");
        Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, mvOverView.getStatus().getState());
        try {
            JobException error = Assertions.assertThrows(JobException.class,
                    () -> MTMVPlanUtil.ensureMTMVQueryUsable(mvOverView,
                            MTMVPlanUtil.createMTMVContext(mvOverView,
                                    MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
            Assertions.assertTrue(error.getMessage().contains("column type not same"), error.getMessage());
        } finally {
            connectContext.setThreadLocalInfo();
        }

        executeSql("ALTER VIEW variant_serialize_type.vw_mv_direct AS "
                + "SELECT k, parse_to_variant(s) AS v FROM variant_serialize_type.t_view_new_src");
        try {
            JobException error = Assertions.assertThrows(JobException.class,
                    () -> MTMVPlanUtil.ensureMTMVQueryUsable(mvOverView,
                            MTMVPlanUtil.createMTMVContext(mvOverView,
                                    MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
            Assertions.assertTrue(error.getMessage().contains("column type not same"), error.getMessage());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }
}
