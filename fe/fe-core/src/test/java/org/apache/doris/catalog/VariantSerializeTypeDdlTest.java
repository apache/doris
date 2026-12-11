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
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.job.exception.JobException;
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
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.thrift.TVariantSerializeType;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.HashSet;
import java.util.List;

/**
 * On branch-4.2, the serialize type is internal and follows Config.enable_variant_v2 when a new VARIANT column
 * is created (true -> V2, false -> V1). MODIFY COLUMN keeps what an existing column is stored with.
 */
public class VariantSerializeTypeDdlTest extends TestWithFeService {
    private static final String COUNT_ZERO = "VARIANT<PROPERTIES(\"variant_max_subcolumns_count\" = \"0\")>";
    private boolean previousEnableVariantV2;

    @Override
    protected void runBeforeAll() throws Exception {
        previousEnableVariantV2 = Config.enable_variant_v2;
        Config.enable_variant_v2 = true;
        createDatabase("variant_serialize_type");
        connectContext.setDatabase("variant_serialize_type");
    }

    @Override
    protected void runAfterAll() throws Exception {
        Config.enable_variant_v2 = previousEnableVariantV2;
    }

    // With enable_variant_v2 = true in this suite, DDL creates V2; rewrite to simulate a V1 column.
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
    public void testModifyColumnKeepsSerializeTypeWhenPropertiesUnchanged() throws Exception {
        OlapTable table = createTableWithOldColumn("t_modify");
        // the restated definition parses as V2 and states the properties of the column, so it keeps V1
        alterTableSync("ALTER TABLE t_modify MODIFY COLUMN v " + COUNT_ZERO + " COMMENT 'kept'");
        Assertions.assertEquals("kept", table.getColumn("v").getComment());
        Assertions.assertEquals(TVariantSerializeType.V1, table.getColumn("v").getVariantSerializeType());

        // a V1 table created while enable_variant_v2 was false, altered after it is turned on
        Config.enable_variant_v2 = false;
        try {
            createTable("CREATE TABLE variant_serialize_type.t_modify_v1 (k INT, s STRING, v VARIANT, vz "
                    + COUNT_ZERO + ") DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                    + "PROPERTIES ('replication_num'='1')");
        } finally {
            Config.enable_variant_v2 = true;
        }
        OlapTable created = (OlapTable) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_modify_v1");
        String printed = created.getColumn("vz").getOriginType().toSql();

        // a DDL that changes only the comment or the position keeps the serialize type of the column
        alterTableSync("ALTER TABLE t_modify_v1 MODIFY COLUMN v VARIANT COMMENT 'kept'");
        alterTableSync("ALTER TABLE t_modify_v1 MODIFY COLUMN vz " + printed + " COMMENT 'printed'");
        Assertions.assertEquals("kept", created.getColumn("v").getComment());
        Assertions.assertEquals("printed", created.getColumn("vz").getComment());
        for (String column : ImmutableList.of("v", "vz")) {
            Assertions.assertEquals(TVariantSerializeType.V1, created.getColumn(column).getVariantSerializeType(),
                    column);
        }

        // a DDL that changes a property parses as V2, which the column refuses
        Exception error = Assertions.assertThrows(Exception.class, () -> alterTableSync("ALTER TABLE t_modify_v1 "
                + "MODIFY COLUMN vz VARIANT<PROPERTIES(\"variant_max_subcolumns_count\" = \"16\")>"));
        Assertions.assertTrue(error.getMessage().contains("Can not change variant serialize type"),
                error.getMessage());
        Assertions.assertEquals(TVariantSerializeType.V1, created.getColumn("vz").getVariantSerializeType());

        // a reorder is a schema change job, which the test cluster does not finish: it is accepted
        alterTableSync("ALTER TABLE t_modify_v1 MODIFY COLUMN vz " + COUNT_ZERO + " AFTER k");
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

        // 2. VariantType.COMPUTE_V2_INSTANCE (external catalog) and non-managed TVF SlotReference (e.g. local/s3 TVF
        // whose catalog VariantType has count=0, V1) both resolve to default 2048, V2, including under ElementAt
        // and Coalesce.
        SlotReference extSlot = SlotReference.of("ext_v", org.apache.doris.nereids.types.VariantType.COMPUTE_V2_INSTANCE);
        Expression extSub = TypeCoercionUtils.processBoundFunction(
                new ElementAt(extSlot, new VarcharLiteral("a")));
        for (Expression expr : ImmutableList.of(extSlot, extSub)) {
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
        for (Expression expr : ImmutableList.of(tvfSlot, tvfCoalesce)) {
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
            for (String sql : ImmutableList.of(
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
        for (String sql : ImmutableList.of(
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
        for (String col : ImmutableList.of("fv", "cv")) {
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
        for (MTMV cteMv : ImmutableList.of(asyncMvCteMat, asyncMvCteInline)) {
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

        // 5b. On branch-4.2, newly created VARIANT columns follow Config.enable_variant_v2 (true -> V2, false -> V1)
        // across CREATE TABLE, ADD COLUMN, CTAS, and MTMV, while MODIFY COLUMN preserves each column's stored value.
        boolean prevEnableVariantV2 = Config.enable_variant_v2;
        try {
            for (boolean computeSwitch : ImmutableList.of(false, true)) {
                Config.enable_variant_v2 = computeSwitch;
                TVariantSerializeType expected = computeSwitch
                        ? TVariantSerializeType.V2 : TVariantSerializeType.V1;
                String suffix = computeSwitch ? "on" : "off";
                String tblName = "t_compute_v2_" + suffix;
                createTable("CREATE TABLE variant_serialize_type." + tblName
                        + " (k INT, v VARIANT, vz " + COUNT_ZERO + ") "
                        + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                        + "PROPERTIES ('replication_num' = '1')");
                alterTableSync("ALTER TABLE " + tblName + " ADD COLUMN v_add " + COUNT_ZERO);
                OlapTable tbl = (OlapTable) Env.getCurrentInternalCatalog()
                        .getDbOrMetaException("variant_serialize_type").getTableOrMetaException(tblName);
                for (String colName : ImmutableList.of("v", "vz", "v_add")) {
                    VariantType colType = (VariantType) tbl.getColumn(colName).getType();
                    Assertions.assertEquals(expected, colType.getVariantSerializeType(), colName);
                    Assertions.assertEquals(computeSwitch,
                            colType.toThrift().getTypes().get(0).scalar_type.isVariantIsV2());
                }
                List<String> ddlStmt = Lists.newArrayList();
                Env.getDdlStmt(tbl, ddlStmt, null, null, false, true, -1L);
                Assertions.assertTrue(ddlStmt.get(0).contains(
                        "/* variant_serialize_type = " + (computeSwitch ? "v2" : "v1") + " */"), ddlStmt.get(0));

                org.apache.doris.nereids.types.VariantType ctasRoot = ctasVariantType(
                        "CREATE TABLE t_ctas_root_" + suffix
                                + " DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                                + "AS SELECT k, vz FROM " + tblName);
                Assertions.assertEquals(expected, ctasRoot.getVariantSerializeType());
                Assertions.assertEquals(0, ctasRoot.getVariantMaxSubcolumnsCount());

                org.apache.doris.nereids.types.VariantType ctasCastSwitch = ctasVariantType(
                        "CREATE TABLE t_ctas_cast_" + suffix
                                + " DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                                + "AS SELECT 1 AS k, CAST('{\"a\":1}' AS " + COUNT_ZERO + ") AS v");
                Assertions.assertEquals(expected, ctasCastSwitch.getVariantSerializeType());
                Assertions.assertEquals(0, ctasCastSwitch.getVariantMaxSubcolumnsCount());

                String mvName = "mv_switch_" + suffix;
                createMvByNereids("CREATE MATERIALIZED VIEW " + mvName
                        + " BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                        + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                        + "AS SELECT k, vz, vz['a'] AS va FROM " + tblName);
                MTMV mvSwitch = (MTMV) Env.getCurrentInternalCatalog()
                        .getDbOrMetaException("variant_serialize_type").getTableOrMetaException(mvName);
                Assertions.assertEquals(expected, mvSwitch.getColumn("vz").getVariantSerializeType());
                Assertions.assertEquals(expected, mvSwitch.getColumn("va").getVariantSerializeType());
                // a derived V1 column takes the count of its legacy value, which a cast cannot change
                Assertions.assertEquals(computeSwitch ? 2048 : 0,
                        ((VariantType) mvSwitch.getColumn("va").getType()).getVariantMaxSubcolumnsCount());
            }

            // enable_variant_v2 must stay true once set: a V2 table refuses an ALTER while it is false.
            Config.enable_variant_v2 = false;
            OlapTable v2Tbl = (OlapTable) Env.getCurrentInternalCatalog()
                    .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_compute_v2_on");
            Exception v2Error = Assertions.assertThrows(Exception.class, () -> alterTableSync(
                    "ALTER TABLE t_compute_v2_on MODIFY COLUMN vz " + COUNT_ZERO + " COMMENT 'still_v2'"));
            Assertions.assertTrue(v2Error.getMessage().contains("requires enable_variant_v2=true"),
                    v2Error.getMessage());
            Assertions.assertEquals(TVariantSerializeType.V2, v2Tbl.getColumn("vz").getVariantSerializeType());

            Config.enable_variant_v2 = true;
            OlapTable v1Tbl = (OlapTable) Env.getCurrentInternalCatalog()
                    .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_compute_v2_off");
            alterTableSync("ALTER TABLE t_compute_v2_off MODIFY COLUMN vz " + COUNT_ZERO + " COMMENT 'still_v1'");
            Assertions.assertEquals(TVariantSerializeType.V1, v1Tbl.getColumn("vz").getVariantSerializeType());

            // 6. Upgraded pre-4.2 MTMVs whose pruned sub-path column persisted parent templates or NestedGroup as V1
            // remain usable under 4.2 reanalysis regardless of whether enable_variant_v2 is false or true.
            for (boolean computeSwitch : ImmutableList.of(false, true)) {
                Config.enable_variant_v2 = computeSwitch;
                for (VariantType legacySubType : ImmutableList.of(
                        new VariantType(Lists.newArrayList(new VariantField("x", Type.INT, "")),
                                0, false, 10000, 0, false, 0L, 0, false, TVariantSerializeType.V1),
                        new VariantType(Lists.newArrayList(),
                                0, false, 0, 0, false, 0L, 0, true, TVariantSerializeType.V1))) {
                    asyncMv.getColumn("va_sub").setType(legacySubType);
                    try {
                        Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(asyncMv,
                                MTMVPlanUtil.createMTMVContext(asyncMv,
                                        MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
                    } finally {
                        connectContext.setThreadLocalInfo();
                    }
                }
            }
        } finally {
            Config.enable_variant_v2 = prevEnableVariantV2;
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
        mvCoalesce.getColumn("v").setType(new VariantType(
                Lists.newArrayList(), 2048, false, 111, 0, false, 0L, 0, false, TVariantSerializeType.V1));
        try {
            Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(mvCoalesce,
                    MTMVPlanUtil.createMTMVContext(mvCoalesce, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        // 2. V2 MV created under debug_variant_max_subcolumns_count=3 remains usable when internal
        // reanalysis uses a fresh ConnectContext with default 2048.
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
        Assertions.assertEquals(3,
                ((VariantType) mvDebugCount.getColumn("pv").getType()).getVariantMaxSubcolumnsCount());
        try {
            Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(mvDebugCount,
                    MTMVPlanUtil.createMTMVContext(mvDebugCount,
                            MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        } finally {
            connectContext.setThreadLocalInfo();
        }

        // 3. Logical VARIANT differences (predefined typed fields or NestedGroup) still reject usability.
        mvCoalesce.getColumn("v").setType(new VariantType(
                Lists.newArrayList(new VariantField("x", Type.INT, "")), 2048, false, 10000, 0, false, 0L, 0,
                false, TVariantSerializeType.V2));
        try {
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
        // a V1 column takes a definition that parses as V1
        Config.enable_variant_v2 = false;
        try {
            alterTableSync("ALTER TABLE t_legacy_inactive_doc_shard MODIFY COLUMN v "
                    + legacyPrinted + " COMMENT 'legacy_ok'");
        } finally {
            Config.enable_variant_v2 = true;
        }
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

    @Test
    public void testLegacyV1CreationAndDerivedLayoutWhenVariantV2Disabled() throws Exception {
        // Pre-create a persisted V2 count = 0 table while enable_variant_v2 = true.
        createTable("CREATE TABLE variant_serialize_type.t_v2_before_disable (k INT, "
                + "v VARIANT<PROPERTIES(\"variant_max_subcolumns_count\" = \"0\", "
                + "\"variant_doc_materialization_min_rows\" = \"10\")>) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");

        Config.enable_variant_v2 = false;
        try {
            // 1. CREATE TABLE and ADD COLUMN reject non-doc V1 count = 0 with min_rows > 0.
            Exception createErr = Assertions.assertThrows(Exception.class, () -> createTable(
                    "CREATE TABLE variant_serialize_type.t_bad_v1_min_rows (k INT, "
                            + "v VARIANT<PROPERTIES(\"variant_max_subcolumns_count\" = \"0\", "
                            + "\"variant_doc_materialization_min_rows\" = \"10\")>) "
                            + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')"));
            Assertions.assertTrue(createErr.getMessage().contains("variant_doc_materialization_min_rows"),
                    createErr.getMessage());

            createTable("CREATE TABLE variant_serialize_type.t_v1_ok (k INT, "
                    + "v VARIANT<PROPERTIES(\"variant_max_subcolumns_count\" = \"0\")>, s STRING) "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
            Exception addErr = Assertions.assertThrows(Exception.class, () -> alterTableSync(
                    "ALTER TABLE t_v1_ok ADD COLUMN bad_v VARIANT<PROPERTIES("
                            + "\"variant_max_subcolumns_count\" = \"0\", "
                            + "\"variant_doc_materialization_min_rows\" = \"10\")>"));
            Assertions.assertTrue(addErr.getMessage().contains("variant_doc_materialization_min_rows"),
                    addErr.getMessage());

            // 2. enable_variant_v2 must stay true once set, so the V2 table refuses an ALTER.
            Assertions.assertThrows(Exception.class, () -> alterTableSync(
                    "ALTER TABLE t_v2_before_disable MODIFY COLUMN v "
                    + "VARIANT<PROPERTIES(\"variant_max_subcolumns_count\" = \"0\")>"));
            OlapTable v2Table = (OlapTable) Env.getCurrentInternalCatalog()
                    .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_v2_before_disable");
            Assertions.assertEquals(TVariantSerializeType.V2, v2Table.getColumn("v").getVariantSerializeType());
            Assertions.assertEquals(10L, v2Table.getColumn("v").getvariantDocMaterializationMinRows());

            // 3. CTAS downgrading a V2 count = 0 min_rows > 0 column to V1 clears min_rows to 0.
            createTable("CREATE TABLE variant_serialize_type.t_ctas_v2_to_v1 "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                    + "AS SELECT k, v FROM variant_serialize_type.t_v2_before_disable");
            OlapTable ctasDowngraded = (OlapTable) Env.getCurrentInternalCatalog()
                    .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_ctas_v2_to_v1");
            Assertions.assertEquals(TVariantSerializeType.V1, ctasDowngraded.getColumn("v").getVariantSerializeType());
            Assertions.assertEquals(0, ctasDowngraded.getColumn("v").getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(0L, ctasDowngraded.getColumn("v").getvariantDocMaterializationMinRows());

            // 4. Derived CTAS under enable_variant_v2 = false preserves runtime (count, docMode) layout.
            createTable("CREATE TABLE variant_serialize_type.t_ctas_v1_derived "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                    + "AS SELECT k, v['a'] AS sub, parse_to_variant(s) AS parsed "
                    + "FROM variant_serialize_type.t_v1_ok");
            OlapTable ctasDerived = (OlapTable) Env.getCurrentInternalCatalog()
                    .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_ctas_v1_derived");
            Assertions.assertEquals(0, ctasDerived.getColumn("sub").getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(0, ctasDerived.getColumn("parsed").getVariantMaxSubcolumnsCount());

            // 5. COALESCE across storage-only knob differences still works under enable_variant_v2 = false.
            createTable("CREATE TABLE variant_serialize_type.t_v1_coalesce (k INT, "
                    + "a VARIANT<PROPERTIES(\"variant_max_subcolumns_count\" = \"2048\", "
                    + "\"variant_max_sparse_column_statistics_size\" = \"111\")>, "
                    + "b VARIANT<PROPERTIES(\"variant_max_subcolumns_count\" = \"2048\", "
                    + "\"variant_max_sparse_column_statistics_size\" = \"222\")>) "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')");
            createMvByNereids("CREATE MATERIALIZED VIEW mv_v1_coalesce BUILD DEFERRED REFRESH COMPLETE ON MANUAL "
                    + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1') "
                    + "AS SELECT k, COALESCE(a, b) AS v FROM variant_serialize_type.t_v1_coalesce");
        } finally {
            Config.enable_variant_v2 = true;
            connectContext.setThreadLocalInfo();
        }
    }

    private org.apache.doris.nereids.types.VariantType parseVariant(String properties) {
        List<ColumnDefinition> columns = ((CreateTableCommand) new NereidsParser().parseSingle(
                "CREATE TABLE t_parse (k INT, v "
                        + (properties.isEmpty() ? "VARIANT" : "VARIANT<PROPERTIES(" + properties + ")>") + ") "
                        + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1"))
                .getCreateTableInfo().getColumnDefinitions();
        return (org.apache.doris.nereids.types.VariantType) columns.get(1).getType();
    }

    private void assertV1Refused(String properties, String refusedProperty) {
        Exception error = Assertions.assertThrows(Exception.class, () -> parseVariant(properties), properties);
        Assertions.assertTrue(error.getMessage().contains(refusedProperty), error.getMessage());
    }

    @Test
    public void testNewV1ColumnKeepsPreviousRules() {
        Config.enable_variant_v2 = false;
        try {
            // without doc mode: the row threshold and the doc shard count are 0 and refused,
            // variant_sparse_hash_shard_count applies, variant_enable_typed_paths_to_sparse is ignored
            org.apache.doris.nereids.types.VariantType nonDoc = parseVariant(
                    "\"variant_max_subcolumns_count\" = \"0\", \"variant_sparse_hash_shard_count\" = \"4\", "
                            + "\"variant_enable_typed_paths_to_sparse\" = \"true\", "
                            + "\"variant_max_sparse_column_statistics_size\" = \"123\"");
            Assertions.assertEquals(TVariantSerializeType.V1, nonDoc.getVariantSerializeType());
            Assertions.assertEquals(0, nonDoc.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(4, nonDoc.getVariantSparseHashShardCount());
            Assertions.assertEquals(123, nonDoc.getVariantMaxSparseColumnStatisticsSize());
            Assertions.assertFalse(((VariantType) nonDoc.toCatalogDataType()).getEnableTypedPathsToSparse());
            Assertions.assertEquals(0L, nonDoc.getvariantDocMaterializationMinRows());
            Assertions.assertEquals(0, nonDoc.getVariantDocShardCount());
            org.apache.doris.nereids.types.VariantType defaults = parseVariant("");
            Assertions.assertFalse(defaults.getEnableVariantDocMode());
            Assertions.assertEquals(2048, defaults.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(0, defaults.getVariantSparseHashShardCount());
            Assertions.assertEquals(0L, defaults.getvariantDocMaterializationMinRows());
            assertV1Refused("\"variant_max_subcolumns_count\" = \"0\", "
                    + "\"variant_doc_materialization_min_rows\" = \"10\"", "variant_doc_materialization_min_rows");
            assertV1Refused("\"variant_doc_materialization_min_rows\" = \"0\"",
                    "variant_doc_materialization_min_rows");
            assertV1Refused("\"variant_doc_hash_shard_count\" = \"4\"", "variant_doc_hash_shard_count");
            assertV1Refused("\"variant_enable_doc_mode\" = \"false\", \"variant_doc_hash_shard_count\" = \"4\"",
                    "variant_doc_hash_shard_count");

            // with doc mode: the count is 0, the doc settings apply and the sparse ones are refused
            org.apache.doris.nereids.types.VariantType doc = parseVariant(
                    "\"variant_enable_doc_mode\" = \"true\", \"variant_doc_materialization_min_rows\" = \"50\", "
                            + "\"variant_doc_hash_shard_count\" = \"8\"");
            Assertions.assertEquals(TVariantSerializeType.V1, doc.getVariantSerializeType());
            Assertions.assertTrue(doc.getEnableVariantDocMode());
            Assertions.assertEquals(0, doc.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(50L, doc.getvariantDocMaterializationMinRows());
            Assertions.assertEquals(8, doc.getVariantDocShardCount());
            Assertions.assertEquals(0, doc.getVariantSparseHashShardCount());
            org.apache.doris.nereids.types.VariantType docDefaults =
                    parseVariant("\"variant_enable_doc_mode\" = \"true\"");
            Assertions.assertEquals(0, docDefaults.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(0, docDefaults.getVariantDocShardCount());
            Assertions.assertEquals(0L, docDefaults.getvariantDocMaterializationMinRows());
            for (String sparseProperty : new String[] {"variant_max_subcolumns_count",
                    "variant_enable_typed_paths_to_sparse", "variant_max_sparse_column_statistics_size",
                    "variant_sparse_hash_shard_count"}) {
                String value = sparseProperty.equals("variant_enable_typed_paths_to_sparse") ? "false" : "1";
                assertV1Refused("\"variant_enable_doc_mode\" = \"true\", \"" + sparseProperty + "\" = \"" + value
                        + "\"", sparseProperty);
            }

            // the nested group clears the other settings as before
            org.apache.doris.nereids.types.VariantType nestedGroup = parseVariant(
                    "\"variant_enable_nested_group\" = \"true\"");
            Assertions.assertTrue(nestedGroup.getEnableNestedGroup());
            Assertions.assertEquals(0, nestedGroup.getVariantMaxSubcolumnsCount());
            Assertions.assertEquals(0L, nestedGroup.getvariantDocMaterializationMinRows());
        } finally {
            Config.enable_variant_v2 = true;
        }
        // V2 keeps the new rules: the row threshold applies without doc mode, the count with it
        org.apache.doris.nereids.types.VariantType v2 = parseVariant(
                "\"variant_max_subcolumns_count\" = \"0\", \"variant_doc_materialization_min_rows\" = \"10\"");
        Assertions.assertEquals(TVariantSerializeType.V2, v2.getVariantSerializeType());
        Assertions.assertEquals(10L, v2.getvariantDocMaterializationMinRows());
        org.apache.doris.nereids.types.VariantType v2Doc = parseVariant(
                "\"variant_enable_doc_mode\" = \"true\", \"variant_max_subcolumns_count\" = \"16\"");
        Assertions.assertEquals(16, v2Doc.getVariantMaxSubcolumnsCount());
    }

    @Test
    public void testV1PrintedDdlKeepsPreviousFormatAndReplays() {
        Config.enable_variant_v2 = false;
        try {
            for (String properties : new String[] {
                    "\"variant_max_subcolumns_count\" = \"0\", \"variant_sparse_hash_shard_count\" = \"4\"",
                    "\"variant_max_subcolumns_count\" = \"16\"",
                    "\"variant_enable_doc_mode\" = \"true\", \"variant_doc_materialization_min_rows\" = \"50\"",
                    "\"variant_enable_doc_mode\" = \"true\", \"variant_doc_hash_shard_count\" = \"8\"",
                    "\"variant_enable_nested_group\" = \"true\""}) {
                org.apache.doris.nereids.types.VariantType type = parseVariant(properties);
                String printed = type.toCatalogDataType().toSql();
                Assertions.assertEquals(printed, type.toSql());
                if (type.getEnableNestedGroup()) {
                    Assertions.assertTrue(printed.contains("variant_enable_nested_group"), printed);
                } else if (type.getEnableVariantDocMode()) {
                    Assertions.assertTrue(printed.contains("variant_doc_hash_shard_count"), printed);
                    Assertions.assertFalse(printed.contains("variant_max_subcolumns_count"), printed);
                    Assertions.assertFalse(printed.contains("variant_sparse_hash_shard_count"), printed);
                } else {
                    Assertions.assertTrue(printed.contains("variant_sparse_hash_shard_count"), printed);
                    Assertions.assertTrue(printed.contains("variant_enable_typed_paths_to_sparse"), printed);
                    Assertions.assertFalse(printed.contains("variant_doc_materialization_min_rows"), printed);
                    Assertions.assertFalse(printed.contains("variant_doc_hash_shard_count"), printed);
                }
                // the printed type replays to the same column
                List<ColumnDefinition> columns = ((CreateTableCommand) new NereidsParser().parseSingle(
                        "CREATE TABLE t_replay_v1 (k INT, v " + printed + ") "
                                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1"))
                        .getCreateTableInfo().getColumnDefinitions();
                Assertions.assertEquals(type, columns.get(1).getType(), printed);
            }
            // an upgraded V1 doc column with the shard count of 64 prints and replays it
            VariantType upgradedDoc = new VariantType(Lists.newArrayList(), 0, false, 0, 0, true, 100L, 64,
                    false, TVariantSerializeType.V1);
            Assertions.assertTrue(upgradedDoc.toSql().contains("\"variant_doc_hash_shard_count\" = \"64\""),
                    upgradedDoc.toSql());
        } finally {
            Config.enable_variant_v2 = true;
        }
    }

    @Test
    public void testTableNeedingV2RefusesStatementsWhileConfigOff() throws Exception {
        String properties = " DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num'='1')";
        createTable("CREATE TABLE variant_serialize_type.t_one_way_v2 (k INT, v VARIANT)" + properties);
        try {
            Config.enable_variant_v2 = false;
            createTable("CREATE TABLE variant_serialize_type.t_one_way_v1 (k INT, v VARIANT)" + properties);
            OlapTable v1Table = (OlapTable) Env.getCurrentInternalCatalog()
                    .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_one_way_v1");
            OlapTable v2Table = (OlapTable) Env.getCurrentInternalCatalog()
                    .getDbOrMetaException("variant_serialize_type").getTableOrMetaException("t_one_way_v2");
            PropertyAnalyzer.requireVariantV2ForTable(v1Table);
            // enable_variant_v2 must stay true once set: writes, ALTERs and MVs of the V2 table fail
            Exception writeError = Assertions.assertThrows(Exception.class,
                    () -> PropertyAnalyzer.requireVariantV2ForTable(v2Table));
            Assertions.assertTrue(writeError.getMessage().contains(
                    "VARIANT column v of serialize type V2 requires enable_variant_v2=true"), writeError.getMessage());
            Exception alterError = Assertions.assertThrows(Exception.class,
                    () -> alterTableSync("ALTER TABLE t_one_way_v2 ADD COLUMN c INT"));
            Assertions.assertTrue(alterError.getMessage().contains("requires enable_variant_v2=true"),
                    alterError.getMessage());
            Exception mvError = Assertions.assertThrows(Exception.class, () -> createMv(
                    "CREATE MATERIALIZED VIEW mv_one_way "
                    + "AS SELECT k AS kk, element_at(v, 'a') AS sub FROM t_one_way_v2"));
            Assertions.assertTrue(mvError.getMessage().contains("requires enable_variant_v2=true"),
                    mvError.getMessage());
            alterTableSync("ALTER TABLE t_one_way_v1 ADD COLUMN c INT");

            Config.enable_variant_v2 = true;
            PropertyAnalyzer.requireVariantV2ForTable(v2Table);
        } finally {
            Config.enable_variant_v2 = true;
        }
    }
}
