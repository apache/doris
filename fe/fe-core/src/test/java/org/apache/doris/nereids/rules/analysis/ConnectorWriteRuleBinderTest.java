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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.connector.spi.write.ConnectorWriteRules;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.qe.SqlModeHelper;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

class ConnectorWriteRuleBinderTest {
    private static final List<Column> COLUMNS = List.of(
            new Column("operation", ScalarType.createType(PrimitiveType.INT)),
            new Column("derived", ScalarType.createType(PrimitiveType.INT)));

    private static LogicalEmptyRelation input(boolean merge) {
        List<NamedExpression> slots = new ArrayList<>();
        if (merge) {
            slots.add(new SlotReference("operation", TinyIntType.INSTANCE));
            slots.add(new SlotReference("row_id", IntegerType.INSTANCE));
        }
        // Source aliases deliberately do not match the target column names.
        slots.add(new SlotReference("derived", IntegerType.INSTANCE));
        slots.add(new SlotReference("operation", IntegerType.INSTANCE));
        return new LogicalEmptyRelation(new RelationId(1), slots);
    }

    @Test
    void projectsFromCoercedTargetSlots() {
        var input = input(false);
        var rules = new ConnectorWriteRules(Map.of("derived", "OPERATION + 1"), Set.of());
        Plan result = ConnectorWriteRuleBinder.apply(rules, MemoTestUtils.createCascadesContext(input), input,
                COLUMNS, Set.of("operation"), false);
        LogicalProject<?> project = Assertions.assertInstanceOf(LogicalProject.class, result);
        Assertions.assertEquals(Set.of(input.getOutput().get(0)), project.getProjects().get(1).getInputSlots());
        Assertions.assertTrue(rules.isBound());
    }

    @Test
    void acceptsCompatibleWriterTypesAndRejectsAnUnwritableGeneration() {
        ConnectorWriteRuleBinder.validateGenerationType("s", VarcharType.createVarcharType(10), StringType.INSTANCE);
        ConnectorWriteRuleBinder.validateGenerationType("g", BigIntType.INSTANCE, IntegerType.INSTANCE);
        ConnectorWriteRuleBinder.validateGenerationType("g", IntegerType.INSTANCE, BigIntType.INSTANCE);
        Assertions.assertThrows(AnalysisException.class, () -> ConnectorWriteRuleBinder.validateGenerationType(
                "f", IntegerType.INSTANCE, DoubleType.INSTANCE));
    }

    @Test
    void enforcesDeclaredWidthForStoredAndUncastExpressions() {
        var input = new LogicalEmptyRelation(new RelationId(1), List.of(
                new SlotReference("operation", BigIntType.INSTANCE), new SlotReference("derived", IntegerType.INSTANCE)));
        var columns = List.of(new Column("operation", BigIntType.INSTANCE.toCatalogDataType()), COLUMNS.get(1));
        for (String sql : List.of("operation", "CAST((operation) AS INT)")) {
            var rules = new ConnectorWriteRules(Map.of("derived", sql), Set.of());
            Plan result = ConnectorWriteRuleBinder.apply(rules, MemoTestUtils.createCascadesContext(input),
                    input, columns, Set.of("operation"), false);
            LogicalProject<?> output = Assertions.assertInstanceOf(LogicalProject.class, result);
            Cast cast = Assertions.assertInstanceOf(Cast.class, output.getProjects().get(1).child(0));
            Assertions.assertEquals(IntegerType.INSTANCE, cast.getDataType());
            Assertions.assertTrue(cast.isStrict());
            Assertions.assertEquals(input.getOutput().get(0), cast.child(0));
        }
    }

    @Test
    void rejectsSessionDependentDefinitionsAndKeepsLiteralParsing() {
        String sql = "'a\\nb'";
        NereidsParser parser = new NereidsParser();
        var escaped = SqlModeHelper.withSqlMode(SqlModeHelper.MODE_DEFAULT, () -> parser.parseExpression(sql));
        var literal = SqlModeHelper.withSqlMode(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES,
                () -> parser.parseExpression(sql));
        Assertions.assertEquals("'a\nb'", ConnectorWriteRuleBinder.generationSql(sql, escaped));
        Assertions.assertThrows(AnalysisException.class,
                () -> ConnectorWriteRuleBinder.generationSql(sql, literal));
        var decimal = parser.parseExpression("(1E0)");
        Assertions.assertEquals("1", ConnectorWriteRuleBinder.generationSql("1E0", decimal));
        Assertions.assertEquals("`1E0`",
                ConnectorWriteRuleBinder.generationSql("`1E0`", new UnboundSlot("1E0")));
    }

    @Test
    void canonicalizesOnlySqlTokensInCompoundExpressions() {
        NereidsParser parser = new NereidsParser();
        String sql = "`a||b` = 'O''Brien'||(active&&`a||b` = 'a&&b')";
        String stored = SqlModeHelper.withSqlMode(SqlModeHelper.MODE_DEFAULT, () ->
                ConnectorWriteRuleBinder.generationSql(sql, parser.parseExpression(sql)));
        Assertions.assertEquals("`a||b` = 'O\\'Brien' OR (active AND `a||b` = 'a&&b')", stored);
    }

    @Test
    void rejectsAmbiguousRemoteOperatorsAndAdjacentStrings() {
        var input = input(false);
        for (String sql : List.of("operation || operation", "operation = 'O''Brien'")) {
            var rules = new ConnectorWriteRules(Map.of("derived", sql), Set.of());
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> ConnectorWriteRuleBinder.apply(rules, MemoTestUtils.createCascadesContext(input), input,
                            COLUMNS, Set.of("operation"), false));
            Assertions.assertTrue(error.getMessage().contains("Unsupported connector write expression"));
            Assertions.assertFalse(rules.isBound());
        }
    }

    @Test
    void bindsGenerationToTheStoredPartitionValue() {
        var input = new LogicalEmptyRelation(new RelationId(1), List.of(
                new SlotReference("region", StringType.INSTANCE), new SlotReference("missing", BooleanType.INSTANCE)));
        var rules = new ConnectorWriteRules(Map.of("missing", "region IS NULL"), Set.of("region"));
        List<Column> columns = List.of(new Column("region", StringType.INSTANCE.toCatalogDataType()),
                new Column("missing", BooleanType.INSTANCE.toCatalogDataType()));
        Plan result = ConnectorWriteRuleBinder.apply(rules, MemoTestUtils.createCascadesContext(input), input,
                columns, Set.of("region"), false);
        LogicalProject<?> generated = Assertions.assertInstanceOf(LogicalProject.class, result);
        LogicalProject<?> normalized = Assertions.assertInstanceOf(LogicalProject.class, generated.child());
        Assertions.assertInstanceOf(If.class, normalized.getProjects().get(0).child(0));
        Assertions.assertEquals(Set.of(normalized.getOutput().get(0)), generated.getProjects().get(1).getInputSlots());
    }

    @Test
    void validatesAnExplicitValueWithNullSafeEquality() {
        var input = input(false);
        var rules = new ConnectorWriteRules(Map.of("derived", "operation"), Set.of());
        Plan result = ConnectorWriteRuleBinder.apply(rules, MemoTestUtils.createCascadesContext(input), input,
                COLUMNS, Set.of("operation", "derived"), false);
        LogicalFilter<?> check = Assertions.assertInstanceOf(LogicalFilter.class, result);
        Assertions.assertInstanceOf(AssertTrue.class, check.getPredicate());
        Assertions.assertInstanceOf(NullSafeEqual.class, check.getPredicate().child(0));
        Assertions.assertSame(input, check.child());
    }

    @Test
    void leavesDeleteImagesAndRoutingColumnsUntouched() {
        var input = input(true);
        var rules = new ConnectorWriteRules(Map.of("derived", "operation"), Set.of());
        Plan result = ConnectorWriteRuleBinder.apply(rules, MemoTestUtils.createCascadesContext(input), input,
                COLUMNS, Set.of(), true);
        LogicalProject<?> project = Assertions.assertInstanceOf(LogicalProject.class, result);
        Assertions.assertEquals(input.getOutput().subList(0, 3), project.getOutput().subList(0, 3));
        If guarded = Assertions.assertInstanceOf(If.class, project.getProjects().get(3).child(0));
        Assertions.assertEquals(input.getOutput().get(3), guarded.child(1));
        Assertions.assertEquals(input.getOutput().get(2), guarded.child(2));
    }

    @Test
    void rejectsUnknownReferencesAndNonDeterminismBeforeBinding() {
        var input = input(false);
        for (String sql : List.of("missing", "derived", "db.operation", "rand()", "remote_udf(operation)",
                "try_cast(operation as int)", "cast(operation as bigint)", "cast(operation as int) + 1")) {
            var rules = new ConnectorWriteRules(Map.of("derived", sql), Set.of());
            Assertions.assertThrows(AnalysisException.class, () -> ConnectorWriteRuleBinder.apply(
                    rules, MemoTestUtils.createCascadesContext(input), input, COLUMNS, Set.of(), false), sql);
            Assertions.assertFalse(rules.isBound());
        }
    }
}
