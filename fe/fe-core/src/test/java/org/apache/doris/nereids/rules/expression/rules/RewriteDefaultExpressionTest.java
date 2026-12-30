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

package org.apache.doris.nereids.rules.expression.rules;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.connector.spi.write.ConnectorWriteRules;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteTestHelper;
import org.apache.doris.nereids.rules.expression.ExpressionRuleExecutor;
import org.apache.doris.nereids.trees.expressions.Default;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

public class RewriteDefaultExpressionTest extends ExpressionRewriteTestHelper {

    private static final long TABLE_ID = 17L;
    private static final int FIELD_ID = 3;

    @BeforeEach
    public void setUp() {
        executor = new ExpressionRuleExecutor(ImmutableList.of(bottomUp(RewriteDefaultExpression.INSTANCE)));
    }

    @Test
    public void writeOnlyDefaultResolvesAgainstPinnedWriterSchema() {
        // UPDATE t ... WHERE score = DEFAULT(score): the scanned column carries no write-only default, the writer
        // schema pinned for the statement's target does.
        SlotReference score = scoreSlot(true);
        pinWriterColumn("9");

        Expression rewritten = executor.rewrite(new Default(score), context);

        Assertions.assertEquals(
                TypeCoercionUtils.castIfNotSameType(PARSER.parseExpression("9"), IntegerType.INSTANCE), rewritten);
    }

    @Test
    public void generatedPlaceholderCannotBecomeAPredicateDefault() {
        SlotReference score = scoreSlot(true);
        pinWriterColumn("NULL");
        cascadesContext.getStatementContext().setConnectorWriteRules(TABLE_ID,
                new ConnectorWriteRules(Map.of(), Map.of("SCORE", "x * 2"), List.of()));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> executor.rewrite(new Default(score), context));
        Assertions.assertTrue(error.getMessage().contains("DEFAULT cannot be used on generated column"));
    }

    @Test
    public void unsetFieldIdsMatchOnlyOneColumnByName() {
        SlotReference score = scoreSlot(true);
        score.getOriginalColumn().get().setUniqueId(Column.COLUMN_UNIQUE_ID_INIT_VALUE);
        Column first = new Column("id", PrimitiveType.INT, true);
        first.setConnectorDefaultValueSql("1");
        Column second = new Column("SCORE", PrimitiveType.INT, true);
        second.setConnectorDefaultValueSql("7");
        StatementContext statement = cascadesContext.getStatementContext();
        statement.setConnectorWriteSchema(TABLE_ID, ImmutableList.of(first, second));
        Assertions.assertEquals(new IntegerLiteral(7), executor.rewrite(new Default(score), context));
        statement.setConnectorWriteSchema(TABLE_ID, ImmutableList.of(first, second, new Column(second)));
        Assertions.assertThrows(AnalysisException.class, () -> executor.rewrite(new Default(score), context));
        statement.setConnectorWriteSchema(TABLE_ID, ImmutableList.of(first));
        Assertions.assertThrows(AnalysisException.class, () -> executor.rewrite(new Default(score), context));
    }

    @Test
    public void mappedColumnsCannotFallBackToReusedNames() {
        SlotReference score = scoreSlot(true);
        Column replacement = new Column("score", PrimitiveType.INT, true);
        replacement.setUniqueId(FIELD_ID + 1);
        replacement.setConnectorDefaultValueSql("1");
        cascadesContext.getStatementContext().setConnectorWriteSchema(TABLE_ID, ImmutableList.of(replacement));
        Assertions.assertThrows(AnalysisException.class, () -> executor.rewrite(new Default(score), context));
    }

    @Test
    public void writeOnlyDefaultOfAWriterColumnOfAnotherTypeIsRejected() {
        // The read schema can still hold the INT column after it was promoted to BIGINT outside Doris, while the
        // writer schema pinned for the statement has the BIGINT column and its new default, which an INT cannot hold.
        SlotReference score = scoreSlot(true);
        pinWriterColumn(PrimitiveType.BIGINT, "4900000001");

        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> executor.rewrite(new Default(score), context));

        Assertions.assertTrue(e.getMessage().contains("DEFAULT(score) reads the column as INT but the table now writes"
                + " it as BIGINT; the table changed outside Doris, refresh it and retry"), e.getMessage());
    }

    @Test
    public void writeOnlyDefaultOfAnotherTypeIsRejectedInsideAnExpressionBoundToTheReadType() {
        // UPDATE t ... WHERE IF(TRUE, DEFAULT(score), 0) = 4900000001: IF was bound with the INT of the read column,
        // so substituting the BIGINT default would later fold into CAST(4900000001 AS INT), NULL in non-strict mode.
        SlotReference score = scoreSlot(true);
        pinWriterColumn(PrimitiveType.BIGINT, "4900000001");
        If ifExpr = new If(BooleanLiteral.TRUE, new Default(score), new IntegerLiteral(0));
        Assertions.assertEquals(IntegerType.INSTANCE, ifExpr.getDataType());

        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> executor.rewrite(ifExpr, context));

        Assertions.assertTrue(e.getMessage().contains("refresh it and retry"), e.getMessage());
    }

    @Test
    public void writeOnlyDefaultOutsideTheWriteTargetIsRejected() {
        // SELECT DEFAULT(score) FROM t writes nothing, so nothing carries the write-only default.
        SlotReference score = scoreSlot(true);

        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> executor.rewrite(new Default(score), context));

        Assertions.assertTrue(e.getMessage().contains(
                "DEFAULT(score) must reference a column of the table that this statement writes"), e.getMessage());
    }

    @Test
    public void writeOnlyDefaultInADeleteIsRejected() {
        // DELETE FROM t WHERE score = DEFAULT(score): the statement pins the writer schema for its delete sink, but
        // it writes no row values, so the write-only default 9 must not match the rows it deletes.
        SlotReference score = scoreSlot(true);
        pinWriterColumn("9");
        cascadesContext.getStatementContext().addConnectorDeleteTarget(TABLE_ID);

        AnalysisException e = Assertions.assertThrows(AnalysisException.class,
                () -> executor.rewrite(new Default(score), context));

        Assertions.assertTrue(e.getMessage().contains("DEFAULT(score) cannot be used in a DELETE: the defaults of"
                + " this table apply only to the rows that a statement writes"), e.getMessage());
    }

    @Test
    public void readSchemaDefaultIsKeptWithoutWriteOnlyDefaults() {
        // A connector whose read schema carries its defaults (hive) resolves from the scanned column as before.
        SlotReference score = scoreSlot(false);
        pinWriterColumn("9");

        Expression rewritten = executor.rewrite(new Default(score), context);

        Assertions.assertEquals(new NullLiteral(IntegerType.INSTANCE), rewritten);
    }

    private SlotReference scoreSlot(boolean writeOnlyDefaults) {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.getId()).thenReturn(TABLE_ID);
        Mockito.when(table.hasWriteOnlyDefaults()).thenReturn(writeOnlyDefaults);
        Column readColumn = new Column("score", PrimitiveType.INT, true);
        readColumn.setUniqueId(FIELD_ID);
        return SlotReference.fromColumn(new ExprId(1), table, readColumn, ImmutableList.of());
    }

    private void pinWriterColumn(String defaultSql) {
        pinWriterColumn(PrimitiveType.INT, defaultSql);
    }

    private void pinWriterColumn(PrimitiveType type, String defaultSql) {
        Column writeColumn = new Column("score", type, true);
        writeColumn.setUniqueId(FIELD_ID);
        writeColumn.setConnectorDefaultValueSql(defaultSql);
        cascadesContext.getStatementContext().setConnectorWriteSchema(TABLE_ID, ImmutableList.of(writeColumn));
    }
}
