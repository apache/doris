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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.DecimalLiteral;
import org.apache.doris.analysis.FloatLiteral;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.NullLiteral;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.CoordInterface;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.RowBatch;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TResultBatch;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class SelectIntoUserVariableCommandTest extends TestWithFeService {

    private final NereidsParser parser = new NereidsParser();

    @Test
    public void testParseMySqlConnectorCleanupStatements() {
        // MySqlConnector 2.6.2 cleanup statement
        LogicalPlan plan262 = parser.parseSingle("SELECT SLEEP(0) INTO @__MySqlConnector__Sleep;");
        Assertions.assertInstanceOf(SelectIntoUserVariableCommand.class, plan262);
        SelectIntoUserVariableCommand cmd262 = (SelectIntoUserVariableCommand) plan262;
        Assertions.assertEquals(Collections.singletonList("__MySqlConnector__Sleep"), cmd262.getVariableNames());

        // MySqlConnector 2.3.7 cleanup statement with U+E001 characters
        String puaSep = String.valueOf((char) 0xE001);
        String var237 = puaSep + "MySqlConnector" + puaSep + "Sleep";
        String sql237 = "SELECT SLEEP(0) INTO @" + var237 + ";";
        LogicalPlan plan237 = parser.parseSingle(sql237);
        Assertions.assertInstanceOf(SelectIntoUserVariableCommand.class, plan237);
        SelectIntoUserVariableCommand cmd237 = (SelectIntoUserVariableCommand) plan237;
        Assertions.assertEquals(Collections.singletonList(var237), cmd237.getVariableNames());
    }

    @Test
    public void testParseMultipleVariablesCteUnionAndQuotes() {
        LogicalPlan multi = parser.parseSingle("SELECT 1, 'abc', NULL INTO @a, @`b`, @'c'");
        Assertions.assertInstanceOf(SelectIntoUserVariableCommand.class, multi);
        Assertions.assertEquals(Arrays.asList("a", "b", "c"),
                ((SelectIntoUserVariableCommand) multi).getVariableNames());

        LogicalPlan ctePlan = parser.parseSingle(
                "WITH t AS (SELECT 1 AS k) SELECT k FROM t ORDER BY k LIMIT 1 INTO @res");
        Assertions.assertInstanceOf(SelectIntoUserVariableCommand.class, ctePlan);
        Assertions.assertEquals(Collections.singletonList("res"),
                ((SelectIntoUserVariableCommand) ctePlan).getVariableNames());

        LogicalPlan unionPlan = parser.parseSingle(
                "(SELECT 1) UNION ALL (SELECT 2) LIMIT 1 INTO @u");
        Assertions.assertInstanceOf(SelectIntoUserVariableCommand.class, unionPlan);
        Assertions.assertEquals(Collections.singletonList("u"),
                ((SelectIntoUserVariableCommand) unionPlan).getVariableNames());

        // INTO OUTFILE must remain unaffected
        LogicalPlan outfilePlan = parser.parseSingle("SELECT 1 INTO OUTFILE 'file:///tmp/out_'");
        Assertions.assertInstanceOf(LogicalFileSink.class, outfilePlan);

        // EXPLAIN SELECT ... INTO @var is rejected
        Assertions.assertThrows(ParseException.class, () -> parser.parseSingle("EXPLAIN SELECT 1 INTO @a"));
    }

    @Test
    public void testToLiteralExprCoversScalarTypesAndNull() throws Exception {
        Assertions.assertInstanceOf(NullLiteral.class,
                SelectIntoUserVariableCommand.toLiteralExpr(null, Type.INT));
        Assertions.assertInstanceOf(NullLiteral.class,
                SelectIntoUserVariableCommand.toLiteralExpr("x", Type.NULL));

        LiteralExpr boolTrue = SelectIntoUserVariableCommand.toLiteralExpr("1", Type.BOOLEAN);
        Assertions.assertInstanceOf(BoolLiteral.class, boolTrue);
        Assertions.assertTrue(((BoolLiteral) boolTrue).getValue());

        LiteralExpr boolFalse = SelectIntoUserVariableCommand.toLiteralExpr("0", Type.BOOLEAN);
        Assertions.assertInstanceOf(BoolLiteral.class, boolFalse);
        Assertions.assertFalse(((BoolLiteral) boolFalse).getValue());

        LiteralExpr intLit = SelectIntoUserVariableCommand.toLiteralExpr("42", Type.INT);
        Assertions.assertInstanceOf(IntLiteral.class, intLit);
        Assertions.assertEquals(42L, ((IntLiteral) intLit).getValue());

        LiteralExpr doubleLit = SelectIntoUserVariableCommand.toLiteralExpr("3.5", Type.DOUBLE);
        Assertions.assertInstanceOf(FloatLiteral.class, doubleLit);
        Assertions.assertEquals(Type.DOUBLE, doubleLit.getType());

        LiteralExpr nanLit = SelectIntoUserVariableCommand.toLiteralExpr("NaN", Type.DOUBLE);
        Assertions.assertInstanceOf(StringLiteral.class, nanLit);

        LiteralExpr decLit = SelectIntoUserVariableCommand.toLiteralExpr("12.34",
                ScalarType.createDecimalV3Type(4, 2));
        Assertions.assertInstanceOf(DecimalLiteral.class, decLit);

        LiteralExpr dateLit = SelectIntoUserVariableCommand.toLiteralExpr("2026-12-29", Type.DATEV2);
        Assertions.assertInstanceOf(DateLiteral.class, dateLit);

        LiteralExpr strLit = SelectIntoUserVariableCommand.toLiteralExpr("hello", Type.VARCHAR);
        Assertions.assertInstanceOf(StringLiteral.class, strLit);
        Assertions.assertEquals("hello", strLit.getStringValue());
    }

    @Test
    public void testRunInFeAssignsVariablesAndValidatesColumnCount() throws Exception {
        // 1. Single row, multiple types, case-insensitive lookup, OK state (not EOF/ResultSet)
        String sql = "SELECT 7, 'ok', NULL, TRUE INTO @MyInt, @my_str, @my_null, @my_bool";
        new StmtExecutor(connectContext, sql).execute();

        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
        Literal intVal = connectContext.getLiteralForUserVar("myint");
        Assertions.assertInstanceOf(IntegerLikeLiteral.class, intVal);
        Assertions.assertEquals(7, ((IntegerLikeLiteral) intVal).getIntValue());
        Literal strVal = connectContext.getLiteralForUserVar("my_str");
        Assertions.assertInstanceOf(StringLikeLiteral.class, strVal);
        Assertions.assertEquals("ok", strVal.getStringValue());
        Assertions.assertTrue(connectContext.getLiteralForUserVar("my_null").isNullLiteral());
        Literal boolVal = connectContext.getLiteralForUserVar("my_bool");
        Assertions.assertInstanceOf(BooleanLiteral.class, boolVal);
        Assertions.assertTrue(((BooleanLiteral) boolVal).getValue());

        // 2. Duplicate variable names: last value wins
        new StmtExecutor(connectContext, "SELECT 1, 2 INTO @dup, @dup").execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
        Assertions.assertEquals(2, ((IntegerLikeLiteral) connectContext.getLiteralForUserVar("dup")).getIntValue());

        // 3. Zero rows: leaves existing variable unchanged and returns OK
        new StmtExecutor(connectContext, "SELECT 99 FROM (SELECT 1 AS a) t WHERE a = 2 INTO @dup").execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
        Assertions.assertEquals(2, ((IntegerLikeLiteral) connectContext.getLiteralForUserVar("dup")).getIntValue());

        // 4. Column count mismatch -> QueryState records error code 1222
        new StmtExecutor(connectContext, "SELECT 1, 2 INTO @only_one").execute();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
        Assertions.assertEquals(ErrorCode.ERR_WRONG_NUMBER_OF_COLUMNS_IN_SELECT,
                connectContext.getState().getErrorCode());
    }

    @Test
    public void testCollectAtMostOneRowFromCoordinator() throws Exception {
        // 1. Single row with non-null and null columns
        CoordInterface singleCoord = Mockito.mock(CoordInterface.class);
        RowBatch singleBatch = new RowBatch();
        TResultBatch singleResult = new TResultBatch();
        singleResult.setRows(Collections.singletonList(encodeMysqlTextRow("1", null, "")));
        singleBatch.setBatch(singleResult);
        singleBatch.setEos(true);
        Mockito.when(singleCoord.getNext()).thenReturn(singleBatch);

        List<String> row = SelectIntoUserVariableCommand.collectAtMostOneRow(singleCoord, 3);
        Assertions.assertEquals(Arrays.asList("1", null, ""), row);

        // 2. Zero rows
        CoordInterface emptyCoord = Mockito.mock(CoordInterface.class);
        RowBatch emptyBatch = new RowBatch();
        emptyBatch.setEos(true);
        Mockito.when(emptyCoord.getNext()).thenReturn(emptyBatch);
        Assertions.assertNull(SelectIntoUserVariableCommand.collectAtMostOneRow(emptyCoord, 1));

        // 3. More than one row -> cancels coordinator and throws ERR_TOO_MANY_ROWS (1172)
        CoordInterface multiCoord = Mockito.mock(CoordInterface.class);
        RowBatch multiBatch = new RowBatch();
        TResultBatch multiResult = new TResultBatch();
        multiResult.setRows(Arrays.asList(encodeMysqlTextRow("1"), encodeMysqlTextRow("2")));
        multiBatch.setBatch(multiResult);
        multiBatch.setEos(true);
        Mockito.when(multiCoord.getNext()).thenReturn(multiBatch);

        UserException rowEx = Assertions.assertThrows(UserException.class,
                () -> SelectIntoUserVariableCommand.collectAtMostOneRow(multiCoord, 1));
        Assertions.assertEquals(ErrorCode.ERR_TOO_MANY_ROWS, rowEx.getMysqlErrorCode());
        Mockito.verify(multiCoord).cancel(Mockito.any(Status.class));
    }

    private static ByteBuffer encodeMysqlTextRow(String... values) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (String v : values) {
            if (v == null) {
                out.write(0xFB);
            } else {
                byte[] bytes = v.getBytes(StandardCharsets.UTF_8);
                out.write(bytes.length);
                out.write(bytes, 0, bytes.length);
            }
        }
        return ByteBuffer.wrap(out.toByteArray());
    }
}
