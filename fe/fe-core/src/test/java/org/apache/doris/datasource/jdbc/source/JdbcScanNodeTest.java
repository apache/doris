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

package org.apache.doris.datasource.jdbc.source;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.BinaryPredicate.Operator;
import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.CastExpr;
import org.apache.doris.analysis.CompoundPredicate;
import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.FloatLiteral;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.InPredicate;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.IsNullPredicate;
import org.apache.doris.analysis.LikePredicate;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.VarBinaryLiteral;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Function;
import org.apache.doris.catalog.JdbcTable;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.thrift.TFunctionBinaryType;
import org.apache.doris.thrift.TOdbcTableType;

import mockit.Expectations;
import mockit.Mocked;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;

public class JdbcScanNodeTest {

    @Test
    public void testBackslashTextStaysLocal() throws Exception {
        Method method = JdbcScanNode.class.getDeclaredMethod("shouldPushDownConjunct",
                TOdbcTableType.class, Expr.class);
        method.setAccessible(true);
        SlotRef slot = new SlotRef(null, "path_text");
        slot.setType(Type.STRING);
        StringLiteral path = new StringLiteral("dir\\notes");
        Expr eq = new BinaryPredicate(Operator.EQ, slot, path);
        Expr plain = new BinaryPredicate(Operator.EQ, slot, new StringLiteral("notes"));
        for (TOdbcTableType dialect : Arrays.asList(TOdbcTableType.MYSQL, TOdbcTableType.CLICKHOUSE,
                TOdbcTableType.POSTGRESQL)) {
            Assert.assertEquals(true, method.invoke(null, dialect, plain));
            Assert.assertEquals(false, method.invoke(null, dialect, eq));
            Assert.assertEquals(false, method.invoke(null, dialect,
                    new InPredicate(slot, Arrays.asList(new StringLiteral("notes"), path), false)));
            Assert.assertEquals(false, method.invoke(null, dialect,
                    new CompoundPredicate(CompoundPredicate.Operator.OR, plain, eq)));
        }
    }

    @Test
    public void testUdfNamedAbsStaysLocal() throws Exception {
        Method method = JdbcScanNode.class.getDeclaredMethod("shouldPushDownConjunct",
                TOdbcTableType.class, Expr.class);
        method.setAccessible(true);
        SlotRef slot = new SlotRef(null, "k");
        slot.setType(Type.INT);
        FunctionCallExpr call = new FunctionCallExpr("abs", Arrays.asList(slot));
        Function function = new Function(call.getFnName(), Arrays.asList(Type.INT), Type.INT, false);
        call.setFn(function);
        Expr filter = new BinaryPredicate(Operator.EQ, call, new IntLiteral(1));
        Assert.assertEquals(true, method.invoke(null, TOdbcTableType.MYSQL, filter));
        function.setBinaryType(TFunctionBinaryType.JAVA_UDF);
        Assert.assertEquals(false, method.invoke(null, TOdbcTableType.MYSQL, filter));
        Expr nested = new FunctionCallExpr("abs", Arrays.asList(call));
        Assert.assertEquals(false, method.invoke(null, TOdbcTableType.CLICKHOUSE, nested));
    }

    @Test
    public void testZonedTimestampCalendarFunctionsStayLocal() throws Exception {
        Method method = JdbcScanNode.class.getDeclaredMethod("shouldPushDownConjunct",
                TOdbcTableType.class, Expr.class);
        method.setAccessible(true);
        SlotRef slot = new SlotRef(null, "event_time");
        slot.setType(ScalarType.createTimeStampTzType(6));
        Expr year = new FunctionCallExpr("year", Arrays.asList(slot));
        for (TOdbcTableType dialect : Arrays.asList(TOdbcTableType.MYSQL, TOdbcTableType.CLICKHOUSE)) {
            Assert.assertEquals(false, method.invoke(null, dialect,
                    new BinaryPredicate(Operator.EQ, year, new IntLiteral(2020))));
        }
        // A direct null check is timezone-independent and should still be pushed down.
        Assert.assertEquals(true, method.invoke(null, TOdbcTableType.MYSQL, new IsNullPredicate(slot, false)));
    }

    @Test
    public void testZonedTimestampLiteralStaysLocal() throws Exception {
        Method method = JdbcScanNode.class.getDeclaredMethod("shouldPushDownConjunct",
                TOdbcTableType.class, Expr.class);
        method.setAccessible(true);
        SlotRef slot = new SlotRef(null, "event_time");
        slot.setType(ScalarType.createTimeStampTzType(6));
        DateLiteral literal = new DateLiteral(java.time.LocalDateTime.parse("2020-01-02T04:01:00.111333"),
                ScalarType.createTimeStampTzType(6));
        for (TOdbcTableType dialect : TOdbcTableType.values()) {
            Assert.assertEquals(false, method.invoke(null, dialect,
                    new BinaryPredicate(Operator.EQ, slot, literal)));
            Assert.assertEquals(false, method.invoke(null, dialect,
                    new InPredicate(slot, Arrays.asList(literal), false)));
        }
    }

    @Test
    public void testPostgresTimestampPredicatesObserveDecodedNulls() throws Exception {
        Method method = JdbcScanNode.class.getDeclaredMethod("shouldPushDownConjunct",
                TOdbcTableType.class, Expr.class);
        method.setAccessible(true);
        SlotRef slot = new SlotRef(null, "event_time");
        slot.setType(ScalarType.createTimeStampTzType(6));
        SlotRef other = new SlotRef(null, "other_time");
        other.setType(slot.getType());
        // Non-null source values outside the Doris range become NULL only after JDBC decoding.
        for (Expr predicate : Arrays.asList(new IsNullPredicate(slot, false), new IsNullPredicate(slot, true),
                new BinaryPredicate(Operator.EQ, slot, other),
                new BinaryPredicate(Operator.EQ_FOR_NULL, slot, other),
                new CompoundPredicate(CompoundPredicate.Operator.OR, new IsNullPredicate(slot, false),
                        new BinaryPredicate(Operator.EQ, new SlotRef(null, "id"), new IntLiteral(1))))) {
            Assert.assertEquals(false, method.invoke(null, TOdbcTableType.POSTGRESQL, predicate));
        }
        Assert.assertEquals(true, method.invoke(null, TOdbcTableType.MYSQL, new IsNullPredicate(slot, false)));
        SlotRef localTime = new SlotRef(null, "local_time");
        localTime.setType(ScalarType.createDatetimeV2Type(6));
        Assert.assertEquals(true, method.invoke(null, TOdbcTableType.POSTGRESQL, new IsNullPredicate(localTime, false)));
        Assert.assertEquals(true, method.invoke(null, TOdbcTableType.POSTGRESQL,
                new BinaryPredicate(Operator.EQ, new SlotRef(null, "id"), new IntLiteral(1))));
    }

    @Test
    public void testBinaryInPredicatesStayLocal() throws Exception {
        Method method = JdbcScanNode.class.getDeclaredMethod("shouldPushDownConjunct",
                TOdbcTableType.class, Expr.class);
        method.setAccessible(true);
        SlotRef slot = new SlotRef(null, "binary_col");
        slot.setType(Type.VARBINARY);
        for (TOdbcTableType dialect : Arrays.asList(TOdbcTableType.POSTGRESQL,
                TOdbcTableType.ORACLE, TOdbcTableType.SQLSERVER, TOdbcTableType.DB2,
                TOdbcTableType.OCEANBASE_ORACLE)) {
            for (Operator operator : Arrays.asList(Operator.EQ, Operator.NE, Operator.LT)) {
                Assert.assertEquals(false, method.invoke(null, dialect,
                        new BinaryPredicate(operator, slot, new VarBinaryLiteral(new byte[] {0, (byte) 0xff}))));
            }
            for (boolean notIn : Arrays.asList(false, true)) {
                Expr predicate = new InPredicate(slot, Arrays.asList(
                        new VarBinaryLiteral(new byte[] {(byte) 0xde, 0, (byte) 0xff}),
                        new VarBinaryLiteral(new byte[0])), notIn);
                Assert.assertEquals(false, method.invoke(null, dialect, predicate));
                Expr compound = new CompoundPredicate(CompoundPredicate.Operator.OR, predicate,
                        new BinaryPredicate(Operator.EQ, new SlotRef(null, "id"), new IntLiteral(1)));
                Assert.assertEquals(false, method.invoke(null, dialect, compound));
            }
            Assert.assertEquals(true, method.invoke(null, dialect,
                    new InPredicate(new SlotRef(null, "id"), Arrays.asList(new IntLiteral(1)), false)));
        }
        Assert.assertEquals(true, method.invoke(null, TOdbcTableType.MYSQL,
                new InPredicate(slot, Arrays.asList(new VarBinaryLiteral(new byte[] {0, (byte) 0xff})), false)));
    }

    @Test
    public void testUuidOrderingStaysLocal() throws Exception {
        Method method = JdbcScanNode.class.getDeclaredMethod("shouldPushDownConjunct",
                TOdbcTableType.class, Expr.class);
        method.setAccessible(true);
        SlotRef slot = new SlotRef(null, "u");
        slot.setType(Type.UUID);
        Expr literal = new org.apache.doris.analysis.UuidLiteral("80000000-0000-0000-0000-000000000000");
        SlotRef values = new SlotRef(null, "values");
        values.setType(ArrayType.create(ArrayType.create(Type.UUID, true), true));
        Type text = ArrayType.create(ArrayType.create(Type.STRING, true), true);
        Expr cast = new CastExpr(text, values, null);
        Assert.assertEquals(false, method.invoke(null, TOdbcTableType.MYSQL,
                new BinaryPredicate(Operator.NE, cast, cast)));
        SlotRef other = new SlotRef(null, "v");
        other.setType(Type.UUID);
        Expr range = new BinaryPredicate(Operator.GT, slot, other);
        range.setType(Type.BOOLEAN);
        Expr comparison = new BinaryPredicate(Operator.GT, new IntLiteral(2), new IntLiteral(1));
        comparison.setType(Type.BOOLEAN);
        Expr rejected = new org.apache.doris.analysis.UuidLiteral("00000000-0000-8000-0100-000000000000");
        Assert.assertEquals(false, method.invoke(null, TOdbcTableType.MYSQL,
                new BinaryPredicate(Operator.NE, slot, rejected)));
        for (TOdbcTableType dialect : Arrays.asList(TOdbcTableType.SQLSERVER, TOdbcTableType.CLICKHOUSE,
                TOdbcTableType.MYSQL)) {
            for (Operator operator : Arrays.asList(Operator.EQ, Operator.NE)) {
                Assert.assertEquals(false, method.invoke(null, dialect,
                        new BinaryPredicate(operator, range, comparison)));
                Assert.assertEquals(true, method.invoke(null, dialect, new BinaryPredicate(operator, slot, other)));
            }
            for (Operator operator : Arrays.asList(Operator.LT, Operator.LE, Operator.GT, Operator.GE)) {
                Assert.assertEquals(false, method.invoke(null, dialect,
                        new BinaryPredicate(operator, slot, literal)));
            }
            Assert.assertEquals(true, method.invoke(null, dialect, new BinaryPredicate(Operator.EQ, slot, literal)));
            Assert.assertEquals(true, method.invoke(null, dialect, new BinaryPredicate(Operator.NE, slot, literal)));
        }
    }

    @Mocked
    private JdbcTable mockTable;

    @Test
    public void testSimpleBinaryPredicate() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral intLiteral = new IntLiteral(1);
        BinaryPredicate predicate = new BinaryPredicate(Operator.EQ, idSlot, intLiteral);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, predicate, mockTable);
        Assert.assertEquals("(\"ID\" = 1)", result);

        result = JdbcScanNode.conjunctExprToString(TOdbcTableType.ORACLE, predicate, mockTable);
        Assert.assertEquals("(\"ID\" = 1)", result);
    }

    @Test
    public void testSimpleCompoundPredicate() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral intLiteral = new IntLiteral(1);
        BinaryPredicate leftPred = new BinaryPredicate(Operator.EQ, idSlot, intLiteral);

        SlotRef nameSlot = new SlotRef(null, "NAME");
        StringLiteral stringLiteral = new StringLiteral("test");
        BinaryPredicate rightPred = new BinaryPredicate(Operator.EQ, nameSlot, stringLiteral);

        CompoundPredicate compoundPredicate = new CompoundPredicate(CompoundPredicate.Operator.OR, leftPred, rightPred);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, compoundPredicate, mockTable);
        Assert.assertEquals("((\"ID\" = 1) OR (\"NAME\" = 'test'))", result);
    }

    @Test
    public void testNestedCompoundPredicate() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // ID = 1 OR (NAME = 'test' AND AGE > 18)
        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral intLiteral = new IntLiteral(1);
        BinaryPredicate leftPred = new BinaryPredicate(Operator.EQ, idSlot, intLiteral);

        SlotRef nameSlot = new SlotRef(null, "NAME");
        StringLiteral stringLiteral = new StringLiteral("test");
        BinaryPredicate namePred = new BinaryPredicate(Operator.EQ, nameSlot, stringLiteral);

        SlotRef ageSlot = new SlotRef(null, "AGE");
        IntLiteral ageLiteral = new IntLiteral(18);
        BinaryPredicate agePred = new BinaryPredicate(Operator.GT, ageSlot, ageLiteral);

        CompoundPredicate innerComp = new CompoundPredicate(CompoundPredicate.Operator.AND, namePred, agePred);
        CompoundPredicate outerComp = new CompoundPredicate(CompoundPredicate.Operator.OR, leftPred, innerComp);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, outerComp, mockTable);
        Assert.assertEquals("((\"ID\" = 1) OR ((\"NAME\" = 'test') AND (\"AGE\" > 18)))", result);
    }

    @Test
    public void testComplexNestedCompoundPredicate() {

        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // (ID = 1 OR NAME = 'test') AND (AGE > 18 OR DEPT = 'HR')
        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral intLiteral = new IntLiteral(1);
        BinaryPredicate idPred = new BinaryPredicate(Operator.EQ, idSlot, intLiteral);

        SlotRef nameSlot = new SlotRef(null, "NAME");
        StringLiteral nameLiteral = new StringLiteral("test");
        BinaryPredicate namePred = new BinaryPredicate(Operator.EQ, nameSlot, nameLiteral);

        SlotRef ageSlot = new SlotRef(null, "AGE");
        IntLiteral ageLiteral = new IntLiteral(18);
        BinaryPredicate agePred = new BinaryPredicate(Operator.GT, ageSlot, ageLiteral);

        SlotRef deptSlot = new SlotRef(null, "DEPT");
        StringLiteral deptLiteral = new StringLiteral("HR");
        BinaryPredicate deptPred = new BinaryPredicate(Operator.EQ, deptSlot, deptLiteral);

        CompoundPredicate leftComp = new CompoundPredicate(CompoundPredicate.Operator.OR, idPred, namePred);
        CompoundPredicate rightComp = new CompoundPredicate(CompoundPredicate.Operator.OR, agePred, deptPred);
        CompoundPredicate outerComp = new CompoundPredicate(CompoundPredicate.Operator.AND, leftComp, rightComp);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, outerComp, mockTable);
        Assert.assertEquals("(((\"ID\" = 1) OR (\"NAME\" = 'test')) AND ((\"AGE\" > 18) OR (\"DEPT\" = 'HR')))", result);
    }

    @Test
    public void testDateLiteralOracle() throws Exception {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        DateLiteral dateLiteral = new DateLiteral("2023-01-01 12:34:56", Type.DATETIME);

        SlotRef dateSlot = new SlotRef(null, "CREATE_TIME");
        BinaryPredicate datePred = new BinaryPredicate(Operator.GE, dateSlot, dateLiteral);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.ORACLE, datePred, mockTable);
        Assert.assertTrue(result.contains("to_date('2023-01-01 12:34:56', 'yyyy-mm-dd hh24:mi:ss')"));
        Assert.assertTrue(result.startsWith("\"CREATE_TIME\" >= "));
    }

    @Test
    public void testDateLiteralTrino() throws Exception {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        DateLiteral dateLiteral = new DateLiteral("2023-01-01 12:34:56", Type.DATETIME);

        SlotRef dateSlot = new SlotRef(null, "CREATE_TIME");
        BinaryPredicate datePred = new BinaryPredicate(Operator.GE, dateSlot, dateLiteral);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.TRINO, datePred, mockTable);
        Assert.assertTrue(result.contains("timestamp '2023-01-01 12:34:56'"));
        Assert.assertTrue(result.startsWith("\"CREATE_TIME\" >= "));
    }

    @Test
    public void testDateLiteralCompoundPredicateOracle() throws Exception {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // ID = 1 OR CREATE_TIME >= '2023-01-01'
        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral intLiteral = new IntLiteral(1);
        BinaryPredicate idPred = new BinaryPredicate(Operator.EQ, idSlot, intLiteral);

        DateLiteral dateLiteral = new DateLiteral("2023-01-01 12:34:56", Type.DATETIME);

        SlotRef dateSlot = new SlotRef(null, "CREATE_TIME");
        BinaryPredicate datePred = new BinaryPredicate(Operator.GE, dateSlot, dateLiteral);

        CompoundPredicate compPred = new CompoundPredicate(CompoundPredicate.Operator.OR, idPred, datePred);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.ORACLE, compPred, mockTable);
        Assert.assertTrue(result.contains("to_date('2023-01-01 12:34:56', 'yyyy-mm-dd hh24:mi:ss')"));
        Assert.assertTrue(result.contains("\"ID\" = 1"));
        Assert.assertTrue(result.contains(" OR "));
    }

    @Test
    public void testBoolLiteral() {
        // 1 = 1 (true literal)
        BoolLiteral boolLiteral = new BoolLiteral(true);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, boolLiteral, mockTable);
        Assert.assertEquals("1 = 1", result);
    }

    @Test
    public void testComplexPredicateWithDateComparisons() throws Exception {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // (ID = 1 OR NAME = 'test') AND (CREATE_TIME >= '2023-01-01' AND UPDATE_TIME <= '2023-12-31')
        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral intLiteral = new IntLiteral(1);
        BinaryPredicate idPred = new BinaryPredicate(Operator.EQ, idSlot, intLiteral);

        SlotRef nameSlot = new SlotRef(null, "NAME");
        StringLiteral nameLiteral = new StringLiteral("test");
        BinaryPredicate namePred = new BinaryPredicate(Operator.EQ, nameSlot, nameLiteral);

        DateLiteral startDateLiteral = new DateLiteral("2023-01-01 00:00:00", Type.DATETIME);
        DateLiteral endDateLiteral = new DateLiteral("2023-12-31 23:59:59", Type.DATETIME);

        SlotRef createTimeSlot = new SlotRef(null, "CREATE_TIME");
        BinaryPredicate createTimePred = new BinaryPredicate(Operator.GE, createTimeSlot, startDateLiteral);

        SlotRef updateTimeSlot = new SlotRef(null, "UPDATE_TIME");
        BinaryPredicate updateTimePred = new BinaryPredicate(Operator.LE, updateTimeSlot, endDateLiteral);

        CompoundPredicate leftComp = new CompoundPredicate(CompoundPredicate.Operator.OR, idPred, namePred);
        CompoundPredicate rightComp = new CompoundPredicate(CompoundPredicate.Operator.AND, createTimePred, updateTimePred);
        CompoundPredicate outerComp = new CompoundPredicate(CompoundPredicate.Operator.AND, leftComp, rightComp);

        // Test for Oracle
        String oracleResult = JdbcScanNode.conjunctExprToString(TOdbcTableType.ORACLE, outerComp, mockTable);
        Assert.assertTrue(oracleResult.contains("to_date('2023-01-01 00:00:00', 'yyyy-mm-dd hh24:mi:ss')"));
        Assert.assertTrue(oracleResult.contains("to_date('2023-12-31 23:59:59', 'yyyy-mm-dd hh24:mi:ss')"));

        // Test for Trino
        String trinoResult = JdbcScanNode.conjunctExprToString(TOdbcTableType.TRINO, outerComp, mockTable);
        Assert.assertTrue(trinoResult.contains("timestamp '2023-01-01 00:00:00'"));
        Assert.assertTrue(trinoResult.contains("timestamp '2023-12-31 23:59:59'"));

        // Test for MySQL (no special date formatting)
        String mysqlResult = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, outerComp, mockTable);
        Assert.assertTrue(mysqlResult.contains("'2023-01-01 00:00:00'"));
        Assert.assertTrue(mysqlResult.contains("'2023-12-31 23:59:59'"));

        // Test for SQL Server (CONVERT with style 121)
        String sqlserverResult = JdbcScanNode.conjunctExprToString(TOdbcTableType.SQLSERVER, outerComp, mockTable);
        Assert.assertTrue(sqlserverResult.contains("CONVERT(DATETIME, '2023-01-01 00:00:00', 121)"));
        Assert.assertTrue(sqlserverResult.contains("CONVERT(DATETIME, '2023-12-31 23:59:59', 121)"));
    }

    @Test
    public void testDifferentComparisonOperators() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        SlotRef ageSlot = new SlotRef(null, "AGE");
        IntLiteral ageLiteral = new IntLiteral(30);

        // AGE < 30
        BinaryPredicate ltPred = new BinaryPredicate(Operator.LT, ageSlot, ageLiteral);
        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, ltPred, mockTable);
        Assert.assertEquals("(\"AGE\" < 30)", result);

        // AGE <= 30
        BinaryPredicate lePred = new BinaryPredicate(Operator.LE, ageSlot, ageLiteral);
        result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, lePred, mockTable);
        Assert.assertEquals("(\"AGE\" <= 30)", result);

        // AGE > 30
        BinaryPredicate gtPred = new BinaryPredicate(Operator.GT, ageSlot, ageLiteral);
        result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, gtPred, mockTable);
        Assert.assertEquals("(\"AGE\" > 30)", result);

        // AGE >= 30
        BinaryPredicate gePred = new BinaryPredicate(Operator.GE, ageSlot, ageLiteral);
        result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, gePred, mockTable);
        Assert.assertEquals("(\"AGE\" >= 30)", result);

        // AGE != 30
        BinaryPredicate nePred = new BinaryPredicate(Operator.NE, ageSlot, ageLiteral);
        result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, nePred, mockTable);
        Assert.assertEquals("(\"AGE\" != 30)", result);
    }

    @Test
    public void testIsNullPredicates() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // NAME IS NULL
        SlotRef nameSlot = new SlotRef(null, "NAME");
        IsNullPredicate isNullPred = new IsNullPredicate(nameSlot, false);
        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, isNullPred, mockTable);
        Assert.assertEquals("\"NAME\" IS NULL", result);

        // NAME IS NOT NULL
        IsNullPredicate isNotNullPred = new IsNullPredicate(nameSlot, true);
        result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, isNotNullPred, mockTable);
        Assert.assertEquals("\"NAME\" IS NOT NULL", result);
    }

    @Test
    public void testCompoundIsNullPredicates() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // ID = 1 AND NAME IS NULL
        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral intLiteral = new IntLiteral(1);
        BinaryPredicate idPred = new BinaryPredicate(Operator.EQ, idSlot, intLiteral);

        SlotRef nameSlot = new SlotRef(null, "NAME");
        IsNullPredicate isNullPred = new IsNullPredicate(nameSlot, false);

        CompoundPredicate compPred = new CompoundPredicate(CompoundPredicate.Operator.AND, idPred, isNullPred);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, compPred, mockTable);
        Assert.assertEquals("((\"ID\" = 1) AND \"NAME\" IS NULL)", result);
    }

    @Test
    public void testLikePredicates() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // NAME LIKE 'test%'
        SlotRef nameSlot = new SlotRef(null, "NAME");
        StringLiteral pattern = new StringLiteral("test%");
        LikePredicate likePred = new LikePredicate(LikePredicate.Operator.LIKE, nameSlot, pattern);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, likePred, mockTable);
        Assert.assertEquals("\"NAME\" LIKE 'test%'", result);

    }

    @Test
    public void testFloatLiteral() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // SALARY > 5000.50
        SlotRef salarySlot = new SlotRef(null, "SALARY");
        FloatLiteral floatLiteral = new FloatLiteral(5000.50);
        BinaryPredicate salaryPred = new BinaryPredicate(Operator.GT, salarySlot, floatLiteral);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, salaryPred, mockTable);
        Assert.assertEquals("(\"SALARY\" > 5000.5)", result);
    }

    @Test
    public void testVeryComplexNestedPredicate() {

        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // (ID > 10 AND ID < 100) OR (NAME LIKE 'test%' AND (DEPT = 'HR' OR SALARY > 5000.0))
        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral id10 = new IntLiteral(10);
        IntLiteral id100 = new IntLiteral(100);
        BinaryPredicate idGt10 = new BinaryPredicate(Operator.GT, idSlot, id10);
        BinaryPredicate idLt100 = new BinaryPredicate(Operator.LT, idSlot, id100);

        CompoundPredicate idRange = new CompoundPredicate(CompoundPredicate.Operator.AND, idGt10, idLt100);

        SlotRef nameSlot = new SlotRef(null, "NAME");
        StringLiteral pattern = new StringLiteral("test%");
        LikePredicate nameLike = new LikePredicate(LikePredicate.Operator.LIKE, nameSlot, pattern);

        SlotRef deptSlot = new SlotRef(null, "DEPT");
        StringLiteral deptLiteral = new StringLiteral("HR");
        BinaryPredicate deptEq = new BinaryPredicate(Operator.EQ, deptSlot, deptLiteral);

        SlotRef salarySlot = new SlotRef(null, "SALARY");
        FloatLiteral salaryLiteral = new FloatLiteral(5000.0);
        BinaryPredicate salaryGt = new BinaryPredicate(Operator.GT, salarySlot, salaryLiteral);

        CompoundPredicate deptOrSalary = new CompoundPredicate(CompoundPredicate.Operator.OR, deptEq, salaryGt);
        CompoundPredicate nameAndDeptSalary = new CompoundPredicate(CompoundPredicate.Operator.AND, nameLike, deptOrSalary);

        CompoundPredicate finalPred = new CompoundPredicate(CompoundPredicate.Operator.OR, idRange, nameAndDeptSalary);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, finalPred, mockTable);
        Assert.assertEquals("(((\"ID\" > 10) AND (\"ID\" < 100)) OR (\"NAME\" LIKE 'test%' AND ((\"DEPT\" = 'HR') OR (\"SALARY\" > 5000))))", result);
    }

    @Test
    public void testTripleNestedCompoundPredicate() {

        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // (ID = 1 OR (NAME = 'test' AND (AGE > 18 OR DEPT = 'HR')))
        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral intLiteral = new IntLiteral(1);
        BinaryPredicate idPred = new BinaryPredicate(Operator.EQ, idSlot, intLiteral);

        SlotRef nameSlot = new SlotRef(null, "NAME");
        StringLiteral nameLiteral = new StringLiteral("test");
        BinaryPredicate namePred = new BinaryPredicate(Operator.EQ, nameSlot, nameLiteral);

        SlotRef ageSlot = new SlotRef(null, "AGE");
        IntLiteral ageLiteral = new IntLiteral(18);
        BinaryPredicate agePred = new BinaryPredicate(Operator.GT, ageSlot, ageLiteral);

        SlotRef deptSlot = new SlotRef(null, "DEPT");
        StringLiteral deptLiteral = new StringLiteral("HR");
        BinaryPredicate deptPred = new BinaryPredicate(Operator.EQ, deptSlot, deptLiteral);

        CompoundPredicate innerComp = new CompoundPredicate(CompoundPredicate.Operator.OR, agePred, deptPred);
        CompoundPredicate middleComp = new CompoundPredicate(CompoundPredicate.Operator.AND, namePred, innerComp);
        CompoundPredicate outerComp = new CompoundPredicate(CompoundPredicate.Operator.OR, idPred, middleComp);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, outerComp, mockTable);
        Assert.assertEquals("((\"ID\" = 1) OR ((\"NAME\" = 'test') AND ((\"AGE\" > 18) OR (\"DEPT\" = 'HR'))))", result);
    }

    @Test
    public void testDateLiteralSQLServerDatetime() throws Exception {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // Test DATETIME type with SQL Server
        DateLiteral dateLiteral = new DateLiteral("2026-02-28 12:30:12", Type.DATETIME);

        SlotRef dateSlot = new SlotRef(null, "data_time");
        BinaryPredicate datePred = new BinaryPredicate(Operator.GT, dateSlot, dateLiteral);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.SQLSERVER, datePred, mockTable);
        Assert.assertTrue(result.contains("CONVERT(DATETIME, '2026-02-28 12:30:12', 121)"));
        Assert.assertTrue(result.startsWith("\"data_time\" > "));
    }

    @Test
    public void testDateLiteralSQLServerDate() throws Exception {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // Test DATE type with SQL Server
        DateLiteral dateLiteral = new DateLiteral("2026-02-28", Type.DATEV2);

        SlotRef dateSlot = new SlotRef(null, "create_date");
        BinaryPredicate datePred = new BinaryPredicate(Operator.GE, dateSlot, dateLiteral);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.SQLSERVER, datePred, mockTable);
        Assert.assertTrue(result.contains("CONVERT(DATE, '2026-02-28', 23)"));
        Assert.assertTrue(result.startsWith("\"create_date\" >= "));
    }

    @Test
    public void testDateLiteralSQLServerDatetimeV2WithFractionalSeconds() throws Exception {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // Test DATETIMEV2 type with fractional seconds (as SQL Server datetime maps to DATETIMEV2)
        DateLiteral dateLiteral = new DateLiteral("2026-02-28 12:30:12.123",
                ScalarType.createDatetimeV2Type(3));

        SlotRef dateSlot = new SlotRef(null, "data_time");
        BinaryPredicate datePred = new BinaryPredicate(Operator.GT, dateSlot, dateLiteral);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.SQLSERVER, datePred, mockTable);
        Assert.assertTrue(result.contains("CONVERT(DATETIME, '2026-02-28 12:30:12.123', 121)"));
        Assert.assertTrue(result.startsWith("\"data_time\" > "));
    }

    @Test
    public void testDateLiteralSQLServerInPredicate() throws Exception {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // Test IN predicate with datetime literals for SQL Server
        SlotRef dateSlot = new SlotRef(null, "data_time");
        DateLiteral date1 = new DateLiteral("2026-01-01 00:00:00", Type.DATETIME);
        DateLiteral date2 = new DateLiteral("2026-06-15 12:00:00", Type.DATETIME);
        DateLiteral date3 = new DateLiteral("2026-12-31 23:59:59", Type.DATETIME);

        List<Expr> inList = Arrays.asList(date1, date2, date3);
        InPredicate inPred = new InPredicate(dateSlot, inList, false);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.SQLSERVER, inPred, mockTable);
        Assert.assertTrue(result.contains("CONVERT(DATETIME, '2026-01-01 00:00:00', 121)"));
        Assert.assertTrue(result.contains("CONVERT(DATETIME, '2026-06-15 12:00:00', 121)"));
        Assert.assertTrue(result.contains("CONVERT(DATETIME, '2026-12-31 23:59:59', 121)"));
        Assert.assertTrue(result.contains("IN ("));
    }

    @Test
    public void testDateLiteralSQLServerCompoundPredicate() throws Exception {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // Test compound predicate: ID = 1 AND data_time > '2026-02-28 12:30:12'
        SlotRef idSlot = new SlotRef(null, "ID");
        IntLiteral intLiteral = new IntLiteral(1);
        BinaryPredicate idPred = new BinaryPredicate(Operator.EQ, idSlot, intLiteral);

        DateLiteral dateLiteral = new DateLiteral("2026-02-28 12:30:12", Type.DATETIME);
        SlotRef dateSlot = new SlotRef(null, "data_time");
        BinaryPredicate datePred = new BinaryPredicate(Operator.GT, dateSlot, dateLiteral);

        CompoundPredicate compPred = new CompoundPredicate(CompoundPredicate.Operator.AND, idPred, datePred);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.SQLSERVER, compPred, mockTable);
        Assert.assertTrue(result.contains("CONVERT(DATETIME, '2026-02-28 12:30:12', 121)"));
        Assert.assertTrue(result.contains("\"ID\" = 1"));
        Assert.assertTrue(result.contains(" AND "));
    }

    @Test
    public void testBoolLiteralSQLServerBinaryPredicate() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // SQL Server `bit` maps to Doris BOOLEAN. `bit_value = '1'` is folded to a boolean
        // literal during analysis and must be pushed down as `= 1`, not `= TRUE`, otherwise
        // SQL Server reports "Invalid column name 'TRUE'". See issue #64464.
        SlotRef bitSlot = new SlotRef(null, "bit_value");

        BinaryPredicate eqTrue = new BinaryPredicate(Operator.EQ, bitSlot, new BoolLiteral(true));
        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.SQLSERVER, eqTrue, mockTable);
        Assert.assertEquals("\"bit_value\" = 1", result);
        Assert.assertFalse(result.contains("TRUE"));

        BinaryPredicate eqFalse = new BinaryPredicate(Operator.EQ, bitSlot, new BoolLiteral(false));
        result = JdbcScanNode.conjunctExprToString(TOdbcTableType.SQLSERVER, eqFalse, mockTable);
        Assert.assertEquals("\"bit_value\" = 0", result);
        Assert.assertFalse(result.contains("FALSE"));
    }

    @Test
    public void testBoolLiteralSQLServerInPredicate() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        SlotRef bitSlot = new SlotRef(null, "bit_value");
        List<Expr> inList = Arrays.asList(new BoolLiteral(true), new BoolLiteral(false));
        InPredicate inPred = new InPredicate(bitSlot, inList, false);

        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.SQLSERVER, inPred, mockTable);
        Assert.assertEquals("\"bit_value\" IN (1, 0)", result);
        Assert.assertFalse(result.contains("TRUE"));
        Assert.assertFalse(result.contains("FALSE"));
    }

    @Test
    public void testBoolLiteralOracleBinaryPredicate() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // Oracle has no boolean type either; render as 1/0.
        SlotRef flagSlot = new SlotRef(null, "FLAG");
        BinaryPredicate eqTrue = new BinaryPredicate(Operator.EQ, flagSlot, new BoolLiteral(true));
        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.ORACLE, eqTrue, mockTable);
        Assert.assertEquals("\"FLAG\" = 1", result);
    }

    @Test
    public void testBoolLiteralMysqlKeepsKeyword() {
        new Expectations() {{
                mockTable.getProperRemoteColumnName((TOdbcTableType) any, anyString);
                result = new mockit.Delegate() {
                    String getProperColumnName(TOdbcTableType tableType, String colName) {
                        return "\"" + colName + "\"";
                    }
                };
            }};

        // MySQL accepts TRUE/FALSE and PostgreSQL requires it (strict boolean type),
        // so the keyword rendering must be preserved for non-integer-boolean dialects.
        SlotRef flagSlot = new SlotRef(null, "flag");
        BinaryPredicate eqTrue = new BinaryPredicate(Operator.EQ, flagSlot, new BoolLiteral(true));
        String result = JdbcScanNode.conjunctExprToString(TOdbcTableType.MYSQL, eqTrue, mockTable);
        Assert.assertEquals("(\"flag\" = TRUE)", result);
    }
}
