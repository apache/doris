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

package org.apache.doris.nereids.trees.expressions.functions.udf;

import org.apache.doris.catalog.Function;
import org.apache.doris.catalog.Function.NullableMode;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.FunctionVolatility;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnBE;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.VolatileIdentity;
import org.apache.doris.nereids.trees.expressions.functions.Udf;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.thrift.TExpr;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class UdfVolatilityTest {

    @Test
    void testImmutablePythonUdfIsNotVolatileExpression() {
        PythonUdf udf = pythonUdf(FunctionVolatility.IMMUTABLE, VolatileIdentity.NON_VOLATILE);

        Assertions.assertTrue(udf.isDeterministic());
        Assertions.assertEquals(FunctionVolatility.IMMUTABLE, udf.getVolatility());
        Assertions.assertFalse(udf.containsVolatileExpression());
        Assertions.assertEquals(PythonUdf.class, new PythonUdfBuilder(udf).functionClass());
    }

    @Test
    void testVolatilePythonUdfUsesUniqueIdentity() {
        PythonUdf first = pythonUdf(FunctionVolatility.VOLATILE, VolatileIdentity.newVolatileIdentity());
        PythonUdf second = pythonUdf(FunctionVolatility.VOLATILE, VolatileIdentity.newVolatileIdentity());

        Assertions.assertFalse(first.isDeterministic());
        Assertions.assertEquals(FunctionVolatility.VOLATILE, first.getVolatility());
        Assertions.assertTrue(first.containsVolatileExpression());
        Assertions.assertNotEquals(first, second);

        Expression ignoredFirst = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(first, true);
        Expression ignoredSecond = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(second, true);
        Assertions.assertEquals(ignoredFirst, ignoredSecond);
    }

    @Test
    void testVolatileAndImmutableUdfAreNotEqual() {
        PythonUdf immutable = pythonUdf(FunctionVolatility.IMMUTABLE, VolatileIdentity.NON_VOLATILE);
        PythonUdf volatileUdf = pythonUdf(FunctionVolatility.VOLATILE, VolatileIdentity.newVolatileIdentity());

        Assertions.assertNotEquals(immutable, volatileUdf);
        Assertions.assertNotEquals(volatileUdf, immutable);
    }

    @Test
    void testJavaUdfVolatility() {
        JavaUdf udf = javaUdf(FunctionVolatility.STABLE, VolatileIdentity.NON_VOLATILE);

        Assertions.assertFalse(udf.isDeterministic());
        Assertions.assertEquals(FunctionVolatility.STABLE, udf.getVolatility());
        Assertions.assertFalse(udf.containsVolatileExpression());
    }

    @Test
    void testPythonUdafVolatility() {
        PythonUdaf immutable = pythonUdaf(FunctionVolatility.IMMUTABLE);
        PythonUdaf stable = pythonUdaf(FunctionVolatility.STABLE);

        Assertions.assertTrue(immutable.isDeterministic());
        Assertions.assertFalse(stable.isDeterministic());
        Assertions.assertEquals(FunctionVolatility.STABLE, stable.getCatalogFunction().getVolatility());
        Assertions.assertFalse(stable.containsVolatileExpression());
    }

    @Test
    void testPythonUdtfVolatility() {
        PythonUdtf immutable = pythonUdtf(FunctionVolatility.IMMUTABLE);
        PythonUdtf volatileUdtf = pythonUdtf(FunctionVolatility.VOLATILE);

        Assertions.assertTrue(immutable.isDeterministic());
        Assertions.assertFalse(volatileUdtf.isDeterministic());
        Assertions.assertEquals(FunctionVolatility.VOLATILE, volatileUdtf.getCatalogFunction().getVolatility());
        Assertions.assertTrue(volatileUdtf.containsVolatileExpression());
    }

    @Test
    void testVolatilePythonUdafUsesUniqueIdentity() {
        PythonUdaf first = pythonUdaf(FunctionVolatility.VOLATILE);
        PythonUdaf second = pythonUdaf(FunctionVolatility.VOLATILE);

        Assertions.assertTrue(first.containsVolatileExpression());
        Assertions.assertNotEquals(first, second);

        Expression ignoredFirst = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(first, true);
        Expression ignoredSecond = ExpressionUtils.setIgnoreUniqueIdForVolatileExpression(second, true);
        Assertions.assertEquals(ignoredFirst, ignoredSecond);
    }

    @Test
    void testPoolSizeSurvivesExpressionCopies() {
        int poolSize = 5;
        PythonUdf udf = pythonUdf(FunctionVolatility.VOLATILE,
                Udf.createVolatileIdentity(FunctionVolatility.VOLATILE), poolSize, -1);
        PythonUdaf udaf = pythonUdaf(FunctionVolatility.VOLATILE, poolSize, -1);
        PythonUdtf udtf = pythonUdtf(FunctionVolatility.VOLATILE, poolSize, -1);
        for (Function fn : new Function[]{
                udf.withChildren(udf.children()).getCatalogFunction(),
                udf.withIgnoreUniqueId(true).getCatalogFunction(),
                udf.withFreshVolatileIdentity().getCatalogFunction(),
                udaf.withDistinctAndChildren(true, udaf.children()).getCatalogFunction(),
                udaf.withIgnoreUniqueId(true).getCatalogFunction(),
                udaf.withFreshVolatileIdentity().getCatalogFunction(),
                udtf.withChildren(udtf.children()).getCatalogFunction(),
                udtf.withIgnoreUniqueId(true).getCatalogFunction(),
                udtf.withFreshVolatileIdentity().getCatalogFunction()}) {
            Assertions.assertEquals(poolSize, fn.getPoolSize());
        }
    }

    @Test
    void testAutoSuspendSurvivesExpressionCopies() {
        long value = 30;
        PythonUdf udf = pythonUdf(FunctionVolatility.VOLATILE,
                Udf.createVolatileIdentity(FunctionVolatility.VOLATILE), value);
        PythonUdaf udaf = pythonUdaf(FunctionVolatility.VOLATILE, value);
        PythonUdtf udtf = pythonUdtf(FunctionVolatility.VOLATILE, value);
        for (Function fn : new Function[]{
                udf.withChildren(udf.children()).getCatalogFunction(),
                udf.withIgnoreUniqueId(true).getCatalogFunction(),
                udf.withFreshVolatileIdentity().getCatalogFunction(),
                udaf.withDistinctAndChildren(true, udaf.children()).getCatalogFunction(),
                udaf.withIgnoreUniqueId(true).getCatalogFunction(),
                udaf.withFreshVolatileIdentity().getCatalogFunction(),
                udtf.withChildren(udtf.children()).getCatalogFunction(),
                udtf.withIgnoreUniqueId(true).getCatalogFunction(),
                udtf.withFreshVolatileIdentity().getCatalogFunction()}) {
            Assertions.assertEquals(value, fn.getAutoSuspend());
            Assertions.assertEquals(List.of("packaging==24.2", "six==1.17.0"), fn.getResolvedPythonPackages());
        }
    }

    @Test
    void testPackagedPythonUdfSkipsBeConstantFolding() throws Exception {
        PythonUdf packaged = pythonUdf(FunctionVolatility.IMMUTABLE, VolatileIdentity.NON_VOLATILE);
        PythonUdf unpackaged = new PythonUdf("py_plain", 2, "db1", Function.BinaryType.PYTHON_UDF, signature(),
                NullableMode.ALWAYS_NULLABLE, FunctionVolatility.IMMUTABLE, VolatileIdentity.NON_VOLATILE,
                null, "evaluate", null, null, "", false, 360, "3.10.2", "", 3, -1,
                List.of(), new IntegerLiteral(1));

        Assertions.assertTrue((boolean) Deencapsulation.invoke(
                FoldConstantRuleOnBE.class, "shouldSkipFold", packaged));
        Assertions.assertFalse((boolean) Deencapsulation.invoke(
                FoldConstantRuleOnBE.class, "shouldSkipFold", unpackaged));

        Method collectConst = FoldConstantRuleOnBE.class.getDeclaredMethod(
                "collectConst", Expression.class, Map.class, Map.class, IdGenerator.class);
        collectConst.setAccessible(true);
        Map<String, Expression> constMap = new HashMap<>();
        Map<String, TExpr> tExprMap = new HashMap<>();
        collectConst.invoke(null, packaged, constMap, tExprMap, ExprId.createGenerator());
        collectConst.invoke(null, new Add(packaged, new IntegerLiteral(2)),
                constMap, tExprMap, ExprId.createGenerator());
        Assertions.assertTrue(constMap.isEmpty());
        Assertions.assertTrue(tExprMap.isEmpty());
    }

    private PythonUdf pythonUdf(FunctionVolatility volatility, VolatileIdentity volatileIdentity) {
        return pythonUdf(volatility, volatileIdentity, 3, -1);
    }

    private PythonUdf pythonUdf(FunctionVolatility volatility, VolatileIdentity volatileIdentity, long autoSuspend) {
        return pythonUdf(volatility, volatileIdentity, 3, autoSuspend);
    }

    private PythonUdf pythonUdf(FunctionVolatility volatility, VolatileIdentity volatileIdentity, int poolSize,
            long autoSuspend) {
        return new PythonUdf("py_fn", 1, "db1", Function.BinaryType.PYTHON_UDF, signature(),
                NullableMode.ALWAYS_NULLABLE, volatility, volatileIdentity,
                null, "evaluate", null, null, "", false, 360, "3.10.2", "", poolSize, autoSuspend,
                List.of("packaging==24.2", "six==1.17.0"), new IntegerLiteral(1));
    }

    private JavaUdf javaUdf(FunctionVolatility volatility, VolatileIdentity volatileIdentity) {
        return new JavaUdf("java_fn", 1, "db1", Function.BinaryType.JAVA_UDF, signature(),
                NullableMode.ALWAYS_NULLABLE, volatility, volatileIdentity,
                null, "evaluate", null, null, "", false, 360, new IntegerLiteral(1));
    }

    private PythonUdaf pythonUdaf(FunctionVolatility volatility) {
        return pythonUdaf(volatility, 3, -1);
    }

    private PythonUdaf pythonUdaf(FunctionVolatility volatility, long autoSuspend) {
        return pythonUdaf(volatility, 3, autoSuspend);
    }

    private PythonUdaf pythonUdaf(FunctionVolatility volatility, int poolSize, long autoSuspend) {
        return new PythonUdaf("py_agg", 1, "db1", Function.BinaryType.PYTHON_UDF, signature(),
                IntegerType.INSTANCE, NullableMode.ALWAYS_NULLABLE, volatility, Udf.createVolatileIdentity(volatility),
                null, "Agg", null, null, null, null, null, null, null, false, "", false, 360,
                "3.10.2", "", poolSize, autoSuspend,
                List.of("packaging==24.2", "six==1.17.0"), new IntegerLiteral(1));
    }

    private PythonUdtf pythonUdtf(FunctionVolatility volatility) {
        return pythonUdtf(volatility, 3, -1);
    }

    private PythonUdtf pythonUdtf(FunctionVolatility volatility, long autoSuspend) {
        return pythonUdtf(volatility, 3, autoSuspend);
    }

    private PythonUdtf pythonUdtf(FunctionVolatility volatility, int poolSize, long autoSuspend) {
        return new PythonUdtf("py_table", 1, "db1", Function.BinaryType.PYTHON_UDF, signature(),
                NullableMode.ALWAYS_NULLABLE, volatility, Udf.createVolatileIdentity(volatility),
                null, "evaluate", null, null, "", false, 360, "3.10.2", "", poolSize, autoSuspend,
                List.of("packaging==24.2", "six==1.17.0"), new IntegerLiteral(1));
    }

    private FunctionSignature signature() {
        return FunctionSignature.ret(IntegerType.INSTANCE).args(IntegerType.INSTANCE);
    }
}
