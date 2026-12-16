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

package org.apache.doris.datasource.scan;

import org.apache.doris.analysis.Expr;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.jdbc.JdbcColumnHandle;
import org.apache.doris.connector.jdbc.JdbcDbType;
import org.apache.doris.connector.jdbc.JdbcFunctionPushdownConfig;
import org.apache.doris.connector.jdbc.JdbcQueryBuilder;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.datasource.connector.converter.ExprToConnectorExpressionConverter;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Guards how {@link PluginDrivenScanNode} keeps CAST predicates in Doris for a connector that cannot
 * evaluate them, such as Paimon.
 *
 * <p>The neutral expression converter drops CASTs, so a pushed {@code CAST(code AS INT) = 5} would reach
 * the connector as {@code code = 5} and could prune files that hold {@code '05'} or {@code ' 5'}, losing
 * rows. A connector that returns false from {@code supportsCastPredicatePushdown} therefore never receives
 * a conjunct with a CAST anywhere in its tree; the conjunct stays in Doris and is evaluated after the
 * scan. branch-4.x fixed the same row loss inside its Paimon predicate converter (#67933); master enforces
 * it in {@code buildRemainingFilter}, which had no direct test.</p>
 *
 * <p>A cast into or out of ARRAY, MAP or STRUCT stays in Doris even for a connector that accepts casts: the
 * stripped operand has another shape than the cast's result, so {@code code = CAST([true] AS STRING)} would
 * reach the connector as {@code code} against the element list {@code [true]}, while Doris compares with
 * {@code [1]}.</p>
 *
 * <p>The conjuncts come from planning real queries, so the shapes are the ones Nereids produces. The
 * filter is then built through the real private method on a {@code CALLS_REAL_METHODS} node with only the
 * connector metadata injected.</p>
 */
public class PluginDrivenScanNodeCastPredicateTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        createDatabase("db1");
        createTables("create table db1.cast_predicates (id int, code string, amount decimal(10, 2),"
                + " arr array<int>, m map<string, int>, s struct<f:int>, u uuid, v uuid, a int, b int, c int, d int,"
                + " au array<uuid>, atxt array<string>, mu map<string,array<uuid>>, st struct<f:array<uuid>>,"
                + " ts timestamptz(6))"
                + " distributed by hash(id) properties('replication_num' = '1')");
    }

    @ParameterizedTest
    @ValueSource(strings = {"cast(code as int) = 5", "5 = cast(code as int)", "cast(code as int) > 5",
            "cast(code as int) in (5, 6)", "cast(code as int) not in (5, 6)",
            "cast(code as int) is null", "cast(code as int) is not null",
            "cast(code as int) = 5 or id = 1", "cast(amount as decimal(10, 1)) = 1.2"})
    public void castConjunctsStayInDoris(String predicate) throws Exception {
        List<Expr> conjuncts = planConjuncts(predicate);
        // Precondition: the planner keeps the CAST as a CastExpr node, the shape the rule looks for.
        Assertions.assertTrue(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsCastExpr), predicate);
        List<Expr> before = Expr.cloneList(conjuncts);

        PluginDrivenScanNode node = nodeWith(conjuncts, false);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");

        Assertions.assertFalse(filter.isPresent(), predicate);
        // Nothing was sent to the connector, so the source LIMIT must stay off ...
        Assertions.assertEquals(Collections.emptyList(),
                Deencapsulation.getField(node, "filteredToOriginalIndex"), predicate);
        // ... and every conjunct must remain for Doris to evaluate.
        Assertions.assertEquals(before, conjuncts, predicate);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "cast(ts as timestamptz(0)) < cast('2022-01-02 00:00:00.2+00:00' as timestamptz(6))",
            "cast(ts as string) = '2022-01-02 00:00:00.000000+00:00'",
            "cast(ts as datetimev2(6)) < '2022-01-03 00:00:00'",
            "cast(ts as string) is null",
            "cast(ts as string) = 'x' or id = 1"})
    public void timestampCastsKeepPredicatesAndLimitLocalForEveryConnector(String predicate) throws Exception {
        List<Expr> conjuncts = planConjuncts(predicate);
        Assertions.assertTrue(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsTimestampTzCast),
                "the planned predicate must retain its timestamp cast: " + predicate);
        List<Expr> before = Expr.cloneList(conjuncts);
        for (boolean supportsCast : new boolean[] {false, true}) {
            PluginDrivenScanNode node = nodeWith(conjuncts, supportsCast);
            Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");
            List<Integer> mapping = Deencapsulation.getField(node, "filteredToOriginalIndex");
            Assertions.assertTrue(filter.isEmpty(), predicate);
            Assertions.assertEquals(Collections.emptyList(), mapping);
            Assertions.assertEquals(-1L, PluginDrivenScanNode.effectiveSourceLimit(1L, mapping != null));
            Assertions.assertEquals(before, conjuncts, "the original expression must still be evaluated locally");
        }
    }

    @Test
    public void castAroundTimestampFunctionKeepsJdbcInstantGuard() throws Exception {
        List<Expr> conjuncts = planConjuncts("cast(days_diff(ts, ts) as string) = '0'");
        Assertions.assertTrue(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsCastExpr));
        // The cast's direct input and output are not instants: this passes the scan CAST gate.
        Assertions.assertFalse(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsTimestampTzCast));
        ConnectorExpression filter = ExprToConnectorExpressionConverter.convertConjuncts(conjuncts);
        for (JdbcDbType dialect : new JdbcDbType[] {JdbcDbType.MYSQL, JdbcDbType.CLICKHOUSE,
                JdbcDbType.ORACLE, JdbcDbType.OCEANBASE_ORACLE}) {
            JdbcQueryBuilder builder = new JdbcQueryBuilder(dialect,
                    JdbcFunctionPushdownConfig.create(dialect, null, true), Collections.emptyMap());
            String sql = builder.buildQuery("db", "tbl", Collections.singletonList(
                    new JdbcColumnHandle("ts", "ts", ConnectorType.of("TIMESTAMPTZ", 6, 0))),
                    Optional.of(filter), 1);
            Assertions.assertFalse(sql.contains("WHERE"), sql);
            Assertions.assertFalse(sql.contains("LIMIT"), sql);
        }
    }

    @Test
    public void timestampCastDoesNotBlockIndependentPlainFilter() throws Exception {
        List<Expr> conjuncts = planConjuncts("cast(ts as string) = 'x' and id = 1");
        Assertions.assertEquals(2, conjuncts.size());
        List<Expr> before = Expr.cloneList(conjuncts);
        for (boolean supportsCast : new boolean[] {false, true}) {
            PluginDrivenScanNode node = nodeWith(conjuncts, supportsCast);
            Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");
            ConnectorComparison comparison = Assertions.assertInstanceOf(ConnectorComparison.class,
                    filter.orElseThrow());
            Assertions.assertEquals("id", ((ConnectorColumnRef) comparison.getLeft()).getColumnName());
            List<Integer> mapping = Deencapsulation.getField(node, "filteredToOriginalIndex");
            Assertions.assertEquals(1, mapping.size());
            Assertions.assertEquals(-1L, PluginDrivenScanNode.effectiveSourceLimit(1L, mapping != null));
            Assertions.assertEquals(before, conjuncts);
        }
    }

    @Test
    public void independentPlainConjunctIsStillPushed() throws Exception {
        List<Expr> conjuncts = planConjuncts("cast(code as int) = 5 and id = 1");
        Assertions.assertEquals(2, conjuncts.size());
        int plainIndex = PluginDrivenScanNode.containsCastExpr(conjuncts.get(0)) ? 1 : 0;
        Assertions.assertFalse(PluginDrivenScanNode.containsCastExpr(conjuncts.get(plainIndex)));
        List<Expr> before = Expr.cloneList(conjuncts);

        PluginDrivenScanNode node = nodeWith(conjuncts, false);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");

        Assertions.assertTrue(filter.isPresent());
        Assertions.assertTrue(filter.get() instanceof ConnectorComparison, filter.get().toString());
        ConnectorComparison comparison = (ConnectorComparison) filter.get();
        Assertions.assertEquals("id", ((ConnectorColumnRef) comparison.getLeft()).getColumnName());
        Assertions.assertEquals(Collections.singletonList(plainIndex),
                Deencapsulation.getField(node, "filteredToOriginalIndex"));
        Assertions.assertEquals(before, conjuncts);
    }

    @ParameterizedTest
    @ValueSource(strings = {"code = '5'", "id > 1", "id in (1, 2)"})
    public void plainConjunctsArePushedWhole(String predicate) throws Exception {
        List<Expr> conjuncts = planConjuncts(predicate);
        Assertions.assertFalse(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsCastExpr), predicate);

        PluginDrivenScanNode node = nodeWith(conjuncts, false);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");

        Assertions.assertTrue(filter.isPresent(), predicate);
        // Every conjunct went to the connector, so no index remapping is needed.
        Assertions.assertNull(Deencapsulation.getField(node, "filteredToOriginalIndex"), predicate);
    }

    @Test
    public void castConjunctIsPushedWhenTheConnectorAcceptsCasts() throws Exception {
        List<Expr> conjuncts = planConjuncts("cast(code as int) = 5");

        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");

        // The same conjunct is pushed once the connector accepts CASTs, so the rule above is the switch.
        Assertions.assertTrue(filter.isPresent());
        Assertions.assertNull(Deencapsulation.getField(node, "filteredToOriginalIndex"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"code = cast([true] as string)", "code in (cast([true] as string), 'x')",
            "code like cast(['a%'] as string)", "cast(arr as string) = '[1]'", "arr = cast('[1]' as array<int>)",
            "cast(m as string) = '{\"k\":1}'", "cast(s as string) = '{\"f\":1}'"})
    public void complexKindCastConjunctsStayInDorisWhenTheConnectorAcceptsCasts(String predicate) throws Exception {
        List<Expr> conjuncts = planConjuncts(predicate);
        // Precondition: the planner does not fold the CAST away (FE cannot fold a cast between kinds).
        Assertions.assertTrue(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsCastExpr), predicate);
        List<Expr> before = Expr.cloneList(conjuncts);

        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");

        Assertions.assertFalse(filter.isPresent(), predicate);
        Assertions.assertEquals(Collections.emptyList(),
                Deencapsulation.getField(node, "filteredToOriginalIndex"), predicate);
        Assertions.assertEquals(before, conjuncts, predicate);
    }

    @Test
    public void arrayToArrayCastIsPushedWhenTheConnectorAcceptsCasts() throws Exception {
        List<Expr> conjuncts = planConjuncts("cast(arr as array<bigint>) = [1, 2]");
        Assertions.assertTrue(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsCastExpr));

        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");

        // A cast between two ARRAY types keeps the value a list, so it is an ordinary cast.
        Assertions.assertTrue(filter.isPresent());
        Assertions.assertNull(Deencapsulation.getField(node, "filteredToOriginalIndex"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"cast(u as string) <> '00112233445566778899aabbccddeeff'",
            "'00112233445566778899aabbccddeeff' <> cast(u as string)",
            "cast(u as string) in ('00112233445566778899aabbccddeeff')",
            "cast(u as string) is not null", "cast(u as string) like '0011%'",
            "cast(u as string) <> code", "cast(code as uuid) = u",
            "cast(u as string) <> '00112233445566778899aabbccddeeff' or id = 1"})
    public void uuidValueCastsStayLocalEvenWhenTheConnectorAcceptsCasts(String predicate) throws Exception {
        List<Expr> conjuncts = planConjuncts(predicate);
        Assertions.assertTrue(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsCastExpr), predicate);
        List<Expr> before = Expr.cloneList(conjuncts);
        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");
        Assertions.assertFalse(filter.isPresent(), predicate);
        // A stripped UUID cast changes comparison semantics, so its source LIMIT must stay off too.
        Assertions.assertEquals(Collections.emptyList(),
                Deencapsulation.getField(node, "filteredToOriginalIndex"), predicate);
        Assertions.assertEquals(before, conjuncts, predicate);
    }

    @Test
    public void uuidCastDoesNotBlockAnIndependentPlainConjunct() throws Exception {
        List<Expr> conjuncts = planConjuncts("cast(u as string) <> code and id = 1");
        int plainIndex = PluginDrivenScanNode.containsCastExpr(conjuncts.get(0)) ? 1 : 0;
        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");
        Assertions.assertTrue(filter.isPresent());
        Assertions.assertEquals(Collections.singletonList(plainIndex),
                Deencapsulation.getField(node, "filteredToOriginalIndex"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"cast(au as array<string>) <> atxt", "atxt <> cast(au as array<string>)",
            "cast(atxt as array<uuid>) = au", "cast(mu as map<string,array<string>>) is not null",
            "cast(st as struct<f:array<string>>) is not null",
            "cast(au as array<string>) <> atxt or id = 1"})
    public void nestedUuidValueCastsStayLocal(String predicate) throws Exception {
        List<Expr> conjuncts = planConjuncts(predicate);
        Assertions.assertTrue(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsCastExpr), predicate);
        List<Expr> before = Expr.cloneList(conjuncts);
        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");
        Assertions.assertFalse(filter.isPresent(), predicate);
        Assertions.assertEquals(Collections.emptyList(),
                Deencapsulation.getField(node, "filteredToOriginalIndex"), predicate);
        Assertions.assertEquals(before, conjuncts, predicate);
    }

    @Test
    public void nestedUuidCastKeepsIndependentConjunctPushable() throws Exception {
        List<Expr> conjuncts = planConjuncts("cast(au as array<string>) <> atxt and id = 1");
        int plainIndex = PluginDrivenScanNode.containsCastExpr(conjuncts.get(0)) ? 1 : 0;
        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");
        Assertions.assertTrue(filter.isPresent());
        Assertions.assertEquals(Collections.singletonList(plainIndex),
                Deencapsulation.getField(node, "filteredToOriginalIndex"));
    }

    @Test
    public void identityNestedUuidCastRemainsPushable() throws Exception {
        List<Expr> conjuncts = planConjuncts("cast(au as array<uuid>) = au");
        Assertions.assertFalse(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsUuidValueCast));
        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");
        Assertions.assertTrue(filter.isPresent());
        Assertions.assertNull(Deencapsulation.getField(node, "filteredToOriginalIndex"));
    }

    @Test
    public void uuidComparisonInsideCaseKeepsItsPredicateAndLimitLocal() throws Exception {
        String predicate = "(case when u > v then a when id < 0 then b else c end) = d";
        PluginDrivenScanNode node = nodeWith(planConjuncts(predicate), true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");
        Assertions.assertFalse(filter.isPresent());
        Assertions.assertEquals(Collections.emptyList(), Deencapsulation.getField(node, "filteredToOriginalIndex"));

        List<Expr> conjuncts = planConjuncts(predicate + " and id > 0");
        node = nodeWith(conjuncts, true);
        filter = Deencapsulation.invoke(node, "buildRemainingFilter");
        Assertions.assertTrue(filter.isPresent());
        Assertions.assertInstanceOf(ConnectorComparison.class, filter.get());
        List<Integer> indices = Deencapsulation.getField(node, "filteredToOriginalIndex");
        Assertions.assertEquals(1, indices.size());
        ConnectorComparison comparison = (ConnectorComparison) filter.get();
        Assertions.assertEquals("id", ((ConnectorColumnRef) comparison.getLeft()).getColumnName());

        node = nodeWith(planConjuncts("(case when a > b then a when id < 0 then b else c end) = d"), true);
        filter = Deencapsulation.invoke(node, "buildRemainingFilter");
        Assertions.assertTrue(filter.isPresent(), "ordinary integer CASE remains available for pushdown");
        Assertions.assertNull(Deencapsulation.getField(node, "filteredToOriginalIndex"));
    }

    private List<Expr> planConjuncts(String predicate) throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext,
                "select * from db1.cast_predicates where " + predicate);
        executor.execute();
        Assertions.assertNotEquals(org.apache.doris.qe.QueryState.MysqlStateType.ERR,
                connectContext.getState().getStateType(), connectContext.getState().getErrorMessage());
        return executor.planner().getScanNodes().get(0).getConjuncts();
    }

    /**
     * A node whose connector declares {@code supportsCast} and whose conjuncts are {@code conjuncts}.
     * {@code cachedMetadata} is injected directly so the per-statement metadata funnel stays out of the test.
     */
    private static PluginDrivenScanNode nodeWith(List<Expr> conjuncts, boolean supportsCast) {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.supportsCastPredicatePushdown(Mockito.any())).thenReturn(supportsCast);
        Deencapsulation.setField(node, "cachedMetadata", metadata);
        Deencapsulation.setField(node, "conjuncts", conjuncts);
        return node;
    }
}
