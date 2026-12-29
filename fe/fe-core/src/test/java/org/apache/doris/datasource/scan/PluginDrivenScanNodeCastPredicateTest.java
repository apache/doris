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
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ScanNodePropertiesResult;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TColumnCategory;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;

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
 * <p>A column cast to a string is kept in Doris for every connector, including one that accepts CASTs:
 * {@code CAST(id AS VARCHAR) >= '100'} would reach it as {@code id >= 100} and prune a file holding only
 * {@code 15}, although {@code '15' >= '100'}.</p>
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
                + " au array<uuid>, atxt array<string>, mu map<string,array<uuid>>, st struct<f:array<uuid>>)"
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

    @Test
    public void onlyCommonProofsPruneThePredicateAndItsLastInput() throws Exception {
        List<Expr> planned = planConjuncts("cast(code as int) = 5 and id = 1");
        Expr cast = planned.stream().filter(PluginDrivenScanNode::containsCastExpr).findFirst().get();
        Expr plain = planned.stream().filter(expr -> !PluginDrivenScanNode.containsCastExpr(expr)).findFirst().get();
        for (boolean mixed : List.of(true, false)) {
            List<Expr> predicates = new ArrayList<>(List.of(cast, plain));
            List<Integer> columns = readColumns(predicates, Set.of(0), mixed ? Set.of() : Set.of(0), -1);
            Assertions.assertEquals(mixed ? List.of(cast, plain) : List.of(cast), predicates);
            Assertions.assertEquals(mixed ? List.of(0, 1) : List.of(0), columns);
        }
    }

    @Test
    public void partialIntersectionUsesSentIndicesAfterCast() throws Exception {
        List<Expr> predicates = new ArrayList<>(planConjuncts("cast(code as int) = 5 and a = 1 and b = 2 and c = 3"));
        predicates.sort((left, right) -> Boolean.compare(PluginDrivenScanNode.containsCastExpr(right),
                PluginDrivenScanNode.containsCastExpr(left)));
        Assertions.assertTrue(PluginDrivenScanNode.containsCastExpr(predicates.get(0)));
        List<Expr> original = List.copyOf(predicates);
        // Only sent index 1 (original index 2) is guaranteed by both files.
        Assertions.assertEquals(List.of(0, 1, 3), readColumns(predicates, Set.of(0, 1), Set.of(1, 2), -1));
        Assertions.assertEquals(List.of(original.get(0), original.get(1), original.get(3)), predicates);
    }

    @ParameterizedTest
    @ValueSource(ints = {8192, 10000, 10001})
    public void lastFilterPreservesSmallLimitParallelism(int limit) throws Exception {
        List<Expr> predicates = new ArrayList<>(planConjuncts("a = 1"));
        Assertions.assertEquals(List.of(0), readColumns(predicates, Set.of(0), Set.of(0), limit));
        Assertions.assertEquals(limit > 10000, predicates.isEmpty());
    }

    @Test
    public void constantProjectionRetainsOnlyOneDriver() throws Exception {
        List<Expr> predicates = new ArrayList<>(planConjuncts("a = 1 and b = 2"));
        Assertions.assertEquals(List.of(0), readColumns(predicates, Set.of(0, 1), Set.of(0, 1), -1));
        Assertions.assertTrue(predicates.isEmpty());
    }

    @Test
    public void projectedInputSurvivesWhenOnlyItsPredicateIsProven() throws Exception {
        List<Expr> predicates = new ArrayList<>(planConjuncts("a = 1 and b = 2"));
        Expr residual = predicates.get(1);
        SlotId projected = predicates.get(0).getInputSlotRef().iterator().next().getDesc().getId();
        Assertions.assertEquals(List.of(0, 1), readColumns(predicates, Set.of(0), Set.of(0), -1, Set.of(projected)));
        Assertions.assertEquals(List.of(residual), predicates);
    }

    // Exercise the translator and final file-slot mapping, including the positions passed to BE.
    private List<Integer> readColumns(List<Expr> predicates, Set<Integer> first, Set<Integer> second, int limit)
            throws Exception {
        return readColumns(predicates, first, second, limit, Set.of());
    }

    private List<Integer> readColumns(List<Expr> predicates, Set<Integer> first, Set<Integer> second,
            int limit, Set<SlotId> projected) throws Exception {
        PluginDrivenScanNode node = nodeWith(predicates, false);
        TupleDescriptor desc = new TupleDescriptor(new TupleId(1));
        List<Column> schema = new ArrayList<>();
        for (Expr predicate : predicates) {
            SlotDescriptor input = predicate.getInputSlotRef().iterator().next().getDesc();
            desc.addSlot(input);
            schema.add(input.getColumn());
        }
        Deencapsulation.setField(node, "desc", desc);
        Deencapsulation.setField(node, "runtimeFilters", Collections.emptyList());
        Deencapsulation.setField(node, "pushDownAggNoGroupingOp", TPushAggOp.NONE);
        Deencapsulation.setField(node, "cachedPropertiesResult", ScanNodePropertiesResult.of(Collections.emptyMap()));
        Mockito.doReturn(false).when(node).useTopnFilter();
        Mockito.doReturn(Set.of()).when(node).mustReadColumnsFromConnector();
        Mockito.doReturn(List.of()).when(node).getPathPartitionKeys();
        Mockito.doReturn(schema).when(node).getPinnedFullSchema();
        Mockito.doReturn(TColumnCategory.REGULAR).when(node).classifyColumn(Mockito.anyString(), Mockito.anyList());
        node.params = new TFileScanRangeParams();
        node.sessionVariable = new SessionVariable();
        Mockito.doReturn((long) limit).when(node).getLimit();
        Deencapsulation.invoke(new PhysicalPlanTranslator(), "updateScanSlotsMaterialization",
                node, Set.copyOf(desc.getAllSlotIds()), projected, new PlanTranslatorContext());
        ConnectorScanRange left = Mockito.mock(ConnectorScanRange.class);
        ConnectorScanRange right = Mockito.mock(ConnectorScanRange.class);
        Mockito.when(left.getPartitionEnforcedConjuncts()).thenReturn(first);
        Mockito.when(right.getPartitionEnforcedConjuncts()).thenReturn(second);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");
        node.trackPartitionFilters(List.of(left, right), filter.get());
        Deencapsulation.invoke(node, "pruneConjunctsFromNodeProperties");
        Deencapsulation.invoke(node, "updateRequiredSlots");
        Assertions.assertEquals(desc.getSlots().size(), node.params.getRequiredSlotsSize());
        return node.params.getColumnIdxs();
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

    /**
     * A column cast to a string stays in Doris even for a connector that accepts CASTs.
     * Stripped, {@code CAST(id AS VARCHAR) >= '100'} would reach the connector as {@code id >= 100} and
     * prune a file holding only {@code 15}, although {@code '15' >= '100'}. The converter strips nested
     * CASTs too, so a chain through a non-string type is held back the same way.
     */
    @ParameterizedTest
    @ValueSource(strings = {"cast(id as varchar) >= '100'", "cast(id as string) < '200'",
            "cast(id as varchar) >= '100' and cast(id as varchar) < '200'",
            "cast(id as varchar) >= '15' or id = 1", "cast(amount as string) > '9'",
            "cast(cast(id as bigint) as varchar) >= '100'", "cast(cast(code as int) as varchar) >= '100'"})
    public void columnCastToStringStaysInDorisWhenTheConnectorAcceptsCasts(String predicate)
            throws Exception {
        List<Expr> conjuncts = planConjuncts(predicate);
        Assertions.assertTrue(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsColumnCastToString),
                predicate);
        List<Expr> before = Expr.cloneList(conjuncts);

        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");

        Assertions.assertFalse(filter.isPresent(), predicate);
        Assertions.assertEquals(Collections.emptyList(),
                Deencapsulation.getField(node, "filteredToOriginalIndex"), predicate);
        Assertions.assertEquals(before, conjuncts, predicate);
    }

    /**
     * Only a cast of a column to a string through a non-string value changes the order the connector
     * compares in. A string column compared with a cast constant ({@code code > date '2023-03-07'}), a
     * string column cast to another type, or a chain of string casts over a string column keeps being
     * pushed.
     */
    @ParameterizedTest
    @ValueSource(strings = {"code > date '2023-03-07'", "cast(code as int) = 5", "cast(id as bigint) > 5",
            "cast(cast(code as varchar(10)) as string) > '5'"})
    public void otherCastsArePushedWhenTheConnectorAcceptsCasts(String predicate) throws Exception {
        List<Expr> conjuncts = planConjuncts(predicate);
        Assertions.assertFalse(conjuncts.stream().anyMatch(PluginDrivenScanNode::containsColumnCastToString),
                predicate);

        PluginDrivenScanNode node = nodeWith(conjuncts, true);
        Optional<ConnectorExpression> filter = Deencapsulation.invoke(node, "buildRemainingFilter");

        Assertions.assertTrue(filter.isPresent(), predicate);
        Assertions.assertNull(Deencapsulation.getField(node, "filteredToOriginalIndex"), predicate);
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
        Mockito.when(metadata.supportsCastPredicatePushdown(Mockito.any(), Mockito.any())).thenReturn(supportsCast);
        Deencapsulation.setField(node, "cachedMetadata", metadata);
        Deencapsulation.setField(node, "conjuncts", conjuncts);
        return node;
    }
}
