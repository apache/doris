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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.ListPartitionInfo;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.cloud.proto.Cloud.TableStreamOffsetStatePB;
import org.apache.doris.cloud.proto.Cloud.TableStreamPartitionReadStatePB;
import org.apache.doris.common.Config;
import org.apache.doris.mtmv.BaseColInfo;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.ArrayAgg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.CollectList;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayConcat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayExceptAll;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayFilter;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Cardinality;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

class IvmAggDeltaHandlerTest extends IvmDeltaTestBase {

    private AggRewriteResult rewriteAgg(LogicalAggregate<? extends Plan> agg) {
        PlanBundle bundle = normalizeAggPlan(agg);
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());
        mtmv.getIvmInfo().advanceSequencePrefix();
        mtmv.getIvmInfo().advanceSequencePrefix();
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                bundle.normalizedPlan, bundle.rewriteResult,
                IvmRewriteContext.incremental(mtmv), bundle.connectContext);
        Assertions.assertNotNull(rewritten);
        InsertIntoTableCommand command = new IvmIncrRefreshManager()
                .buildInsertCommand((LogicalPlan) rewritten, mtmv);
        UnboundTableSink<?> sink = getSink(command);
        return new AggRewriteResult(bundle, mtmv, sink, (LogicalProject<?>) sink.child());
    }

    /**
     * Same as {@link #rewriteAgg}, but pins the MIN/MAX capacity on the statement's rewrite context
     * so the test does not depend on the fixture scan's key model.
     */
    private AggRewriteResult rewriteAggWithTopK(LogicalAggregate<? extends Plan> agg, long topK) {
        ConnectContext connectContext = newConnectContext();
        connectContext.getStatementContext().getIvmRewriteContext().get().setMinMaxTopK(topK);
        PlanBundle bundle = normalizeAggPlan(agg, connectContext);
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());
        mtmv.getIvmInfo().advanceSequencePrefix();
        mtmv.getIvmInfo().advanceSequencePrefix();
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                bundle.normalizedPlan, bundle.rewriteResult,
                IvmRewriteContext.incremental(mtmv), bundle.connectContext);
        Assertions.assertNotNull(rewritten);
        InsertIntoTableCommand command = new IvmIncrRefreshManager()
                .buildInsertCommand((LogicalPlan) rewritten, mtmv);
        UnboundTableSink<?> sink = getSink(command);
        return new AggRewriteResult(bundle, mtmv, sink, (LogicalProject<?>) sink.child());
    }

    // Same as rewriteAgg, but simulates ivm_use_full_keys by publishing the identity key slots
    // on the rewrite result before the incremental rewrite runs.
    private AggRewriteResult rewriteAggWithIdentityKeys(LogicalAggregate<? extends Plan> agg,
            List<Slot> identityKeys) {
        PlanBundle bundle = normalizeAggPlan(agg);
        bundle.rewriteResult.setIdentityKeySlots(identityKeys);
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());
        mtmv.getIvmInfo().advanceSequencePrefix();
        mtmv.getIvmInfo().advanceSequencePrefix();
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                bundle.normalizedPlan, bundle.rewriteResult,
                IvmRewriteContext.incremental(mtmv), bundle.connectContext);
        Assertions.assertNotNull(rewritten);
        InsertIntoTableCommand command = new IvmIncrRefreshManager()
                .buildInsertCommand((LogicalPlan) rewritten, mtmv);
        UnboundTableSink<?> sink = getSink(command);
        return new AggRewriteResult(bundle, mtmv, sink, (LogicalProject<?>) sink.child());
    }

    private LogicalJoin<?, ?> getJoin(AggRewriteResult result) {
        Plan applyInput = stripProjects(getApplyProject(result).child());
        if (applyInput instanceof LogicalFilter) {
            return (LogicalJoin<?, ?>) stripProjects(((LogicalFilter<?>) applyInput).child());
        }
        return (LogicalJoin<?, ?>) applyInput;
    }

    private Plan stripProjects(Plan plan) {
        Plan current = plan;
        while (current instanceof LogicalProject) {
            current = ((LogicalProject<?>) current).child();
        }
        return current;
    }

    private LogicalProject<?> getDeltaTopProject(AggRewriteResult result) {
        return (LogicalProject<?>) getJoin(result).right();
    }

    private LogicalProject<?> getNormalizedTopProject(AggRewriteResult result) {
        return (LogicalProject<?>) result.finalProject.child();
    }

    private LogicalProject<?> getApplyProject(AggRewriteResult result) {
        return (LogicalProject<?>) getNormalizedTopProject(result).child();
    }

    private NamedExpression findProjectExpression(Plan plan, String columnName) {
        Plan current = plan;
        while (current instanceof LogicalProject) {
            Optional<NamedExpression> match = ((LogicalProject<?>) current).getProjects().stream()
                    .filter(expression -> columnName.equals(expression.getName()))
                    .filter(Alias.class::isInstance)
                    .findFirst();
            if (match.isPresent()) {
                return match.get();
            }
            current = ((LogicalProject<?>) current).child();
        }
        throw new AssertionError("No defining project expression found for column: " + columnName);
    }

    private boolean projectChainContainsAssertTrue(Plan plan) {
        Plan current = plan;
        while (current instanceof LogicalProject) {
            if (((LogicalProject<?>) current).getProjects().stream().anyMatch(this::containsAssertTrue)) {
                return true;
            }
            current = ((LogicalProject<?>) current).child();
        }
        return false;
    }

    private void assertSinkProjectMatchesSinkColumns(AggRewriteResult result) {
        Assertions.assertEquals(result.mtmv.getInsertedColumnNames(), result.sink.getColNames());
        List<String> expectedProjectOutputs = new ArrayList<>(result.mtmv.getInsertedColumnNames());
        expectedProjectOutputs.add(Column.SEQUENCE_COL);
        expectedProjectOutputs.add(Column.DELETE_SIGN);
        Assertions.assertEquals(expectedProjectOutputs, result.finalProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList()));
        NamedExpression sequence = findProjectExpression(getNormalizedTopProject(result).child(), Column.SEQUENCE_COL);
        Assertions.assertInstanceOf(Alias.class, sequence);
        Assertions.assertInstanceOf(BigIntLiteral.class, ((Alias) sequence).child());
        Assertions.assertEquals((3L << 11) | 1L,
                ((BigIntLiteral) ((Alias) sequence).child()).getValue());
    }

    private LogicalOlapScan buildMowScan(long tableId, String tableName, boolean delta) {
        OlapTable table = PlanConstructor.newOlapTable(tableId, tableName, 0, KeysType.UNIQUE_KEYS);
        table.setEnableUniqueKeyMergeOnWrite(true);
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        if (delta) {
            registerTestStreams(table);
        }
        return new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
    }

    private LogicalAggregate<LogicalOlapScan> buildScalarMixedAgg(LogicalOlapScan scan) {
        Slot idSlot = scan.getOutput().get(0);
        Slot nameSlot = scan.getOutput().get(1);
        return new LogicalAggregate<>(
                ImmutableList.of(),
                ImmutableList.of(
                        new Alias(new Count(nameSlot), "cnt_name"),
                        new Alias(new Sum(idSlot), "sum_id"),
                        new Alias(new Avg(idSlot), "avg_id"),
                        new Alias(new Min(nameSlot), "min_name"),
                        new Alias(new Max(nameSlot), "max_name")),
                true, Optional.empty(), scan);
    }

    private String transientDeltaColumnName(int ordinal, String suffix) {
        return Column.IVM_HIDDEN_COLUMN_PREFIX + "TRANSIENT_" + ordinal + "_" + suffix + "_COL__";
    }

    private void assertDeltaTopProjectCoalesce(LogicalProject<?> deltaTopProject,
            String outputName, boolean expected) {
        List<NamedExpression> matches = deltaTopProject.getProjects().stream()
                .filter(expr -> outputName.equals(expr.getName()))
                .collect(Collectors.toList());
        Assertions.assertEquals(1, matches.size(), "Expected one delta top project output: " + outputName);
        NamedExpression output = matches.get(0);
        boolean actual = output instanceof Alias && ((Alias) output).child() instanceof Coalesce;
        Assertions.assertEquals(expected, actual, "Unexpected COALESCE state for " + outputName
                + ", expression: " + output.toSql());
    }

    @Test
    void testGroupedAggUsesRightOuterJoinAndDeleteSignSink() {
        AggRewriteResult result = rewriteAgg(buildGroupedAgg(buildScan()));
        LogicalJoin<?, ?> join = getJoin(result);

        Assertions.assertEquals(JoinType.RIGHT_OUTER_JOIN, join.getJoinType());
        Assertions.assertInstanceOf(LogicalProject.class, join.right());
        Assertions.assertEquals(result.mtmv.getInsertedColumnNames(), result.sink.getColNames());
        List<String> outputNames = result.finalProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertEquals(result.mtmv.getInsertedColumnNames(),
                outputNames.subList(0, result.mtmv.getInsertedColumnNames().size()));
    }

    @Test
    void testGroupedAggTopProjectAddsRowIdAndSinkProjectMatchesSinkColumns() {
        AggRewriteResult result = rewriteAgg(buildGroupedAgg(buildScan()));

        List<String> applyOutputNames = getApplyProject(result).getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertFalse(applyOutputNames.contains(Column.IVM_ROW_ID_COL));
        Assertions.assertTrue(applyOutputNames.containsAll(result.mtmv.getInsertedColumnNames().stream()
                .filter(name -> !Column.IVM_ROW_ID_COL.equals(name)).collect(Collectors.toList())));
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL,
                applyOutputNames.get(applyOutputNames.size() - 2));
        Assertions.assertEquals(Column.SEQUENCE_COL,
                applyOutputNames.get(applyOutputNames.size() - 1));
        Assertions.assertEquals(Column.IVM_ROW_ID_COL, getNormalizedTopProject(result).getOutput().get(0).getName());
        assertSinkProjectMatchesSinkColumns(result);
    }

    @Test
    void testAggRootUsesSharedNonDeterministicRowIdGuard() {
        PlanBundle bundle = normalizeAggPlan(buildGroupedAgg(buildScan()));
        Slot rootRowId = IvmUtil.findRowIdSlot(bundle.normalizedPlan.getOutput(), "normalized aggregate root");
        bundle.rewriteResult.addRowId(rootRowId, false);
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                bundle.normalizedPlan, bundle.rewriteResult,
                IvmRewriteContext.incremental(mtmv), bundle.connectContext);

        Assertions.assertTrue(rewritten.anyMatch(node -> node instanceof LogicalProject
                && ((LogicalProject<?>) node).getProjects().stream().anyMatch(this::containsNonDeterministicGuard)));
    }

    private boolean containsNonDeterministicGuard(Expression expression) {
        if (expression instanceof StringLiteral
                && IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX.equals(
                        ((StringLiteral) expression).getStringValue())) {
            return true;
        }
        return expression.children().stream().anyMatch(this::containsNonDeterministicGuard);
    }

    @Test
    void testScalarAggSkipsNetZeroFilterButKeepsDeleteSignSink() {
        AggRewriteResult result = rewriteAgg(buildScalarAgg(buildScan()));

        Assertions.assertInstanceOf(LogicalJoin.class, stripProjects(getApplyProject(result).child()));
        Assertions.assertEquals(Column.DELETE_SIGN,
                result.finalProject.getOutput().get(result.finalProject.getOutput().size() - 1).getName());
    }

    @Test
    void testAggWithMaxProducesValidPlan() {
        AggRewriteResult result = rewriteAgg(buildMaxAgg(buildScan()));
        Assertions.assertEquals(Column.DELETE_SIGN,
                result.finalProject.getOutput().get(result.finalProject.getOutput().size() - 1).getName());
    }

    @Test
    void testAggWithMinProducesValidPlan() {
        AggRewriteResult result = rewriteAgg(buildMinAgg(buildScan()));
        Assertions.assertEquals(Column.DELETE_SIGN,
                result.finalProject.getOutput().get(result.finalProject.getOutput().size() - 1).getName());
    }

    @Test
    void testMaxDeltaSubPlanHasDeleteExtremeSlot() {
        AggRewriteResult result = rewriteAgg(buildMaxAgg(buildScan()));
        LogicalAggregate<?> deltaAgg = (LogicalAggregate<?>) getDeltaTopProject(result).child();
        // A capacity of at most one emits MAX + COUNT_AT_MAX per side and derives both pair arrays
        // above the aggregate, so the aggregate carries the extremes and the top project the arrays.
        List<String> outputNames = deltaAgg.getOutput().stream().map(Slot::getName).collect(Collectors.toList());
        Assertions.assertTrue(outputNames.stream().anyMatch(n -> n.contains("EXTREME_INS_VALUE")));
        Assertions.assertTrue(outputNames.stream().anyMatch(n -> n.contains("EXTREME_DEL_VALUE")));
        List<String> topNames = getDeltaTopProject(result).getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertTrue(topNames.stream().anyMatch(n -> n.contains("DELMAX")));
        Assertions.assertTrue(topNames.stream().anyMatch(n -> n.contains("MAX")));
    }

    @Test
    void testMinDeltaSubPlanHasDeleteExtremeSlot() {
        AggRewriteResult result = rewriteAgg(buildMinAgg(buildScan()));
        LogicalAggregate<?> deltaAgg = (LogicalAggregate<?>) getDeltaTopProject(result).child();
        List<String> outputNames = deltaAgg.getOutput().stream().map(Slot::getName).collect(Collectors.toList());
        Assertions.assertTrue(outputNames.stream().anyMatch(n -> n.contains("EXTREME_INS_VALUE")));
        Assertions.assertTrue(outputNames.stream().anyMatch(n -> n.contains("EXTREME_DEL_VALUE")));
        List<String> topNames = getDeltaTopProject(result).getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertTrue(topNames.stream().anyMatch(n -> n.contains("DELMIN")));
        Assertions.assertTrue(topNames.stream().anyMatch(n -> n.contains("MIN")));
    }

    @Test
    void testMaxApplyPlanContainsAssertTrueGuard() {
        AggRewriteResult result = rewriteAgg(buildMaxAgg(buildScan()));
        // The final project should contain an AssertTrue expression nested in an If for the guard
        boolean hasAssertTrue = getApplyProject(result).getProjects().stream()
                .anyMatch(expr -> containsAssertTrue(expr));
        Assertions.assertTrue(hasAssertTrue, "Expected assert_true guard in MAX apply plan");
    }

    @Test
    void testMinApplyPlanContainsAssertTrueGuard() {
        AggRewriteResult result = rewriteAgg(buildMinAgg(buildScan()));
        boolean hasAssertTrue = getApplyProject(result).getProjects().stream()
                .anyMatch(expr -> containsAssertTrue(expr));
        Assertions.assertTrue(hasAssertTrue, "Expected assert_true guard in MIN apply plan");
    }

    private boolean containsAssertTrue(Expression expr) {
        if (expr instanceof AssertTrue) {
            return true;
        }
        for (Expression child : expr.children()) {
            if (containsAssertTrue(child)) {
                return true;
            }
        }
        return false;
    }

    @Test
    void testGroupedAggDeleteSignIsIfExpression() {
        AggRewriteResult result = rewriteAgg(buildGroupedAgg(buildScan()));

        NamedExpression lastExpr = result.finalProject.getProjects().get(result.finalProject.getProjects().size() - 1);
        Assertions.assertEquals(Column.DELETE_SIGN, lastExpr.getName());
        Assertions.assertInstanceOf(Alias.class, lastExpr);
        Assertions.assertInstanceOf(If.class, ((Alias) lastExpr).child());
    }

    @Test
    void testScalarAggDeleteSignIsConstantZero() {
        AggRewriteResult result = rewriteAgg(buildScalarAgg(buildScan()));

        NamedExpression lastExpr = result.finalProject.getProjects().get(result.finalProject.getProjects().size() - 1);
        Assertions.assertEquals(Column.DELETE_SIGN, lastExpr.getName());
        Assertions.assertInstanceOf(Alias.class, lastExpr);
        Assertions.assertInstanceOf(If.class, ((Alias) lastExpr).child());

        NamedExpression dmlFactor = findProjectExpression(
                getNormalizedTopProject(result).child(), Column.IVM_DML_FACTOR_COL);
        Assertions.assertEquals(Column.IVM_DML_FACTOR_COL, dmlFactor.getName());
        Assertions.assertInstanceOf(TinyIntLiteral.class, ((Alias) dmlFactor).child());
    }

    @Test
    void testGroupedAggDeltaSubPlanHasCorrectAggregateOutputCount() {
        AggRewriteResult result = rewriteAgg(buildGroupedAgg(buildScan()));

        LogicalAggregate<?> deltaAgg = (LogicalAggregate<?>) getDeltaTopProject(result).child();
        // GROUP BY COUNT(*), SUM(id), AVG(id): visible SUM(id) is reused as AVG's hidden SUM and
        // AVG's hidden COUNT reuses SUM's hidden COUNT, so shared state produces a single delta output.
        Assertions.assertEquals(5, deltaAgg.getOutputExpressions().size());
    }

    @Test
    void testGroupedAggJoinConditionUsesRowId() {
        AggRewriteResult result = rewriteAgg(buildGroupedAgg(buildScan()));
        LogicalJoin<?, ?> join = getJoin(result);

        Assertions.assertFalse(join.getHashJoinConjuncts().isEmpty());
        Expression joinCondition = join.getHashJoinConjuncts().get(0);
        // Row-ids may be NULL (single-key row-ids are the key directly), so the join is null-safe.
        Assertions.assertInstanceOf(NullSafeEqual.class, joinCondition);
        Assertions.assertTrue(joinCondition.toSql().contains(Column.IVM_ROW_ID_COL));
    }

    @Test
    void testGroupedAggApplyJoinAddsIdentityKeyNullSafeEqual() {
        LogicalOlapScan scan = buildScan();
        AggRewriteResult result = rewriteAggWithIdentityKeys(buildGroupedAgg(scan),
                ImmutableList.of(scan.getOutput().get(0)));
        LogicalJoin<?, ?> join = getJoin(result);

        // Identity key conjuncts use null-safe equality so NULL group keys still match.
        Assertions.assertTrue(join.getHashJoinConjuncts().stream()
                        .anyMatch(condition -> condition instanceof NullSafeEqual
                                && condition.toSql().contains(scan.getOutput().get(0).getName())),
                "apply join should include a NullSafeEqual on the identity key, but got: "
                        + join.getHashJoinConjuncts());
        // The row_id conjunct is kept as well, also null-safe: a single-key row-id may be NULL.
        Assertions.assertTrue(join.getHashJoinConjuncts().stream()
                        .anyMatch(condition -> condition instanceof NullSafeEqual
                                && condition.toSql().contains(Column.IVM_ROW_ID_COL)),
                "apply join should keep a NullSafeEqual row_id conjunct, but got: "
                        + join.getHashJoinConjuncts());
    }

    @Test
    void testCountOnlyAggProducesValidPlan() {
        LogicalOlapScan scan = buildScan();
        Slot idSlot = scan.getOutput().get(0);
        Alias countAlias = new Alias(new Count(), "cnt");
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(idSlot), ImmutableList.of(idSlot, countAlias),
                true, java.util.Optional.empty(), scan);

        AggRewriteResult result = rewriteAgg(agg);
        Assertions.assertEquals(Column.DELETE_SIGN,
                result.finalProject.getOutput().get(result.finalProject.getOutput().size() - 1).getName());
    }

    @Test
    void testCountExprAggProducesHiddenCountState() {
        AggRewriteResult result = rewriteAgg(buildCountExprAgg(buildScan()));
        LogicalAggregate<?> deltaAgg = (LogicalAggregate<?>) getDeltaTopProject(result).child();

        Assertions.assertEquals(3, deltaAgg.getOutputExpressions().size());
        List<String> outputNames = deltaAgg.getOutput().stream().map(Slot::getName).collect(Collectors.toList());
        Assertions.assertTrue(outputNames.contains(Column.IVM_DELTA_GROUP_COUNT_COL));
        Assertions.assertTrue(outputNames.stream().anyMatch(name -> name.contains("COUNT")));
    }

    @Test
    void testMixedAggDeltaSubPlanExposesHandlerOwnedOutputs() {
        AggRewriteResult result = rewriteAgg(buildScalarMixedAgg(buildScan()));
        LogicalAggregate<?> deltaAgg = (LogicalAggregate<?>) getDeltaTopProject(result).child();

        // COUNT(name), SUM(id), AVG(id), MIN(name), MAX(name): AVG reuses visible sum_id as its hidden
        // SUM, AVG's hidden COUNT dedups with SUM's hidden COUNT, and MIN/MAX reuse visible cnt_name as
        // their hidden COUNT, so shared state removes two duplicate COUNT delta outputs.
        // MIN/MAX run with a capacity of at most one here, so each contributes four aggregates
        // (value and count per side) instead of two top-K arrays: 10 + 2 * 2.
        List<String> outputNames = deltaAgg.getOutput().stream().map(Slot::getName).collect(Collectors.toList());
        Assertions.assertEquals(14, outputNames.size());
        Assertions.assertTrue(outputNames.contains(Column.IVM_DELTA_GROUP_COUNT_COL));
        // ordinal 0: COUNT(name) -> hidden COUNT (kept)
        Assertions.assertTrue(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(0, "COUNT")));
        // ordinal 1: SUM(id) -> hidden SUM + COUNT (kept)
        Assertions.assertTrue(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(1, "SUM")));
        Assertions.assertTrue(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(1, "COUNT")));
        // ordinal 2: AVG(id) -> hidden SUM/COUNT absorbed by visible sum_id and SUM's hidden COUNT
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(2, "SUM")));
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(2, "COUNT")));
        Assertions.assertTrue(outputNames.contains("sum_id"));
        // ordinal 3: MIN(name) -> MIN and COUNT_AT_MIN per side; COUNT absorbed by visible cnt_name
        Assertions.assertTrue(outputNames.contains(transientDeltaColumnName(3, "EXTREME_INS_VALUE")));
        Assertions.assertTrue(outputNames.contains(transientDeltaColumnName(3, "EXTREME_INS_COUNT")));
        Assertions.assertTrue(outputNames.contains(transientDeltaColumnName(3, "EXTREME_DEL_VALUE")));
        Assertions.assertTrue(outputNames.contains(transientDeltaColumnName(3, "EXTREME_DEL_COUNT")));
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(3, "COUNT")));
        Assertions.assertTrue(outputNames.contains("cnt_name"));
        // ordinal 4: MAX(name) -> MAX and COUNT_AT_MAX per side; COUNT absorbed by visible cnt_name
        Assertions.assertTrue(outputNames.contains(transientDeltaColumnName(4, "EXTREME_INS_VALUE")));
        Assertions.assertTrue(outputNames.contains(transientDeltaColumnName(4, "EXTREME_DEL_COUNT")));
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(4, "COUNT")));
        // The pair arrays themselves are derived above the delta aggregate.
        List<String> topNames = getDeltaTopProject(result).getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());
        Assertions.assertTrue(topNames.contains(IvmUtil.ivmAggHiddenColumnName(3, "MIN")));
        Assertions.assertTrue(topNames.contains(transientDeltaColumnName(3, "DELMIN")));
        Assertions.assertTrue(topNames.contains(IvmUtil.ivmAggHiddenColumnName(4, "MAX")));
        Assertions.assertTrue(topNames.contains(transientDeltaColumnName(4, "DELMAX")));
    }

    @Test
    void testScalarDeltaTopProjectCoalescesOnlyZeroDefaultOutputs() {
        AggRewriteResult result = rewriteAgg(buildScalarMixedAgg(buildScan()));
        LogicalProject<?> deltaTopProject = getDeltaTopProject(result);
        List<String> outputNames = deltaTopProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList());

        // group count always COALESCE-zero
        assertDeltaTopProjectCoalesce(deltaTopProject, Column.IVM_DELTA_GROUP_COUNT_COL, true);
        // ordinal 0: COUNT(name) -> hidden COUNT (kept)
        assertDeltaTopProjectCoalesce(deltaTopProject, IvmUtil.ivmAggHiddenColumnName(0, "COUNT"), true);
        // ordinal 1: SUM(id) -> hidden SUM + COUNT (kept)
        assertDeltaTopProjectCoalesce(deltaTopProject, IvmUtil.ivmAggHiddenColumnName(1, "SUM"), true);
        assertDeltaTopProjectCoalesce(deltaTopProject, IvmUtil.ivmAggHiddenColumnName(1, "COUNT"), true);
        // ordinal 2: AVG(id) -> hidden SUM/COUNT absorbed by visible sum_id and SUM's hidden COUNT
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(2, "SUM")));
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(2, "COUNT")));
        assertDeltaTopProjectCoalesce(deltaTopProject, "sum_id", true);
        // ordinal 3: MIN(name) -> MIN + DELMIN kept; COUNT absorbed by visible cnt_name
        assertDeltaTopProjectCoalesce(deltaTopProject, IvmUtil.ivmAggHiddenColumnName(3, "MIN"), false);
        assertDeltaTopProjectCoalesce(deltaTopProject, transientDeltaColumnName(3, "DELMIN"), false);
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(3, "COUNT")));
        assertDeltaTopProjectCoalesce(deltaTopProject, "cnt_name", true);
        // ordinal 4: MAX(name) -> MAX + DELMAX kept; COUNT absorbed by visible cnt_name
        assertDeltaTopProjectCoalesce(deltaTopProject, IvmUtil.ivmAggHiddenColumnName(4, "MAX"), false);
        assertDeltaTopProjectCoalesce(deltaTopProject, transientDeltaColumnName(4, "DELMAX"), false);
        Assertions.assertFalse(outputNames.contains(IvmUtil.ivmAggHiddenColumnName(4, "COUNT")));
    }

    @Test
    void testGroupedAggOutputColumnsMatchMtmvInsertedPlusDeleteSign() {
        AggRewriteResult result = rewriteAgg(buildGroupedAgg(buildScan()));

        Assertions.assertEquals(result.mtmv.getInsertedColumnNames(), result.sink.getColNames());
        List<String> expectedProjectOutputs = new ArrayList<>(result.mtmv.getInsertedColumnNames());
        expectedProjectOutputs.add(Column.SEQUENCE_COL);
        expectedProjectOutputs.add(Column.DELETE_SIGN);
        Assertions.assertEquals(expectedProjectOutputs, result.finalProject.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList()));
    }

    @Test
    void testAggMissingRewriteResultThrows() {
        LogicalAggregate<?> agg = buildGroupedAgg(buildScan());
        MTMV mtmv = buildMtmvFromPlan(agg.getOutput());
        IvmIncrRefreshContext ctx = new IvmIncrRefreshContext(mtmv, new ConnectContext(), null, false);
        IvmDeltaRewriteResult childResult = new IvmDeltaRewriteResult(agg.child(0),
                agg.child(0).getOutput().get(0), agg.child(0).getOutput().get(1), 0);
        IvmDeltaRewriteVisitor visitor = new IvmDeltaRewriteVisitor() {
            @Override
            public Optional<IvmDeltaRewriteResult> visitLogicalOlapScan(LogicalOlapScan scan,
                    IvmIncrRefreshContext ignored) {
                return Optional.of(childResult);
            }
        };

        IvmException ex = Assertions.assertThrows(IvmException.class,
                () -> new IvmAggDeltaHandler().rewriteAggregate(agg, visitor, ctx));
        Assertions.assertEquals(IvmFailureReason.PLAN_REWRITE_FAILED, ex.getFailureReason());
        Assertions.assertTrue(ex.getMessage().contains("normalize result"));
    }

    @Test
    void testAggregateWithoutChildDeltaReturnsEmpty() {
        LogicalAggregate<?> agg = buildGroupedAgg(buildScan());
        IvmDeltaRewriteVisitor visitor = new IvmDeltaRewriteVisitor() {
            @Override
            public Optional<IvmDeltaRewriteResult> visitLogicalOlapScan(LogicalOlapScan scan,
                    IvmIncrRefreshContext ignored) {
                return Optional.empty();
            }
        };

        Assertions.assertFalse(new IvmAggDeltaHandler().rewriteAggregate(agg, visitor,
                new IvmIncrRefreshContext(buildMtmvFromPlan(agg.getOutput()), new ConnectContext(), null, false)).isPresent());
    }

    @Test
    void testNetZeroFilterPredicateStructure() {
        AggRewriteResult result = rewriteAgg(buildGroupedAgg(buildScan()));

        Assertions.assertInstanceOf(LogicalFilter.class, getApplyProject(result).child());
        LogicalFilter<?> filter = (LogicalFilter<?>) getApplyProject(result).child();
        Assertions.assertEquals(1, filter.getConjuncts().size());
        Assertions.assertInstanceOf(Not.class, filter.getConjuncts().iterator().next());
    }

    @Test
    void testDeltaTopProjectCoalescesNullableAggOutputs() {
        AggRewriteResult result = rewriteAgg(buildGroupedAgg(buildScan()));
        LogicalProject<?> deltaTopProject = getDeltaTopProject(result);

        Assertions.assertTrue(deltaTopProject.getProjects().stream()
                .filter(Alias.class::isInstance)
                .map(Alias.class::cast)
                .anyMatch(alias -> alias.child() instanceof Coalesce));
    }

    // ---- B1: Scalar MIN / MAX plan structure ----

    @Test
    void testScalarMinAggSkipsNetZeroFilterAndHasGuard() {
        AggRewriteResult result = rewriteAgg(buildScalarMinAgg(buildScan()));

        // Scalar agg: no net-zero filter — join is direct child of finalProject
        Assertions.assertInstanceOf(LogicalJoin.class, stripProjects(getApplyProject(result).child()),
                "Scalar MIN should have no net-zero filter");
        // Delete sign is produced by the common sink project from the aggregate-level dml_factor.
        NamedExpression lastExpr = result.finalProject.getProjects()
                .get(result.finalProject.getProjects().size() - 1);
        Assertions.assertEquals(Column.DELETE_SIGN, lastExpr.getName());
        Assertions.assertInstanceOf(Alias.class, lastExpr);
        Assertions.assertInstanceOf(If.class, ((Alias) lastExpr).child());
        // Must contain assert_true guard for MIN boundary protection
        boolean hasAssertTrue = projectChainContainsAssertTrue(getNormalizedTopProject(result).child());
        Assertions.assertTrue(hasAssertTrue, "Scalar MIN should have assert_true guard");
    }

    @Test
    void testScalarMaxAggSkipsNetZeroFilterAndHasGuard() {
        AggRewriteResult result = rewriteAgg(buildScalarMaxAgg(buildScan()));

        Assertions.assertInstanceOf(LogicalJoin.class, stripProjects(getApplyProject(result).child()),
                "Scalar MAX should have no net-zero filter");
        NamedExpression lastExpr = result.finalProject.getProjects()
                .get(result.finalProject.getProjects().size() - 1);
        Assertions.assertEquals(Column.DELETE_SIGN, lastExpr.getName());
        Assertions.assertInstanceOf(Alias.class, lastExpr);
        Assertions.assertInstanceOf(If.class, ((Alias) lastExpr).child());
        boolean hasAssertTrue = projectChainContainsAssertTrue(getNormalizedTopProject(result).child());
        Assertions.assertTrue(hasAssertTrue, "Scalar MAX should have assert_true guard");
    }

    // ---- B2: Combined MIN+MAX in single MV ----

    @Test
    void testCombinedMinMaxAggHasTwoAssertTrueGuards() {
        AggRewriteResult result = rewriteAgg(buildMinMaxAgg(buildScan()));

        // Count distinct assert_true-containing project expressions
        long guardCount = getApplyProject(result).getProjects().stream()
                .filter(this::containsAssertTrue).count();
        // MIN guard + MAX guard = at least 2 expressions containing assert_true
        // (visible value expressions also reference the guarded hidden state, so count >= 2)
        Assertions.assertTrue(guardCount >= 2,
                "Expected at least 2 assert_true guards (MIN + MAX), got " + guardCount);

        // Net-zero filter should be present (grouped agg)
        Assertions.assertInstanceOf(LogicalFilter.class, getApplyProject(result).child(),
                "Combined MIN+MAX grouped agg should have net-zero filter");
    }

    // ---- B3: Assert_true predicate semantics ----

    @Test
    void testTopKGuardNegatesExhaustedCondition() {
        AggRewriteResult result = rewriteAggWithTopK(buildMinAgg(buildScan()), 8);

        // The top-K boundary guard is assert_true(NOT(size(values) == 0 AND n' > 0)).
        // assertNonNegative also uses AssertTrue but with GreaterThanEqual; skip those.
        List<AssertTrue> allAssertTrue = new ArrayList<>();
        for (NamedExpression expr : getApplyProject(result).getProjects()) {
            collectAssertTrue(expr, allAssertTrue);
        }
        Assertions.assertFalse(allAssertTrue.isEmpty(), "Should find AssertTrue expressions in final project");

        AssertTrue boundaryGuard = null;
        for (AssertTrue at : allAssertTrue) {
            if (at.child(0) instanceof Not) {
                boundaryGuard = at;
                break;
            }
        }
        Assertions.assertNotNull(boundaryGuard,
                "Should find a boundary guard AssertTrue negating the exhausted condition. Found "
                + allAssertTrue.size() + " AssertTrue(s) with conditions: "
                + allAssertTrue.stream().map(at -> at.child(0).getClass().getSimpleName())
                        .collect(Collectors.joining(", "))
                + ". Projects: " + getApplyProject(result).getProjects().stream()
                        .map(e -> e.getName()).collect(Collectors.joining(", ")));

        Expression guardCondition = boundaryGuard.child(0);
        Assertions.assertInstanceOf(Not.class, guardCondition,
                "Guard predicate should negate the exhausted condition");
        Expression exhausted = ((Not) guardCondition).child();
        Assertions.assertInstanceOf(And.class, exhausted,
                "Exhausted should require both an empty values list and surviving rows");
        Expression emptyValues = exhausted.child(0);
        Assertions.assertInstanceOf(EqualTo.class, emptyValues,
                "Exhausted must compare the list size with zero");
        Assertions.assertInstanceOf(Cardinality.class, emptyValues.child(0),
                "The list size comes from cardinality(values)");
        Assertions.assertInstanceOf(GreaterThan.class, exhausted.child(1),
                "Exhausted must also require n' > 0");
        assertGuardMessage(boundaryGuard);
    }

    @Test
    void testExtremeOnlyGuardRejectsRetractions() {
        AggRewriteResult result = rewriteAggWithTopK(buildMinAgg(buildScan()), 0);

        // K = 0 relies on the append-only premise: a non-empty delete-side array means a value was
        // retracted, which the extreme-only merge cannot handle.
        List<AssertTrue> allAssertTrue = new ArrayList<>();
        for (NamedExpression expr : getApplyProject(result).getProjects()) {
            collectAssertTrue(expr, allAssertTrue);
        }
        AssertTrue boundaryGuard = allAssertTrue.stream()
                .filter(at -> at.child(0) instanceof EqualTo
                        && at.child(0).child(0) instanceof Cardinality)
                .findFirst()
                .orElse(null);
        Assertions.assertNotNull(boundaryGuard,
                "Extreme-only guard should be assert_true(cardinality(delete-side array) = 0)");
        Assertions.assertInstanceOf(EqualTo.class, boundaryGuard.child(0));
        Assertions.assertInstanceOf(Cardinality.class, boundaryGuard.child(0).child(0));
        assertGuardMessage(boundaryGuard);
    }

    private void assertGuardMessage(AssertTrue boundaryGuard) {
        // The second child of AssertTrue should be the error message (StringLiteral)
        Assertions.assertInstanceOf(
                StringLiteral.class,
                boundaryGuard.child(1),
                "AssertTrue second argument should be error message StringLiteral");
        // Verify the message mentions MIN
        String msg = ((StringLiteral) boundaryGuard.child(1)).getStringValue();
        Assertions.assertTrue(msg.contains("MIN"),
                "Guard message should mention MIN, got: " + msg);
    }

    private void collectAssertTrue(Expression expr, List<AssertTrue> result) {
        if (expr instanceof AssertTrue) {
            result.add((AssertTrue) expr);
        }
        for (Expression child : expr.children()) {
            collectAssertTrue(child, result);
        }
    }

    // ---- B4: Composite group keys ----

    @Test
    void testCompositeGroupKeysAggPlan() {
        AggRewriteResult result = rewriteAgg(buildCompositeGroupAgg(buildScan()));

        // Should have net-zero filter (grouped agg)
        Assertions.assertInstanceOf(LogicalFilter.class, getApplyProject(result).child(),
                "Composite group agg should have net-zero filter");

        LogicalJoin<?, ?> join = getJoin(result);
        Assertions.assertEquals(JoinType.RIGHT_OUTER_JOIN, join.getJoinType());

        // Join condition should use row_id (which is hash of composite keys), compared null-safely:
        // a row-id can be NULL when a single group key is used directly as the row-id.
        Assertions.assertFalse(join.getHashJoinConjuncts().isEmpty());
        Expression joinCondition = join.getHashJoinConjuncts().get(0);
        Assertions.assertInstanceOf(NullSafeEqual.class, joinCondition);
        Assertions.assertTrue(joinCondition.toSql().contains(Column.IVM_ROW_ID_COL),
                "Join should be on row_id column");

        // Delta sub-plan aggregate should have both group keys
        LogicalAggregate<?> deltaAgg = (LogicalAggregate<?>) getDeltaTopProject(result).child();
        // Group keys: k1, k2; agg outputs: delta_group_count, delta_sum_count, delta_sum
        // Total: 2 group keys plus 4 aggregate outputs.
        Assertions.assertTrue(deltaAgg.getGroupByExpressions().size() >= 2,
                "Expected at least 2 group-by keys, got " + deltaAgg.getGroupByExpressions().size());

        // Verify delete sign is IF expression (grouped, not scalar)
        NamedExpression lastExpr = result.finalProject.getProjects()
                .get(result.finalProject.getProjects().size() - 1);
        Assertions.assertEquals(Column.DELETE_SIGN, lastExpr.getName());
        Assertions.assertInstanceOf(Alias.class, lastExpr);
        Assertions.assertInstanceOf(If.class, ((Alias) lastExpr).child(),
                "Grouped agg delete sign should be IF expression");
    }

    @Test
    void testExpressionAggArgumentSumProducesValidPlan() {
        // SUM(id + name) — expression aggregate argument should be accepted
        AggRewriteResult result = rewriteAgg(buildExprAgg(buildScan()));

        // Should have net-zero filter (grouped agg)
        Assertions.assertInstanceOf(LogicalFilter.class, getApplyProject(result).child(),
                "Expr agg should have net-zero filter");

        LogicalJoin<?, ?> join = getJoin(result);
        Assertions.assertEquals(JoinType.RIGHT_OUTER_JOIN, join.getJoinType());

        // Delta sub-plan should compile without error
        LogicalAggregate<?> deltaAgg = (LogicalAggregate<?>) getDeltaTopProject(result).child();
        Assertions.assertEquals(1, deltaAgg.getGroupByExpressions().size());
    }

    @Test
    void testExpressionAggArgumentMinMaxProducesValidPlan() {
        // MIN(id + name), MAX(id + name) — expression args for extremal aggs
        AggRewriteResult result = rewriteAgg(buildExprMinMaxAgg(buildScan()));

        // Should have net-zero filter (grouped agg)
        Assertions.assertInstanceOf(LogicalFilter.class, getApplyProject(result).child(),
                "Expr min/max agg should have net-zero filter");

        LogicalJoin<?, ?> join = getJoin(result);
        Assertions.assertEquals(JoinType.RIGHT_OUTER_JOIN, join.getJoinType());

        // assert_true guards should be present in the plan
        Assertions.assertTrue(getApplyProject(result).getProjects().stream()
                .anyMatch(expr -> expr.toSql().contains("assert_true")),
                "MIN/MAX with expression args should still have assert_true guards");
    }

    @Test
    void testGroupedAggWithSameNamedGroupKeysKeepsDistinctDeltaSlots() {
        // GROUP BY l.id, r.id over a join of two tables that both expose "id": the
        // same-named group keys must keep their identity through the delta rewrite,
        // otherwise both keys collapse onto one slot and a (10, 20) group becomes
        // (20, 20).
        LogicalOlapScan leftScan = buildScanForTable(1L, "l");
        LogicalOlapScan rightScan = buildScanForTable(2L, "r");
        Slot leftId = leftScan.getOutput().get(0);
        Slot rightId = rightScan.getOutput().get(0);
        Assertions.assertEquals(leftId.getName(), rightId.getName(),
                "test setup expects same-named key columns on both base tables");
        Assertions.assertNotEquals(leftId.getExprId(), rightId.getExprId());

        LogicalJoin<LogicalOlapScan, LogicalOlapScan> join = new LogicalJoin<>(
                JoinType.INNER_JOIN, ImmutableList.of(new EqualTo(leftId, rightId)),
                leftScan, rightScan, JoinReorderContext.EMPTY);
        Alias countAlias = new Alias(new Count(), "cnt");
        LogicalAggregate<LogicalJoin<LogicalOlapScan, LogicalOlapScan>> agg = new LogicalAggregate<>(
                ImmutableList.of(leftId, rightId),
                ImmutableList.of(leftId, rightId, countAlias),
                true, Optional.empty(), join);

        AggRewriteResult result = rewriteAgg(agg);
        List<Slot> aggGroupKeys = result.bundle.rewriteResult.getAggMeta().getGroupKeySlots();
        Assertions.assertEquals(2, aggGroupKeys.size());
        Assertions.assertEquals(leftId.getName(), aggGroupKeys.get(0).getName());
        Assertions.assertEquals(leftId.getName(), aggGroupKeys.get(1).getName());

        // Apply project must emit each group key from its own delta-side slot (the apply
        // project output order follows the aggregate outputs, keys first).
        List<Expression> applyKeyExprs = getApplyProject(result).getProjects().stream()
                .filter(projection -> leftId.getName().equals(projection.getName()))
                .map(projection -> projection instanceof Alias ? ((Alias) projection).child() : projection)
                .collect(Collectors.toList());
        Assertions.assertEquals(2, applyKeyExprs.size(), "expected two same-named group key outputs");
        Assertions.assertInstanceOf(Slot.class, applyKeyExprs.get(0));
        Assertions.assertInstanceOf(Slot.class, applyKeyExprs.get(1));
        Assertions.assertNotEquals(((Slot) applyKeyExprs.get(0)).getExprId(),
                ((Slot) applyKeyExprs.get(1)).getExprId(),
                "same-named group keys must resolve to distinct delta slots");

        // The apply keys must be exactly the delta group key slots in aggMeta order. The
        // delta top project output is laid out as [row_id, group keys..., other outputs]
        // (the row-id hash relies on the same layout), so group key i sits at index 1 + i.
        LogicalProject<?> deltaTop = getDeltaTopProject(result);
        Assertions.assertEquals(((Slot) applyKeyExprs.get(0)).getExprId(),
                deltaTop.getOutput().get(1).getExprId());
        Assertions.assertEquals(((Slot) applyKeyExprs.get(1)).getExprId(),
                deltaTop.getOutput().get(2).getExprId());
    }

    @Test
    void testGroupedAggFullKeysWithSameNamedGroupKeysKeepsDistinctDeltaSlots() {
        // With ivm_use_full_keys the MV key is row_id + group by keys; the same-named
        // l.id / r.id identity keys must each resolve to their own delta slot in the
        // apply-join identity conjuncts, not both to the last same-named slot.
        LogicalOlapScan leftScan = buildScanForTable(1L, "l");
        LogicalOlapScan rightScan = buildScanForTable(2L, "r");
        Slot leftId = leftScan.getOutput().get(0);
        Slot rightId = rightScan.getOutput().get(0);
        LogicalJoin<LogicalOlapScan, LogicalOlapScan> joinInput = new LogicalJoin<>(
                JoinType.INNER_JOIN, ImmutableList.of(new EqualTo(leftId, rightId)),
                leftScan, rightScan, JoinReorderContext.EMPTY);
        Alias countAlias = new Alias(new Count(), "cnt");
        LogicalAggregate<LogicalJoin<LogicalOlapScan, LogicalOlapScan>> agg = new LogicalAggregate<>(
                ImmutableList.of(leftId, rightId),
                ImmutableList.of(leftId, rightId, countAlias),
                true, Optional.empty(), joinInput);

        AggRewriteResult result = rewriteAggWithIdentityKeys(agg,
                ImmutableList.of(leftId, rightId));
        LogicalJoin<?, ?> join = getJoin(result);

        LogicalProject<?> deltaTop = getDeltaTopProject(result);
        List<Slot> deltaKeySlots = ImmutableList.of(deltaTop.getOutput().get(1),
                deltaTop.getOutput().get(2));

        // Identity conjuncts are the NullSafeEquals that are not the row-id conjunct;
        // each same-named identity key must be joined against its own delta key slot.
        List<Expression> identityConjuncts = join.getHashJoinConjuncts().stream()
                .filter(condition -> condition instanceof NullSafeEqual)
                .filter(condition -> !condition.toSql().contains(Column.IVM_ROW_ID_COL))
                .collect(Collectors.toList());
        Assertions.assertEquals(2, identityConjuncts.size(),
                "expected one identity conjunct per group key, but got: " + identityConjuncts);
        Set<ExprId> deltaSides = identityConjuncts.stream()
                .map(conjunct -> {
                    NullSafeEqual equal = (NullSafeEqual) conjunct;
                    Expression right = equal.right();
                    return right instanceof Slot ? ((Slot) right).getExprId()
                            : ((Slot) equal.left()).getExprId();
                })
                .collect(Collectors.toSet());
        Assertions.assertEquals(2, deltaSides.size(),
                "same-named identity keys must map to distinct delta key slots");
        Assertions.assertTrue(deltaSides.contains(deltaKeySlots.get(0).getExprId()));
        Assertions.assertTrue(deltaSides.contains(deltaKeySlots.get(1).getExprId()));
    }

    @Test
    void testGroupedAggCoercesLegacyDateTimeJoinKeys() {
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("v", Type.INT, false, AggregateType.NONE, "0", ""),
                new Column("dtv1", Type.DATETIME, false, AggregateType.NONE, true, null, ""));
        OlapTable table = new OlapTable(901L, "t_dtv1_agg", columns, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(columns.get(0))));
        table.setIndexMeta(-1L, table.getName(), table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        table.setEnableUniqueKeyMergeOnWrite(true);
        addTestPartition(table);
        table.setQualifiedDbName("test_db");
        enableChangelog(table);
        registerTestStreams(table);

        LogicalOlapScan scan = new LogicalOlapScan(new RelationId(901), table, ImmutableList.of("test_db"));
        Slot vSlot = scan.getOutput().get(1);
        Slot dtv1Slot = scan.getOutput().get(2);
        Alias sumV = new Alias(new Sum(vSlot), "s");
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(dtv1Slot), ImmutableList.of(dtv1Slot, sumV), true, Optional.empty(), scan);

        PlanBundle bundle = normalizeAggPlan(agg);
        bundle.rewriteResult.setIdentityKeySlots(ImmutableList.of(dtv1Slot));
        List<Slot> convertedOutputs = bundle.normalizedPlan.getOutput().stream()
                .map(slot -> (Slot) new SlotReference(slot.getExprId(), slot.getName(),
                        slot.getDataType().conversion(), slot.nullable(), slot.getQualifier()))
                .collect(Collectors.toList());
        MTMV mtmv = buildMtmvFromPlan(convertedOutputs);
        mtmv.getIvmInfo().advanceSequencePrefix();
        mtmv.getIvmInfo().advanceSequencePrefix();

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                bundle.normalizedPlan, bundle.rewriteResult,
                IvmRewriteContext.incremental(mtmv), bundle.connectContext);
        InsertIntoTableCommand command = new IvmIncrRefreshManager()
                .buildInsertCommand((LogicalPlan) rewritten, mtmv);
        UnboundTableSink<?> sink = getSink(command);
        AggRewriteResult result = new AggRewriteResult(bundle, mtmv, sink, (LogicalProject<?>) sink.child());

        LogicalJoin<?, ?> join = getJoin(result);
        Assertions.assertEquals(2, join.getHashJoinConjuncts().size());
        for (Expression conjunct : join.getHashJoinConjuncts()) {
            NullSafeEqual eq = Assertions.assertInstanceOf(NullSafeEqual.class, conjunct);
            Assertions.assertEquals(DateTimeV2Type.SYSTEM_DEFAULT, eq.left().getDataType());
            Assertions.assertEquals(DateTimeV2Type.SYSTEM_DEFAULT, eq.right().getDataType());
            Assertions.assertInstanceOf(Cast.class, eq.right());
        }
    }

    @Test
    void testSwappedLegacyGroupKeyAliasesPairWithOriginalDeltaSlots() {
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("a", Type.DATETIME, false, AggregateType.NONE, true, null, ""),
                new Column("b", Type.DATETIME, false, AggregateType.NONE, true, null, ""));
        OlapTable table = new OlapTable(902L, "t_swapped_dtv1", columns, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(columns.get(0))));
        table.setIndexMeta(-1L, table.getName(), table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        table.setEnableUniqueKeyMergeOnWrite(true);
        addTestPartition(table);
        table.setQualifiedDbName("test_db");
        enableChangelog(table);
        registerTestStreams(table);
        Database database = Env.getCurrentInternalCatalog().getDbNullable("test_db");

        LogicalOlapScan scan = new LogicalOlapScan(new RelationId(902), table, ImmutableList.of("test_db"));
        Slot aSlot = scan.getOutput().get(1);
        Slot bSlot = scan.getOutput().get(2);
        Alias countStar = new Alias(new Count(), "n");
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(aSlot, bSlot), ImmutableList.of(aSlot, bSlot, countStar),
                true, Optional.empty(), scan);

        // User projection swaps aliases: SELECT a AS b, b AS a, COUNT(*) AS n
        Alias aAsB = new Alias(aSlot, "b");
        Alias bAsA = new Alias(bSlot, "a");
        LogicalProject<LogicalAggregate<LogicalOlapScan>> userProject = new LogicalProject<>(
                ImmutableList.of(aAsB, bAsA, countStar.toSlot()), agg);

        // BindSink adapter wraps both swapped keys in DATETIMEV1 -> DATETIMEV2(0) casts
        Alias rowIdPlaceholder = new Alias(new NullLiteral(LargeIntType.INSTANCE), Column.IVM_ROW_ID_COL);
        Alias bCastAdapter = new Alias(new Cast(aAsB.toSlot(), DateTimeV2Type.SYSTEM_DEFAULT), "b");
        Alias aCastAdapter = new Alias(new Cast(bAsA.toSlot(), DateTimeV2Type.SYSTEM_DEFAULT), "a");
        Alias nAdapter = new Alias(countStar.toSlot(), "n");
        Alias countPlaceholder = new Alias(new NullLiteral(BigIntType.INSTANCE), Column.IVM_AGG_COUNT_COL);
        Alias seqPlaceholder = new Alias(new BigIntLiteral(0L), Column.SEQUENCE_COL);
        LogicalProject<Plan> sinkAdapter = new LogicalProject<>(
                ImmutableList.of(rowIdPlaceholder, bCastAdapter, aCastAdapter, nAdapter,
                        countPlaceholder, seqPlaceholder),
                userProject);

        List<Slot> mvOutputs = ImmutableList.of(
                rowIdPlaceholder.toSlot(), bCastAdapter.toSlot(), aCastAdapter.toSlot(),
                nAdapter.toSlot(), countPlaceholder.toSlot());
        MTMV mtmv = buildMtmvFromPlan(mvOutputs);
        mtmv.getMvProperties().put("ivm_use_full_keys", "true");
        mtmv.getIvmInfo().advanceSequencePrefix();
        mtmv.getIvmInfo().advanceSequencePrefix();

        LogicalOlapTableSink<Plan> olapSink = new LogicalOlapTableSink<>(
                database, mtmv, ImmutableList.of(), new ArrayList<>(),
                sinkAdapter.getOutput().stream().map(NamedExpression.class::cast).collect(Collectors.toList()),
                false, TPartialUpdateNewRowPolicy.APPEND, DMLCommandType.INSERT, sinkAdapter);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(olapSink, connectContext);
        jobContext.getCascadesContext().getStatementContext().setIvmRewriteContext(
                Optional.of(IvmRewriteContext.incremental(mtmv)));
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(olapSink, jobContext);

        IvmRewriteResult rewriteResult = jobContext.getCascadesContext()
                .getIvmRewriteResult().orElseThrow(AssertionError::new);
        Assertions.assertEquals(2, rewriteResult.getIdentityKeySlots().size());
        Assertions.assertEquals("b", rewriteResult.getIdentityKeySlots().get(0).getName());
        Assertions.assertEquals("a", rewriteResult.getIdentityKeySlots().get(1).getName());
        Assertions.assertEquals(aSlot.getExprId(),
                rewriteResult.resolveIdentityKeyOrigin(rewriteResult.getIdentityKeySlots().get(0).getExprId()));
        Assertions.assertEquals(bSlot.getExprId(),
                rewriteResult.resolveIdentityKeyOrigin(rewriteResult.getIdentityKeySlots().get(1).getExprId()));

        LogicalOlapTableSink<?> rewrittenSink = Assertions.assertInstanceOf(LogicalOlapTableSink.class, normalized);
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                rewrittenSink.child(), rewriteResult, IvmRewriteContext.incremental(mtmv), connectContext);
        InsertIntoTableCommand command = new IvmIncrRefreshManager()
                .buildInsertCommand((LogicalPlan) rewritten, mtmv);
        UnboundTableSink<?> unboundSink = getSink(command);
        AggRewriteResult result = new AggRewriteResult(null, mtmv, unboundSink,
                (LogicalProject<?>) unboundSink.child());
        LogicalJoin<?, ?> join = getJoin(result);
        Assertions.assertNotNull(join);

        Map<String, ExprId> mvToDeltaKeyExprId = new HashMap<>();
        for (Expression conjunct : join.getHashJoinConjuncts()) {
            NullSafeEqual eq = Assertions.assertInstanceOf(NullSafeEqual.class, conjunct);
            Slot mvSide = Assertions.assertInstanceOf(Slot.class, eq.left());
            if (Column.IVM_ROW_ID_COL.equals(mvSide.getName())) {
                continue;
            }
            Cast deltaCast = Assertions.assertInstanceOf(Cast.class, eq.right());
            Slot deltaSide = Assertions.assertInstanceOf(Slot.class, deltaCast.child());
            mvToDeltaKeyExprId.put(mvSide.getName(), deltaSide.getExprId());
        }
        Assertions.assertEquals(aSlot.getExprId(), mvToDeltaKeyExprId.get("b"),
                "MV column 'b' (storing t.a) must join against delta slot for t.a");
        Assertions.assertEquals(bSlot.getExprId(), mvToDeltaKeyExprId.get("a"),
                "MV column 'a' (storing t.b) must join against delta slot for t.b");
    }

    @Test
    void testUnprojectedSameNameLegacyGroupKeyResolvesByOriginExprId() {
        List<Column> leftCols = ImmutableList.of(
                new Column("pk", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("id", Type.DATETIME, false, AggregateType.NONE, true, null, ""));
        List<Column> rightCols = ImmutableList.of(
                new Column("pk", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("id", Type.DATETIME, false, AggregateType.NONE, true, null, ""));
        OlapTable leftTable = new OlapTable(903L, "t_left_dtv1", leftCols, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(leftCols.get(0))));
        leftTable.setIndexMeta(-1L, leftTable.getName(), leftTable.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        leftTable.setEnableUniqueKeyMergeOnWrite(true);
        addTestPartition(leftTable);
        leftTable.setQualifiedDbName("test_db");
        enableChangelog(leftTable);
        registerTestStreams(leftTable);

        OlapTable rightTable = new OlapTable(904L, "t_right_dtv1", rightCols, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(rightCols.get(0))));
        rightTable.setIndexMeta(-1L, rightTable.getName(), rightTable.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        rightTable.setEnableUniqueKeyMergeOnWrite(true);
        addTestPartition(rightTable);
        rightTable.setQualifiedDbName("test_db");
        enableChangelog(rightTable);
        registerTestStreams(rightTable);
        Database database = Env.getCurrentInternalCatalog().getDbNullable("test_db");

        LogicalOlapScan leftScan = new LogicalOlapScan(new RelationId(903), leftTable, ImmutableList.of("test_db"));
        LogicalOlapScan rightScan = new LogicalOlapScan(new RelationId(904), rightTable, ImmutableList.of("test_db"));
        Slot leftPk = leftScan.getOutput().get(0);
        Slot leftId = leftScan.getOutput().get(1);
        Slot rightPk = rightScan.getOutput().get(0);
        Slot rightId = rightScan.getOutput().get(1);

        LogicalJoin<LogicalOlapScan, LogicalOlapScan> baseJoin = new LogicalJoin<>(
                JoinType.INNER_JOIN, ImmutableList.of(new EqualTo(leftPk, rightPk)),
                leftScan, rightScan, JoinReorderContext.EMPTY);
        Alias countStar = new Alias(new Count(), "n");
        LogicalAggregate<Plan> agg = new LogicalAggregate<>(
                ImmutableList.of(leftId, rightId), ImmutableList.of(leftId, rightId, countStar),
                true, Optional.empty(), baseJoin);

        // Project only leftId; rightId becomes hidden key __DORIS_IVM_KEY_1_id_COL__
        LogicalProject<Plan> userProject = new LogicalProject<>(
                ImmutableList.of(leftId, countStar.toSlot()), agg);

        String hiddenRightKey = Column.IVM_KEY_COL_PREFIX + "1_id_COL__";
        Alias rowIdPlaceholder = new Alias(new NullLiteral(LargeIntType.INSTANCE), Column.IVM_ROW_ID_COL);
        Alias leftIdAdapter = new Alias(new Cast(leftId, DateTimeV2Type.SYSTEM_DEFAULT), "id");
        Alias nAdapter = new Alias(countStar.toSlot(), "n");
        Alias countPlaceholder = new Alias(new NullLiteral(BigIntType.INSTANCE), Column.IVM_AGG_COUNT_COL);
        Alias hiddenRightPlaceholder = new Alias(new NullLiteral(DateTimeV2Type.SYSTEM_DEFAULT), hiddenRightKey);
        Alias seqPlaceholder = new Alias(new BigIntLiteral(0L), Column.SEQUENCE_COL);
        LogicalProject<Plan> sinkAdapter = new LogicalProject<>(
                ImmutableList.of(rowIdPlaceholder, leftIdAdapter, nAdapter, countPlaceholder,
                        hiddenRightPlaceholder, seqPlaceholder),
                userProject);

        List<Slot> mvOutputs = ImmutableList.of(
                rowIdPlaceholder.toSlot(), leftIdAdapter.toSlot(), nAdapter.toSlot(),
                countPlaceholder.toSlot(), hiddenRightPlaceholder.toSlot());
        MTMV mtmv = buildMtmvFromPlan(mvOutputs);
        mtmv.getMvProperties().put("ivm_use_full_keys", "true");
        mtmv.getIvmInfo().advanceSequencePrefix();
        mtmv.getIvmInfo().advanceSequencePrefix();

        LogicalOlapTableSink<Plan> olapSink = new LogicalOlapTableSink<>(
                database, mtmv, ImmutableList.of(), new ArrayList<>(),
                sinkAdapter.getOutput().stream().map(NamedExpression.class::cast).collect(Collectors.toList()),
                false, TPartialUpdateNewRowPolicy.APPEND, DMLCommandType.INSERT, sinkAdapter);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(olapSink, connectContext);
        jobContext.getCascadesContext().getStatementContext().setIvmRewriteContext(
                Optional.of(IvmRewriteContext.incremental(mtmv)));
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(olapSink, jobContext);

        IvmRewriteResult rewriteResult = jobContext.getCascadesContext()
                .getIvmRewriteResult().orElseThrow(AssertionError::new);
        LogicalOlapTableSink<?> rewrittenSink = Assertions.assertInstanceOf(LogicalOlapTableSink.class, normalized);
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                rewrittenSink.child(), rewriteResult, IvmRewriteContext.incremental(mtmv), connectContext);
        InsertIntoTableCommand command = new IvmIncrRefreshManager()
                .buildInsertCommand((LogicalPlan) rewritten, mtmv);
        UnboundTableSink<?> unboundSink = getSink(command);
        AggRewriteResult result = new AggRewriteResult(null, mtmv, unboundSink,
                (LogicalProject<?>) unboundSink.child());
        LogicalJoin<?, ?> join = getJoin(result);

        Map<String, ExprId> mvToDeltaKeyExprId = new HashMap<>();
        for (Expression conjunct : join.getHashJoinConjuncts()) {
            NullSafeEqual eq = Assertions.assertInstanceOf(NullSafeEqual.class, conjunct);
            Slot mvSide = Assertions.assertInstanceOf(Slot.class, eq.left());
            if (Column.IVM_ROW_ID_COL.equals(mvSide.getName())) {
                continue;
            }
            Cast deltaCast = Assertions.assertInstanceOf(Cast.class, eq.right());
            Assertions.assertEquals(DateTimeV2Type.SYSTEM_DEFAULT, deltaCast.getDataType());
            Slot deltaSide = Assertions.assertInstanceOf(Slot.class, deltaCast.child());
            mvToDeltaKeyExprId.put(mvSide.getName(), deltaSide.getExprId());
        }
        Assertions.assertEquals(leftId.getExprId(), mvToDeltaKeyExprId.get("id"));
        Assertions.assertEquals(rightId.getExprId(), mvToDeltaKeyExprId.get(hiddenRightKey));
    }

    @Test
    void testArrayMergeCastsDeltaUpToMvStorageType() {
        boolean savedDisableDecimalV2 = Config.disable_decimalv2;
        Config.disable_decimalv2 = false;
        try {
            List<Column> columns = ImmutableList.of(
                    new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                    new Column("grp", Type.INT, false, AggregateType.NONE, "0", ""),
                    new Column("decv2", ScalarType.createDecimalV2Type(9, 2), false, AggregateType.NONE, true, null,
                            ""));
            OlapTable table = new OlapTable(905L, "t_array_merge_upcast", columns, KeysType.UNIQUE_KEYS,
                    new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(columns.get(0))));
            table.setIndexMeta(-1L, table.getName(), table.getFullSchema(), 0, 0, (short) 0,
                    TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
            table.setEnableUniqueKeyMergeOnWrite(true);
            addTestPartition(table);
            table.setQualifiedDbName("test_db");
            enableChangelog(table);
            registerTestStreams(table);

            LogicalOlapScan scan = new LogicalOlapScan(new RelationId(905), table, ImmutableList.of("test_db"));
            Slot grpSlot = scan.getOutput().get(1);
            Slot decv2Slot = scan.getOutput().get(2);
            Alias collectNull = new Alias(new CollectList(new NullLiteral(NullType.INSTANCE)), "null_xs");
            Alias collectDec = new Alias(new CollectList(decv2Slot), "dec_xs");
            LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                    ImmutableList.of(grpSlot), ImmutableList.of(grpSlot, collectNull, collectDec),
                    true, Optional.empty(), scan);

            PlanBundle bundle = normalizeAggPlan(agg);
            ArrayType storedNullArrayType = ArrayType.of(TinyIntType.INSTANCE);
            ArrayType storedDecArrayType = ArrayType.of(DecimalV3Type.createDecimalV3Type(9, 2));
            List<Slot> mvOutputs = bundle.normalizedPlan.getOutput().stream()
                    .map(slot -> {
                        if ("null_xs".equals(slot.getName())) {
                            return (Slot) new SlotReference(slot.getExprId(), slot.getName(),
                                    storedNullArrayType, slot.nullable(), slot.getQualifier());
                        }
                        if ("dec_xs".equals(slot.getName())) {
                            return (Slot) new SlotReference(slot.getExprId(), slot.getName(),
                                    storedDecArrayType, slot.nullable(), slot.getQualifier());
                        }
                        return slot;
                    })
                    .collect(Collectors.toList());
            MTMV mtmv = buildMtmvFromPlan(mvOutputs);
            mtmv.getIvmInfo().advanceSequencePrefix();
            mtmv.getIvmInfo().advanceSequencePrefix();

            Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                    bundle.normalizedPlan, bundle.rewriteResult,
                    IvmRewriteContext.incremental(mtmv), bundle.connectContext);
            InsertIntoTableCommand command = new IvmIncrRefreshManager()
                    .buildInsertCommand((LogicalPlan) rewritten, mtmv);
            UnboundTableSink<?> sink = getSink(command);
            AggRewriteResult result = new AggRewriteResult(bundle, mtmv, sink, (LogicalProject<?>) sink.child());

            LogicalProject<?> applyProject = getApplyProject(result);
            for (String colName : ImmutableList.of("null_xs", "dec_xs")) {
                ArrayType expectedType = "null_xs".equals(colName) ? storedNullArrayType : storedDecArrayType;
                Alias outAlias = (Alias) applyProject.getProjects().stream()
                        .filter(p -> colName.equals(p.getName()))
                        .findFirst()
                        .orElseThrow(AssertionError::new);
                ArrayExceptAll exceptAll = Assertions.assertInstanceOf(ArrayExceptAll.class, outAlias.child());
                ArrayConcat concat = Assertions.assertInstanceOf(ArrayConcat.class, exceptAll.left());
                Coalesce oldCoalesce = Assertions.assertInstanceOf(Coalesce.class, concat.left());
                Assertions.assertInstanceOf(Slot.class, oldCoalesce.child(0),
                        "stored MV array column must not be cast down to logical delta type");
                Assertions.assertEquals(expectedType, oldCoalesce.child(0).getDataType());
                Coalesce insCoalesce = Assertions.assertInstanceOf(Coalesce.class, concat.right());
                Assertions.assertInstanceOf(Cast.class, insCoalesce.child(0));
                Assertions.assertEquals(expectedType, insCoalesce.child(0).getDataType());
                Coalesce delCoalesce = Assertions.assertInstanceOf(Coalesce.class, exceptAll.right());
                Assertions.assertInstanceOf(Cast.class, delCoalesce.child(0));
                Assertions.assertEquals(expectedType, delCoalesce.child(0).getDataType());
            }
        } finally {
            Config.disable_decimalv2 = savedDisableDecimalV2;
        }
    }

    @Test
    void testFullKeysSkipsAliasedCharKeyPredicate() {
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("grp", Type.INT, false, AggregateType.NONE, "0", ""),
                new Column("raw_key", ScalarType.createCharType(3), false, AggregateType.NONE, true, null, ""));
        OlapTable table = new OlapTable(906L, "t_char_full_keys", columns, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(columns.get(0))));
        table.setIndexMeta(-1L, table.getName(), table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        table.setEnableUniqueKeyMergeOnWrite(true);
        addTestPartition(table);
        table.setQualifiedDbName("test_db");
        enableChangelog(table);
        registerTestStreams(table);
        Database database = Env.getCurrentInternalCatalog().getDbNullable("test_db");

        LogicalOlapScan scan = new LogicalOlapScan(new RelationId(906), table, ImmutableList.of("test_db"));
        Slot grpSlot = scan.getOutput().get(1);
        Slot rawKeySlot = scan.getOutput().get(2);
        Alias countStar = new Alias(new Count(), "n");
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(grpSlot, rawKeySlot), ImmutableList.of(grpSlot, rawKeySlot, countStar),
                true, Optional.empty(), scan);

        Alias grpKeyAlias = new Alias(rawKeySlot, "grp_key");
        LogicalProject<LogicalAggregate<LogicalOlapScan>> userProject = new LogicalProject<>(
                ImmutableList.of(grpSlot, grpKeyAlias, countStar.toSlot()), agg);

        Alias rowIdPlaceholder = new Alias(new NullLiteral(LargeIntType.INSTANCE), Column.IVM_ROW_ID_COL);
        Alias grpAdapter = new Alias(grpSlot, "grp");
        Alias grpKeyAdapter = new Alias(grpKeyAlias.toSlot(), "grp_key");
        Alias nAdapter = new Alias(countStar.toSlot(), "n");
        Alias countPlaceholder = new Alias(new NullLiteral(BigIntType.INSTANCE), Column.IVM_AGG_COUNT_COL);
        Alias seqPlaceholder = new Alias(new BigIntLiteral(0L), Column.SEQUENCE_COL);
        LogicalProject<Plan> sinkAdapter = new LogicalProject<>(
                ImmutableList.of(rowIdPlaceholder, grpAdapter, grpKeyAdapter, nAdapter,
                        countPlaceholder, seqPlaceholder),
                userProject);

        List<Slot> mvOutputs = ImmutableList.of(
                rowIdPlaceholder.toSlot(), grpAdapter.toSlot(), grpKeyAdapter.toSlot(),
                nAdapter.toSlot(), countPlaceholder.toSlot());
        MTMV mtmv = buildMtmvFromPlan(mvOutputs);
        mtmv.getMvProperties().put("ivm_use_full_keys", "true");
        mtmv.getIvmInfo().advanceSequencePrefix();
        mtmv.getIvmInfo().advanceSequencePrefix();

        LogicalOlapTableSink<Plan> olapSink = new LogicalOlapTableSink<>(
                database, mtmv, ImmutableList.of(), new ArrayList<>(),
                sinkAdapter.getOutput().stream().map(NamedExpression.class::cast).collect(Collectors.toList()),
                false, TPartialUpdateNewRowPolicy.APPEND, DMLCommandType.INSERT, sinkAdapter);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(olapSink, connectContext);
        jobContext.getCascadesContext().getStatementContext().setIvmRewriteContext(
                Optional.of(IvmRewriteContext.incremental(mtmv)));
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(olapSink, jobContext);

        IvmRewriteResult rewriteResult = jobContext.getCascadesContext()
                .getIvmRewriteResult().orElseThrow(AssertionError::new);
        LogicalOlapTableSink<?> rewrittenSink = Assertions.assertInstanceOf(LogicalOlapTableSink.class, normalized);
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                rewrittenSink.child(), rewriteResult, IvmRewriteContext.incremental(mtmv), connectContext);
        InsertIntoTableCommand command = new IvmIncrRefreshManager()
                .buildInsertCommand((LogicalPlan) rewritten, mtmv);
        UnboundTableSink<?> unboundSink = getSink(command);
        AggRewriteResult result = new AggRewriteResult(null, mtmv, unboundSink,
                (LogicalProject<?>) unboundSink.child());
        LogicalJoin<?, ?> join = getJoin(result);

        // Only grp and __DORIS_IVM_ROW_ID_COL__ should appear; CHAR grp_key must be skipped.
        Set<String> mvJoinCols = join.getHashJoinConjuncts().stream()
                .map(c -> ((Slot) ((NullSafeEqual) c).left()).getName())
                .collect(Collectors.toSet());
        Assertions.assertEquals(ImmutableList.of("grp", Column.IVM_ROW_ID_COL).size(), mvJoinCols.size());
        Assertions.assertTrue(mvJoinCols.contains("grp"));
        Assertions.assertTrue(mvJoinCols.contains(Column.IVM_ROW_ID_COL));
        Assertions.assertFalse(mvJoinCols.contains("grp_key"),
                "CHAR full-key predicate must be skipped to prevent embedded-NUL mismatch");
    }

    @Test
    void testLambdaOverConvertedCollectionRebindsItemSlotType() {
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("grp", Type.INT, false, AggregateType.NONE, "0", ""),
                new Column("dtv1", Type.DATETIME, false, AggregateType.NONE, true, null, ""));
        OlapTable table = new OlapTable(907L, "t_lambda_dtv1", columns, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(columns.get(0))));
        table.setIndexMeta(-1L, table.getName(), table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        table.setEnableUniqueKeyMergeOnWrite(true);
        addTestPartition(table);
        table.setQualifiedDbName("test_db");
        enableChangelog(table);
        registerTestStreams(table);

        LogicalOlapScan scan = new LogicalOlapScan(new RelationId(907), table, ImmutableList.of("test_db"));
        Slot grpSlot = scan.getOutput().get(1);
        Slot dtv1Slot = scan.getOutput().get(2);
        Alias collectList = new Alias(new CollectList(dtv1Slot), "dt_list");
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(grpSlot), ImmutableList.of(grpSlot, collectList), true, Optional.empty(), scan);

        ArrayItemReference xRef = new ArrayItemReference("x", collectList.toSlot());
        Lambda identityLambda = new Lambda(ImmutableList.of("x"), xRef.toSlot(), ImmutableList.of(xRef));
        Alias mapped = new Alias(new ArrayMap(identityLambda), "mapped_dts");
        LogicalProject<LogicalAggregate<LogicalOlapScan>> userProject = new LogicalProject<>(
                ImmutableList.of(grpSlot, mapped), agg);

        ConnectContext connectContext = newConnectContext();
        JobContext jobContext = newJobContextForRoot(userProject, connectContext);
        Plan normalized = new IvmNormalizeUniqKeysMTMV().normalize(userProject, jobContext);
        IvmRewriteResult rewriteResult = publishNormalizeResult(jobContext, normalized);

        ArrayType storedArrayType = ArrayType.of(DateTimeV2Type.SYSTEM_DEFAULT);
        List<Slot> mvOutputs = normalized.getOutput().stream()
                .map(slot -> slot.getDataType() instanceof ArrayType
                        ? (Slot) new SlotReference(slot.getExprId(), slot.getName(),
                                storedArrayType, slot.nullable(), slot.getQualifier())
                        : slot)
                .collect(Collectors.toList());
        MTMV mtmv = buildMtmvFromPlan(mvOutputs);
        mtmv.getIvmInfo().advanceSequencePrefix();
        mtmv.getIvmInfo().advanceSequencePrefix();

        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                normalized, rewriteResult, IvmRewriteContext.incremental(mtmv), connectContext);
        LogicalProject<?> topProject = Assertions.assertInstanceOf(LogicalProject.class, rewritten);
        LogicalProject<?> rewrittenUserProject = Assertions.assertInstanceOf(LogicalProject.class, topProject.child());
        Alias rewrittenMapped = (Alias) rewrittenUserProject.getProjects().stream()
                .filter(p -> "mapped_dts".equals(p.getName()))
                .findFirst()
                .orElseThrow(AssertionError::new);
        ArrayMap rewrittenArrayMap = Assertions.assertInstanceOf(ArrayMap.class, rewrittenMapped.child());
        Lambda rewrittenLambda = (Lambda) rewrittenArrayMap.child(0);
        Assertions.assertEquals(DateTimeV2Type.SYSTEM_DEFAULT, rewrittenLambda.getLambdaArgument(0).getDataType());
        Assertions.assertEquals(DateTimeV2Type.SYSTEM_DEFAULT, rewrittenLambda.getLambdaFunction().getDataType());
        Assertions.assertEquals(DateTimeV2Type.SYSTEM_DEFAULT, rewrittenLambda.getRetType());
        Assertions.assertEquals(storedArrayType, rewrittenArrayMap.getDataType());
    }

    @Test
    void testNestedDecimalV2MinEmitsConvertedStorageTypeWithoutReverseCast() {
        boolean savedDisableDecimalV2 = Config.disable_decimalv2;
        Config.disable_decimalv2 = false;
        try {
            org.apache.doris.catalog.ArrayType catalogArrDecV2 = org.apache.doris.catalog.ArrayType.create(
                    ScalarType.createDecimalV2Type(9, 2), true);
            List<Column> columns = ImmutableList.of(
                    new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                    new Column("grp", Type.INT, false, AggregateType.NONE, "0", ""),
                    new Column("a", catalogArrDecV2, false, AggregateType.NONE, true, null, ""));
            OlapTable table = new OlapTable(908L, "t_nested_decv2_min", columns, KeysType.UNIQUE_KEYS,
                    new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(columns.get(0))));
            table.setIndexMeta(-1L, table.getName(), table.getFullSchema(), 0, 0, (short) 0,
                    TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
            table.setEnableUniqueKeyMergeOnWrite(true);
            addTestPartition(table);
            table.setQualifiedDbName("test_db");
            enableChangelog(table);
            registerTestStreams(table);

            LogicalOlapScan scan = new LogicalOlapScan(new RelationId(908), table, ImmutableList.of("test_db"));
            Slot grpSlot = scan.getOutput().get(1);
            Slot aSlot = scan.getOutput().get(2);
            Alias minA = new Alias(new Min(aSlot), "min_a");
            LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                    ImmutableList.of(grpSlot), ImmutableList.of(grpSlot, minA), true, Optional.empty(), scan);

            PlanBundle bundle = normalizeAggPlan(agg);
            ArrayType storedElemType = ArrayType.of(DecimalV3Type.createDecimalV3Type(9, 2));
            ArrayType storedTopKType = ArrayType.of(new StructType(ImmutableList.of(
                    new StructField("value", storedElemType, true, ""),
                    new StructField("count", BigIntType.INSTANCE, true, ""))));
            List<Slot> mvOutputs = bundle.normalizedPlan.getOutput().stream()
                    .map(slot -> {
                        if ("min_a".equals(slot.getName()) || slot.getName().contains("BOUND")) {
                            return (Slot) new SlotReference(slot.getExprId(), slot.getName(),
                                    storedElemType, slot.nullable(), slot.getQualifier());
                        }
                        if (slot.getName().contains("TOPK")) {
                            return (Slot) new SlotReference(slot.getExprId(), slot.getName(),
                                    storedTopKType, slot.nullable(), slot.getQualifier());
                        }
                        return slot;
                    })
                    .collect(Collectors.toList());
            MTMV mtmv = buildMtmvFromPlan(mvOutputs);
            mtmv.getIvmInfo().advanceSequencePrefix();
            mtmv.getIvmInfo().advanceSequencePrefix();

            Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                    bundle.normalizedPlan, bundle.rewriteResult,
                    IvmRewriteContext.incremental(mtmv), bundle.connectContext);
            InsertIntoTableCommand command = new IvmIncrRefreshManager()
                    .buildInsertCommand((LogicalPlan) rewritten, mtmv);
            UnboundTableSink<?> sink = getSink(command);
            AggRewriteResult result = new AggRewriteResult(bundle, mtmv, sink, (LogicalProject<?>) sink.child());

            LogicalProject<?> applyProject = getApplyProject(result);
            Alias outAlias = (Alias) applyProject.getProjects().stream()
                    .filter(p -> "min_a".equals(p.getName()))
                    .findFirst()
                    .orElseThrow(AssertionError::new);
            Assertions.assertEquals(storedElemType, outAlias.getDataType(),
                    "MIN over ARRAY<DECIMALV2> must stay in stored ARRAY<DECIMALV3> without reverse cast");
            If visibleIf = Assertions.assertInstanceOf(If.class, outAlias.child());
            Assertions.assertFalse(visibleIf.child(1) instanceof Cast,
                    "positive-count branch must not wrap stored extreme in a reverse Cast to DECIMALV2");
            Assertions.assertEquals(storedElemType, visibleIf.child(1).getDataType());
        } finally {
            Config.disable_decimalv2 = savedDisableDecimalV2;
        }
    }

    @Test
    void testResolveAffectedMvPartitionIdsPrunesAndGuardsEdgeCases() throws Exception {
        LogicalOlapScan factScan = buildScanForTableWithTwoPartitions(1401L, "fact_pct");
        OlapTable factTable = (OlapTable) factScan.getTable();
        addTestPartition(factTable, "p3", 140103L);
        LogicalOlapScan dimScan = buildScanForTable(1402L, "dim_non_pct");
        OlapTable dimTable = (OlapTable) dimScan.getTable();

        MTMV mtmv = buildMtmvFromPlan(factScan.getOutput());
        addTestPartition(mtmv, "mv_p1", 240101L);
        addTestPartition(mtmv, "mv_p2", 240102L);
        addTestPartition(mtmv, "mv_p3", 240103L);
        long mvP1 = mtmv.getPartition("mv_p1").getId();
        long mvP2 = mtmv.getPartition("mv_p2").getId();
        long mvP3 = mtmv.getPartition("mv_p3").getId();
        long factP1 = factTable.getPartition("p1").getId();
        long factP2 = factTable.getPartition("p2").getId();
        long factP3 = factTable.getPartition("p3").getId();

        MTMVPartitionInfo followInfo = new MTMVPartitionInfo(MTMVPartitionType.FOLLOW_BASE_TABLE);
        followInfo.setPctInfos(ImmutableList.of(new BaseColInfo("id", new BaseTableInfo(factTable))));
        mtmv.setMvPartitionInfo(followInfo);

        Map<String, Map<MTMVRelatedTableIf, Set<String>>> mappings = new HashMap<>();
        mappings.put("mv_p1", ImmutableMap.of(factTable, ImmutableSet.of("p1")));
        mappings.put("mv_p2", ImmutableMap.of(factTable, ImmutableSet.of("p2")));
        mappings.put("mv_p3", ImmutableMap.of(factTable, ImmutableSet.of("p3")));

        // 1. Only p2 changed on PCT table -> prune MV scan to [mv_p2].
        Optional<List<Long>> pruned = MTMVPartitionUtil.resolveAffectedMvPartitionIds(
                mtmv, ImmutableMap.of(factTable, ImmutableSet.of(factP2)), mappings);
        Assertions.assertEquals(Optional.of(ImmutableList.of(mvP2)), pruned);

        // 2. Isolate partition-type check: changing only partitionType to SELF_MANAGE disables pruning.
        followInfo.setPartitionType(MTMVPartitionType.SELF_MANAGE);
        Optional<List<Long>> selfManage = MTMVPartitionUtil.resolveAffectedMvPartitionIds(
                mtmv, ImmutableMap.of(factTable, ImmutableSet.of(factP2)), mappings);
        Assertions.assertFalse(selfManage.isPresent());
        followInfo.setPartitionType(MTMVPartitionType.FOLLOW_BASE_TABLE);

        // 3. Non-PCT dim table also changed -> cannot prune statically.
        long dimP1 = dimTable.getPartition("p1").getId();
        Optional<List<Long>> withDimDelta = MTMVPartitionUtil.resolveAffectedMvPartitionIds(
                mtmv, ImmutableMap.of(factTable, ImmutableSet.of(factP2), dimTable, ImmutableSet.of(dimP1)), mappings);
        Assertions.assertFalse(withDimDelta.isPresent());

        // 4. All 3 partitions changed -> no pruning benefit, returns empty.
        Optional<List<Long>> allChanged = MTMVPartitionUtil.resolveAffectedMvPartitionIds(
                mtmv, ImmutableMap.of(factTable, ImmutableSet.of(factP1, factP2, factP3)), mappings);
        Assertions.assertFalse(allChanged.isPresent());
        Assertions.assertTrue(mvP1 > 0 && mvP3 > 0);

        // 5. Unmapped / unsynced base partition -> conservatively skip pruning (both alone and
        // when combined with a mapped partition factP2 so coverage check is exercised).
        addTestPartition(factTable, "p4_unsynced", 140104L);
        Optional<List<Long>> unsynced = MTMVPartitionUtil.resolveAffectedMvPartitionIds(
                mtmv, ImmutableMap.of(factTable, ImmutableSet.of(140104L)), mappings);
        Assertions.assertFalse(unsynced.isPresent());
        Optional<List<Long>> partiallyMapped = MTMVPartitionUtil.resolveAffectedMvPartitionIds(
                mtmv, ImmutableMap.of(factTable, ImmutableSet.of(factP2, 140104L)), mappings);
        Assertions.assertFalse(partiallyMapped.isPresent());

        // 6. Default LIST catch-all partition -> conservatively skip pruning.
        ListPartitionInfo listPartInfo = new ListPartitionInfo(
                ImmutableList.of(factTable.getBaseSchema().get(0)));
        ListPartitionItem defaultItem = new ListPartitionItem(
                ImmutableList.of(PartitionKey.createInfinityPartitionKey(
                        ImmutableList.of(factTable.getBaseSchema().get(0)), true)));
        defaultItem.setDefaultPartition(true);
        listPartInfo.setItem(factP2, false, defaultItem);
        factTable.setPartitionInfo(listPartInfo);
        Optional<List<Long>> defaultListPart = MTMVPartitionUtil.resolveAffectedMvPartitionIds(
                mtmv, ImmutableMap.of(factTable, ImmutableSet.of(factP2)), mappings);
        Assertions.assertFalse(defaultListPart.isPresent());
    }

    @Test
    void testDeltaRewriteStateTracksPendingPartitionsAndSelfJoin() {
        LogicalOlapScan scan = buildScanForTableWithTwoPartitions(1411L, "state_two_parts");
        OlapTable table = (OlapTable) scan.getTable();
        MTMV mtmv = buildMtmvFromPlan(scan.getOutput());
        OlapTableStream stream = getRegisteredStream(table, mtmv.getId());
        // Advance only p2 to current TSO so only p1 has pending delta.
        long p1Id = table.getPartition("p1").getId();
        long p2Id = table.getPartition("p2").getId();
        long p2Tso = table.getPartition("p2").getTso();
        Map<Long, OlapTableStreamUpdate.PartitionUpdate> updates = new HashMap<>();
        updates.put(p2Id, new OlapTableStreamUpdate.PartitionUpdate(
                null, OlapTableStream.PartitionStreamState.initial().atOffset(p2Tso)));
        stream.unprotectedUpdateStreamUpdate(
                new OlapTableStreamUpdate(updates), System.currentTimeMillis());

        ConnectContext connectContext = newConnectContext();
        IvmIncrRefreshContext refreshCtx = new IvmIncrRefreshContext(mtmv, connectContext, null, false);
        IvmDeltaRewriteState singleState = IvmDeltaRewriteState.forUniqueKeys(
                scan, refreshCtx, 1L, Collections.emptyMap());
        Assertions.assertFalse(singleState.hasDuplicateBaseTable());
        Optional<LogicalOlapTableStreamScan> deltaScanOpt = singleState.createDeltaScan(scan);
        Assertions.assertTrue(deltaScanOpt.isPresent());
        Assertions.assertEquals(ImmutableSet.of(p1Id),
                IvmAggDeltaHandler.collectDeltaPartitionsFromPlan(deltaScanOpt.get()).get(table));

        // Cloud pinned read state: if p2 also received a concurrent commit in the pinned snapshot,
        // collectDeltaPartitionsFromPlan must include both p1 and p2 from the same pinned snapshot.
        OlapTableStreamWrapper wrapper = deltaScanOpt.get().getTable();
        TableStreamPartitionReadStatePB p1CloudState = TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(p1Id)
                .setVisibleVersion(2L)
                .setEndTso(100L)
                .setOffsetState(TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setOffsetTso(50L)
                .build();
        TableStreamPartitionReadStatePB p2CloudState = TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(p2Id)
                .setVisibleVersion(2L)
                .setEndTso(200L)
                .setOffsetState(TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setOffsetTso(100L)
                .build();
        wrapper.installCloudReadStates(ImmutableMap.of(p1Id, p1CloudState, p2Id, p2CloudState));
        Assertions.assertEquals(ImmutableSet.of(p1Id, p2Id),
                IvmAggDeltaHandler.collectDeltaPartitionsFromPlan(deltaScanOpt.get()).get(table));

        // Cloud initial snapshot pending with equal offset and end TSOs: only the pending
        // initial-snapshot partition must be collected; the consumed partition with equal TSOs is skipped.
        IvmDeltaRewriteState freshState = IvmDeltaRewriteState.forUniqueKeys(
                scan, refreshCtx, 2L, Collections.emptyMap());
        Optional<LogicalOlapTableStreamScan> freshDeltaScanOpt = freshState.createDeltaScan(scan);
        Assertions.assertTrue(freshDeltaScanOpt.isPresent());
        OlapTableStreamWrapper freshWrapper = freshDeltaScanOpt.get().getTable();
        TableStreamPartitionReadStatePB p1InitialPending = TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(p1Id)
                .setVisibleVersion(2L)
                .setEndTso(100L)
                .setOffsetState(TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING)
                .setOffsetTso(100L)
                .build();
        TableStreamPartitionReadStatePB p2ConsumedEqualTso = TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(p2Id)
                .setVisibleVersion(2L)
                .setEndTso(100L)
                .setOffsetState(TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setOffsetTso(100L)
                .build();
        freshWrapper.installCloudReadStates(ImmutableMap.of(p1Id, p1InitialPending, p2Id, p2ConsumedEqualTso));
        Assertions.assertEquals(ImmutableSet.of(p1Id),
                IvmAggDeltaHandler.collectDeltaPartitionsFromPlan(freshDeltaScanOpt.get()).get(table));

        // Cloud partition with TABLE_STREAM_OFFSET_UNKNOWN and no offsetTso (e.g. newly added partition
        // with no stored offset record): only the no-offset populated partition must be collected.
        IvmDeltaRewriteState noOffsetState = IvmDeltaRewriteState.forUniqueKeys(
                scan, refreshCtx, 3L, Collections.emptyMap());
        Optional<LogicalOlapTableStreamScan> noOffsetDeltaScanOpt = noOffsetState.createDeltaScan(scan);
        Assertions.assertTrue(noOffsetDeltaScanOpt.isPresent());
        OlapTableStreamWrapper noOffsetWrapper = noOffsetDeltaScanOpt.get().getTable();
        TableStreamPartitionReadStatePB p1UnknownNoOffset = TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(p1Id)
                .setVisibleVersion(2L)
                .setEndTso(100L)
                .setOffsetState(TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                .build();
        noOffsetWrapper.installCloudReadStates(ImmutableMap.of(p1Id, p1UnknownNoOffset, p2Id, p2ConsumedEqualTso));
        Assertions.assertEquals(ImmutableSet.of(p1Id),
                IvmAggDeltaHandler.collectDeltaPartitionsFromPlan(noOffsetDeltaScanOpt.get()).get(table));

        // Self-join on the same base table must mark hasDuplicateBaseTable = true.
        LogicalOlapScan scanCopy = new LogicalOlapScan(
                PlanConstructor.getNextRelationId(), table, ImmutableList.of("test_db"));
        LogicalJoin<?, ?> selfJoin = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(scan.getOutput().get(0), scanCopy.getOutput().get(0))),
                scan, scanCopy, JoinReorderContext.EMPTY);
        IvmDeltaRewriteState selfJoinState = IvmDeltaRewriteState.forUniqueKeys(
                selfJoin, refreshCtx, 1L, Collections.emptyMap());
        Assertions.assertTrue(selfJoinState.hasDuplicateBaseTable());
    }

    @Test
    void testCollectDeltaPartitionsFollowsNestedCteProducersAndGuardsMissingProducer() {
        LogicalOlapScan factScan = buildScanForTableWithTwoPartitions(1431L, "cte_fact_pct");
        OlapTable factTable = (OlapTable) factScan.getTable();
        LogicalOlapScan dimScan = buildScanForTableWithTwoPartitions(1432L, "cte_dim_non_pct");
        OlapTable dimTable = (OlapTable) dimScan.getTable();
        long factP1 = factTable.getPartition("p1").getId();
        long factP2 = factTable.getPartition("p2").getId();
        long dimP1 = dimTable.getPartition("p1").getId();
        long dimP2 = dimTable.getPartition("p2").getId();

        MTMV mtmv = buildMtmvFromPlan(factScan.getOutput());
        // Mark fact.p2 and dim.p1 consumed so only fact.p1 and dim.p2 have pending deltas.
        OlapTableStream factStream = getRegisteredStream(factTable, mtmv.getId());
        Map<Long, OlapTableStreamUpdate.PartitionUpdate> factUpdates = new HashMap<>();
        factUpdates.put(factP2, new OlapTableStreamUpdate.PartitionUpdate(null,
                OlapTableStream.PartitionStreamState.initial().atOffset(factTable.getPartition("p2").getTso())));
        factStream.unprotectedUpdateStreamUpdate(
                new OlapTableStreamUpdate(factUpdates), System.currentTimeMillis());

        OlapTableStream dimStream = getRegisteredStream(dimTable, mtmv.getId());
        Map<Long, OlapTableStreamUpdate.PartitionUpdate> dimUpdates = new HashMap<>();
        dimUpdates.put(dimP1, new OlapTableStreamUpdate.PartitionUpdate(null,
                OlapTableStream.PartitionStreamState.initial().atOffset(dimTable.getPartition("p1").getTso())));
        dimStream.unprotectedUpdateStreamUpdate(
                new OlapTableStreamUpdate(dimUpdates), System.currentTimeMillis());

        ConnectContext connectContext = newConnectContext();
        IvmIncrRefreshContext refreshCtx = new IvmIncrRefreshContext(mtmv, connectContext, null, false);
        LogicalJoin<?, ?> joinInput = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(factScan.getOutput().get(0), dimScan.getOutput().get(0))),
                factScan, dimScan, JoinReorderContext.EMPTY);
        IvmDeltaRewriteState rewriteState = IvmDeltaRewriteState.forUniqueKeys(
                joinInput, refreshCtx, 1L, Collections.emptyMap());

        LogicalOlapTableStreamScan factDelta = rewriteState.createDeltaScan(factScan).orElseThrow(AssertionError::new);
        LogicalOlapTableStreamScan dimDelta = rewriteState.createDeltaScan(dimScan).orElseThrow(AssertionError::new);

        // Build nested CTE producers: producerA wraps dimDelta; producerB consumes producerA.
        LogicalCTEProducer<Plan> producerA = rewriteState.registerCteProducer(dimDelta, null);
        LogicalCTEConsumer consumerA = new LogicalCTEConsumer(
                PlanConstructor.getNextRelationId(), producerA.getCteId(), "cte_a", producerA);
        LogicalCTEProducer<Plan> producerB = rewriteState.registerCteProducer(consumerA, null);
        LogicalCTEConsumer consumerB = new LogicalCTEConsumer(
                PlanConstructor.getNextRelationId(), producerB.getCteId(), "cte_b", producerB);

        // Delta subtree contains inline factDelta joined with consumerB (whose underlying dimDelta
        // lives in nested producerA anchored outside the join).
        LogicalJoin<?, ?> deltaWithCte = new LogicalJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(factDelta.getOutput().get(0), consumerB.getOutput().get(0))),
                factDelta, consumerB, JoinReorderContext.EMPTY);

        Optional<Map<OlapTable, Set<Long>>> collected = IvmAggDeltaHandler.collectDeltaPartitionsFromPlan(
                deltaWithCte, rewriteState.cteProducersById());
        Assertions.assertTrue(collected.isPresent());
        Assertions.assertEquals(ImmutableSet.of(factP1), collected.get().get(factTable));
        Assertions.assertEquals(ImmutableSet.of(dimP2), collected.get().get(dimTable));

        // If a consumer references a missing producer, collection must fail closed (return empty)
        // so static MV partition pruning is skipped instead of dropping that table's delta.
        Optional<Map<OlapTable, Set<Long>>> missingProducer = IvmAggDeltaHandler.collectDeltaPartitionsFromPlan(
                deltaWithCte, Collections.emptyMap());
        Assertions.assertFalse(missingProducer.isPresent());
    }

    @Test
    void testHasVerifiedMvPartitionKeyRejectsSwappedColumnListAlias() {
        // Base table has columns (id, val). MV records PCT on base column "id" and PARTITION BY(id),
        // but an explicit MV column list swapped the outputs to SELECT val AS id, id AS src_id, COUNT(*) AS cnt.
        LogicalOlapScan scan = buildScanForTableWithTwoPartitions(1421L, "t_swap");
        OlapTable table = (OlapTable) scan.getTable();
        Slot idSlot = scan.getOutput().get(0);
        Slot valSlot = scan.getOutput().get(1);

        Alias swappedPartitionKey = new Alias(valSlot, "id");
        Alias renamedBasePartitionKey = new Alias(idSlot, "src_id");
        Alias countAlias = new Alias(new Count(), "cnt");
        LogicalAggregate<LogicalOlapScan> swappedAgg = new LogicalAggregate<>(
                ImmutableList.of(valSlot, idSlot),
                ImmutableList.of(swappedPartitionKey, renamedBasePartitionKey, countAlias),
                true, Optional.empty(), scan);

        MTMV mtmv = buildMtmvFromPlan(swappedAgg.getOutput());
        MTMVPartitionInfo followInfo = new MTMVPartitionInfo(MTMVPartitionType.FOLLOW_BASE_TABLE, "id");
        followInfo.setPctInfos(ImmutableList.of(new BaseColInfo("id", new BaseTableInfo(table))));
        mtmv.setMvPartitionInfo(followInfo);

        Assertions.assertFalse(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(swappedAgg, mtmv),
                "MV partition key aliased from non-PCT column val must not pass verification");

        // Direct mapping (id -> id) must pass verification.
        LogicalAggregate<LogicalOlapScan> directAgg = new LogicalAggregate<>(
                ImmutableList.of(idSlot, valSlot),
                ImmutableList.of(idSlot, valSlot, new Alias(new Count(), "cnt")),
                true, Optional.empty(), scan);
        Assertions.assertTrue(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(directAgg, mtmv),
                "MV partition key directly tracing to PCT column id must pass verification");

        // Outer LogicalProject path (production shape produced by explicit MV column list):
        // direct-slot projection passes; non-PCT alias and computed expression both fail.
        Slot aggIdSlot = directAgg.getOutput().get(0);
        Slot aggValSlot = directAgg.getOutput().get(1);
        Slot aggCntSlot = directAgg.getOutput().get(2);
        LogicalProject<LogicalAggregate<LogicalOlapScan>> directProject = new LogicalProject<>(
                ImmutableList.of(aggIdSlot, aggValSlot, aggCntSlot), directAgg);
        Assertions.assertTrue(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(directProject, mtmv),
                "outer LogicalProject forwarding PCT slot directly must pass verification");
        LogicalProject<LogicalAggregate<LogicalOlapScan>> swappedOuterProject = new LogicalProject<>(
                ImmutableList.of(new Alias(aggValSlot, "id"), new Alias(aggIdSlot, "src_id"), aggCntSlot),
                directAgg);
        Assertions.assertFalse(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(swappedOuterProject, mtmv),
                "outer LogicalProject aliasing non-PCT slot as partition col must fail verification");
        LogicalProject<LogicalAggregate<LogicalOlapScan>> exprOuterProject = new LogicalProject<>(
                ImmutableList.of(new Alias(new Add(aggIdSlot, new IntegerLiteral(1)), "id"), aggCntSlot),
                directAgg);
        Assertions.assertFalse(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(exprOuterProject, mtmv),
                "outer LogicalProject computing expression on PCT slot must fail verification");

        // Renamed MV partition column (id AS mv_k, PARTITION BY mv_k) tracing to PCT column id must also pass.
        MTMVPartitionInfo renamedInfo = new MTMVPartitionInfo(MTMVPartitionType.FOLLOW_BASE_TABLE, "mv_k");
        renamedInfo.setPctInfos(ImmutableList.of(new BaseColInfo("id", new BaseTableInfo(table))));
        mtmv.setMvPartitionInfo(renamedInfo);
        LogicalAggregate<LogicalOlapScan> renamedAgg = new LogicalAggregate<>(
                ImmutableList.of(idSlot, valSlot),
                ImmutableList.of(new Alias(idSlot, "mv_k"), valSlot, new Alias(new Count(), "cnt")),
                true, Optional.empty(), scan);
        Assertions.assertTrue(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(renamedAgg, mtmv),
                "MV partition key renamed via alias from PCT column id must pass verification");

        // Multi-arm UNION ALL: both arms tracing to recorded PCT columns must pass; changing only
        // the second arm's effective partition output to a non-PCT column must fail verification.
        LogicalOlapScan scanA = buildScanForTableWithTwoPartitions(1422L, "t_union_a");
        LogicalOlapScan scanB = buildScanForTableWithTwoPartitions(1423L, "t_union_b");
        OlapTable tableA = (OlapTable) scanA.getTable();
        OlapTable tableB = (OlapTable) scanB.getTable();
        SlotReference aId = (SlotReference) scanA.getOutput().get(0);
        SlotReference bId = (SlotReference) scanB.getOutput().get(0);
        SlotReference bVal = (SlotReference) scanB.getOutput().get(1);

        SlotReference unionKeyOk = aId.withName("id");
        LogicalUnion validUnion = new LogicalUnion(Qualifier.ALL,
                ImmutableList.of(unionKeyOk),
                ImmutableList.of(ImmutableList.of(aId), ImmutableList.of(bId)),
                ImmutableList.of(), false,
                ImmutableList.of(scanA, scanB));
        LogicalAggregate<LogicalUnion> validUnionAgg = new LogicalAggregate<>(
                ImmutableList.of(unionKeyOk),
                ImmutableList.of(unionKeyOk, new Alias(new Count(), "cnt")),
                true, Optional.empty(), validUnion);

        MTMV unionMtmv = buildMtmvFromPlan(validUnionAgg.getOutput());
        MTMVPartitionInfo unionPctInfo = new MTMVPartitionInfo(MTMVPartitionType.FOLLOW_BASE_TABLE, "id");
        unionPctInfo.setPctInfos(ImmutableList.of(
                new BaseColInfo("id", new BaseTableInfo(tableA)),
                new BaseColInfo("id", new BaseTableInfo(tableB))));
        unionMtmv.setMvPartitionInfo(unionPctInfo);
        Assertions.assertTrue(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(validUnionAgg, unionMtmv),
                "UNION ALL with all arms tracing to recorded PCT columns must pass verification");

        SlotReference unionKeyBad = aId.withName("id");
        LogicalUnion mismatchedSecondArmUnion = new LogicalUnion(Qualifier.ALL,
                ImmutableList.of(unionKeyBad),
                ImmutableList.of(ImmutableList.of(aId), ImmutableList.of(bVal)),
                ImmutableList.of(), false,
                ImmutableList.of(scanA, scanB));
        LogicalAggregate<LogicalUnion> mismatchedUnionAgg = new LogicalAggregate<>(
                ImmutableList.of(unionKeyBad),
                ImmutableList.of(unionKeyBad, new Alias(new Count(), "cnt")),
                true, Optional.empty(), mismatchedSecondArmUnion);
        Assertions.assertFalse(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(mismatchedUnionAgg, unionMtmv),
                "UNION ALL with second arm projecting non-PCT column must fail verification");

        // Table-identity check: same column name "id" from an unregistered table B must fail both
        // in a single-scan plan and in a UNION ALL whose pctInfos only registers table A.
        MTMV tableAOnlyMtmv = buildMtmvFromPlan(validUnionAgg.getOutput());
        MTMVPartitionInfo tableAOnlyPctInfo = new MTMVPartitionInfo(MTMVPartitionType.FOLLOW_BASE_TABLE, "id");
        tableAOnlyPctInfo.setPctInfos(ImmutableList.of(new BaseColInfo("id", new BaseTableInfo(tableA))));
        tableAOnlyMtmv.setMvPartitionInfo(tableAOnlyPctInfo);
        LogicalAggregate<LogicalOlapScan> tableBAgg = new LogicalAggregate<>(
                ImmutableList.of(bId),
                ImmutableList.of(bId, new Alias(new Count(), "cnt")),
                true, Optional.empty(), scanB);
        Assertions.assertFalse(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(tableBAgg, tableAOnlyMtmv),
                "same column name id from unregistered table B must fail verification");
        Assertions.assertFalse(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(validUnionAgg, tableAOnlyMtmv),
                "UNION ALL with second arm from unregistered table B must fail verification");

        // LogicalJoin side selection: verify left and right PCT slots pass, while non-PCT column
        // or unregistered table on the selected side fails.
        LogicalJoin<LogicalOlapScan, LogicalOlapScan> abJoin = new LogicalJoin<>(
                JoinType.INNER_JOIN, ImmutableList.of(new EqualTo(aId, bId)),
                scanA, scanB, JoinReorderContext.EMPTY);
        LogicalAggregate<LogicalJoin<LogicalOlapScan, LogicalOlapScan>> leftKeyJoinAgg = new LogicalAggregate<>(
                ImmutableList.of(aId),
                ImmutableList.of(aId, new Alias(new Count(), "cnt")),
                true, Optional.empty(), abJoin);
        Assertions.assertTrue(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(leftKeyJoinAgg, unionMtmv),
                "join selecting left PCT slot must pass verification");
        LogicalAggregate<LogicalJoin<LogicalOlapScan, LogicalOlapScan>> rightKeyJoinAgg = new LogicalAggregate<>(
                ImmutableList.of(bId),
                ImmutableList.of(bId, new Alias(new Count(), "cnt")),
                true, Optional.empty(), abJoin);
        Assertions.assertTrue(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(rightKeyJoinAgg, unionMtmv),
                "join selecting right PCT slot must pass verification");
        Assertions.assertFalse(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(rightKeyJoinAgg, tableAOnlyMtmv),
                "join selecting right slot from unregistered table B must fail verification");
        LogicalAggregate<LogicalJoin<LogicalOlapScan, LogicalOlapScan>> nonPctJoinAgg = new LogicalAggregate<>(
                ImmutableList.of(bVal),
                ImmutableList.of(new Alias(bVal, "id"), new Alias(new Count(), "cnt")),
                true, Optional.empty(), abJoin);
        Assertions.assertFalse(IvmAggDeltaHandler.hasVerifiedMvPartitionKey(nonPctJoinAgg, unionMtmv),
                "join selecting non-PCT column aliased as partition col must fail verification");
    }

    @Test
    void testArrayAggDeltaPacksElementAsNullableStructField() {
        // Non-key NOT NULL column (nn) becomes nullable=true on incremental stream scan, while key
        // NOT NULL column (id) stays nullable=false. The packed struct(dml_factor, elem) field of
        // both targets must be nullable regardless of the input nullability, so the ArrayFilter
        // above the delta aggregate keeps the same struct type after AdjustNullable.
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, false, null, ""),
                new Column("nn", Type.INT, false, AggregateType.NONE, false, null, ""));
        OlapTable table = new OlapTable(50L, "t_arr_nn", columns, KeysType.UNIQUE_KEYS,
                new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(columns.get(0))));
        table.setIndexMeta(-1L, table.getName(), table.getFullSchema(), 0, 0, (short) 1,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);
        Partition partition = new Partition(5001L, "p1",
                new MaterializedIndex(table.getBaseIndexId(), MaterializedIndex.IndexState.NORMAL),
                new HashDistributionInfo(1, ImmutableList.of(columns.get(0))));
        partition.setVisibleVersionAndTime(Partition.PARTITION_INIT_VERSION + 1, 50010L, 50010L);
        partition.setNextVersion(Partition.PARTITION_INIT_VERSION + 2);
        table.addPartition(partition);
        table.setEnableUniqueKeyMergeOnWrite(true);
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        registerTestStreams(table);
        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
        Slot idKeySlot = scan.getOutput().get(0);
        Slot nonKeySlot = scan.getOutput().get(1);
        Assertions.assertFalse(idKeySlot.nullable());
        Assertions.assertFalse(nonKeySlot.nullable());

        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(idKeySlot),
                ImmutableList.of(
                        idKeySlot,
                        new Alias(new ArrayAgg(nonKeySlot), "arr_non_key"),
                        new Alias(new ArrayAgg(idKeySlot), "arr_key")),
                true, Optional.empty(), scan);

        AggRewriteResult result = rewriteAgg(agg);
        LogicalProject<?> deltaTop = getDeltaTopProject(result);

        List<ArrayFilter> filters = new ArrayList<>();
        for (NamedExpression proj : deltaTop.getProjects()) {
            proj.foreach(expr -> {
                if (expr instanceof ArrayFilter) {
                    filters.add((ArrayFilter) expr);
                }
            });
        }
        // Two targets (arr_non_key, arr_key) * two polarity sides (insert, delete) = 4 ArrayFilters.
        Assertions.assertEquals(4, filters.size());
        for (ArrayFilter filter : filters) {
            StructType pairStruct = (StructType) ((ArrayType) filter.getDataType()).getItemType();
            Assertions.assertFalse(pairStruct.getField("col1").isNullable());
            Assertions.assertTrue(pairStruct.getField("col2").isNullable(),
                    "packed element field must be nullable independent of the input nullability");
            // The filtered pairs argument and the return type must agree on the struct type.
            Assertions.assertEquals(filter.getDataType(), filter.child(0).getDataType());
        }
    }

    private void markMvKeyColumns(MTMV mtmv, String... keyColNames) {
        Set<String> keySet = new HashSet<>(Arrays.asList(keyColNames));
        for (Column col : mtmv.getBaseSchema(true)) {
            if (keySet.contains(col.getName())) {
                col.setIsKey(true);
            }
        }
    }

    private AggRewriteResult rewriteAggPlanWithMvKeys(Plan plan, List<Slot> identityKeys, String... mvKeyCols) {
        return rewriteAggPlanWithMvKeys(newConnectContext(), plan, identityKeys, mvKeyCols);
    }

    private AggRewriteResult rewriteAggPlanWithMvKeys(ConnectContext connectContext, Plan plan,
            List<Slot> identityKeys, String... mvKeyCols) {
        JobContext jobContext = newJobContextForRoot(plan, connectContext);
        Plan normalizedPlan = new IvmNormalizeUniqKeysMTMV().normalize(plan, jobContext);
        IvmRewriteResult rewriteResult = publishNormalizeResult(jobContext, normalizedPlan);
        PlanBundle bundle = new PlanBundle(connectContext, normalizedPlan, rewriteResult);
        if (identityKeys != null) {
            bundle.rewriteResult.setIdentityKeySlots(identityKeys);
        }
        MTMV mtmv = buildMtmvFromPlan(bundle.normalizedPlan.getOutput());
        markMvKeyColumns(mtmv, mvKeyCols);
        mtmv.getIvmInfo().advanceSequencePrefix();
        mtmv.getIvmInfo().advanceSequencePrefix();
        Plan rewritten = new IvmDeltaRewriter().generateIncrRefreshPlan(
                bundle.normalizedPlan, bundle.rewriteResult,
                IvmRewriteContext.incremental(mtmv), bundle.connectContext);
        Assertions.assertNotNull(rewritten);
        InsertIntoTableCommand command = new IvmIncrRefreshManager()
                .buildInsertCommand((LogicalPlan) rewritten, mtmv);
        UnboundTableSink<?> sink = getSink(command);
        return new AggRewriteResult(bundle, mtmv, sink, (LogicalProject<?>) sink.child());
    }

    @Test
    void testApplyJoinAddsVisibleMvKeyConjunctsWithoutFullKeys() {
        LogicalOlapScan scan = buildScan();
        LogicalAggregate<LogicalOlapScan> agg = buildGroupedAgg(scan);
        AggRewriteResult result = rewriteAggPlanWithMvKeys(agg, null, "id");
        LogicalJoin<?, ?> join = getJoin(result);

        Assertions.assertEquals(2, join.getHashJoinConjuncts().size(),
                "expected visible MV key conjunct plus row_id conjunct, got: " + join.getHashJoinConjuncts());
        Assertions.assertTrue(join.getHashJoinConjuncts().stream()
                .anyMatch(c -> c instanceof EqualTo
                        && c.toSql().contains("id")
                        && !c.toSql().contains(Column.IVM_ROW_ID_COL)),
                "non-nullable visible MV key should use EqualTo to allow runtime-filter pushdown: "
                        + join.getHashJoinConjuncts());
        Assertions.assertTrue(join.getHashJoinConjuncts().stream()
                .anyMatch(c -> c instanceof NullSafeEqual && c.toSql().contains(Column.IVM_ROW_ID_COL)));
    }

    @Test
    void testApplyJoinDeduplicatesVisibleMvKeyWithFullKeys() {
        LogicalOlapScan scan = buildScan();
        Slot idSlot = scan.getOutput().get(0);
        LogicalAggregate<LogicalOlapScan> agg = buildGroupedAgg(scan);
        AggRewriteResult result = rewriteAggPlanWithMvKeys(agg, ImmutableList.of(idSlot), "id");
        LogicalJoin<?, ?> join = getJoin(result);

        Assertions.assertEquals(2, join.getHashJoinConjuncts().size(),
                "visible MV key already covered by identityKeys must not duplicate conjuncts: "
                        + join.getHashJoinConjuncts());
    }

    @Test
    void testApplyJoinMapsAliasedSameNamedGroupKeysBySlotIdentity() {
        LogicalOlapScan leftScan = buildScanForTable(1L, "l");
        LogicalOlapScan rightScan = buildScanForTable(2L, "r");
        Slot leftId = leftScan.getOutput().get(0);
        Slot leftName = leftScan.getOutput().get(1);
        Slot rightId = rightScan.getOutput().get(0);
        Slot rightName = rightScan.getOutput().get(1);
        // Join on name rather than id so left_id and right_id can hold distinct values.
        LogicalJoin<LogicalOlapScan, LogicalOlapScan> joinInput = new LogicalJoin<>(
                JoinType.INNER_JOIN, ImmutableList.of(new EqualTo(leftName, rightName)),
                leftScan, rightScan, JoinReorderContext.EMPTY);
        Alias countAlias = new Alias(new Count(), "cnt");
        LogicalAggregate<LogicalJoin<LogicalOlapScan, LogicalOlapScan>> agg = new LogicalAggregate<>(
                ImmutableList.of(leftId, rightId),
                ImmutableList.of(leftId, rightId, countAlias),
                true, Optional.empty(), joinInput);
        LogicalProject<LogicalAggregate<LogicalJoin<LogicalOlapScan, LogicalOlapScan>>> topProject =
                new LogicalProject<>(ImmutableList.of(
                        new Alias(leftId, "left_id"),
                        new Alias(rightId, "right_id"),
                        countAlias.toSlot()), agg);

        AggRewriteResult result = rewriteAggPlanWithMvKeys(topProject, null, "left_id", "right_id");
        LogicalJoin<?, ?> join = getJoin(result);
        LogicalProject<?> deltaTop = getDeltaTopProject(result);
        Slot deltaLeftId = deltaTop.getOutput().get(1);
        Slot deltaRightId = deltaTop.getOutput().get(2);

        Map<String, ExprId> mvToDeltaKey = new HashMap<>();
        for (Expression conjunct : join.getHashJoinConjuncts()) {
            if (conjunct.toSql().contains(Column.IVM_ROW_ID_COL)) {
                continue;
            }
            Assertions.assertTrue(conjunct instanceof EqualTo || conjunct instanceof NullSafeEqual,
                    "unexpected apply join conjunct: " + conjunct);
            Slot leftSlot = (Slot) conjunct.child(0);
            Slot rightSlot = (Slot) conjunct.child(1);
            mvToDeltaKey.put(leftSlot.getName(), rightSlot.getExprId());
        }
        Assertions.assertEquals(2, mvToDeltaKey.size(),
                "expected aliased visible MV keys to produce distinct conjuncts: " + mvToDeltaKey);
        Assertions.assertEquals(deltaLeftId.getExprId(), mvToDeltaKey.get("left_id"));
        Assertions.assertEquals(deltaRightId.getExprId(), mvToDeltaKey.get("right_id"));
    }

    @Test
    void testApplyJoinSkipsTransformedGroupKeyExpression() {
        LogicalOlapScan scan = buildScan();
        Slot idSlot = scan.getOutput().get(0);
        Alias countAlias = new Alias(new Count(), "cnt");
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(idSlot),
                ImmutableList.of(idSlot, countAlias),
                true, Optional.empty(), scan);
        // Project transforms id -> id + 1 while keeping column name "id".
        LogicalProject<LogicalAggregate<LogicalOlapScan>> topProject = new LogicalProject<>(
                ImmutableList.of(
                        new Alias(new Add(idSlot, new IntegerLiteral(1)), "id"),
                        countAlias.toSlot()),
                agg);

        AggRewriteResult result = rewriteAggPlanWithMvKeys(topProject, null, "id");
        LogicalJoin<?, ?> join = getJoin(result);

        Assertions.assertEquals(1, join.getHashJoinConjuncts().size(),
                "transformed MV key must not be joined against raw delta group key: "
                        + join.getHashJoinConjuncts());
        Assertions.assertTrue(join.getHashJoinConjuncts().get(0).toSql().contains(Column.IVM_ROW_ID_COL));
    }

    @Test
    void testApplyJoinDoesNotConflateUnicodeCaseFoldedColumnNames() {
        LogicalOlapScan scan = buildScan();
        Slot idSlot = scan.getOutput().get(0);
        Alias countAlias = new Alias(new Count(), "cnt");
        LogicalAggregate<LogicalOlapScan> agg = new LogicalAggregate<>(
                ImmutableList.of(idSlot),
                ImmutableList.of(idSlot, countAlias),
                true, Optional.empty(), scan);
        // U+0069 U+0307 (2 chars) and U+0130 (1 char) both map to the same string under
        // toLowerCase(Locale.ROOT), but are distinct column names under equalsIgnoreCase().
        // The transformed key must not pick up the direct alias of the other Unicode name.
        String dottedLowerI = new String(new char[] {'i', 0x0307});
        String dottedUpperI = String.valueOf((char) 0x0130);
        LogicalProject<LogicalAggregate<LogicalOlapScan>> topProject = new LogicalProject<>(
                ImmutableList.of(
                        new Alias(new Add(idSlot, new IntegerLiteral(1)), dottedLowerI),
                        new Alias(idSlot, dottedUpperI),
                        countAlias.toSlot()),
                agg);

        AggRewriteResult result = rewriteAggPlanWithMvKeys(topProject, null, dottedLowerI);
        LogicalJoin<?, ?> join = getJoin(result);

        Assertions.assertEquals(1, join.getHashJoinConjuncts().size(),
                "transformed key must not match distinct Unicode column under toLowerCase: "
                        + join.getHashJoinConjuncts());
        Assertions.assertTrue(join.getHashJoinConjuncts().get(0).toSql().contains(Column.IVM_ROW_ID_COL));
    }

    @Test
    void testApplyJoinSkipsVarcharKeyWhenInsertStrictDisabled() {
        LogicalOlapScan scan = buildScan();
        Slot nameSlot = scan.getOutput().get(1);
        Alias vcAlias = new Alias(new Cast(nameSlot, VarcharType.createVarcharType(16)), "vc");
        LogicalProject<LogicalOlapScan> inputProject = new LogicalProject<>(ImmutableList.of(vcAlias), scan);
        Slot vcSlot = vcAlias.toSlot();
        Assertions.assertTrue(vcSlot.getDataType().isVarcharType());
        Alias countAlias = new Alias(new Count(), "cnt");
        LogicalAggregate<LogicalProject<LogicalOlapScan>> agg = new LogicalAggregate<>(
                ImmutableList.of(vcSlot),
                ImmutableList.of(vcSlot, countAlias),
                true, Optional.empty(), inputProject);

        ConnectContext strictCtx = newConnectContext();
        strictCtx.getSessionVariable().setEnableInsertStrict(true);
        LogicalJoin<?, ?> strictJoin = getJoin(rewriteAggPlanWithMvKeys(strictCtx, agg, null, "vc"));
        Assertions.assertEquals(2, strictJoin.getHashJoinConjuncts().size(),
                "strict mode should keep VARCHAR visible MV key conjunct: " + strictJoin.getHashJoinConjuncts());

        ConnectContext nonStrictCtx = newConnectContext();
        nonStrictCtx.getSessionVariable().setEnableInsertStrict(false);
        LogicalJoin<?, ?> nonStrictJoin = getJoin(rewriteAggPlanWithMvKeys(nonStrictCtx, agg, null, "vc"));
        Assertions.assertEquals(1, nonStrictJoin.getHashJoinConjuncts().size(),
                "non-strict mode must skip VARCHAR visible MV key conjunct: " + nonStrictJoin.getHashJoinConjuncts());
        Assertions.assertTrue(nonStrictJoin.getHashJoinConjuncts().get(0).toSql().contains(Column.IVM_ROW_ID_COL));
    }

    private static final class AggRewriteResult {
        private final PlanBundle bundle;
        private final MTMV mtmv;
        private final UnboundTableSink<?> sink;
        private final LogicalProject<?> finalProject;

        private AggRewriteResult(PlanBundle bundle, MTMV mtmv,
                UnboundTableSink<?> sink, LogicalProject<?> finalProject) {
            this.bundle = bundle;
            this.mtmv = mtmv;
            this.sink = sink;
            this.finalProject = finalProject;
        }
    }
}
