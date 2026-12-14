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

package org.apache.doris.nereids.postprocess;

import org.apache.doris.common.Pair;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.datasets.ssb.SSBTestBase;
import org.apache.doris.nereids.datasets.ssb.SSBUtils;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.processor.post.PlanPostProcessors;
import org.apache.doris.nereids.processor.post.RuntimeFilterContext;
import org.apache.doris.nereids.processor.post.RuntimeFilterGenerator;
import org.apache.doris.nereids.processor.post.RuntimeFilterPushDownVisitor.PushDownContext;
import org.apache.doris.nereids.processor.post.runtimefilterv2.RuntimeFilterV2;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.physical.AbstractPhysicalJoin;
import org.apache.doris.nereids.trees.plans.physical.AbstractPhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEProducer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRepeat;
import org.apache.doris.nereids.trees.plans.physical.RuntimeFilter;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.RuntimeFilterId;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.thrift.TMinMaxRuntimeFilterType;
import org.apache.doris.thrift.TRuntimeFilterType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

public class RuntimeFilterTest extends SSBTestBase {

    @Override
    public void runBeforeAll() throws Exception {
        super.runBeforeAll();
        connectContext.getSessionVariable().setRuntimeFilterMode("Global");
        connectContext.getSessionVariable().setRuntimeFilterType(8);
        connectContext.getSessionVariable().setEnableRuntimeFilterPrune(false);
        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = false;
        connectContext.getSessionVariable().setDisableJoinReorder(true);
        createTable("CREATE TABLE variant_rf_a (k INT, v VARIANT) DUPLICATE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        createTable("CREATE TABLE variant_rf_b (k INT, v VARIANT) DUPLICATE KEY(k) "
                + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
    }

    @Test
    public void testGenerateRuntimeFilter() {
        String sql = "SELECT * FROM lineorder JOIN customer on c_custkey = lo_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(1, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("c_custkey", "lo_custkey")));
    }

    @Test
    public void testGenerateRuntimeFilterByIllegalSrcExpr() {
        String sql = "SELECT * FROM lineorder JOIN customer on c_custkey = c_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(0, filters.size());
    }

    @Test
    public void testComplexExpressionToRuntimeFilter() {
        String sql
                = "SELECT * FROM supplier JOIN customer on c_name = s_name and s_city = c_city and s_nation = c_nation";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(3, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("c_name", "s_name"),
                Pair.of("c_city", "s_city"),
                Pair.of("c_nation", "s_nation")));
    }

    @Test
    public void testNestedJoinGenerateRuntimeFilter() {
        String sql = SSBUtils.Q4_4;
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(4, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("p_partkey", "lo_partkey"), Pair.of("s_suppkey", "lo_suppkey"),
                Pair.of("c_custkey", "lo_custkey"), Pair.of("d_datekey", "lo_orderdate")));
    }

    @Test
    public void testSubTreeInUnsupportedJoinType() {
        String sql = "select c_custkey"
                + " from (select lo_custkey from lineorder inner join dates on lo_orderdate = d_datekey) a"
                + " left outer join (select c_custkey from customer inner join supplier on c_custkey = s_suppkey) b"
                + " on b.c_custkey = a.lo_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(2, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("d_datekey", "lo_orderdate"), Pair.of("s_suppkey", "c_custkey")));
    }

    @Test
    public void testPushDownEncounterUnsupportedJoinType() {
        String sql = "select c_custkey"
                + " from (select lo_custkey from lineorder left outer join dates on lo_orderdate = d_datekey) a"
                + " inner join (select c_custkey from customer inner join supplier on c_custkey = s_suppkey) b"
                + " on b.c_custkey = a.lo_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(2, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("s_suppkey", "c_custkey"), Pair.of("c_custkey", "lo_custkey")));
    }

    @Test
    public void testDoNotPushDownNonNullPropagatingRuntimeFilterThroughOuterJoin() {
        String sql = "select * from lineorder left outer join customer on lo_custkey = c_custkey"
                + " inner join supplier on coalesce(c_custkey, 0) = s_suppkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(0, filters.size());
    }

    @Test
    public void testPushDownNullPropagatingRuntimeFilterThroughOuterJoin() {
        String sql = "select * from lineorder left outer join customer on lo_custkey = c_custkey"
                + " inner join supplier on c_custkey = s_suppkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(2, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("c_custkey", "lo_custkey"),
                Pair.of("s_suppkey", "c_custkey")));
    }

    @Test
    public void testPushDownThroughAggNode() {
        String sql = "select profit"
                + " from (select lo_custkey, sum(lo_revenue - lo_supplycost) as profit from lineorder inner join dates"
                + " on lo_orderdate = d_datekey group by lo_custkey) a"
                + " inner join (select c_custkey from customer inner join supplier on c_custkey = s_suppkey) b"
                + " on b.c_custkey = a.lo_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(3, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("c_custkey", "lo_custkey"), Pair.of("d_datekey", "lo_orderdate"),
                Pair.of("s_suppkey", "c_custkey")));
    }

    @Test
    public void testDoNotPushDownThroughAggFunction() {
        String sql = "select profit"
                + " from (select sum(c_custkey) c_custkey from customer inner join supplier"
                + " on c_custkey = s_suppkey group by s_suppkey) a"
                + " inner join (select lo_custkey, sum(lo_revenue - lo_supplycost) as profit from lineorder"
                + " inner join dates on lo_orderdate = d_datekey group by lo_custkey) b"
                + " on a.c_custkey = b.lo_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(2, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("d_datekey", "lo_orderdate"), Pair.of("s_suppkey", "c_custkey")));
    }

    @Test
    public void testCrossJoin() {
        String sql = "select c_custkey, lo_custkey from lineorder, customer where lo_custkey = c_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(1, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("c_custkey", "lo_custkey")));
    }

    @Test
    public void testSubQueryAlias() {
        String sql = "select c_custkey, lo_custkey from lineorder l, customer c where c.c_custkey = l.lo_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(1, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("c_custkey", "lo_custkey")));
    }

    @Test
    public void testView() throws Exception {
        createView("create view if not exists v1 as \n"
                + "        select * \n"
                + "        from customer");
        createView("create view if not exists v2 as\n"
                + "        select *\n"
                + "        from lineorder");
        createView("create view if not exists v3 as \n"
                + "        select *\n"
                + "        from v1 join (\n"
                + "            select *\n"
                + "            from v2\n"
                + "            ) t \n"
                + "        on v1.c_custkey = t.lo_custkey");
        String sql = "select * from (\n"
                + "            select * \n"
                + "            from part p \n"
                + "            join v2 on p.p_partkey = v2.lo_partkey) t1 \n"
                + "        join (\n"
                + "            select * \n"
                + "            from supplier s \n"
                + "            join v3 on s.s_region = v3.c_region) t2 \n"
                + "        on t1.p_partkey = t2.lo_partkey\n"
                + "        order by t1.lo_custkey, t1.p_partkey, t2.s_suppkey, t2.c_custkey, t2.lo_orderkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(4, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("lo_partkey", "p_partkey"), Pair.of("lo_partkey", "p_partkey"),
                Pair.of("c_region", "s_region"), Pair.of("lo_custkey", "c_custkey")));
    }

    @Test
    public void testPushDownThroughJoin() {
        String sql = "select c_custkey from (select c_custkey from (select lo_custkey from lineorder inner join dates"
                + " on lo_orderdate = d_datekey) a"
                + " inner join (select c_custkey from customer inner join supplier on c_custkey = s_suppkey) b"
                + " on b.c_custkey = a.lo_custkey) c inner join (select lo_custkey from customer inner join lineorder"
                + " on c_custkey = lo_custkey) d on c.c_custkey = d.lo_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(5, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("lo_custkey", "c_custkey"), Pair.of("c_custkey", "lo_custkey"),
                Pair.of("d_datekey", "lo_orderdate"), Pair.of("s_suppkey", "c_custkey"),
                Pair.of("lo_custkey", "c_custkey")));

        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = true;
        filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(5, filters.size());
        Set<Pair<String, Set<String>>> srcTargets = Sets.newHashSet();
        srcTargets.add(Pair.of("lo_custkey", Sets.newHashSet("c_custkey")));
        srcTargets.add(Pair.of("lo_custkey", Sets.newHashSet("c_custkey", "s_suppkey", "lo_custkey")));
        srcTargets.add(Pair.of("s_suppkey", Sets.newHashSet("c_custkey")));
        srcTargets.add(Pair.of("d_datekey", Sets.newHashSet("lo_orderdate")));
        srcTargets.add(Pair.of("c_custkey", Sets.newHashSet("lo_custkey")));
        checkRuntimeFilterExprs(filters, srcTargets);
        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = false;

    }

    @Test
    public void testPushDownThroughUnsupportedJoinType() {
        String sql = "select c_custkey from (select c_custkey from (select lo_custkey from lineorder inner join dates"
                + " on lo_orderdate = d_datekey) a"
                + " inner join (select c_custkey from customer left outer join supplier on c_custkey = s_suppkey) b"
                + " on b.c_custkey = a.lo_custkey) c inner join (select lo_custkey from customer inner join lineorder"
                + " on c_custkey = lo_custkey) d on c.c_custkey = d.lo_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(4, filters.size());
        Set<Pair<String, Set<String>>> srcTargets = Sets.newHashSet();
        srcTargets.add(Pair.of("lo_custkey", Sets.newHashSet("c_custkey")));
        srcTargets.add(Pair.of("lo_custkey", Sets.newHashSet("c_custkey", "lo_custkey")));
        srcTargets.add(Pair.of("d_datekey", Sets.newHashSet("lo_orderdate")));
        srcTargets.add(Pair.of("c_custkey", Sets.newHashSet("lo_custkey")));
        checkRuntimeFilterExprs(filters, srcTargets);

        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = true;
        filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(4, filters.size());
        srcTargets = Sets.newHashSet();
        srcTargets.add(Pair.of("lo_custkey", Sets.newHashSet("c_custkey")));
        srcTargets.add(Pair.of("lo_custkey", Sets.newHashSet("c_custkey", "lo_custkey")));
        srcTargets.add(Pair.of("d_datekey", Sets.newHashSet("lo_orderdate")));
        srcTargets.add(Pair.of("c_custkey", Sets.newHashSet("lo_custkey")));
        checkRuntimeFilterExprs(filters, srcTargets);
        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = false;

    }

    @Test
    public void testAliasCastAtLeftAndExpressionAtRight() {
        String sql = "select c_custkey from (select cast(lo_custkey as bigint) c from lineorder) a"
                + " inner join customer b on a.c = b.c_custkey + 5";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(1, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("expr_(cast(c_custkey as BIGINT) + 5)", "lo_custkey")));
    }

    @Test
    public void testCastAtOnExpression() {
        String sql = "select * from part p, supplier s where p.p_name = s.s_name";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(1, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("s_name", "p_name")));
    }

    @Test
    public void testExpandRfByInnerJoin() {
        String sql = "select * "
                + "from lineorder join part on lo_partkey=p_partkey "
                + "join supplier on s_suppkey=lo_partkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(2, filters.size());
        checkRuntimeFilterExprs(filters, ImmutableList.of(
                Pair.of("s_suppkey", "lo_partkey"),
                Pair.of("p_partkey", "lo_partkey")));
        connectContext.getSessionVariable().enableRuntimeFilterPrune = false;
        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = true;
        filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(2, filters.size());
        Set<Pair<String, Set<String>>> srcTargets = Sets.newHashSet();
        Set<String> target1 = Sets.newHashSet("lo_partkey");
        srcTargets.add(Pair.of("p_partkey", target1));
        Set<String> target2 = Sets.newHashSet("p_partkey", "lo_partkey");
        srcTargets.add(Pair.of("s_suppkey", target2));
        checkRuntimeFilterExprs(filters, srcTargets);
        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = false;

    }

    private Optional<List<RuntimeFilter>> getRuntimeFilters(String sql) {
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .optimize();
        PhysicalPlan plan = checker.getBestPlanTree();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
        System.out.println(plan.treeString());
        new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
        RuntimeFilterContext context = checker.getCascadesContext().getRuntimeFilterContext();
        List<RuntimeFilter> filters = context.getNereidsRuntimeFilter();
        Assertions.assertEquals(filters.size(), context.getLegacyFilters().size() + context.getTargetNullCount());
        return Optional.of(filters);
    }

    /**
     * Collect the runtime filters generated by the set operation push down process (runtime filter v2).
     */
    private List<RuntimeFilterV2> getSetOperationRuntimeFilters(String sql) {
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .optimize();
        PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext()).process(checker.getBestPlanTree());
        Map<RuntimeFilterId, RuntimeFilterV2> filters = new LinkedHashMap<>();
        for (AbstractPhysicalPlan node : plan.<AbstractPhysicalPlan>collectToList(
                p -> p instanceof AbstractPhysicalPlan)) {
            for (RuntimeFilterV2 filter : node.getRuntimeFiltersV2()) {
                filters.put(filter.getId(), filter);
            }
        }
        return ImmutableList.copyOf(filters.values());
    }

    private void checkRuntimeFilterExprs(List<RuntimeFilter> filters, List<Pair<String, String>> colNames) {
        Assertions.assertEquals(filters.size(), colNames.size());
        for (RuntimeFilter filter : filters) {
            Assertions.assertTrue(colNames.contains(Pair.of(
                    filter.getSrcExpr().toSql(),
                    filter.getTargetSlots().get(0).getName())));
        }
    }

    private void checkRuntimeFilterExprs(List<RuntimeFilter> filters, Set<Pair<String, Set<String>>> srcTargets) {
        Assertions.assertEquals(filters.size(), srcTargets.size());
        for (RuntimeFilter filter : filters) {
            srcTargets.contains(Pair.of(
                    filter.getSrcExpr().toSql(),
                    filter.getTargetSlots().stream().collect(Collectors.toSet())
            ));
        }
    }

    @Test
    public void testRuntimeFilterBlockByWindow() {
        String sql = "SELECT * FROM (select rank() over(partition by lo_partkey), lo_custkey from lineorder) t JOIN customer on lo_custkey = c_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(0, filters.size());
    }

    @Test
    public void testRuntimeFilterNotBlockByWindow() {
        String sql = "SELECT * FROM (select rank() over(partition by lo_custkey), lo_custkey from lineorder) t JOIN customer on lo_custkey = c_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(1, filters.size());
    }

    @Test
    public void testRuntimeFilterBlockByTopN() {
        String sql = "SELECT * FROM (select lo_custkey from lineorder order by lo_custkey limit 10) t JOIN customer on lo_custkey = c_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(0, filters.size());
    }

    @Test
    public void testRuntimeFilterBlockByGroupingSetsPartialColumn() {
        // RF on lo_custkey should be blocked because lo_custkey is NOT in all grouping sets.
        // grouping sets ((lo_partkey), (lo_custkey, lo_partkey)) — the first set lacks lo_custkey,
        // so lo_custkey is erased to NULL for the rows of that group.
        // The subquery must be on the LEFT (probe) side so that the RF is pushed through the Repeat.
        String sql = "SELECT lo_custkey FROM ("
                + "  SELECT lo_custkey, lo_partkey FROM lineorder"
                + "  GROUP BY GROUPING SETS ((lo_partkey), (lo_custkey, lo_partkey))"
                + ") t INNER JOIN customer ON t.lo_custkey = c_custkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(0, filters.size(),
                "RF should be blocked when probe slot is not in all grouping sets");
    }

    @Test
    public void testRuntimeFilterPushThroughGroupingSetsCommonColumn() {
        // RF on lo_partkey should push through because lo_partkey IS in all grouping sets.
        String sql = "SELECT lo_partkey FROM ("
                + "  SELECT lo_custkey, lo_partkey FROM lineorder"
                + "  GROUP BY GROUPING SETS ((lo_partkey), (lo_custkey, lo_partkey))"
                + ") t INNER JOIN part ON t.lo_partkey = p_partkey";
        List<RuntimeFilter> filters = getRuntimeFilters(sql).get();
        Assertions.assertEquals(1, filters.size(),
                "RF should push through when probe slot is in all grouping sets");
        checkRuntimeFilterExprs(filters, ImmutableList.of(Pair.of("p_partkey", "lo_partkey")));
    }

    @Test
    public void testSetOperationRuntimeFilterBlockByGroupingSetsPartialColumn() {
        // SetOp RF should also be blocked when the target slot is not in all grouping sets.
        String sql = "SELECT c_custkey FROM customer INTERSECT SELECT lo_custkey FROM ("
                + "  SELECT lo_custkey, lo_partkey FROM lineorder"
                + "  GROUP BY GROUPING SETS ((lo_partkey), (lo_custkey, lo_partkey))"
                + ") t";
        List<RuntimeFilterV2> filters = getSetOperationRuntimeFilters(sql);
        Assertions.assertEquals(0, filters.size(),
                "SetOp RF should be blocked when the target slot is not in all grouping sets");
    }

    @Test
    public void testSetOperationRuntimeFilterPushThroughGroupingSetsCommonColumn() {
        // SetOp RF should still push through the Repeat for a slot that is common to all grouping sets.
        String sql = "SELECT p_partkey FROM part INTERSECT SELECT lo_partkey FROM ("
                + "  SELECT lo_custkey, lo_partkey FROM lineorder"
                + "  GROUP BY GROUPING SETS ((lo_partkey), (lo_custkey, lo_partkey))"
                + ") t";
        List<RuntimeFilterV2> filters = getSetOperationRuntimeFilters(sql);
        Assertions.assertEquals(1, filters.size(),
                "SetOp RF should push through when the target slot is in all grouping sets");
    }

    @Test
    public void testNotGenerateRfOnDanglingSlot() {
        String sql = "select lo_custkey from lineorder union all select c_custkey from customer union all select p_partkey from part;";
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();

        /* construct plan for
         join (#18=p_partkey)
            -->join()
               -->project(null as #18, ...)
                  -->lineorder
               -->project(c_custkey#17)
                  -->customer(output: c_custkey#17, c_name#18, ...)
            -->project(p_partkey#25)
               -->part

         test purpose:
         do not generate RF by "#18=p_partkey" and apply this rf on customer
         */
        PhysicalProject<Plan> projectCustomer = (PhysicalProject<Plan>) plan.child(0).child(1);
        SlotReference cCustkey = (SlotReference) projectCustomer.getProjects().get(0);
        PhysicalProject<Plan> projectPart = (PhysicalProject<Plan>) plan.child(0).child(2);
        SlotReference pPartkey = (SlotReference) projectPart.getProjects().get(0);

        PhysicalOlapScan lo = (PhysicalOlapScan) plan.child(0).child(0).child(0);
        SlotReference loCustkey = (SlotReference) lo.getBaseOutputs().get(2);
        SlotReference loPartkey = (SlotReference) lo.getBaseOutputs().get(3);
        Alias nullAlias = new Alias(new ExprId(18), new NullLiteral(), ""); // expr#18 is used by c_name
        List<NamedExpression> projList = new ArrayList<>();
        projList.add(loCustkey);
        projList.add(loPartkey);
        projList.add(nullAlias);
        PhysicalProject projLo = new PhysicalProject(projList, null, lo);

        PhysicalHashJoin joinLoC = new PhysicalHashJoin(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(loCustkey, cCustkey)),
                ImmutableList.of(),
                new DistributeHint(DistributeType.NONE),
                Optional.empty(),
                null,
                projLo,
                projectCustomer
                );
        PhysicalHashJoin joinLoCP = new PhysicalHashJoin(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(nullAlias.toSlot(), pPartkey)),
                ImmutableList.of(),
                new DistributeHint(DistributeType.NONE),
                Optional.empty(),
                null,
                joinLoC,
                projectPart
                );
        checker.getCascadesContext().getConnectContext().getSessionVariable().enableRuntimeFilterPrune = false;
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(joinLoCP);
        System.out.println(plan.treeString());
        Assertions.assertEquals(0, ((AbstractPhysicalPlan) plan.child(0).child(1).child(0))
                .getAppliedRuntimeFilters().size());
    }

    @Test
    public void testPushSharedCteRuntimeFilterOnlyForSameProducerTargetExpression() {
        CTEId cteId = new CTEId(1);
        SlotReference src = new SlotReference("src", IntegerType.INSTANCE);
        SlotReference producerPk = new SlotReference("pk", IntegerType.INSTANCE);
        SlotReference consumerPk1 = new SlotReference("pk", IntegerType.INSTANCE);
        SlotReference consumerPk2 = new SlotReference("pk", IntegerType.INSTANCE);

        List<RuntimeFilter> sameTargetFilters = ImmutableList.of(
                newCteConsumerRuntimeFilter(src, consumerPk1, consumerPk1, producerPk, cteId),
                newCteConsumerRuntimeFilter(src, consumerPk2, consumerPk2, producerPk, cteId));
        Assertions.assertTrue(RuntimeFilterGenerator.canPushDownRuntimeFiltersIntoCTEProducer(
                sameTargetFilters, cteId));

        List<RuntimeFilter> differentTargetFilters = ImmutableList.of(
                newCteConsumerRuntimeFilter(src, consumerPk1,
                        new Add(consumerPk1, new IntegerLiteral(6)), producerPk, cteId),
                newCteConsumerRuntimeFilter(src, consumerPk2,
                        new Subtract(consumerPk2, new IntegerLiteral(1)), producerPk, cteId));
        Assertions.assertFalse(RuntimeFilterGenerator.canPushDownRuntimeFiltersIntoCTEProducer(
                differentTargetFilters, cteId));
    }

    private RuntimeFilter newCteConsumerRuntimeFilter(Expression src, Slot targetSlot,
            Expression targetExpression, Slot producerSlot, CTEId cteId) {
        PhysicalCTEConsumer consumer = Mockito.mock(PhysicalCTEConsumer.class);
        Mockito.when(consumer.getCteId()).thenReturn(cteId);
        Mockito.when(consumer.getProducerSlot(targetSlot)).thenReturn(producerSlot);
        AbstractPhysicalJoin builder = Mockito.mock(AbstractPhysicalJoin.class);
        return new RuntimeFilter(RuntimeFilterId.createGenerator().getNextId(), src,
                ImmutableList.of(targetSlot), ImmutableList.of(targetExpression),
                TRuntimeFilterType.IN_OR_BLOOM, 0, builder, -1L, true,
                TMinMaxRuntimeFilterType.MIN_MAX, consumer);
    }

    @Test
    public void testRuntimeFilterBlockByRecCte() {
        String sql = new StringBuilder().append("with recursive xx as (\n").append("  select\n")
                .append("    c_custkey as c1\n").append("  from\n").append("    customer\n").append("  union\n")
                .append("  select\n").append("    xx.c1 as c1\n").append("  from\n").append("    xx\n").append(")\n")
                .append("select\n").append("    xx.c1\n").append("  from\n").append("    xx\n")
                .append("    join lineorder on lineorder.lo_custkey = xx.c1").toString();
        LogicalPlan unboundPlan = new NereidsParser().parseSingle(sql);
        StatementContext statementContext = new StatementContext(connectContext,
                new OriginStatement(sql, 0));
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        planner.planWithLock(unboundPlan, PhysicalProperties.ANY,
                ExplainCommand.ExplainLevel.OPTIMIZED_PLAN);
        MemoTestUtils.initMemoAndValidState(planner.getCascadesContext());
        new PhysicalPlanTranslator(new PlanTranslatorContext(planner.getCascadesContext()))
                .translatePlan((PhysicalPlan) planner.getOptimizedPlan());
        RuntimeFilterContext context = planner.getCascadesContext().getRuntimeFilterContext();
        List<RuntimeFilter> filters = context.getNereidsRuntimeFilter();
        Assertions.assertEquals(0, filters.size());
    }

    @Test
    public void testVariantJoinKeyDoesNotGenerateRuntimeFilter() {
        boolean originalEnableVariantV2 = org.apache.doris.common.Config.enable_variant_v2;
        org.apache.doris.common.Config.enable_variant_v2 = true;
        try {
            // Control: the INT key of the same tables produces a runtime filter in this setup.
            Assertions.assertFalse(getRuntimeFilters(
                    "SELECT * FROM variant_rf_a a JOIN variant_rf_b b ON a.k = b.k").get().isEmpty());
            // Scalar runtime filters cannot express Variant canonical equality.
            for (String sql : ImmutableList.of(
                    "SELECT * FROM variant_rf_a a JOIN variant_rf_b b ON a.v = b.v",
                    "SELECT * FROM variant_rf_a a JOIN variant_rf_b b ON a.v <=> b.v",
                    "SELECT * FROM variant_rf_a a JOIN variant_rf_b b ON a.v['id'] = b.v['id']",
                    "SELECT * FROM (SELECT CAST(k AS VARIANT) vv FROM variant_rf_a) x "
                            + "JOIN variant_rf_b b ON x.vv = b.v")) {
                Assertions.assertTrue(getRuntimeFilters(sql).get().isEmpty(), sql);
            }
        } finally {
            org.apache.doris.common.Config.enable_variant_v2 = originalEnableVariantV2;
        }
    }

    @Test
    public void testVariantPushDownContextIsInvalidBeforeTraversal() {
        boolean originalEnableVariantV2 = org.apache.doris.common.Config.enable_variant_v2;
        org.apache.doris.common.Config.enable_variant_v2 = true;
        try {
            RuntimeFilterContext context = new RuntimeFilterContext(
                    connectContext.getSessionVariable(), RuntimeFilterId.createGenerator());
            AbstractPhysicalJoin builder = Mockito.mock(AbstractPhysicalJoin.class);
            SlotReference scalar = new SlotReference("scalar", IntegerType.INSTANCE);
            SlotReference variant = new SlotReference("variant", VariantType.INSTANCE);
            Expression cast = new Cast(variant, IntegerType.INSTANCE);
            PhysicalOlapScan scan = Mockito.mock(PhysicalOlapScan.class);
            context.aliasTransferMapPut(scalar, Pair.of(scan, scalar));
            context.aliasTransferMapPut(variant, Pair.of(scan, variant));
            for (TRuntimeFilterType type : ImmutableList.of(
                    TRuntimeFilterType.IN, TRuntimeFilterType.BLOOM,
                    TRuntimeFilterType.MIN_MAX, TRuntimeFilterType.IN_OR_BLOOM)) {
                Assertions.assertFalse(PushDownContext.createPushDownContextForHashJoin(
                        variant, scalar, context, RuntimeFilterId.createGenerator(), type, builder, false, -1, 0).isValid());
                Assertions.assertFalse(PushDownContext.createPushDownContextForHashJoin(
                        scalar, variant, context, RuntimeFilterId.createGenerator(), type, builder, false, -1, 0).isValid());
                Assertions.assertTrue(PushDownContext.createPushDownContextForHashJoin(
                        scalar, cast, context, RuntimeFilterId.createGenerator(), type, builder, false, -1, 0).isValid());
                Assertions.assertTrue(PushDownContext.createPushDownContextForHashJoin(
                        cast, scalar, context, RuntimeFilterId.createGenerator(), type, builder, false, -1, 0).isValid());
            }
        } finally {
            org.apache.doris.common.Config.enable_variant_v2 = originalEnableVariantV2;
        }
    }

    @Test
    public void testScalarCastOfVariantGeneratesRuntimeFilter() {
        boolean originalEnableVariantV2 = org.apache.doris.common.Config.enable_variant_v2;
        org.apache.doris.common.Config.enable_variant_v2 = true;
        try {
            for (String sql : ImmutableList.of(
                    "SELECT * FROM variant_rf_a a JOIN variant_rf_b b "
                            + "ON CAST(a.v AS INT) = CAST(b.v AS INT)",
                    "SELECT * FROM (SELECT CAST(v AS INT) vv FROM variant_rf_a) a "
                            + "JOIN variant_rf_b b ON a.vv = b.k")) {
                Assertions.assertFalse(getRuntimeFilters(sql).get().isEmpty(), sql);
            }
        } finally {
            org.apache.doris.common.Config.enable_variant_v2 = originalEnableVariantV2;
        }
    }

    @Test
    public void testVariantSetOperationDoesNotGenerateRuntimeFilter() {
        boolean originalEnableVariantV2 = org.apache.doris.common.Config.enable_variant_v2;
        org.apache.doris.common.Config.enable_variant_v2 = true;
        try {
            for (String sql : ImmutableList.of(
                    "SELECT v FROM variant_rf_a INTERSECT SELECT v FROM variant_rf_b",
                    "SELECT v FROM variant_rf_a EXCEPT SELECT v FROM variant_rf_b")) {
                Assertions.assertTrue(getRuntimeFilters(sql).get().isEmpty(), sql);
                Assertions.assertTrue(getSetOperationRuntimeFilters(sql).isEmpty(), sql);
            }
        } finally {
            org.apache.doris.common.Config.enable_variant_v2 = originalEnableVariantV2;
        }
    }

    private List<RuntimeFilter> processSqlAndGetRuntimeFilters(String sql) {
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
        new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
        return checker.getCascadesContext().getRuntimeFilterContext().getNereidsRuntimeFilter();
    }

    private static RuntimeFilter findRuntimeFilterBySrcColumn(List<RuntimeFilter> filters, String columnName) {
        return filters.stream()
                .filter(f -> f.getSrcExpr().getInputSlots().stream()
                        .anyMatch(s -> s.getName().equals(columnName)))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "no runtime filter whose source expression contains " + columnName));
    }

    private static boolean hasTargetColumn(RuntimeFilter filter, String columnName) {
        return filter.getTargetSlots().stream().anyMatch(s -> s.getName().equals(columnName));
    }

    @Test
    public void testDecoupledRuntimeFilter() {
        // join1(c_custkey=s_suppkey) probe=join2(lo_custkey=c_custkey)
        // Standard RFs: c_custkey->lo_custkey (join2), s_suppkey->c_custkey (join1)
        // Decoupled RF: c_custkey->s_suppkey (builder=join2, pushed to supplier scan).
        // Add a visible filter on customer so the decoupled RF is not pruned by the
        // "unknown stats + no filter on builder right side" heuristic.
        String sql = "select * "
                + "from lineorder join customer on lo_custkey = c_custkey "
                + "join supplier on c_custkey = s_suppkey "
                + "where customer.c_region = 'ASIA'";

        // Branch-4.2 keeps the decoupled RF inside the standard RF of the builder join instead of
        // creating a separate `exprOrder == -1` filter: RuntimeFilterContext#getRuntimeFilterBySrcAndType
        // identifies a filter by (srcExpr, type, builderNode) only, so a decoupled RF whose source
        // expression is the standard RF source of the same builder join (the usual case: the source
        // is the build-side slot of that join) is merged into that filter. Upstream master dedups
        // per target scan including exprOrder and therefore keeps the two filters apart.
        // The observable branch-4.2 behaviour pinned down here is:
        //   1. the RF built by join2 additionally targets supplier.s_suppkey, i.e. the decoupled RF
        //      does reach the build-side scan of join1, and
        //   2. the RF built by join1 is marked non-blocking, because the decoupled RF is preferred
        //      (unknown stats: filter on the decoupled source side, none on the standard one).
        // With the feature disabled neither of the two happens.
        connectContext.getSessionVariable().enableDecoupledRuntimeFilter = false;
        List<RuntimeFilter> baselineFilters = processSqlAndGetRuntimeFilters(sql);
        RuntimeFilter baselineRfBuiltByJoin2 = findRuntimeFilterBySrcColumn(baselineFilters, "c_custkey");
        Assertions.assertFalse(hasTargetColumn(baselineRfBuiltByJoin2, "s_suppkey"),
                "Without the decoupled RF the join2 RF must not reach the supplier scan");
        Assertions.assertFalse(findRuntimeFilterBySrcColumn(baselineFilters, "s_suppkey").isNonBlocking(),
                "Without the decoupled RF the join1 RF stays blocking");

        connectContext.getSessionVariable().enableDecoupledRuntimeFilter = true;
        List<RuntimeFilter> filters = processSqlAndGetRuntimeFilters(sql);

        // The decoupled RF is pushed into the build side of the condition join (supplier.s_suppkey).
        RuntimeFilter rfBuiltByJoin2 = findRuntimeFilterBySrcColumn(filters, "c_custkey");
        Assertions.assertTrue(hasTargetColumn(rfBuiltByJoin2, "s_suppkey"),
                "Decoupled RF should be applied on the supplier scan (target s_suppkey)");

        // The standard RF of the condition join (s_suppkey->c_custkey) is kept, and it becomes
        // non-blocking so that the decoupled RF is the blocking one.
        RuntimeFilter rfBuiltByJoin1 = findRuntimeFilterBySrcColumn(filters, "s_suppkey");
        Assertions.assertTrue(rfBuiltByJoin1.isNonBlocking(),
                "Standard RF s_suppkey->c_custkey should become non-blocking when the decoupled RF "
                        + "is preferred");
        Assertions.assertTrue(hasTargetColumn(rfBuiltByJoin1, "c_custkey"),
                "Standard RF s_suppkey->c_custkey should still target c_custkey");

        connectContext.getSessionVariable().enableDecoupledRuntimeFilter = false;
    }

    /**
     * The runtime filters which every consumer of a CTE applies are pushed into the producer, where one of
     * them filters the rows of all the consumers; the filters of a single consumer must stay where they are,
     * otherwise they prune the rows the other consumers still need.
     */
    @Test
    public void testPushSharedCteRuntimeFilterIntoTheProducer() {
        int oldType = connectContext.getSessionVariable().getRuntimeFilterType();
        boolean oldMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        connectContext.getSessionVariable().setRuntimeFilterType(TRuntimeFilterType.MIN_MAX.getValue());
        connectContext.getSessionVariable().enableCTEMaterialize = true;
        try {
            // Keep a direct-slot project: 4.2 only pushes CTE filters through direct project items.
            // Both consumers apply the same MIN filter built from `p_partkey`, so it reaches the producer.
            PhysicalPlan plan = planAfterPostProcess(
                    "with t as (select lo_partkey, abs(lo_partkey) as v from lineorder)"
                            + " select c2.lo_partkey, c1.v, c2.v from t c2 cross join t c1 cross join part"
                            + " where c1.lo_partkey > p_partkey and c2.lo_partkey > p_partkey");
            List<RuntimeFilter> pushedIntoProducer = runtimeFiltersInsideCteProducers(plan);
            Assertions.assertFalse(pushedIntoProducer.isEmpty(),
                    () -> "the filter which every consumer applies must be pushed into the producer: "
                            + plan.treeString() + " consumers: " + runtimeFiltersOnCteConsumers(plan));
            // the filter which was moved into the producer is no longer applied by the consumer it was built
            // for, otherwise the rows it filters would be filtered twice
            List<RuntimeFilter> onConsumers = runtimeFiltersOnCteConsumers(plan);
            Assertions.assertTrue(pushedIntoProducer.stream().noneMatch(onConsumers::contains),
                    () -> "a filter pushed into the producer must not stay on its consumer: " + onConsumers);
        } finally {
            connectContext.getSessionVariable().setRuntimeFilterType(oldType);
            connectContext.getSessionVariable().enableCTEMaterialize = oldMaterialize;
        }
    }

    @Test
    public void testDoNotPushSingleConsumerCteRuntimeFilterIntoTheProducer() {
        int oldType = connectContext.getSessionVariable().getRuntimeFilterType();
        boolean oldMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        connectContext.getSessionVariable().setRuntimeFilterType(TRuntimeFilterType.MIN_MAX.getValue());
        connectContext.getSessionVariable().enableCTEMaterialize = true;
        try {
            // `c1.k > p_partkey` builds a MIN filter and `c2.k < p_partkey` a MAX one: each of them is
            // applied by one consumer only, so neither may be applied on the shared producer.
            List<RuntimeFilter> pushedIntoProducer = runtimeFiltersInsideCteProducers(planAfterPostProcess(
                    "with t as (select lo_partkey, abs(lo_partkey) as v from lineorder)"
                            + " select c2.lo_partkey, c1.v, c2.v from t c2 cross join t c1 cross join part"
                            + " where c1.lo_partkey > p_partkey and c2.lo_partkey < p_partkey"));
            Assertions.assertTrue(pushedIntoProducer.isEmpty(),
                    () -> "the filters of a single consumer must not reach the producer: " + pushedIntoProducer);
        } finally {
            connectContext.getSessionVariable().setRuntimeFilterType(oldType);
            connectContext.getSessionVariable().enableCTEMaterialize = oldMaterialize;
        }
    }

    /**
     * The filter created on the shared producer replaces the filters of the consumers, so it has to keep the
     * requirement of that group not to be waited for. The producer feeds every consumer, while a filter which
     * waits is built by one of them: a replacement which waits for a consumer whose own filter was
     * non-blocking closes the cycle producer -> build side of a consumer -> consumer -> producer, and the
     * query stalls until the runtime filter or the query times out.
     */
    @Test
    public void testPushSharedCteRuntimeFilterIntoTheProducerKeepsTheNonBlockingRequirement() {
        boolean oldMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        boolean oldExpandByInnerJoin = connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin;
        boolean oldDecoupled = connectContext.getSessionVariable().enableDecoupledRuntimeFilter;
        long oldMinDecoupledRows = connectContext.getSessionVariable().minDecoupledRfTargetRows;
        connectContext.getSessionVariable().enableCTEMaterialize = true;
        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = true;
        connectContext.getSessionVariable().enableDecoupledRuntimeFilter = true;
        // the tables of the test catalog hold one row, while the decoupled filter of the plan below targets a
        // scan of it: keep the filter which describes the behavior under test rather than the pruning of
        // filters which cannot arrive in time on a tiny scan.
        connectContext.getSessionVariable().minDecoupledRfTargetRows = 0;
        try {
            // `c1.c_custkey = s_suppkey` is the condition join: its standard filter targets the CTE consumer
            // `c1` and expands to `c2`, while the reverse decoupled filter is built by the deeper join
            // `c2.c_custkey = c1.c_custkey`, whose build side carries the filter on `c_region`. The decoupled
            // filter is therefore preferred and both standard filters are marked non-blocking.
            PhysicalPlan plan = planAfterPostProcess(
                    "with t as (select c_custkey, c_region from customer)"
                            + " select c1.c_custkey from t c2 join t c1 on c2.c_custkey = c1.c_custkey"
                            + " join supplier on c1.c_custkey = s_suppkey"
                            + " where c1.c_region = 'ASIA'");
            List<RuntimeFilter> pushedIntoProducer = runtimeFiltersInsideCteProducers(plan);
            Assertions.assertFalse(pushedIntoProducer.isEmpty(),
                    () -> "the filter which every consumer applies must be pushed into the producer: "
                            + plan.treeString());
            Assertions.assertTrue(pushedIntoProducer.stream().allMatch(RuntimeFilter::isNonBlocking),
                    () -> "a filter pushed into the producer must keep the non-blocking requirement of the"
                            + " filters it replaces: " + pushedIntoProducer);
        } finally {
            connectContext.getSessionVariable().enableCTEMaterialize = oldMaterialize;
            connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = oldExpandByInnerJoin;
            connectContext.getSessionVariable().enableDecoupledRuntimeFilter = oldDecoupled;
            connectContext.getSessionVariable().minDecoupledRfTargetRows = oldMinDecoupledRows;
        }
    }

    /**
     * A node which synthesizes a value of the source column -- here the NULL the repeat adds for the grouping
     * set which does not group by it -- makes a filter built below it prune the rows the consumers above it
     * still need, so the deepest filter must not stand in for them.
     */
    @Test
    public void testDoNotPushRuntimeFilterWhichCrossesAValueSynthesizingNode() {
        boolean oldMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        connectContext.getSessionVariable().enableCTEMaterialize = true;
        try {
            PhysicalPlan plan = planAfterPostProcess(
                    "with t as (select lo_partkey as k from lineorder)"
                            + " select c1.k from t c1 join ("
                            + "   select x from ("
                            + "     select c2.k as k2, p.p_partkey as x from t c2 join part p on c2.k <=> p.p_partkey"
                            + "   ) a group by grouping sets ((x), ())"
                            + " ) g on c1.k <=> g.x");
            Assertions.assertTrue(plan.containsType(PhysicalRepeat.class),
                    "the query must plan the grouping sets which synthesize the NULL");
            Assertions.assertTrue(!plan.<Plan>collect(PhysicalCTEProducer.class::isInstance).isEmpty(),
                    "the query must materialize the CTE");
            Assertions.assertFalse(runtimeFiltersOnCteConsumers(plan).isEmpty(),
                    "the consumers must keep the filters which may not be pushed");
            List<RuntimeFilter> pushedIntoProducer = runtimeFiltersInsideCteProducers(plan);
            Assertions.assertTrue(pushedIntoProducer.isEmpty(),
                    () -> "a filter which crosses a value synthesizing node must not reach the producer: "
                            + pushedIntoProducer);
        } finally {
            connectContext.getSessionVariable().enableCTEMaterialize = oldMaterialize;
        }
    }

    @Test
    public void testRuntimeFilterDoesNotWaitForSiblingCteConsumer() {
        int oldType = connectContext.getSessionVariable().getRuntimeFilterType();
        boolean oldMaterialize = connectContext.getSessionVariable().enableCTEMaterialize;
        connectContext.getSessionVariable().setRuntimeFilterType(TRuntimeFilterType.IN_OR_BLOOM.getValue());
        connectContext.getSessionVariable().enableCTEMaterialize = true;
        try {
            PhysicalPlan plan = planAfterPostProcess(
                    "with t as (select lo_partkey as k, lo_quantity as q from lineorder)"
                            + " select p.k from t p join t b on p.k = b.k where b.q < 5");
            List<RuntimeFilter> filters = runtimeFiltersOnCteConsumers(plan);
            Assertions.assertFalse(filters.isEmpty(), plan::treeString);
            Assertions.assertTrue(filters.stream().allMatch(RuntimeFilter::isNonBlocking),
                    () -> "Sibling CTE consumers must not wait for these filters: " + filters);
        } finally {
            connectContext.getSessionVariable().setRuntimeFilterType(oldType);
            connectContext.getSessionVariable().enableCTEMaterialize = oldMaterialize;
        }
    }

    @Test
    public void testSharedCteWaitDoesNotAffectIndependentScan() {
        RuntimeFilterContext context = runtimeFilterWaitContext(
                "with t as (select lo_partkey as k, lo_quantity as q from lineorder)"
                        + " select x.lo_custkey, p.q from lineorder x join t p on x.lo_partkey = p.k"
                        + " join t b on x.lo_partkey = b.k where b.q < 5", 1);
        Set<Integer> cteTargets = context.getScanNodeOfLegacyRuntimeFilterTarget().values().stream()
                .filter(org.apache.doris.planner.CTEScanNode.class::isInstance)
                .map(scan -> scan.getId().asInt()).collect(Collectors.toSet());
        Assertions.assertFalse(cteTargets.isEmpty());
        List<org.apache.doris.planner.RuntimeFilter> filters = context.getLegacyFilters();
        org.apache.doris.planner.RuntimeFilter cteFilter = filters.stream()
                .filter(filter -> filter.toThrift().getPlanIdToTargetExpr().keySet().stream()
                        .anyMatch(cteTargets::contains)).findFirst().orElseThrow();
        Assertions.assertTrue(cteTargets.containsAll(cteFilter.toThrift().getPlanIdToTargetExpr().keySet()),
                "The non-blocking CTE filter must not include an independent scan");
        Assertions.assertEquals(0, cteFilter.toThrift().getWaitTimeMs());

        List<org.apache.doris.planner.RuntimeFilter> scanFilters = filters.stream()
                .filter(filter -> filter != cteFilter && filter.getBuilderNode() == cteFilter.getBuilderNode())
                .collect(Collectors.toList());
        Assertions.assertEquals(1, scanFilters.size(), "The same join must keep a filter for the independent scan");
        var scanFilter = scanFilters.get(0).toThrift();
        Assertions.assertFalse(scanFilter.getPlanIdToTargetExpr().isEmpty());
        Assertions.assertTrue(scanFilter.getPlanIdToTargetExpr().keySet().stream().noneMatch(cteTargets::contains));
        Assertions.assertEquals(connectContext.getSessionVariable().getRuntimeFilterWaitTimeMs(),
                scanFilter.getWaitTimeMs());
    }

    @Test
    public void testSharedCteWaitFollowsBuildProducerReferences() {
        RuntimeFilterContext context = runtimeFilterWaitContext(
                "with t as (select lo_partkey as k, lo_quantity as q from lineorder),"
                        + " u as (select k, q from t where q < 5)"
                        + " select p.k from t p join (select k from u union all select k from u where q = 1) b"
                        + " on p.k = b.k", 2);
        Assertions.assertEquals(1, context.getLegacyFilters().size());
        Assertions.assertInstanceOf(PhysicalCTEConsumer.class,
                context.getNereidsRuntimeFilter().get(0).getTargetScans().get(0));
        Assertions.assertEquals(0, context.getLegacyFilters().get(0).toThrift().getWaitTimeMs());
    }

    @Test
    public void testIndependentMaterializedCtesKeepTheirWait() {
        RuntimeFilterContext context = runtimeFilterWaitContext(
                "with t as (select lo_partkey as k, lo_quantity as q from lineorder),"
                        + " u as (select p_partkey as k, p_size as q from part)"
                        + " select p.k from t p join u b on p.k = b.k where b.q < 5"
                        + " union all select p2.k from t p2 join u b2 on p2.k = b2.k"
                        + " where p2.q < 3 and b2.q > 10", 2);
        Assertions.assertEquals(2, context.getLegacyFilters().size());
        for (RuntimeFilter filter : context.getNereidsRuntimeFilter()) {
            Assertions.assertTrue(filter.getTargetScans().stream().allMatch(PhysicalCTEConsumer.class::isInstance));
        }
        context.getLegacyFilters().forEach(filter ->
                Assertions.assertEquals(connectContext.getSessionVariable().getRuntimeFilterWaitTimeMs(),
                        filter.toThrift().getWaitTimeMs()));
    }

    private RuntimeFilterContext runtimeFilterWaitContext(String sql, int producerCount) {
        var session = connectContext.getSessionVariable();
        boolean oldMaterialize = session.enableCTEMaterialize;
        boolean oldExpand = session.expandRuntimeFilterByInnerJoin;
        try {
            session.enableCTEMaterialize = true;
            session.expandRuntimeFilterByInnerJoin = true;
            PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().optimize();
            PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext()).process(checker.getBestPlanTree());
            Assertions.assertEquals(producerCount, plan.collect(PhysicalCTEProducer.class::isInstance).size());
            RuntimeFilterContext context = checker.getCascadesContext().getRuntimeFilterContext();
            new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
            return context;
        } finally {
            session.enableCTEMaterialize = oldMaterialize;
            session.expandRuntimeFilterByInnerJoin = oldExpand;
        }
    }

    private PhysicalPlan planAfterPostProcess(String sql) {
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().optimize();
        return new PlanPostProcessors(checker.getCascadesContext()).process(checker.getBestPlanTree());
    }

    /** The runtime filters which are still applied by the consumers of a CTE. */
    private static List<RuntimeFilter> runtimeFiltersOnCteConsumers(PhysicalPlan plan) {
        List<RuntimeFilter> applied = new ArrayList<>();
        for (Plan consumer : plan.<Plan>collect(PhysicalCTEConsumer.class::isInstance)) {
            applied.addAll(((AbstractPhysicalPlan) consumer).getAppliedRuntimeFilters());
        }
        return applied;
    }

    /** The runtime filters which were installed on the relations inside the CTE producers. */
    private static List<RuntimeFilter> runtimeFiltersInsideCteProducers(PhysicalPlan plan) {
        List<RuntimeFilter> applied = new ArrayList<>();
        for (Plan producer : plan.<Plan>collect(PhysicalCTEProducer.class::isInstance)) {
            for (Plan relation : ((PhysicalCTEProducer<?>) producer).child(0)
                    .<Plan>collect(PhysicalRelation.class::isInstance)) {
                applied.addAll(((AbstractPhysicalPlan) relation).getAppliedRuntimeFilters());
            }
        }
        return applied;
    }

}
