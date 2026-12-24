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

import org.apache.doris.analysis.ColumnAccessPath;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.nereids.datasets.ssb.SSBTestBase;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.processor.post.PlanPostProcessors;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterialize;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalUnion;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.MaterializationNode;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanFragment;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class TopnLazyMaterializeTest extends SSBTestBase {

    @Override
    public void runBeforeAll() throws Exception {
        super.runBeforeAll();
        connectContext.getSessionVariable().setRuntimeFilterMode("Global");
        connectContext.getSessionVariable().setRuntimeFilterType(8);
        connectContext.getSessionVariable().setEnableRuntimeFilterPrune(false);
        connectContext.getSessionVariable().expandRuntimeFilterByInnerJoin = false;
    }

    @Test
    public void test() {
        String sql = "select lineorder.*, dates.* from dates, lineorder where d_datekey > 19980101 and lo_orderdate = d_datekey order by d_date limit 10;";
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
        PlanFragment fragment = new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
        // MaterializationNode materializationNode = (MaterializationNode) fragment.getPlanRoot();
        System.out.println(fragment);
    }

    @Test
    public void test2() throws Exception {
        this.createTables("create table count_test(k1 varchar(1), k2 int) properties('replication_num' = '1')");
        String sql = "select count(*) from count_test";
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
        PlanFragment fragment = new PhysicalPlanTranslator(
                new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
        System.out.println(fragment);
        List scanNodes = Lists.newArrayList();
        fragment.getPlanRoot().collect(OlapScanNode.class, scanNodes);
        System.out.println(scanNodes);
        List<SlotDescriptor> slots = ((OlapScanNode) scanNodes.get(0)).getTupleDesc().getSlots();
        Assertions.assertEquals(1, slots.size());
        Assertions.assertEquals("k2", slots.get(0).getColumn().getName());
    }

    @Test
    public void testNestedColumnAccessPathInLazyMaterialize() throws Exception {
        this.createTables("create table lazy_materialize_struct_tbl("
                + "id bigint, "
                + "user_profile struct<"
                + "personal:struct<name:varchar(100)>,"
                + "professional:struct<skills:array<varchar(100)>>>) "
                + "duplicate key(id) distributed by hash(id) buckets 1 "
                + "properties('replication_num' = '1')");
        String sql = "select struct_element(struct_element(user_profile, 'professional'), 'skills') "
                + "from lazy_materialize_struct_tbl order by id limit 10";

        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
        PlanTranslatorContext translatorContext = new PlanTranslatorContext(checker.getCascadesContext());
        PlanFragment fragment = new PhysicalPlanTranslator(translatorContext).translatePlan(plan);

        List<MaterializationNode> materializationNodes = Lists.newArrayList();
        fragment.getPlanRoot().collect(MaterializationNode.class, materializationNodes);
        Assertions.assertEquals(1, materializationNodes.size());
        TupleDescriptor materializeTupleDesc = translatorContext.getTupleDesc(
                materializationNodes.get(0).getTupleIds().get(0));
        SlotDescriptor userProfileSlot = materializeTupleDesc.getSlots().stream()
                .filter(slot -> "user_profile".equals(slot.getColumn().getName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("lazy user_profile slot not found"));
        Assertions.assertTrue(userProfileSlot.getAllAccessPaths().contains(
                ColumnAccessPath.data(ImmutableList.of("user_profile", "professional", "skills"))));
    }

    @Test
    public void testLazyBaseColumnIndexUsesOriginalColumnNameForAlias() throws Exception {
        this.createTable("create table lazy_materialize_alias_tbl("
                + "sort_col int, lazy_col int) "
                + "duplicate key(sort_col) distributed by hash(sort_col) buckets 1 "
                + "properties('replication_num' = '1')");
        String sql = "select lazy_col as lazy_alias from lazy_materialize_alias_tbl "
                + "order by sort_col limit 1";

        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);

        List<PhysicalLazyMaterialize<? extends Plan>> materializeNodes = plan.collectToList(
                node -> node instanceof PhysicalLazyMaterialize);
        Assertions.assertEquals(1, materializeNodes.size(), plan.treeString());
        Assertions.assertEquals(ImmutableList.of(ImmutableList.of(1)),
                materializeNodes.get(0).getLazyBaseColumnIndices());
    }

    @Test
    public void testOrderByAliasKeepsItsSourceMaterialized() throws Exception {
        this.createTable("create table lazy_materialize_order_by_alias_tbl("
                + "sort_col int, lazy_col int, other_col int) "
                + "duplicate key(sort_col) distributed by hash(sort_col) buckets 1 "
                + "properties('replication_num' = '1')");
        // TestWithFeService enables feDebug, which makes LazyMaterializeTopN validate its own result and
        // silently fall back on an invalid plan. Turn it off so an invalid plan fails the whole test.
        boolean feDebug = connectContext.getSessionVariable().feDebug;
        connectContext.getSessionVariable().feDebug = false;
        try {
            // The TopN sorts by an alias of lazy_col, so lazy_col must be materialized for the sort.
            // Otherwise LazySlotPruning removes it from the scan while `lazy_col AS x` below the TopN
            // still reads it, and the resulting plan references a slot its child no longer produces.
            PhysicalPlan plan = postProcess("select lazy_col as x, lazy_col as y "
                    + "from lazy_materialize_order_by_alias_tbl order by x limit 1");
            Assertions.assertTrue(
                    plan.collectToList(node -> node instanceof PhysicalLazyMaterialize).isEmpty(),
                    plan.treeString());

            // Sorting by a bare column that is also aliased must keep that column materialized.
            plan = postProcess("select lazy_col, lazy_col as y "
                    + "from lazy_materialize_order_by_alias_tbl order by lazy_col limit 1");
            Assertions.assertTrue(
                    plan.collectToList(node -> node instanceof PhysicalLazyMaterialize).isEmpty(),
                    plan.treeString());

            // Only the column the order key reads is forced materialized, other_col is still fetched lazily.
            plan = postProcess("select lazy_col as x, other_col as y "
                    + "from lazy_materialize_order_by_alias_tbl order by x limit 1");
            List<PhysicalLazyMaterialize<? extends Plan>> materializeNodes = plan.collectToList(
                    node -> node instanceof PhysicalLazyMaterialize);
            Assertions.assertEquals(1, materializeNodes.size(), plan.treeString());
            Assertions.assertEquals(ImmutableList.of(ImmutableList.of(2)),
                    materializeNodes.get(0).getLazyBaseColumnIndices());

            // Sorting by a column that is not aliased keeps every projected column lazily fetched.
            plan = postProcess("select lazy_col as x, other_col as y "
                    + "from lazy_materialize_order_by_alias_tbl order by sort_col limit 1");
            materializeNodes = plan.collectToList(node -> node instanceof PhysicalLazyMaterialize);
            Assertions.assertEquals(1, materializeNodes.size(), plan.treeString());
            List<Integer> lazyColumnIndexes = Lists.newArrayList();
            materializeNodes.get(0).getLazyBaseColumnIndices().forEach(lazyColumnIndexes::addAll);
            lazyColumnIndexes.sort(Integer::compareTo);
            Assertions.assertEquals(ImmutableList.of(1, 2), lazyColumnIndexes);
        } finally {
            connectContext.getSessionVariable().feDebug = feDebug;
        }
    }

    @Test
    public void testDeferredArrayOnNullableJoinSide() throws Exception {
        createTable("create table tm_join_left(id int, fk int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        createTable("create table tm_join_right(id int, arr array<int> not null) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        String inner = "select l.id, r.arr from tm_join_left l left join tm_join_right r "
                + "on l.fk = r.id order by l.id limit 17 offset 1";
        int originalThreshold = connectContext.getSessionVariable().topNLazyMaterializationThreshold;
        try {
            connectContext.getSessionVariable().topNLazyMaterializationThreshold = 47;
            for (String sql : ImmutableList.of(inner, "select * from (" + inner + ") q order by id desc limit 48")) {
                PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().implement();
                PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext())
                        .process(checker.getPhysicalPlan());
                Assertions.assertEquals(ImmutableList.of(1), lazyColumnIndexes(plan), plan.treeString());
                PlanTranslatorContext context = new PlanTranslatorContext(checker.getCascadesContext());
                PlanFragment fragment = new PhysicalPlanTranslator(context).translatePlan(plan);
                List<MaterializationNode> nodes = Lists.newArrayList();
                fragment.getPlanRoot().collect(MaterializationNode.class, nodes);
                Assertions.assertEquals(1, nodes.size(), plan.treeString());
                TupleDescriptor tuple = context.getTupleDesc(nodes.get(0).getTupleIds().get(0));
                SlotDescriptor arr = tuple.getSlots().stream()
                        .filter(slot -> "arr".equals(slot.getColumn().getName()))
                        .findFirst().orElseThrow(() -> new AssertionError("missing deferred array"));
                Assertions.assertTrue(arr.isNullable(), plan.treeString());
            }
        } finally {
            connectContext.getSessionVariable().topNLazyMaterializationThreshold = originalThreshold;
        }
    }

    @Test
    public void testNestedTopNMaterializesAtOutermostEligibleLimit() throws Exception {
        this.createTable("create table tm_nested_limit(id int, s int, rank_value int, v varchar(32)) "
                + "duplicate key(id) distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        String sql = "select id, v from (select * from tm_nested_limit order by s, id limit 17 offset 1) q "
                + "order by rank_value, id limit 48";
        int originalThreshold = connectContext.getSessionVariable().topNLazyMaterializationThreshold;
        int originalSortPhaseNum = connectContext.getSessionVariable().sortPhaseNum;
        try {
            for (int phases : new int[] {1, 2}) {
                connectContext.getSessionVariable().sortPhaseNum = phases;
                connectContext.getSessionVariable().topNLazyMaterializationThreshold = 16;
                Assertions.assertTrue(lazyColumnIndexes(postProcess(sql)).isEmpty());

                // The inner TopN can defer the outer sort key, even when the local limit is 17 + 1.
                connectContext.getSessionVariable().topNLazyMaterializationThreshold = 17;
                PhysicalPlan plan = postProcess(sql);
                Assertions.assertEquals(ImmutableList.of(2, 3), lazyColumnIndexes(plan), plan.treeString());

                // A fetch below the left outer sort must leave the right branch free to fetch its payload.
                plan = postProcess("(" + sql + ") union all "
                        + "(select id, v from tm_nested_limit order by rank_value, id limit 10)");
                PhysicalUnion union = plan.<PhysicalUnion>collectFirst(PhysicalUnion.class::isInstance).get();
                Assertions.assertEquals(ImmutableList.of(2, 3), lazyColumnIndexes(union.child(0)), plan.treeString());
                Assertions.assertEquals(ImmutableList.of(3), lazyColumnIndexes(union.child(1)), plan.treeString());

                // When both qualify, the outer TopN wins and needs rank_value for its own sort.
                connectContext.getSessionVariable().topNLazyMaterializationThreshold = 48;
                plan = postProcess(sql);
                Assertions.assertEquals(ImmutableList.of(3), lazyColumnIndexes(plan), plan.treeString());

                // The outer sort needs every output, but the inner one can still defer rank_value.
                plan = postProcess("select id, rank_value from (select id, rank_value from tm_nested_limit "
                        + "order by id limit 17 offset 1) q order by rank_value, id limit 48");
                Assertions.assertEquals(ImmutableList.of(2), lazyColumnIndexes(plan), plan.treeString());
            }
        } finally {
            connectContext.getSessionVariable().topNLazyMaterializationThreshold = originalThreshold;
            connectContext.getSessionVariable().sortPhaseNum = originalSortPhaseNum;
        }
    }

    @Test
    public void testNestedTopNKeepsAliasSourceMaterialized() throws Exception {
        this.createTable("create table lazy_materialize_nested_topn_tbl("
                + "sort_col int, lazy_col int, other_col int) "
                + "duplicate key(sort_col) distributed by hash(sort_col) buckets 1 "
                + "properties('replication_num' = '1')");
        boolean feDebug = connectContext.getSessionVariable().feDebug;
        connectContext.getSessionVariable().feDebug = false;
        try {
            // Both x and y need lazy_col at the inner sort. Only the outer sort key z can be deferred.
            PhysicalPlan plan = postProcess("select y from (select lazy_col as x, lazy_col as y, other_col as z "
                    + "from lazy_materialize_nested_topn_tbl order by x limit 2) s order by z limit 1");
            Assertions.assertEquals(ImmutableList.of(2), lazyColumnIndexes(plan), plan.treeString());

            // A column that nothing below the TopN reads may still be fetched lazily through the TopNs.
            plan = postProcess("select w from (select lazy_col as x, other_col as w, lazy_col as y, sort_col "
                    + "from lazy_materialize_nested_topn_tbl order by x limit 2) s order by sort_col limit 1");
            List<PhysicalLazyMaterialize<? extends Plan>> materializeNodes = plan.collectToList(
                    node -> node instanceof PhysicalLazyMaterialize);
            Assertions.assertEquals(1, materializeNodes.size(), plan.treeString());
            Assertions.assertEquals(ImmutableList.of(ImmutableList.of(2)),
                    materializeNodes.get(0).getLazyBaseColumnIndices());
        } finally {
            connectContext.getSessionVariable().feDebug = feDebug;
        }
    }

    @Test
    public void testIndexFilterPredicateSlotStaysLazy() throws Exception {
        this.createTable("create table lazy_materialize_index_filter_tbl("
                + "user_id bigint, username varchar(50), age int, addr varchar(50)) "
                + "duplicate key(user_id, username) distributed by hash(user_id) buckets 1 "
                + "properties('replication_num' = '1')");
        boolean feDebug = connectContext.getSessionVariable().feDebug;
        boolean usingIndex = connectContext.getSessionVariable().topNLazyMaterializationUsingIndex;
        connectContext.getSessionVariable().feDebug = false;
        connectContext.getSessionVariable().topNLazyMaterializationUsingIndex = true;
        try {
            // The filter is evaluated through the index, so its predicate column is kept by the scan for
            // the predicate and re-materialized lazily above the TopN. It must stay lazy even though an
            // operator below the TopN consumes it.
            PhysicalPlan plan = postProcess("select * from lazy_materialize_index_filter_tbl "
                    + "where user_id = 1 order by username limit 1");
            List<PhysicalLazyMaterialize<? extends Plan>> materializeNodes = plan.collectToList(
                    node -> node instanceof PhysicalLazyMaterialize);
            Assertions.assertEquals(1, materializeNodes.size(), plan.treeString());
            List<Integer> lazyColumnIndexes = Lists.newArrayList();
            materializeNodes.get(0).getLazyBaseColumnIndices().forEach(lazyColumnIndexes::addAll);
            lazyColumnIndexes.sort(Integer::compareTo);
            Assertions.assertEquals(ImmutableList.of(0, 2, 3), lazyColumnIndexes, plan.treeString());
        } finally {
            connectContext.getSessionVariable().feDebug = feDebug;
            connectContext.getSessionVariable().topNLazyMaterializationUsingIndex = usingIndex;
        }
    }

    @Test
    public void testLateralGenerateConjunctKeepsItsAliasSourceMaterialized() throws Exception {
        this.createTable("create table lazy_materialize_lateral_tbl("
                + "sort_col int, lazy_col int, other_col int, arr array<int>) "
                + "duplicate key(sort_col) distributed by hash(sort_col) buckets 1 "
                + "properties('replication_num' = '1')");
        boolean feDebug = connectContext.getSessionVariable().feDebug;
        connectContext.getSessionVariable().feDebug = false;
        try {
            // The generate conjunct reads `x`, which is an alias of lazy_col. Only other_col stays lazy
            // because nothing below the TopN reads it.
            PhysicalPlan plan = postProcess("select s.y, s.w from (select lazy_col as x, lazy_col as y, "
                    + "other_col as w, arr, sort_col from lazy_materialize_lateral_tbl) s "
                    + "left join lateral unnest(s.arr) tt(tag) on tt.tag = s.x "
                    + "order by s.sort_col limit 1");
            List<PhysicalLazyMaterialize<? extends Plan>> materializeNodes = plan.collectToList(
                    node -> node instanceof PhysicalLazyMaterialize);
            Assertions.assertEquals(1, materializeNodes.size(), plan.treeString());
            Assertions.assertEquals(ImmutableList.of(ImmutableList.of(2)),
                    materializeNodes.get(0).getLazyBaseColumnIndices(), plan.treeString());

            // The conjunct also keeps lazy_col materialized when it reads the bare slot and the
            // Project returns that column under the alias `y`.
            plan = postProcess("select s.y, s.w from (select lazy_col as y, other_col as w, arr, sort_col, "
                    + "lazy_col from lazy_materialize_lateral_tbl) s "
                    + "left join lateral unnest(s.arr) tt(tag) on tt.tag = s.lazy_col "
                    + "order by s.sort_col limit 1");
            materializeNodes = plan.collectToList(node -> node instanceof PhysicalLazyMaterialize);
            Assertions.assertEquals(1, materializeNodes.size(), plan.treeString());
            Assertions.assertEquals(ImmutableList.of(ImmutableList.of(2)),
                    materializeNodes.get(0).getLazyBaseColumnIndices(), plan.treeString());
        } finally {
            connectContext.getSessionVariable().feDebug = feDebug;
        }
    }

    @Test
    public void testSlotsOnlyIndexPredicatesReadStayLazyByDefault() throws Exception {
        this.createTable("create table lazy_materialize_search_tbl("
                + "k int, body string, other int, "
                + "index idx_body(body) using inverted properties('parser' = 'english')) "
                + "duplicate key(k) distributed by hash(k) buckets 1 "
                + "properties('replication_num' = '1')");
        boolean feDebug = connectContext.getSessionVariable().feDebug;
        connectContext.getSessionVariable().feDebug = false;
        try {
            // Only search() or MATCH reads body, and the inverted index answers those: the scan keeps body for
            // the predicate without reading it, and only the rows that survive the TopN fetch it.
            for (String predicate : ImmutableList.of("search('body:error')", "body match_any 'error'",
                    "(body match_all 'disk node' or body match_any 'error')")) {
                PhysicalPlan plan = postProcess("select k, body, other from lazy_materialize_search_tbl where "
                        + predicate + " order by k limit 10");
                Assertions.assertEquals(ImmutableList.of(1, 2), lazyColumnIndexes(plan), plan.treeString());
            }
            PhysicalPlan plan = postProcess("select k, body as b, other from lazy_materialize_search_tbl "
                    + "where search('body:error') order by k limit 10");
            Assertions.assertEquals(ImmutableList.of(1, 2), lazyColumnIndexes(plan), plan.treeString());

            // Another conjunct reads body row by row, so the scan reads it anyway and keeps it materialized.
            plan = postProcess("select k, body, other from lazy_materialize_search_tbl "
                    + "where search('body:error') and body like '%x%' order by k limit 10");
            Assertions.assertEquals(ImmutableList.of(2), lazyColumnIndexes(plan), plan.treeString());

            // The TopN sorts by an alias of body, so body is materialized for the sort.
            plan = postProcess("select body as x, body as y from lazy_materialize_search_tbl "
                    + "where search('body:error') order by x limit 1");
            Assertions.assertEquals(ImmutableList.of(), lazyColumnIndexes(plan), plan.treeString());
        } finally {
            connectContext.getSessionVariable().feDebug = feDebug;
        }
    }

    @Test
    public void testIndexPredicateSlotReadByAnotherOperatorStaysMaterialized() throws Exception {
        this.createTable("create table lazy_materialize_search_join_tbl("
                + "k int, body string, other int, "
                + "index idx_body(body) using inverted properties('parser' = 'english')) "
                + "duplicate key(k) distributed by hash(k) buckets 1 "
                + "properties('replication_num' = '1')");
        this.createTable("create table lazy_materialize_search_join_dim_tbl(id int, s string) "
                + "duplicate key(id) distributed by hash(id) buckets 1 "
                + "properties('replication_num' = '1')");
        boolean feDebug = connectContext.getSessionVariable().feDebug;
        connectContext.getSessionVariable().feDebug = false;
        try {
            // MATCH can use the index. Fetch body after the inner TopN, before the join needs it.
            String inner = "(select k, body, other from lazy_materialize_search_join_tbl "
                    + "where body match_any 'error' order by k limit 10) a";
            PhysicalPlan plan = postProcess("select b.y from (select body, body as y, k from " + inner + ") b "
                    + "join lazy_materialize_search_join_dim_tbl d on b.body = d.s order by b.k limit 1");
            Assertions.assertEquals(ImmutableList.of(1), lazyColumnIndexes(plan), plan.treeString());
            Assertions.assertTrue(plan.anyMatch(node -> node instanceof PhysicalHashJoin
                    && node.anyMatch(child -> child instanceof PhysicalLazyMaterialize)), plan.treeString());

            // other is still fetched lazily.
            plan = postProcess("select b.y, b.other from (select body, body as y, k, other from " + inner + ") b "
                    + "join lazy_materialize_search_join_dim_tbl d on b.body = d.s order by b.k limit 1");
            Assertions.assertEquals(ImmutableList.of(2), lazyColumnIndexes(plan), plan.treeString());

            // When only MATCH reads body, its alias is still fetched lazily through the nested TopNs.
            plan = postProcess("select y, other from (select body as y, k, other from " + inner
                    + " order by other limit 2) b order by k limit 1");
            Assertions.assertEquals(ImmutableList.of(1), lazyColumnIndexes(plan), plan.treeString());
        } finally {
            connectContext.getSessionVariable().feDebug = feDebug;
        }
    }

    // The base column indexes the plan fetches lazily, sorted.
    private static List<Integer> lazyColumnIndexes(Plan plan) {
        List<PhysicalLazyMaterialize<? extends Plan>> materializeNodes = plan.collectToList(
                node -> node instanceof PhysicalLazyMaterialize);
        Assertions.assertTrue(materializeNodes.size() <= 1, plan.treeString());
        List<Integer> lazyColumnIndexes = Lists.newArrayList();
        materializeNodes.forEach(node -> node.getLazyBaseColumnIndices().forEach(lazyColumnIndexes::addAll));
        lazyColumnIndexes.sort(Integer::compareTo);
        return lazyColumnIndexes;
    }

    private PhysicalPlan postProcess(String sql) {
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        return new PlanPostProcessors(checker.getCascadesContext()).process(checker.getPhysicalPlan());
    }

    @Test
    public void testThresholdOfZeroOrLessKeepsTableTopNEager() throws Exception {
        // LazyMaterializeTopN always runs, for the TopN of a search table function; over a table the threshold
        // still decides, and 0 or less turns it off.
        this.createTable("create table tm_threshold_off (k int, v int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num' = '1')");
        String sql = "select * from tm_threshold_off order by k limit 1";
        int originalThreshold = connectContext.getSessionVariable().topNLazyMaterializationThreshold;
        try {
            Assertions.assertEquals(1, materializationNodesOf(sql).size(), "default threshold");
            for (int threshold : new int[] {0, -1}) {
                connectContext.getSessionVariable().topNLazyMaterializationThreshold = threshold;
                Assertions.assertTrue(materializationNodesOf(sql).isEmpty(), "threshold " + threshold);
            }
        } finally {
            connectContext.getSessionVariable().topNLazyMaterializationThreshold = originalThreshold;
        }
    }

    private List<MaterializationNode> materializationNodesOf(String sql) {
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext()).process(checker.getPhysicalPlan());
        PlanFragment fragment = new PhysicalPlanTranslator(
                new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
        List<MaterializationNode> materializationNodes = Lists.newArrayList();
        fragment.getPlanRoot().collect(MaterializationNode.class, materializationNodes);
        return materializationNodes;
    }

    @Test
    public void testVirtualColumnKeepsOnlyItsInputsMaterialized() throws Exception {
        this.createTable("create table tm_virtual (k int, s string, payload string) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num' = '1')");
        boolean original = connectContext.getSessionVariable().experimentalEnableVirtualSlotForCse;
        try {
            connectContext.getSessionVariable().experimentalEnableVirtualSlotForCse = true;
            String sql = "select k, s, payload from tm_virtual "
                    + "where length(s) > 2 and length(s) < 10 order by k limit 3";
            PhysicalPlan plan = postProcess(sql);
            List<PhysicalOlapScan> scans = plan.collectToList(node -> node instanceof PhysicalOlapScan);
            Assertions.assertEquals(1, scans.size(), plan.treeString());
            Assertions.assertFalse(scans.get(0).getVirtualColumns().isEmpty(), plan.treeString());
            Assertions.assertEquals(ImmutableList.of(2), lazyColumnIndexes(plan), plan.treeString());
            Assertions.assertEquals(1, materializationNodesOf(sql).size());
        } finally {
            connectContext.getSessionVariable().experimentalEnableVirtualSlotForCse = original;
        }
    }

    @Test
    public void testLightSchemaChangeFalse() throws Exception {
        this.createTable("create table tm_lsc_false (k int, v int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 "
                + "properties('replication_num' = '1', 'light_schema_change' = 'false')");
        String sql = "select * from tm_lsc_false order by k limit 1";
        PlanChecker checker = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .implement();
        PhysicalPlan plan = checker.getPhysicalPlan();
        plan = new PlanPostProcessors(checker.getCascadesContext()).process(plan);
        PlanTranslatorContext translatorContext = new PlanTranslatorContext(checker.getCascadesContext());
        PlanFragment fragment = new PhysicalPlanTranslator(translatorContext).translatePlan(plan);

        // TopN lazy materialization should be skipped for light_schema_change=false,
        // so no MaterializationNode should be created.
        List<MaterializationNode> materializationNodes = Lists.newArrayList();
        fragment.getPlanRoot().collect(MaterializationNode.class, materializationNodes);
        Assertions.assertTrue(materializationNodes.isEmpty(),
                "TopN lazy materialization should be skipped for light_schema_change=false");

        // All columns should be in the scan output (no lazy pruned columns).
        List<OlapScanNode> scanNodes = Lists.newArrayList();
        fragment.getPlanRoot().collect(OlapScanNode.class, scanNodes);
        Assertions.assertEquals(1, scanNodes.size());
        List<SlotDescriptor> slots = scanNodes.get(0).getTupleDesc().getSlots();
        Assertions.assertEquals(2, slots.size());
        Assertions.assertTrue(slots.stream().anyMatch(s -> s.getColumn().getName().equals("k")));
        Assertions.assertTrue(slots.stream().anyMatch(s -> s.getColumn().getName().equals("v")));
    }
}
