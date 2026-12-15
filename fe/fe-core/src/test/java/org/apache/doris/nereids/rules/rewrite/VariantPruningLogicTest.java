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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.analysis.ColumnAccessPath;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToThriftVisitor;
import org.apache.doris.analysis.MatchPredicate;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

public class VariantPruningLogicTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test_variant_pruning_logic");
        useDatabase("test_variant_pruning_logic");
        createTable("create table variant_tbl(\n"
                + "  id int,\n"
                + "  v variant\n"
                + ") properties ('replication_num'='1')");
        createTable("create table variant_msg_tbl(\n"
                + "  id int,\n"
                + "  msg variant\n"
                + ") properties ('replication_num'='1')");
        createTable("create table variant_ng_tbl(\n"
                + "  id int,\n"
                + "  v variant<properties(\"variant_enable_nested_group\" = \"true\")>\n"
                + ") properties ('replication_num'='1')");
        connectContext.getSessionVariable().setDisableNereidsRules(RuleType.PRUNE_EMPTY_PARTITION.name());
        connectContext.getSessionVariable().enableNereidsTimeout = false;
        connectContext.getSessionVariable().enablePruneNestedColumns = true;
    }

    @Test
    public void testVariantNumericIndexSubPath() throws Exception {
        // A numeric index selects an array element, not an object key, so the storage sub-column stops at arr and
        // [0]['x'] is applied to it at runtime; the access path still names the whole expression.
        assertVariantSubColumnSlots(
                "select v['arr'][0]['x'] from variant_tbl",
                ImmutableList.of(
                        ImmutableList.of("arr")
                )
        );
        assertAllAccessPathsContain(
                "select v['arr'][0]['x'] from variant_tbl",
                ImmutableList.of(path("v", "arr", "0", "x")),
                ImmutableList.of()
        );
    }

    @Test
    public void testConstantUnionKeepsNestedSubPathOrder() throws Exception {
        String explain = getSQLPlanOrErrorMsg("select c2['a']['b'] = 1 from "
                + "(select id, c1 as c2 from "
                + "(select parse_to_variant('{\"a\":{\"b\":1}}') as c1, 0 as id union all "
                + "select parse_to_variant('{\"a\":{\"b\":1}}') as c1, 2 as id) tmp "
                + "order by id limit 100) tmp order by id", true);
        Assertions.assertTrue(explain.contains(
                "element_at(element_at(parse_to_variant('{\"a\":{\"b\":1}}'), 'a'), 'b')"), explain);
        Assertions.assertFalse(explain.contains(
                "element_at(element_at(parse_to_variant('{\"a\":{\"b\":1}}'), 'b'), 'a')"), explain);
    }

    @Test
    public void testOneRowRelationKeepsNestedSubPathOrder() throws Exception {
        String explain = getSQLPlanOrErrorMsg("select c1['a']['b'] from "
                + "(select parse_to_variant('{\"a\":{\"b\":1}}') as c1) tmp", true);
        Assertions.assertTrue(explain.contains(
                "element_at(element_at(parse_to_variant('{\"a\":{\"b\":1}}'), 'a'), 'b')"), explain);
        Assertions.assertFalse(explain.contains(
                "element_at(element_at(parse_to_variant('{\"a\":{\"b\":1}}'), 'b'), 'a')"), explain);
    }

    @Test
    public void testVariantArraySubscriptUsesPrunedSubPath() throws Exception {
        String sql = "select cast(v['items']['type'] as array<string>)[1] from variant_tbl";
        String explain = getSQLPlanOrErrorMsg(sql, true);
        Assertions.assertTrue(explain.contains("final projections: element_at(v, 1)"), explain);
        Assertions.assertFalse(explain.contains("CAST(v AS array<text>)"), explain);
        Assertions.assertTrue(explain.contains("subColPath=[items, type]"),
                explain);
        Assertions.assertFalse(explain.contains("element_at(CAST(element_at(element_at("),
                explain);
        Assertions.assertEquals(new ArrayType(Type.STRING),
                findSubColumnSlot(sql, "items", "type").getType());
    }

    @Test
    public void testVariantOrPredicatePaths() throws Exception {
        assertPredicateAccessPathsEqual(
                "select 1 from variant_tbl where v['a'] = 1 or v['b']['c'] = 2",
                ImmutableList.of(path("v", "a"), path("v", "b", "c"))
        );
        assertVariantSubColumnSlots(
                "select 1 from variant_tbl where v['a'] = 1 or v['b']['c'] = 2",
                ImmutableList.of(
                        ImmutableList.of("a"),
                        ImmutableList.of("b", "c")
                )
        );
    }

    @Test
    public void testWholeVariantOutputDominatesPredicateLeafProjection() throws Exception {
        String rootOutputSql = "select v from variant_tbl where v['n'] > 1";
        assertAllAccessPathsContain(
                rootOutputSql,
                ImmutableList.of(path("v")),
                ImmutableList.of()
        );
        assertPredicateAccessPathsEqual(rootOutputSql, ImmutableList.of(path("v", "n")));

        String predicateOnlySql = "select count(*) from variant_tbl where v['n'] > 1";
        assertAllAccessPathsContain(
                predicateOnlySql,
                ImmutableList.of(path("v", "n")),
                ImmutableList.of(path("v"))
        );
        assertPredicateAccessPathsEqual(predicateOnlySql, ImmutableList.of(path("v", "n")));
    }

    @Test
    public void testVariantIfExpressionPaths() throws Exception {
        assertVariantSubColumnSlots(
                "select if(v['a'] is null, v['b']['c'], v['d']) from variant_tbl",
                ImmutableList.of(
                        ImmutableList.of("a"),
                        ImmutableList.of("b", "c"),
                        ImmutableList.of("d")
                )
        );
        assertAllAccessPathsContain(
                "select if(v['a'] is null, v['b']['c'], v['d']) from variant_tbl",
                ImmutableList.of(path("v", "a"), path("v", "b", "c"), path("v", "d")),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeWholeVariantAccessPaths() throws Exception {
        assertAllAccessPathsContain(
                "select x['k'] from variant_tbl lateral view explode(v) tmp as x",
                ImmutableList.of(path("v")),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeVariantArrayWithOuterFilterAccessPaths() throws Exception {
        assertAllAccessPathsContain(
                "select x['x'] from variant_tbl lateral view explode(v['arr']) tmp as x "
                        + "where v['filter']['k'] = 1 and x['y'] is not null",
                ImmutableList.of(
                        path("v", "arr"),
                        path("v", "filter", "k")
                ),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeVariantDeepNestedAccessPaths() throws Exception {
        assertAllAccessPathsContain(
                "select x['a']['b'][0]['c'] from variant_tbl lateral view explode(v['arr']) tmp as x",
                ImmutableList.of(path("v", "arr")),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeSubqueryJoinAggAccessPaths() throws Exception {
        assertAllAccessPathsContain(
                "select cast(t2.v['k'] as string) as k, count(*) from (select id, v from variant_tbl) t1 "
                        + "lateral view explode(t1.v['arr']) tmp as x "
                        + "join variant_tbl t2 on t1.id=t2.id "
                        + "where x['a']['b'] = 1 and t2.v['k'] is not null "
                        + "group by cast(t2.v['k'] as string)",
                ImmutableList.of(
                        path("v", "arr"),
                        path("v", "k")
                ),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeAggAndFilterAccessPaths() throws Exception {
        assertAllAccessPathsContain(
                "select sum(cast(x['metric'] as int)) from variant_tbl lateral view explode(v['arr']) tmp as x "
                        + "where x['metric'] is not null",
                ImmutableList.of(path("v", "arr")),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeOuterAccessPaths() throws Exception {
        assertAllAccessPathsContain(
                "select x['k'] from variant_tbl lateral view explode_outer(v['arr']) tmp as x",
                ImmutableList.of(path("v", "arr")),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeNestedGroupVariantAccessPaths() throws Exception {
        assertAllAccessPathsContain(
                "select x['x'] from variant_ng_tbl lateral view explode(v['arr']) tmp as x",
                ImmutableList.of(path("v", "arr", "x")),
                ImmutableList.of(path("v", "arr"))
        );
    }

    @Test
    public void testMultiArgumentExplodeNestedGroupVariantAccessPaths() throws Exception {
        assertAllAccessPathsContain(
                "select x1['x'], x2['y'] from variant_ng_tbl "
                        + "lateral view explode(v['arr1'], v['arr2']) tmp as x1, x2",
                ImmutableList.of(path("v", "arr1", "x"), path("v", "arr2", "y")),
                ImmutableList.of(path("v", "arr1"), path("v", "arr2"))
        );
    }

    @Test
    public void testExplodeNestedGroupVariantAccessPathsWithoutSubPathPruning() throws Exception {
        // Without sub-path pruning the explode argument stays element_at, whose type carries only the max
        // sub-column count, so the NestedGroup flag has to come from the column the element_at chain reads.
        String disabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().setDisableNereidsRules(
                disabledRules + "," + RuleType.VARIANT_SUB_PATH_PRUNING.name());
        try {
            assertAllAccessPathsContain(
                    "select x['x'] from variant_ng_tbl lateral view explode(v['arr']) tmp as x",
                    ImmutableList.of(path("v", "arr", "x")),
                    ImmutableList.of(path("v", "arr"))
            );
            assertAllAccessPathsContain(
                    "select x1['x'], x2['y'] from variant_ng_tbl "
                            + "lateral view explode(v['arr1'], v['arr2']) tmp as x1, x2",
                    ImmutableList.of(path("v", "arr1", "x"), path("v", "arr2", "y")),
                    ImmutableList.of(path("v", "arr1"), path("v", "arr2"))
            );
        } finally {
            connectContext.getSessionVariable().setDisableNereidsRules(disabledRules);
        }
    }

    @Test
    public void testMatchOnDotVariantSubColumnUsesSlotRefInScanPredicate() throws Exception {
        String sql = "select id from variant_msg_tbl "
                + "where cast(msg.trace_id as string) match_phrase_prefix 'abc'";
        List<OlapScanNode> olapScanNodes = collectOlapScanNodes(sql);
        Assertions.assertEquals(1, olapScanNodes.size());

        List<MatchPredicate> matchPredicates = new ArrayList<>();
        Expr.collectList(olapScanNodes.get(0).getConjuncts(), MatchPredicate.class, matchPredicates);
        Assertions.assertEquals(1, matchPredicates.size());

        Expr leftWithoutCast = matchPredicates.get(0).getChildWithoutCast(0);
        Assertions.assertInstanceOf(SlotRef.class, leftWithoutCast, matchPredicates.get(0).toString());
        SlotRef leftSlot = (SlotRef) leftWithoutCast;
        Assertions.assertEquals(ImmutableList.of("trace_id"), leftSlot.getDesc().getSubColLables());
    }

    @Test
    public void testVariantSubPathScalarType() throws Exception {
        Assertions.assertEquals(Type.INT,
                findSubColumnSlot("select cast(v['a'] as int) from variant_tbl", "a").getType());
        Assertions.assertTrue(findSubColumnSlot(
                "select v['a'], cast(v['a'] as int) from variant_tbl", "a").getType().isVariantType());

        String narrowedPredicate = "select id from variant_tbl where cast(v['a'] as int) > 1";
        Assertions.assertEquals(Type.INT, findSubColumnSlot(narrowedPredicate, "a").getType());
        Assertions.assertFalse(scanConjunctsContainNodeType(narrowedPredicate, TExprNodeType.CAST_EXPR));

        String residualPredicate = "select id from variant_tbl "
                + "where cast(v['a'] as int) > 1 and v['a'] is not null";
        Assertions.assertTrue(findSubColumnSlot(residualPredicate, "a").getType().isVariantType());
        Assertions.assertTrue(scanConjunctsContainNodeType(residualPredicate, TExprNodeType.CAST_EXPR));
    }

    @Test
    public void testVariantSubPathArrayType() throws Exception {
        String sql = "select id from variant_tbl "
                + "where array_contains(cast(v['tags'] as array<string>), 'x')";
        Assertions.assertEquals(new ArrayType(Type.STRING), findSubColumnSlot(sql, "tags").getType());
        Assertions.assertFalse(scanConjunctsContainNodeType(sql, TExprNodeType.CAST_EXPR));

        String boundedStringSql = "select id from variant_tbl "
                + "where array_contains(cast(v['tags'] as array<varchar(10)>), 'x')";
        Assertions.assertEquals(new ArrayType(Type.STRING),
                findSubColumnSlot(boundedStringSql, "tags").getType());
        Assertions.assertTrue(getSQLPlanOrErrorMsg(boundedStringSql, true)
                .contains("CAST(v AS array<varchar(10)>)"));
        Assertions.assertFalse(scanConjunctsContainNodeType(boundedStringSql, TExprNodeType.CAST_EXPR));

        String conflictingSql = "select cast(v['tags'] as array<int>), "
                + "cast(v['tags'] as array<string>) from variant_tbl";
        Assertions.assertTrue(findSubColumnSlot(conflictingSql, "tags").getType().isVariantType());

        String decimalSql = "select cast(v['prices'] as array<decimalv3(10, 2)>) from variant_tbl";
        Assertions.assertEquals(new ArrayType(ScalarType.createDecimalV3Type(10, 2)),
                findSubColumnSlot(decimalSql, "prices").getType());
        Assertions.assertFalse(getSQLPlanOrErrorMsg(decimalSql, true)
                .contains("CAST(v AS array<decimal"));
    }

    @Test
    public void testVariantSubPathScalarTypePreservesTryAndStrictCast() throws Exception {
        String tryCastPredicate = "select id from variant_tbl where try_cast(v['a'] as int) > 1";
        Assertions.assertTrue(findSubColumnSlot(tryCastPredicate, "a").getType().isVariantType());
        Assertions.assertTrue(scanConjunctsContainNodeType(tryCastPredicate, TExprNodeType.TRY_CAST_EXPR));

        boolean previousStrictCast = connectContext.getSessionVariable().enableStrictCast;
        try {
            connectContext.getSessionVariable().enableStrictCast = true;
            String strictCastPredicate = "select id from variant_tbl where cast(v['a'] as int) > 1";
            Assertions.assertTrue(findSubColumnSlot(strictCastPredicate, "a").getType().isVariantType());
            Assertions.assertTrue(scanConjunctsContainNodeType(strictCastPredicate, TExprNodeType.CAST_EXPR));
        } finally {
            connectContext.getSessionVariable().enableStrictCast = previousStrictCast;
        }
    }

    @Test
    public void testVariantSubPathScalarTypeAcrossUnionAndCte() throws Exception {
        String unionSql = "select cast(x['a'] as int) from ("
                + "select v as x from variant_tbl where cast(v['a'] as int) > 0 "
                + "union all select msg as x from variant_msg_tbl) u";
        assertAllSubColumnSlotsHaveType(unionSql, Type.VARIANT, "a");

        String cteSql = "with c as (select id, v from variant_tbl where cast(v['a'] as int) > 0) "
                + "select c1.v['a'] from c c1 join c c2 on c1.id = c2.id";
        assertAllSubColumnSlotsHaveType(cteSql, Type.VARIANT, "a");

        String aliasSql = "select x['a'] from (select v as x from variant_tbl "
                + "where cast(v['a'] as int) > 0 limit 10) t";
        assertAllSubColumnSlotsHaveType(aliasSql, Type.VARIANT, "a");
    }

    private Pair<PhysicalPlan, List<SlotDescriptor>> collectVariantSlots(String sql) throws Exception {
        NereidsPlanner planner = plan(sql);
        List<SlotDescriptor> variantSlots = new ArrayList<>();
        PhysicalPlan physicalPlan = planner.getPhysicalPlan();
        for (OlapScanNode olapScanNode : collectOlapScanNodes(planner)) {
            List<SlotDescriptor> slots = olapScanNode.getTupleDesc().getSlots();
            for (SlotDescriptor slot : slots) {
                Type type = slot.getType();
                if (type.isVariantType()
                        || (slot.getColumn() != null && slot.getColumn().getType().isVariantType())
                        || (slot.getSubColLables() != null && !slot.getSubColLables().isEmpty())) {
                    variantSlots.add(slot);
                }
            }
        }
        return Pair.of(physicalPlan, variantSlots);
    }

    private List<OlapScanNode> collectOlapScanNodes(String sql) throws Exception {
        return collectOlapScanNodes(plan(sql));
    }

    private List<OlapScanNode> collectOlapScanNodes(NereidsPlanner planner) {
        List<OlapScanNode> olapScanNodes = new ArrayList<>();
        for (PlanFragment fragment : planner.getFragments()) {
            olapScanNodes.addAll(fragment.getPlanRoot().collectInCurrentFragment(OlapScanNode.class::isInstance));
        }
        return olapScanNodes;
    }

    private SlotDescriptor findSubColumnSlot(String sql, String... subPath) throws Exception {
        List<SlotDescriptor> matchingSlots = new ArrayList<>();
        List<String> expectedSubPath = ImmutableList.copyOf(subPath);
        for (OlapScanNode olapScanNode : collectOlapScanNodes(sql)) {
            for (SlotDescriptor slot : olapScanNode.getTupleDesc().getSlots()) {
                if (expectedSubPath.equals(slot.getSubColLables())) {
                    matchingSlots.add(slot);
                }
            }
        }
        Assertions.assertEquals(1, matchingSlots.size(), matchingSlots.toString());
        return matchingSlots.get(0);
    }

    private boolean scanConjunctsContainNodeType(String sql, TExprNodeType nodeType) throws Exception {
        return collectOlapScanNodes(sql).stream()
                .flatMap(scan -> scan.getConjuncts().stream())
                .flatMap(expr -> ExprToThriftVisitor.treeToThrift(expr).getNodes().stream())
                .anyMatch(node -> node.node_type == nodeType);
    }

    private void assertAllSubColumnSlotsHaveType(String sql, Type expectedType, String... subPath)
            throws Exception {
        List<SlotDescriptor> matchingSlots = new ArrayList<>();
        List<String> expectedSubPath = ImmutableList.copyOf(subPath);
        for (OlapScanNode olapScanNode : collectOlapScanNodes(sql)) {
            for (SlotDescriptor slot : olapScanNode.getTupleDesc().getSlots()) {
                if (expectedSubPath.equals(slot.getSubColLables())) {
                    matchingSlots.add(slot);
                }
            }
        }
        Assertions.assertFalse(matchingSlots.isEmpty(), sql);
        for (SlotDescriptor slot : matchingSlots) {
            if (expectedType.isVariantType()) {
                Assertions.assertTrue(slot.getType().isVariantType(), slot.toString());
            } else {
                Assertions.assertEquals(expectedType, slot.getType(), slot.toString());
            }
        }
    }

    private NereidsPlanner plan(String sql) throws Exception {
        return (NereidsPlanner) executeNereidsSql(sql).planner();
    }

    private void assertVariantSubColumnSlots(String sql, List<List<String>> expectedSubColPaths) throws Exception {
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectVariantSlots(sql);
        TreeSet<String> actualSubColPaths = new TreeSet<>();
        for (SlotDescriptor slotDescriptor : result.second) {
            List<String> subColPath = slotDescriptor.getSubColLables();
            if (subColPath == null || subColPath.isEmpty()) {
                continue;
            }
            actualSubColPaths.add(String.join(".", subColPath));
        }

        TreeSet<String> expectedSubColPathSet = new TreeSet<>();
        for (List<String> expected : expectedSubColPaths) {
            expectedSubColPathSet.add(String.join(".", expected));
        }

        Assertions.assertEquals(expectedSubColPathSet, actualSubColPaths);
    }

    private void assertPredicateAccessPathsEqual(String sql, List<ColumnAccessPath> expected) throws Exception {
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectVariantSlots(sql);
        TreeSet<ColumnAccessPath> actualSet = new TreeSet<>();
        for (SlotDescriptor slotDescriptor : result.second) {
            List<ColumnAccessPath> predicate = slotDescriptor.getPredicateAccessPaths();
            if (predicate != null) {
                actualSet.addAll(predicate);
            }
        }

        TreeSet<ColumnAccessPath> expectedSet = new TreeSet<>(expected);
        Assertions.assertEquals(expectedSet, actualSet);
    }

    private void assertAllAccessPathsContain(
            String sql, List<ColumnAccessPath> expectedContain, List<ColumnAccessPath> expectedNotContain)
            throws Exception {
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectVariantSlots(sql);
        TreeSet<ColumnAccessPath> allAccessPaths = new TreeSet<>();
        for (SlotDescriptor slotDescriptor : result.second) {
            allAccessPaths.addAll(slotDescriptor.getAllAccessPaths());
        }
        for (ColumnAccessPath accessPath : expectedContain) {
            Assertions.assertTrue(allAccessPaths.contains(accessPath));
        }
        for (ColumnAccessPath accessPath : expectedNotContain) {
            Assertions.assertFalse(allAccessPaths.contains(accessPath));
        }
    }

    private ColumnAccessPath path(String... path) {
        return ColumnAccessPath.data(ImmutableList.copyOf(path));
    }
}
