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

package org.apache.doris.nereids.glue.translator;

import org.apache.doris.analysis.ExplainOptions;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.AggregationNode;
import org.apache.doris.planner.AnalyticEvalNode;
import org.apache.doris.planner.BucketedAggregationNode;
import org.apache.doris.planner.ExchangeNode;
import org.apache.doris.planner.HashJoinNode;
import org.apache.doris.planner.LocalExchangeNode;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.planner.Planner;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TBucketedAggregationNode;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class BucketedAggregateTranslatorTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        // The test backend reports a single pipeline executor, which makes every query a single
        // execution instance, and the regulator never bans a one-phase aggregate then. Run with
        // several instances so that the bucketed exemption of that ban is what the tests see.
        connectContext.getSessionVariable().parallelPipelineTaskNum = 8;
        createDatabase("bucketed_aggregate_translator_test");
        createTable("CREATE TABLE bucketed_aggregate_translator_test.agg_group_concat_table ("
                + "kint INT NOT NULL, kbint INT NOT NULL, kstr STRING NOT NULL) "
                + "DISTRIBUTED BY HASH(kint) BUCKETS 4 "
                + "PROPERTIES('replication_num' = '1')");
        createFunction("CREATE AGGREGATE FUNCTION bucketed_aggregate_translator_test.py_udaf_sum(INT) "
                + "RETURNS BIGINT PROPERTIES('type'='PYTHON_UDF', 'symbol'='SumUdaf', "
                + "'runtime_version'='3.10.2')");
    }

    @Test
    public void testPythonUdafIsNotFusedIntoBucketedAggregation() throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        try {
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;

            // agg_phase=0 lets the optimizer choose the plan; agg_phase=1 forces the
            // one-phase plan, so only the translator fusion gate can reject the UDAF.
            for (int aggPhase : new int[] {0, 1}) {
                sessionVariable.aggPhase = aggPhase;
                // A builtin aggregate on the same shape is fused, so the UDAF cases below
                // are rejected because of the UDAF rather than the plan shape.
                Assertions.assertFalse(collectBucketedAggregationNodes("sum(kint)").isEmpty());
                assertUsesRegularAggregation(
                        "bucketed_aggregate_translator_test.py_udaf_sum(kint)");
                assertUsesRegularAggregation(
                        "sum(kint), bucketed_aggregate_translator_test.py_udaf_sum(kint)");
            }
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
        }
    }

    @Test
    public void testAggregateOrderByIsNotFusedIntoBucketedAggregation() throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        boolean oldUseOnePhaseAggForGroupConcatWithOrder =
                sessionVariable.useOnePhaseAggForGroupConcatWithOrder;
        try {
            sessionVariable.aggPhase = 1;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;
            sessionVariable.useOnePhaseAggForGroupConcatWithOrder = false;

            assertUsesRegularAggregation("group_concat(kstr ORDER BY kint)");
            assertUsesRegularAggregation("multi_distinct_group_concat(kstr ORDER BY kint)");
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
            sessionVariable.useOnePhaseAggForGroupConcatWithOrder =
                    oldUseOnePhaseAggForGroupConcatWithOrder;
        }
    }

    @Test
    public void testSpillKeepsRegularAggregation() throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        boolean oldEnableSpill = sessionVariable.enableSpill;
        boolean oldEnableForceSpill = sessionVariable.enableForceSpill;
        try {
            sessionVariable.aggPhase = 1;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;
            sessionVariable.enableSpill = false;
            sessionVariable.enableForceSpill = false;
            Assertions.assertFalse(collectBucketedAggregationNodes("sum(kint)").isEmpty());

            // Bucketed agg cannot spill, so the spillable regular aggregation must be kept.
            sessionVariable.enableSpill = true;
            assertUsesRegularAggregation("sum(kint)");
            sessionVariable.enableSpill = false;
            sessionVariable.enableForceSpill = true;
            assertUsesRegularAggregation("sum(kint)");
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
            sessionVariable.enableSpill = oldEnableSpill;
            sessionVariable.enableForceSpill = oldEnableForceSpill;
        }
    }

    @Test
    public void testQueryCacheKeepsRegularAggregation() throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        boolean oldEnableSpill = sessionVariable.enableSpill;
        boolean oldEnableForceSpill = sessionVariable.enableForceSpill;
        boolean oldEnableQueryCache = sessionVariable.getEnableQueryCache();
        try {
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;
            sessionVariable.enableSpill = false;
            sessionVariable.enableForceSpill = false;
            sessionVariable.setEnableQueryCache(false);
            Assertions.assertFalse(collectBucketedAggregationNodes("sum(kint)").isEmpty());

            // The query cache point is the LOCAL AggregationNode above the scan, which the
            // fused bucketed aggregation does not have.
            sessionVariable.setEnableQueryCache(true);
            Planner planner = planAggregate("sum(kint)");
            Assertions.assertTrue(collectNodes(planner, BucketedAggregationNode.class).isEmpty());
            List<AggregationNode> aggregationNodes = collectNodes(planner, AggregationNode.class);
            Assertions.assertTrue(aggregationNodes.stream()
                    .anyMatch(node -> node.isQueryCacheCandidate()));
        } finally {
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
            sessionVariable.enableSpill = oldEnableSpill;
            sessionVariable.enableForceSpill = oldEnableForceSpill;
            sessionVariable.setEnableQueryCache(oldEnableQueryCache);
        }
    }

    @Test
    public void testMixedDistinctDedupAggregateIsNotPlannedAsBucketed() throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        try {
            // Let the optimizer choose between the one-phase and the multi-phase plans.
            sessionVariable.aggPhase = 0;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;

            // The dedup aggregate of a mixed DISTINCT / non-DISTINCT query is a one-phase
            // GLOBAL INPUT_TO_RESULT aggregate whose non-distinct functions are partial, so
            // the translator never fuses it. The regulator and the cost model must treat it
            // the same way: neither exempt its one-phase-with-distribute shape from the ban
            // nor discount its cost, otherwise the plan would exchange raw scan rows instead
            // of deduplicating locally before the exchange.
            Planner planner = planAggregate("stddev_pop(distinct kint), sum(kbint)");
            Assertions.assertTrue(collectNodes(planner, BucketedAggregationNode.class).isEmpty());
            for (ExchangeNode exchange : collectNodes(planner, ExchangeNode.class)) {
                Assertions.assertFalse(inputOf(exchange) instanceof OlapScanNode,
                        "raw scan rows must not be exchanged: "
                                + planner.getExplainString(new ExplainOptions(false, false, false)));
            }
            Assertions.assertTrue(collectNodes(planner, AggregationNode.class).stream()
                    .anyMatch(node -> inputOf(node) instanceof OlapScanNode));

            // A fusible aggregate on the same shape is still fused.
            Assertions.assertFalse(collectBucketedAggregationNodes("sum(kint)").isEmpty());
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
        }
    }

    @Test
    public void testAggregateBelowJoinExchangeIsFusedIntoBucketedAggregation() throws Exception {
        // The join key is the aggregate output s, so the shuffle join enforces a hash exchange
        // above the one-phase aggregate. That exchange keeps the aggregate's scan in a fragment
        // of its own, so the fragment-merging join above must not stop the fusion below it;
        // otherwise the plan pays for the raw-row exchange below a regular aggregate and for
        // the enforcer exchange above it, while the cost model already granted the discount.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        try {
            sessionVariable.aggPhase = 1;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;

            Planner planner = getSQLPlanner("SELECT a.kbint, a.s, b.kint"
                    + " FROM (SELECT kbint, sum(kint) AS s"
                    + " FROM bucketed_aggregate_translator_test.agg_group_concat_table GROUP BY kbint) a"
                    + " JOIN [shuffle] bucketed_aggregate_translator_test.agg_group_concat_table b"
                    + " ON a.s = b.kbint");
            String explain = explain(planner);
            List<BucketedAggregationNode> bucketedNodes = collectNodes(planner, BucketedAggregationNode.class);
            Assertions.assertEquals(1, bucketedNodes.size(), explain);
            Assertions.assertTrue(collectNodes(planner, AggregationNode.class).isEmpty(), explain);
            List<HashJoinNode> joinNodes = collectNodes(planner, HashJoinNode.class);
            Assertions.assertEquals(1, joinNodes.size(), explain);
            // The fused aggregate stays in its own fragment and feeds the join through the exchange.
            PlanFragment fusedFragment = bucketedNodes.get(0).getFragment();
            Assertions.assertNotSame(joinNodes.get(0).getFragment(), fusedFragment, explain);
            Assertions.assertTrue(fusedFragment.getDestNode() instanceof ExchangeNode, explain);
            assertAtMostOneOlapScanPerFragment(planner);
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
        }
    }

    @Test
    public void testJoinOnGroupKeyConsumesRegularAggregateWithoutExtraExchange() throws Exception {
        // The join key is the GROUP BY key. The enforcer distribute below the aggregate has
        // shuffle type EXECUTION_BUCKETED (EnforceMissingPropertiesHelper), so the output
        // property deriver keeps that hash property instead of ANY: the join consumes the
        // aggregate directly, no exchange is enforced above it, and the translator keeps the
        // regular aggregate because the join would otherwise absorb the fused scan.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        try {
            sessionVariable.aggPhase = 1;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;

            Planner planner = getSQLPlanner("SELECT a.kbint, a.s, b.kint"
                    + " FROM (SELECT kbint, sum(kint) AS s"
                    + " FROM bucketed_aggregate_translator_test.agg_group_concat_table GROUP BY kbint) a"
                    + " JOIN [shuffle] bucketed_aggregate_translator_test.agg_group_concat_table b"
                    + " ON a.kbint = b.kint");
            String explain = explain(planner);
            Assertions.assertTrue(collectNodes(planner, BucketedAggregationNode.class).isEmpty(), explain);
            List<AggregationNode> aggregationNodes = collectNodes(planner, AggregationNode.class);
            Assertions.assertEquals(1, aggregationNodes.size(), explain);
            List<HashJoinNode> joinNodes = collectNodes(planner, HashJoinNode.class);
            Assertions.assertEquals(1, joinNodes.size(), explain);
            // The aggregate output is consumed in the join's fragment: no extra exchange between them.
            Assertions.assertSame(joinNodes.get(0).getFragment(), aggregationNodes.get(0).getFragment(), explain);
            Assertions.assertSame(aggregationNodes.get(0), inputOf(joinNodes.get(0)), explain);
            assertAtMostOneOlapScanPerFragment(planner);
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
        }
    }

    @Test
    public void testSetOperationChildAggregateKeepsOneOlapScanPerFragment() throws Exception {
        // A union absorbs the plan trees of its children's fragments. An aggregate that the
        // union consumes without an exchange in between must therefore keep its own exchange
        // (no fusion), so that no fragment ends up with two olap scans.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        try {
            sessionVariable.aggPhase = 1;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;

            Planner planner = getSQLPlanner("SELECT kbint, sum(kint)"
                    + " FROM bucketed_aggregate_translator_test.agg_group_concat_table GROUP BY kbint"
                    + " UNION ALL SELECT kbint, max(kint)"
                    + " FROM bucketed_aggregate_translator_test.agg_group_concat_table GROUP BY kbint");
            String explain = explain(planner);
            Assertions.assertEquals(2, collectNodes(planner, AggregationNode.class).size()
                    + collectNodes(planner, BucketedAggregationNode.class).size(), explain);
            assertAtMostOneOlapScanPerFragment(planner);
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
        }
    }

    @Test
    public void testParentKeyShuffledAggregateIsNotExemptedAsBucketed() throws Exception {
        // The window partitions by kbint, a strict subset of the GROUP BY keys, so with
        // agg_shuffle_use_parent_key the aggregate also asks its child for HASH(kbint). That
        // distribution satisfies the window without an exchange above the aggregate, but the
        // translator only fuses an aggregate whose distribute child hashes exactly the GROUP BY
        // keys. The parent-key alternative is therefore a regular one-phase aggregate over a
        // raw-row exchange, and the regulator must keep banning it instead of exempting it as a
        // bucketed candidate; otherwise it wins with the bucketed cost discount and without the
        // exchange above the aggregate.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        boolean oldAggShuffleUseParentKey = sessionVariable.aggShuffleUseParentKey;
        double oldCboNetWeight = sessionVariable.getCboNetWeight();
        try {
            // Let the optimizer choose between the one-phase and the two-phase plans.
            sessionVariable.aggPhase = 0;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;
            sessionVariable.aggShuffleUseParentKey = true;

            String sql = "SELECT kbint, kstr, s, sum(s) OVER (PARTITION BY kbint)"
                    + " FROM (SELECT kbint, kstr, sum(kint) AS s"
                    + " FROM bucketed_aggregate_translator_test.agg_group_concat_table"
                    + " GROUP BY kbint, kstr) a";
            // The full-key alternative is the one the translator fuses.
            assertFusedBelowWindowExchange(getSQLPlanner(sql));

            // The ban does not depend on the cost: an expensive network makes the exchange
            // above the fused aggregate dearer, which favors the parent-key alternative.
            sessionVariable.setCboNetWeight(100);
            assertFusedBelowWindowExchange(getSQLPlanner(sql));
            sessionVariable.setCboNetWeight(oldCboNetWeight);

            // Without the parent-key request only the full-key alternative exists: same plan.
            sessionVariable.aggShuffleUseParentKey = false;
            assertFusedBelowWindowExchange(getSQLPlanner(sql));
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
            sessionVariable.aggShuffleUseParentKey = oldAggShuffleUseParentKey;
            sessionVariable.setCboNetWeight(oldCboNetWeight);
        }
    }

    @Test
    public void testAggregateOverNestedAggregateIsNotExemptedAsBucketed() throws Exception {
        // sum(max()) cannot be merged into one aggregate, and the inner aggregate is not
        // distributed by the outer GROUP BY key, so the one-phase outer aggregate needs a
        // distribute on exactly its GROUP BY key. The translator only fuses an aggregate whose
        // distribute reads a single olap scan pipeline, so over the inner aggregate it stays a
        // regular aggregate behind an exchange of every inner row. The regulator must keep
        // banning that shape and the cost model must not discount it; the outer aggregate
        // then either pre-aggregates before its exchange or needs no exchange at all.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        boolean oldAggShuffleUseParentKey = sessionVariable.aggShuffleUseParentKey;
        try {
            // Let the optimizer choose between the one-phase and the two-phase plans.
            sessionVariable.aggPhase = 0;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;

            String sql = "SELECT kbint, sum(m) FROM (SELECT kbint, kstr, max(kint) AS m"
                    + " FROM bucketed_aggregate_translator_test.agg_group_concat_table"
                    + " GROUP BY kbint, kstr) a GROUP BY kbint";
            for (boolean aggShuffleUseParentKey : new boolean[] {true, false}) {
                sessionVariable.aggShuffleUseParentKey = aggShuffleUseParentKey;
                Planner planner = getSQLPlanner(sql);
                assertNoOnePhaseAggregateOverExchange(planner);
                assertNoRawScanExchange(planner);
            }
            // Without the parent-key request the inner aggregate can only shuffle by its own
            // keys, which is the single olap scan pipeline the translator fuses.
            Planner planner = getSQLPlanner(sql);
            String explain = explain(planner);
            List<BucketedAggregationNode> bucketedNodes = collectNodes(planner, BucketedAggregationNode.class);
            Assertions.assertEquals(1, bucketedNodes.size(), explain);
            Assertions.assertTrue(inputOf(bucketedNodes.get(0)) instanceof OlapScanNode, explain);
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
            sessionVariable.aggShuffleUseParentKey = oldAggShuffleUseParentKey;
        }
    }

    @Test
    public void testAggregateOverProjectedCteConsumerIsNotExemptedAsBucketed() throws Exception {
        // The CTE is consumed twice, so it is materialized, and the aggregate reads its
        // consumer through a project. The regulator only lets a one-phase aggregate shuffle
        // the rows of a CTE consumer that is the direct input of the distribute; with the
        // project in between the shape used to fall into the bucketed exemption, although the
        // translator never fuses an aggregate over a CTE consumer. It must stay banned, so the
        // aggregate pre-aggregates before its exchange.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        try {
            // Let the optimizer choose between the one-phase and the two-phase plans.
            sessionVariable.aggPhase = 0;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;

            Planner planner = getSQLPlanner("WITH c AS (SELECT kbint, kint"
                    + " FROM bucketed_aggregate_translator_test.agg_group_concat_table)"
                    + " SELECT k2, sum(x) FROM (SELECT kbint + 1 AS k2, kint AS x FROM c) p GROUP BY k2"
                    + " UNION ALL SELECT kbint, kint FROM c");
            assertTwoPhaseRegularAggregation(planner);
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
        }
    }

    @Test
    public void testOnlyFusedAggregateGetsBucketedCostDiscount() throws Exception {
        // The cost model discounts the aggregate that the translator fuses. An aggregate that
        // stays a regular one must cost the same whether bucketed aggregation is enabled or
        // not, otherwise the discount would favor it over the plans it competes with.
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        try {
            sessionVariable.aggPhase = 0;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;

            String table = "bucketed_aggregate_translator_test.agg_group_concat_table";
            // Fused: the distribute on the GROUP BY key reads the olap scan.
            String fusedSql = "SELECT kbint, sum(kint) FROM " + table + " GROUP BY kbint";
            // Not fused: the one-phase aggregate shuffles the rows of a CTE consumer, which the
            // regulator has always allowed for a consumer that is the distribute's direct input.
            String cteConsumerSql = "WITH c AS (SELECT kbint, kint FROM " + table + ")"
                    + " SELECT kbint, sum(kint) FROM c GROUP BY kbint UNION ALL SELECT kbint, kint FROM c";
            // Not fused: the table is bucketed by the GROUP BY key, so there is no distribute.
            String bucketKeySql = "SELECT kint, sum(kbint) FROM " + table + " GROUP BY kint";

            sessionVariable.enableBucketedHashAgg = false;
            double fusedSqlRegularCost = bestPlanCost(fusedSql);
            double cteConsumerRegularCost = bestPlanCost(cteConsumerSql);
            double bucketKeyRegularCost = bestPlanCost(bucketKeySql);

            sessionVariable.enableBucketedHashAgg = true;
            Assertions.assertEquals(1, collectNodes(getSQLPlanner(fusedSql), BucketedAggregationNode.class).size());
            Assertions.assertTrue(bestPlanCost(fusedSql) < fusedSqlRegularCost);
            Assertions.assertTrue(collectNodes(getSQLPlanner(cteConsumerSql), BucketedAggregationNode.class).isEmpty());
            Assertions.assertEquals(cteConsumerRegularCost, bestPlanCost(cteConsumerSql), 1e-6);
            Assertions.assertTrue(collectNodes(getSQLPlanner(bucketKeySql), BucketedAggregationNode.class).isEmpty());
            Assertions.assertEquals(bucketKeyRegularCost, bestPlanCost(bucketKeySql), 1e-6);
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
        }
    }

    /** Returns the cost of the plan the optimizer chooses for the query. */
    private double bestPlanCost(String sql) {
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().optimize();
        return checker.getCascadesContext().getMemo().getRoot()
                .getLowestCostPlan(PhysicalProperties.GATHER).get().first.getValue();
    }

    /** Asserts that the only aggregate of the plan is a regular two-phase aggregate. */
    private void assertTwoPhaseRegularAggregation(Planner planner) {
        String explain = explain(planner);
        Assertions.assertTrue(collectNodes(planner, BucketedAggregationNode.class).isEmpty(), explain);
        List<AggregationNode> aggregationNodes = collectNodes(planner, AggregationNode.class);
        Assertions.assertEquals(2, aggregationNodes.size(), explain);
        // The global phase reads the local phase through the exchange.
        Assertions.assertEquals(1, aggregationNodes.stream()
                .filter(node -> inputOf(node) instanceof ExchangeNode
                        && inputOf(inputOf(node)) instanceof AggregationNode).count(), explain);
    }

    /**
     * Asserts that every aggregate reading an exchange is fed by its own local phase, i.e. no
     * one-phase aggregate has all its input rows shuffled to it. A one-phase GLOBAL aggregate
     * over an exchange is translated with the merge phase too, so the phase cannot tell them
     * apart.
     */
    private void assertNoOnePhaseAggregateOverExchange(Planner planner) {
        for (AggregationNode aggregationNode : collectNodes(planner, AggregationNode.class)) {
            if (inputOf(aggregationNode) instanceof ExchangeNode) {
                Assertions.assertTrue(inputOf(inputOf(aggregationNode)) instanceof AggregationNode,
                        "one-phase aggregate over an exchange: " + explain(planner));
            }
        }
    }

    /**
     * Asserts the plan Window <- Exchange <- BucketedAggregation <- OlapScan: the aggregate is
     * fused, and because a fused aggregate is not distributed by the window's partition key the
     * window is fed through an exchange.
     */
    private void assertFusedBelowWindowExchange(Planner planner) {
        String explain = explain(planner);
        Assertions.assertEquals(1, collectNodes(planner, AnalyticEvalNode.class).size(), explain);
        assertNoRawScanExchange(planner);
        List<BucketedAggregationNode> bucketedNodes = collectNodes(planner, BucketedAggregationNode.class);
        Assertions.assertEquals(1, bucketedNodes.size(), explain);
        Assertions.assertTrue(collectNodes(planner, AggregationNode.class).isEmpty(), explain);
        Assertions.assertTrue(inputOf(bucketedNodes.get(0)) instanceof OlapScanNode, explain);
        Assertions.assertTrue(bucketedNodes.get(0).getFragment().getDestNode() instanceof ExchangeNode, explain);
    }

    private void assertNoRawScanExchange(Planner planner) {
        for (ExchangeNode exchange : collectNodes(planner, ExchangeNode.class)) {
            Assertions.assertFalse(inputOf(exchange) instanceof OlapScanNode,
                    "raw scan rows must not be exchanged: " + explain(planner));
        }
    }

    /**
     * The scan assignment rejects a fragment with several olap scans unless they belong to a
     * colocate or bucket shuffle join, so bucketed fusion must never hand a scan over to a
     * fragment-merging node. Exchange nodes are fragment boundaries and are not descended.
     */
    private void assertAtMostOneOlapScanPerFragment(Planner planner) {
        for (PlanFragment fragment : planner.getFragments()) {
            PlanNode root = fragment.getPlanRoot();
            if (root != null) {
                Assertions.assertTrue(countOlapScansInFragment(root) <= 1,
                        "fragment " + fragment.getId() + " has more than one olap scan: " + explain(planner));
            }
        }
    }

    private static int countOlapScansInFragment(PlanNode node) {
        if (node instanceof ExchangeNode) {
            return 0;
        }
        int count = node instanceof OlapScanNode ? 1 : 0;
        for (PlanNode child : node.getChildren()) {
            count += countOlapScansInFragment(child);
        }
        return count;
    }

    // Local exchanges change parallelism within a fragment, not the aggregate/scan shape under test.
    private static PlanNode inputOf(PlanNode node) {
        PlanNode input = node.getChild(0);
        while (input instanceof LocalExchangeNode) {
            input = input.getChild(0);
        }
        return input;
    }

    private String explain(Planner planner) {
        return planner.getFragments().stream()
                .map(fragment -> fragment.getExplainString(TExplainLevel.NORMAL))
                .collect(Collectors.joining("\n"));
    }

    @Test
    public void testConfiguredBucketCountIsCapturedInPlan() throws Exception {
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        int oldAggPhase = sessionVariable.aggPhase;
        int oldBeNumberForTest = sessionVariable.getBeNumberForTest();
        int oldParallelPipelineTaskNum = sessionVariable.parallelPipelineTaskNum;
        int oldBucketedAggNumBuckets = sessionVariable.bucketedAggNumBuckets;
        boolean oldEnableAdaptive = sessionVariable.enableAdaptiveBucketedAgg;
        int oldFreezeThreshold = sessionVariable.bucketedAggFreezeThreshold;
        long oldBucketedAggMinInputRows = sessionVariable.bucketedAggMinInputRows;
        long oldBucketedAggMaxGroupKeys = sessionVariable.bucketedAggMaxGroupKeys;
        double oldBucketedAggHighCardThreshold = sessionVariable.bucketedAggHighCardThreshold;
        boolean oldEnableBucketedHashAgg = sessionVariable.enableBucketedHashAgg;
        try {
            sessionVariable.aggPhase = 1;
            sessionVariable.setBeNumberForTest(1);
            sessionVariable.bucketedAggMinInputRows = 0;
            sessionVariable.bucketedAggMaxGroupKeys = 0;
            sessionVariable.bucketedAggHighCardThreshold = 1.0;
            sessionVariable.enableBucketedHashAgg = true;
            for (int parallelism : new int[] {1, 4}) {
                sessionVariable.parallelPipelineTaskNum = parallelism;
                for (int numBuckets : new int[] {0, 1, 16, 256}) {
                    sessionVariable.bucketedAggNumBuckets = numBuckets;
                    boolean adaptive = numBuckets != 1;
                    int threshold = numBuckets == 0 ? new SessionVariable().bucketedAggFreezeThreshold
                            : (numBuckets == 16 ? 0 : 448);
                    sessionVariable.enableAdaptiveBucketedAgg = adaptive;
                    sessionVariable.bucketedAggFreezeThreshold = threshold;
                    List<BucketedAggregationNode> nodes = collectBucketedAggregationNodes("sum(kint)");
                    Assertions.assertEquals(1, nodes.size());
                    BucketedAggregationNode node = nodes.get(0);
                    // Serialization must use the plan's captured value, even if the session changes later.
                    sessionVariable.bucketedAggNumBuckets = numBuckets == 256 ? 0 : 256;
                    sessionVariable.enableAdaptiveBucketedAgg = !adaptive;
                    sessionVariable.bucketedAggFreezeThreshold = 123;
                    TBucketedAggregationNode thriftNode = node.treeToThrift().getNodes().get(0).getBucketedAggNode();
                    Assertions.assertTrue(thriftNode.isSetEnableAdaptive());
                    Assertions.assertEquals(adaptive, thriftNode.isEnableAdaptive());
                    boolean frozen = adaptive && threshold > 0;
                    Assertions.assertEquals(frozen, thriftNode.isSetFreezeThreshold());
                    Assertions.assertEquals(frozen ? threshold : 0, thriftNode.getFreezeThreshold());
                    String explain = node.getNodeExplainString("", TExplainLevel.NORMAL);
                    Assertions.assertEquals(frozen, explain.contains("freeze threshold: "));
                    if (frozen) {
                        Assertions.assertTrue(explain.contains("freeze threshold: " + threshold + "\n"));
                    }
                    Assertions.assertEquals(adaptive, node.getNodeExplainString("", TExplainLevel.NORMAL)
                            .contains("adaptive aggregation: enabled"));
                    Assertions.assertTrue(thriftNode.isSetNumBuckets());
                    Assertions.assertEquals(numBuckets, thriftNode.getNumBuckets());
                    String expected = "buckets: " + (numBuckets == 0 ? "auto" : Integer.toString(numBuckets)) + "\n";
                    Assertions.assertTrue(node.getNodeExplainString("", TExplainLevel.NORMAL).contains(expected));
                    Assertions.assertTrue(node.getNodeExplainString("", TExplainLevel.BRIEF).contains(expected));
                }
            }
        } finally {
            sessionVariable.aggPhase = oldAggPhase;
            sessionVariable.setBeNumberForTest(oldBeNumberForTest);
            sessionVariable.parallelPipelineTaskNum = oldParallelPipelineTaskNum;
            sessionVariable.bucketedAggNumBuckets = oldBucketedAggNumBuckets;
            sessionVariable.enableAdaptiveBucketedAgg = oldEnableAdaptive;
            sessionVariable.bucketedAggFreezeThreshold = oldFreezeThreshold;
            sessionVariable.bucketedAggMinInputRows = oldBucketedAggMinInputRows;
            sessionVariable.bucketedAggMaxGroupKeys = oldBucketedAggMaxGroupKeys;
            sessionVariable.bucketedAggHighCardThreshold = oldBucketedAggHighCardThreshold;
            sessionVariable.enableBucketedHashAgg = oldEnableBucketedHashAgg;
        }
    }

    private void assertUsesRegularAggregation(String aggregateFunction) throws Exception {
        Planner planner = planAggregate(aggregateFunction);
        Assertions.assertTrue(collectNodes(planner, BucketedAggregationNode.class).isEmpty());
        Assertions.assertFalse(collectNodes(planner, AggregationNode.class).isEmpty());
    }

    private List<BucketedAggregationNode> collectBucketedAggregationNodes(String aggregateFunction)
            throws Exception {
        return collectNodes(planAggregate(aggregateFunction), BucketedAggregationNode.class);
    }

    private Planner planAggregate(String aggregateFunction) throws Exception {
        return getSQLPlanner("SELECT " + aggregateFunction
                + " FROM bucketed_aggregate_translator_test.agg_group_concat_table GROUP BY kbint");
    }

    /**
     * Collects every node of the given type once. The fragments returned by the planner form a
     * tree, so a plain collect over all fragment roots would count an inner node repeatedly.
     */
    private <T extends PlanNode> List<T> collectNodes(Planner planner, Class<T> nodeClass) {
        Set<PlanNode> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        List<T> nodes = Lists.newArrayList();
        for (PlanFragment fragment : planner.getFragments()) {
            PlanNode root = fragment.getPlanRoot();
            if (root == null) {
                continue;
            }
            List<T> found = Lists.newArrayList();
            root.collect(nodeClass, found);
            for (T node : found) {
                if (seen.add(node)) {
                    nodes.add(node);
                }
            }
        }
        return nodes;
    }
}
