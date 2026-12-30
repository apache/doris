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

import org.apache.doris.nereids.datasets.ssb.SSBTestBase;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.processor.post.PlanPostProcessors;
import org.apache.doris.nereids.processor.post.RuntimeFilterContext;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.RuntimeFilter;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TRuntimeFilterDesc;
import org.apache.doris.thrift.TRuntimeFilterType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

class RuntimeFilterWaitTest extends SSBTestBase {
    // customer -> lineorder -> {supplier, dates} -> customer. The string functions
    // prevent reverse filters on supplier and dates. Only customer has a static predicate.
    private static final String OVERLAPPING_CYCLES =
            "select * from part join customer on p_partkey = c_custkey"
                    + " join supplier on c_city = upper(s_city)"
                    + " join dates on c_nation = upper(d_month)"
                    + " join lineorder on c_custkey = lo_custkey and s_suppkey = lo_suppkey"
                    + " and d_datekey = lo_orderdate where c_region = 'ASIA'";

    @Override
    protected void runBeforeAll() throws Exception {
        super.runBeforeAll();
        SessionVariable session = connectContext.getSessionVariable();
        session.setRuntimeFilterMode("GLOBAL");
        session.setRuntimeFilterType(TRuntimeFilterType.IN.getValue());
        session.setDisableJoinReorder(true);
        session.setEnableRuntimeFilterPrune(false);
        session.enableDecoupledRuntimeFilter = true;
        session.minDecoupledRfTargetRows = 0;
        session.expandRuntimeFilterByInnerJoin = false;
    }

    private RuntimeFilterContext plan(String sql) {
        PlanChecker checker = PlanChecker.from(connectContext).analyze(sql).rewrite().optimize();
        PhysicalPlan plan = new PlanPostProcessors(checker.getCascadesContext()).process(checker.getBestPlanTree());
        RuntimeFilterContext context = checker.getCascadesContext().getRuntimeFilterContext();
        new PhysicalPlanTranslator(new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(plan);
        return context;
    }

    private RuntimeFilter filterFor(RuntimeFilterContext context, String target) {
        List<RuntimeFilter> filters = context.getNereidsRuntimeFilter();
        List<RuntimeFilter> matches = filters.stream()
                .filter(rf -> rf.getTargetSlot().getName().equals(target)).collect(Collectors.toList());
        Assertions.assertEquals(1, matches.size(), () -> target + " in " + filters);
        return matches.get(0);
    }

    private void checkWait(RuntimeFilterContext context, String target, boolean wait) {
        RuntimeFilter rf = filterFor(context, target);
        Assertions.assertEquals(wait, !rf.isNonBlocking(), target);
        TRuntimeFilterDesc desc = context.getScanNodeOfLegacyRuntimeFilterTarget()
                .get(rf.getTargetSlot()).treeToThrift().getNodes().get(0).getRuntimeFilters().stream()
                .filter(filter -> filter.getFilterId() == rf.getId().asInt()).findFirst().get();
        Assertions.assertTrue(desc.isSetWaitTimeMs(), target);
        Assertions.assertEquals(wait, desc.getWaitTimeMs() > 0, target);
    }

    @Test
    void testOverlappingCyclesWithoutStatistics() {
        RuntimeFilterContext context = plan(OVERLAPPING_CYCLES);
        checkWait(context, "lo_custkey", true);
        checkWait(context, "s_suppkey", true);
        checkWait(context, "d_datekey", true);
        checkWait(context, "c_custkey", false);
        checkWait(context, "c_city", false);
        checkWait(context, "c_nation", false);
        checkWait(context, "p_partkey", true);
    }

    @Test
    void testPreferFilteredIntermediateBuild() {
        // With a predicate on supplier as well, prefer supplier -> customer over lineorder -> supplier.
        RuntimeFilterContext context = plan("select * from part join customer on p_partkey = c_custkey"
                + " join supplier on c_city = upper(s_city)"
                + " join lineorder on c_custkey = lo_custkey and s_city = upper(lo_shipmode)"
                + " where c_region = 'ASIA' and s_region = 'ASIA'");
        checkWait(context, "lo_custkey", true);
        checkWait(context, "c_custkey", false);
        checkWait(context, "c_city", true);
        checkWait(context, "s_city", false);
    }

    @Test
    void testIgnoredReverseFilterDoesNotBlockOtherWaits() {
        RuntimeFilter reverse = filterFor(plan(OVERLAPPING_CYCLES), "lo_custkey");
        SessionVariable session = connectContext.getSessionVariable();
        String previous = session.ignoreRuntimeFilterIds;
        try {
            session.setIgnoreRuntimeFilterIds(String.valueOf(reverse.getId().asInt()));
            RuntimeFilterContext context = plan(OVERLAPPING_CYCLES);
            checkWait(context, "c_city", true);
            checkWait(context, "c_nation", true);
        } finally {
            session.setIgnoreRuntimeFilterIds(previous);
        }
    }

    @Test
    void testKeepAcyclicWaitOnFilteredTarget() {
        RuntimeFilterContext context = plan("select * from part join customer on p_partkey = c_custkey"
                + " join supplier on c_city = upper(s_city)"
                + " join lineorder on c_custkey = lo_custkey where c_region = 'ASIA'");
        checkWait(context, "lo_custkey", true);
        checkWait(context, "c_custkey", false);
        checkWait(context, "c_city", true);
        checkWait(context, "p_partkey", true);
    }
}
