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

package org.apache.doris.nereids.processor.post;

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.processor.post.materialize.LazyMaterializeTopN;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.util.GroupJoinFusionUtils;
import org.apache.doris.nereids.util.MoreFieldsThread;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TRuntimeFilterMode;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableList.Builder;

import java.util.List;
import java.util.Objects;

/**
 * PlanPostprocessors: after copy out the plan from the memo, we use this rewriter to rewrite plan by visitor.
 */
public class PlanPostProcessors {
    private final CascadesContext cascadesContext;

    public PlanPostProcessors(CascadesContext cascadesContext) {
        this.cascadesContext = Objects.requireNonNull(cascadesContext, "cascadesContext can not be null");
    }

    /**
     * post process
     *
     * @param physicalPlan input plan
     * @return physical plan
     */
    public PhysicalPlan process(PhysicalPlan physicalPlan) {
        return MoreFieldsThread.keepFunctionSignature(() -> {
            PhysicalPlan resultPlan = physicalPlan;
            for (PlanPostProcessor processor : getProcessors()) {
                resultPlan = (PhysicalPlan) processor.processRoot(resultPlan, cascadesContext);
            }
            return resultPlan;
        });
    }

    /**
     * get processors
     */
    public List<PlanPostProcessor> getProcessors() {
        // add processor if we need
        Builder<PlanPostProcessor> builder = ImmutableList.builder();
        builder.add(new PushDownFilterThroughProject());
        builder.add(new PrunePartitionPredicate());
        builder.add(new AddMonotonicFunctionPruningPredicates());
        builder.add(new RemoveUselessProjectPostProcessor());
        builder.add(new ShuffleKeyPruner());
        builder.add(new RecomputeLogicalPropertiesProcessor());
        /*
         1. LazyMaterializeTopN should be applied before MergeProjectPostProcessor
         2. LazyMaterializeTopN should be applied after RecomputeLogicalPropertiesProcessor
         PhysicalLazyMaterialize.materializedSlots should be subsequence of topN.getOutput().
         3. LazyMaterializeTopN runs even when topn_lazy_materialization_threshold disables it for tables: for a
         TopN over a search table function, the search's connector decides whether its columns are fetched late.
         */
        builder.add(new LazyMaterializeTopN());
        builder.add(new MergeProjectPostProcessor());

        if (cascadesContext.getConnectContext().getSessionVariable().enableAggregateCse) {
            builder.add(new ProjectAggregateExpressionsForCse());
        }
        builder.add(new CommonSubExpressionOpt());
        // DO NOT replace PLAN NODE from here
        if (cascadesContext.getConnectContext().getSessionVariable().pushTopnToAgg) {
            builder.add(new PushTopnToAgg());
        }
        builder.add(new TopNScanOpt());
        builder.add(new FragmentProcessor());
        // Align the equi-join conjunct order of group-join-fusable aggregates with their GROUP BY
        // key order. Registered only when GroupJoin fusion is enabled: it must run before runtime
        // filters are generated (and the plan is translated) - runtime-filter expr_order indexes
        // the join's conjunct list, so it must observe the final order, and the GroupJoin fusion
        // gate relies on the alignment as well. When the switch is off the plan must stay
        // untouched, so the processor is not even added. Fusion also requires the Nereids
        // distribute planner (see maybeTranslateToGroupJoin) and a cluster that can execute
        // GROUP_JOIN_NODE, so those modes keep the plan untouched as well.
        boolean groupJoinFusionEnabled = cascadesContext.getConnectContext().getSessionVariable()
                .isEnableGroupJoinFusion()
                && cascadesContext.getConnectContext().getSessionVariable()
                        .isEnableNereidsDistributePlanner()
                && GroupJoinFusionUtils.isSupportedByCluster(cascadesContext.getConnectContext());
        if (groupJoinFusionEnabled) {
            builder.add(new AlignGroupJoinConjunctOrder());
        }
        if (!cascadesContext.getConnectContext().getSessionVariable().getRuntimeFilterMode()
                        .toUpperCase().equals(TRuntimeFilterMode.OFF.name())) {
            builder.add(new RegisterParent());
            builder.add(new org.apache.doris.nereids.processor.post.RuntimeFilterGenerator());
            if (ConnectContext.get().getSessionVariable().enableRuntimeFilterPrune) {
                builder.add(new RuntimeFilterPruner());
                if (ConnectContext.get().getSessionVariable().runtimeFilterPruneForExternal) {
                    builder.add(new RuntimeFilterPrunerForExternalTable());
                }
            }
        }
        builder.add(new Validator());
        return builder.build();
    }
}
