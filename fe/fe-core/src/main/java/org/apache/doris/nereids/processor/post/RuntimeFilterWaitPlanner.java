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
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEProducer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSetOperation;
import org.apache.doris.nereids.trees.plans.physical.RuntimeFilter;

import com.google.common.collect.Sets;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Keep the highest priority runtime filter waits that do not close a dependency cycle. */
class RuntimeFilterWaitPlanner extends PlanPostProcessor {
    @Override
    public Plan processRoot(Plan plan, CascadesContext context) {
        RuntimeFilterContext ctx = context.getRuntimeFilterContext();
        Set<Integer> ignored = ctx.getSessionVariable().getIgnoredRuntimeFilterIds();
        List<RuntimeFilter> filters = new ArrayList<>();
        boolean hasDecoupledWait = false;
        for (List<RuntimeFilter> targets : ctx.getTargetExprIdToFilter().values()) {
            for (RuntimeFilter rf : targets) {
                if (!rf.isNonBlocking() && !ignored.contains(rf.getId().asInt())) {
                    filters.add(rf);
                    hasDecoupledWait |= rf.getExprOrder() == -1;
                }
            }
        }
        // Ordinary filters follow build-to-probe order. Only a decoupled wait can reverse it.
        if (!hasDecoupledWait) {
            return plan;
        }

        WaitGraph graph = new WaitGraph();
        graph.index(plan, false);
        filters.sort(Comparator.comparingInt(graph::priority).reversed()
                .thenComparing(rf -> rf.getExprOrder() == -1)
                .thenComparing(RuntimeFilter::getId));
        for (RuntimeFilter rf : filters) {
            graph.addWait(rf);
        }
        return plan;
    }

    private static Plan buildInput(RuntimeFilter rf) {
        Plan builder = rf.getBuilderNode();
        return builder.child(builder instanceof PhysicalSetOperation ? 0 : 1);
    }

    private static class WaitGraph {
        // Equal expressions or scans of the same table may belong to different branches.
        private final Map<Plan, Set<Plan>> waits = new IdentityHashMap<>();
        private final Map<CTEId, Plan> producers = new HashMap<>();
        private final Set<Plan> filteredInputs = Sets.newIdentityHashSet();
        private final Set<Plan> filteredTargets = Sets.newIdentityHashSet();

        private boolean index(Plan plan, boolean filteredAbove) {
            if (plan instanceof PhysicalCTEProducer) {
                producers.put(((PhysicalCTEProducer<?>) plan).getCteId(), plan);
            }
            boolean filtered = RuntimeFilterGenerator.hasVisibleFilter(plan);
            // A predicate on a sibling input must not raise the priority of this scan.
            boolean passFilter = plan.arity() == 1 && (filteredAbove || filtered);
            if (filteredAbove && plan.arity() == 0) {
                filteredTargets.add(plan);
            }
            for (Plan child : plan.children()) {
                filtered |= index(child, passFilter);
            }
            if (filtered) {
                filteredInputs.add(plan);
            }
            return filtered;
        }

        // Prefer a filtered source first, then a target without its own static predicate.
        private int priority(RuntimeFilter rf) {
            return (filteredInputs.contains(buildInput(rf)) ? 2 : 0)
                    + (filteredTargets.contains(rf.getTargetScan()) ? 0 : 1);
        }

        private void addWait(RuntimeFilter rf) {
            Plan build = buildInput(rf);
            Plan target = rf.getTargetScan();
            if (dependsOn(build, target)) {
                rf.setNonBlocking(true);
            } else {
                waits.computeIfAbsent(target, key -> Sets.newIdentityHashSet()).add(build);
            }
        }

        // A builder can publish only after its build input completes. Follow the plan inputs,
        // shared CTE producers and previously accepted scan waits to check the proposed edge.
        private boolean dependsOn(Plan build, Plan target) {
            Set<Plan> visited = Sets.newIdentityHashSet();
            Deque<Plan> pending = new ArrayDeque<>();
            pending.push(build);
            while (!pending.isEmpty()) {
                Plan current = pending.pop();
                if (current == target) {
                    return true;
                }
                if (!visited.add(current)) {
                    continue;
                }
                pending.addAll(current.children());
                if (current instanceof PhysicalCTEConsumer) {
                    pending.push(producers.get(((PhysicalCTEConsumer) current).getCteId()));
                }
                pending.addAll(waits.getOrDefault(current, Collections.emptySet()));
            }
            return false;
        }
    }
}
