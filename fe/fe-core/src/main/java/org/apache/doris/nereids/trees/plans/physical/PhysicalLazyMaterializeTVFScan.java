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

package org.apache.doris.nereids.trees.plans.physical;

import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.AbstractPlan;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.statistics.model.Statistics;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/**
 wrapper for PhysicalTVFRelation used for lazy materialization
 */
public class PhysicalLazyMaterializeTVFScan extends PhysicalTVFRelation {
    private PhysicalTVFRelation scan;
    private SlotReference rowId;
    private final List<Slot> lazySlots;
    private List<Slot> output;

    /**
     * PhysicalLazyMaterializeTVFScan
     */
    public PhysicalLazyMaterializeTVFScan(PhysicalTVFRelation scan, SlotReference rowId, List<Slot> lazySlots) {
        super(scan.getRelationId(), scan.getFunction(), scan.getOperativeSlots(), scan.getLogicalProperties(),
                scan.getSearchPrefilter());
        this.scan = scan;
        this.rowId = rowId;
        this.lazySlots = lazySlots;
    }

    @Override
    public AbstractPhysicalPlan copyForProfile(Function<Plan, Plan> copyPlan) {
        PhysicalTVFRelation copiedScan = (PhysicalTVFRelation) copyPlan.apply(scan);
        return AbstractPlan.copyWithSameId(this, () -> new PhysicalLazyMaterializeTVFScan(
                copiedScan, rowId, lazySlots));
    }

    /** The columns fetched by row id after the TopN instead of being read by this scan. */
    public List<Slot> getLazySlots() {
        return lazySlots;
    }

    @Override
    public List<Slot> computeOutput() {
        if (output == null) {
            ImmutableList.Builder<Slot> outputBuilder = ImmutableList.builder();
            for (Slot slot : scan.getOutput()) {
                if (!lazySlots.contains(slot)) {
                    outputBuilder.add(slot);
                }
            }
            output = outputBuilder.add(rowId).build();
        }
        return output;
    }

    @Override
    public List<Slot> getOutput() {
        return computeOutput();
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("PhysicalLazyMaterializeTVFScan[")
                .append(scan.toString());

        if (!getAppliedRuntimeFilters().isEmpty()) {
            getAppliedRuntimeFilters().forEach(rf -> sb.append(" RF").append(rf.getId().asInt()));
        }
        sb.append("]");
        return sb.toString();
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitPhysicalLazyMaterializeTVFScan(this, context);
    }

    @Override
    public PhysicalPlan withPhysicalPropertiesAndStats(PhysicalProperties physicalProperties,
            Statistics statistics) {
        PhysicalTVFRelation tvfRelation = new PhysicalTVFRelation(relationId, function, operativeSlots,
                Optional.empty(), getLogicalProperties(), physicalProperties, statistics, searchPrefilter);
        return AbstractPlan.copyWithSameId(this, () ->
                new PhysicalLazyMaterializeTVFScan(tvfRelation, rowId, lazySlots));
    }

    @Override
    public PhysicalLazyMaterializeTVFScan withGroupExpression(Optional<GroupExpression> groupExpression) {
        PhysicalTVFRelation tvfRelation = new PhysicalTVFRelation(relationId, function, operativeSlots,
                groupExpression, getLogicalProperties(), physicalProperties, statistics, searchPrefilter);
        return AbstractPlan.copyWithSameId(this, () ->
                new PhysicalLazyMaterializeTVFScan(tvfRelation, rowId, lazySlots));
    }

    @Override
    public Plan withGroupExprLogicalPropChildren(Optional<GroupExpression> groupExpression,
            Optional<LogicalProperties> logicalProperties, List<Plan> children) {
        PhysicalTVFRelation tvfRelation = new PhysicalTVFRelation(relationId, function, operativeSlots,
                groupExpression, logicalProperties.get(), physicalProperties, statistics, searchPrefilter);
        return AbstractPlan.copyWithSameId(this, () ->
                new PhysicalLazyMaterializeTVFScan(tvfRelation, rowId, lazySlots));
    }
}
