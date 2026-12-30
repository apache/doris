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
import org.apache.doris.analysis.ColumnAccessPathType;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Length;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Share a single byte-length slot between scan filters and the projection or aggregate. */
public class PushDownStringLengthIntoOlapScan implements RewriteRuleFactory {
    @Override
    public List<Rule> buildRules() {
        return ImmutableList.of(
                logicalAggregate().when(agg -> enabled())
                        .then(agg -> pushDown(agg, agg.getOutputExpressions()))
                        .toRule(RuleType.PUSH_DOWN_STRING_LENGTH_INTO_OLAP_SCAN),
                logicalProject().when(project -> enabled())
                        .then(project -> pushDown(project, project.getProjects()))
                        .toRule(RuleType.PUSH_DOWN_STRING_LENGTH_INTO_OLAP_SCAN));
    }

    private boolean enabled() {
        return ConnectContext.get() != null
                && ConnectContext.get().getSessionVariable().enableStringLengthSubcolumn;
    }

    private boolean isLengthOnly(Slot slot) {
        if (!(slot instanceof SlotReference)
                || !(slot.getDataType().isStringType() || slot.getDataType().isVarcharType())) {
            return false;
        }
        SlotReference ref = (SlotReference) slot;
        List<ColumnAccessPath> paths = ref.getAllAccessPaths().orElse(ImmutableList.of());
        return ref.getOriginalColumn().map(c -> !c.isKey()).orElse(false)
                && paths.size() == 1 && paths.get(0).getType() == ColumnAccessPathType.META
                && paths.get(0).getPath().size() == 2
                && AccessPathInfo.ACCESS_OFFSET.equals(paths.get(0).getPath().get(1));
    }

    private Plan pushDown(Plan parent, List<NamedExpression> outputs) {
        Plan child = parent.child(0);
        // Column pruning often leaves a pass-through projection under an aggregate.
        LogicalProject<?> projection = null;
        if (parent instanceof LogicalAggregate && child instanceof LogicalProject) {
            projection = (LogicalProject<?>) child;
            if (projection.isDistinct() || !projection.getProjects().stream().allMatch(Slot.class::isInstance)) {
                return null;
            }
            child = projection.child();
        }
        LogicalFilter<?> filter = child instanceof LogicalFilter ? (LogicalFilter<?>) child : null;
        Plan leaf = filter == null ? child : filter.child();
        if (!(leaf instanceof LogicalOlapScan)) {
            return null;
        }
        LogicalOlapScan scan = (LogicalOlapScan) leaf;
        if (!scan.getVirtualColumns().isEmpty() || scan.getTable().getKeysType() != KeysType.DUP_KEYS) {
            return null;
        }
        for (Slot slot : scan.getOutput()) {
            if (!isLengthOnly(slot)) {
                continue;
            }
            if (parent instanceof LogicalAggregate && ((LogicalAggregate<?>) parent).getGroupByExpressions()
                    .stream().anyMatch(group -> group.getInputSlots().contains(slot))) {
                continue;
            }
            Length length = new Length(slot);
            if (outputs.stream().noneMatch(output -> output.anyMatch(length::equals))) {
                continue;
            }
            Alias alias = new Alias(length);
            Map<Expression, Expression> replacements = ImmutableMap.of(length, alias.toSlot());
            List<NamedExpression> rewritten = outputs.stream()
                    .map(output -> ExpressionUtils.replaceNameExpression(output, replacements))
                    .collect(Collectors.toList());
            Plan result = scan.withVirtualColumns(ImmutableList.of(alias));
            if (filter != null) {
                result = filter.withConjunctsAndChild(
                        ExpressionUtils.replace(filter.getConjuncts(), replacements), result);
            }
            if (projection != null) {
                List<NamedExpression> projected = projection.getProjects().stream()
                        .map(input -> input.equals(slot) ? alias.toSlot() : input)
                        .collect(Collectors.toList());
                result = projection.withProjectsAndChild(projected, result);
            }
            if (parent instanceof LogicalAggregate) {
                return ((LogicalAggregate<?>) parent).withAggOutputChild(rewritten, result);
            }
            return ((LogicalProject<?>) parent).withProjectsAndChild(rewritten, result);
        }
        return null;
    }
}
