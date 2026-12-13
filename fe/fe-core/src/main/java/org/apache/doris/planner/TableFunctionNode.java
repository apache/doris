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

package org.apache.doris.planner;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToSqlVisitor;
import org.apache.doris.analysis.ExprToThriftVisitor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.ToSqlParams;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.planner.LocalExchangeNode.LocalExchangeType;
import org.apache.doris.planner.LocalExchangeNode.LocalExchangeTypeRequire;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TPlanNodeType;
import org.apache.doris.thrift.TTableFunctionNode;

import com.google.common.collect.Lists;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class TableFunctionNode extends PlanNode {
    private ArrayList<Expr> fnCallExprList;
    private List<TupleId> lateralViewTupleIds;

    // The tuples in tupleIds describe the complete row before projection. Once a project is attached,
    // outputSlotIds lists the slots in that row read by predicates or projections.
    // COUNT(*) can leave this list empty even though the row still has a generator column.
    private List<SlotId> outputSlotIds;
    // Source slot IDs in the child's output, ordered by destination in the compact tuple.
    // Null keeps the full child layout. An empty list removes the child tuple entirely.
    private List<Integer> childSlotIds;
    private List<Expr> expandConjuncts;

    public TableFunctionNode(PlanNodeId id, PlanNode inputNode, TupleId lateralViewTupleId,
            ArrayList<Expr> fnCallExprList, List<SlotId> outputSlotIds, List<Expr> expandConjuncts) {
        super(id, "TABLE FUNCTION NODE");
        tupleIds.addAll(inputNode.getOutputTupleIds());
        tupleIds.add(lateralViewTupleId);
        this.lateralViewTupleIds = Lists.newArrayList(lateralViewTupleId);
        this.fnCallExprList = fnCallExprList;
        this.outputSlotIds = outputSlotIds;
        this.children.add(inputNode);
        this.expandConjuncts = expandConjuncts;
    }

    public void setChildProjection(List<Integer> childSlotIds, TupleDescriptor childOutput,
            Map<SlotId, SlotRef> replacements) {
        this.childSlotIds = childSlotIds;
        tupleIds.clear();
        if (childOutput != null) {
            tupleIds.add(childOutput.getId());
            // WHERE predicates attached to this node and the lateral join's ON condition read expanded rows.
            // Rewrite their existing SlotRefs here. fnCallExprList reads the original child
            // and must keep its references even when the same column also occurs in a predicate.
            if (!replacements.isEmpty()) {
                conjuncts.replaceAll(expr -> rebindPredicateSlots(expr, replacements));
                expandConjuncts.replaceAll(expr -> rebindPredicateSlots(expr, replacements));
            }
        }
        tupleIds.addAll(lateralViewTupleIds);
    }

    // Replace references in the predicate trees owned by this node. Never mutate a SlotRef
    // shared with the child or function arguments. In x > k, only k needs a new binding.
    private static Expr rebindPredicateSlots(Expr expr, Map<SlotId, SlotRef> replacements) {
        if (expr instanceof SlotRef) {
            SlotRef slot = (SlotRef) expr;
            return replacements.getOrDefault(slot.getSlotId(), slot);
        }
        expr.getChildren().replaceAll(child -> rebindPredicateSlots(child, replacements));
        return expr;
    }

    public void setOutputSlotIds(List<SlotId> outputSlotIds) {
        this.outputSlotIds = outputSlotIds;
    }

    public List<Expr> getExpandConjuncts() {
        return expandConjuncts;
    }

    @Override
    public String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();
        output.append(prefix).append("table function: ");
        for (Expr fnExpr : fnCallExprList) {
            output.append(fnExpr.accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE)).append(" ");
        }
        output.append("\n");

        output.append(prefix).append("lateral view tuple id: ");
        for (TupleId tupleId : lateralViewTupleIds) {
            output.append(tupleId.asInt()).append(" ");
        }
        output.append("\n");

        if (detailLevel == TExplainLevel.BRIEF) {
            output.append(prefix).append(String.format("cardinality=%,d", cardinality)).append("\n");
            return output.toString();
        }

        output.append(prefix).append("output slot id: ");
        for (SlotId slotId : outputSlotIds) {
            output.append(slotId.asInt()).append(" ");
        }
        output.append("\n");

        if (!expandConjuncts.isEmpty()) {
            output.append(prefix).append("expand conjuncts: ").append(
                    getExplainString(expandConjuncts)).append("\n");
        }

        if (!conjuncts.isEmpty()) {
            output.append(prefix).append("PREDICATES: ").append(
                    getExplainString(conjuncts)).append("\n");
        }
        output.append(prefix).append(String.format("cardinality=%,d", cardinality)).append("\n");
        return output.toString();
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.TABLE_FUNCTION_NODE;
        msg.table_function_node = new TTableFunctionNode();
        msg.table_function_node.setFnCallExprList(ExprToThriftVisitor.treesToThrift(fnCallExprList));
        msg.table_function_node.setExpandConjuncts(ExprToThriftVisitor.treesToThrift(expandConjuncts));
        // Serialize an empty list explicitly. Omitting it would make the BE expect the
        // full child layout used by plans sent by an older FE during a rolling upgrade.
        if (childSlotIds != null) {
            msg.table_function_node.setChildSlotIds(childSlotIds);
        }
        for (SlotId slotId : outputSlotIds) {
            msg.table_function_node.addToOutputSlotIds(slotId.asInt());
        }
    }

    @Override
    public Pair<PlanNode, LocalExchangeType> enforceAndDeriveLocalExchange(
            PlanTranslatorContext translatorContext, PlanNode parent, LocalExchangeTypeRequire parentRequire) {
        // Mirrors BE TableFunctionOperatorX::required_data_distribution() which always
        // returns PASSTHROUGH, regardless of child's serial status.
        //
        // Conceptual model: TableFunction requires PASSTHROUGH input but outputs
        // "unknown distribution" (NOOP). This means downstream operators (e.g. Sort)
        // must independently evaluate their own requirements against NOOP, naturally
        // triggering exchange insertion when they require PASSTHROUGH.
        //
        // In BE, need_to_local_exchange() Step 4 treats non-hash exchanges (PASSTHROUGH)
        // as always needing insertion, so "PASSTHROUGH doesn't satisfy PASSTHROUGH" —
        // which is equivalent to our FE model of require=PASSTHROUGH, output=NOOP.
        Pair<PlanNode, LocalExchangeType> enforceResult = enforceRequire(
                translatorContext, children.get(0), 0, LocalExchangeTypeRequire.requirePassthrough());
        children = Lists.newArrayList(enforceResult.first);
        return Pair.of(this, LocalExchangeType.NOOP);
    }
}
