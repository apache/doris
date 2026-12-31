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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.spm.placeholder.SpmAliasCall;
import org.apache.doris.nereids.spm.placeholder.SpmConstList;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.types.DataType;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/** Records actual analysis-time coercion targets before the optimizer can move or delete casts. */
public final class SPMImplicitTargets {
    private SPMImplicitTargets() {
    }

    /** Trace only direct marker/slot forwarding, never arbitrary expression results. */
    public static Map<Long, List<String>> collect(Plan analyzed) {
        Map<ExprId, Long> sources = new HashMap<>();
        int previous;
        do {
            previous = sources.size();
            SPMPlanTreeSupport.<RuntimeException>walkPlans(analyzed, node -> {
                for (Expression expr : node.getExpressions()) {
                    expr.foreach(e -> {
                        if (e instanceof Alias) {
                            Long id = origin(e.child(0), sources);
                            if (id != null) {
                                sources.put(((Alias) e).getExprId(), id);
                            }
                        }
                    });
                }
                if (node instanceof LogicalCTEConsumer) {
                    ((LogicalCTEConsumer) node).getConsumerToProducerOutputMap().forEach((consumer, producer) -> {
                        Long id = sources.get(producer.getExprId());
                        if (id != null) {
                            sources.put(consumer.getExprId(), id);
                        }
                    });
                }
            });
        } while (previous != sources.size());
        Map<Long, Set<String>> targets = new HashMap<>();
        SPMPlanTreeSupport.<RuntimeException>walkPlans(analyzed, node -> {
            for (Expression expr : node.getExpressions()) {
                expr.foreach(e -> {
                    if (e instanceof Array && hasOnlyInferredNullCasts((Array) e)) {
                        return true;
                    }
                    if (e instanceof Cast) {
                        Cast cast = (Cast) e;
                        if (!cast.isExplicitType() && !cast.isSpmSemanticCast()) {
                            Long id = origin(cast, sources);
                            if (id != null) {
                                add(targets, id, cast.getDataType());
                            }
                        }
                    } else if (e instanceof SpmAliasCall) {
                        SpmAliasCall call = (SpmAliasCall) e;
                        for (int i = 0; i < call.arity(); i++) {
                            Long id = origin(call.child(i), sources);
                            if (id != null) {
                                call.getArgumentTargets().get(i).ifPresent(type -> add(targets, id, type));
                            }
                        }
                    } else if (e instanceof InPredicate) {
                        for (Expression option : ((InPredicate) e).getOptions()) {
                            Expression base = stripImplicit(option);
                            if (base instanceof SpmConstList) {
                                add(targets, ((SpmConstList) base).getId(), option.getDataType());
                            }
                        }
                    }
                    return false;
                });
            }
        });
        return targets.entrySet().stream().collect(Collectors.toMap(
                Map.Entry::getKey, entry -> List.copyOf(entry.getValue())));
    }

    /**
     * ARRAY(1, NULL) temporarily casts the NULL marker to TINYINT. When the whole constructor
     * consists of numeric markers and such NULL casts, replay can infer the item type from
     * scratch. Keep every other cast, including a conversion on a non-NULL argument.
     */
    public static boolean hasOnlyInferredNullCasts(Array array) {
        boolean hasValue = false;
        boolean hasNull = false;
        for (Expression arg : array.children()) {
            if (arg instanceof SpmConstVar && arg.getDataType().isNumericType()) {
                hasValue = true;
            } else if (arg instanceof Cast && !((Cast) arg).isExplicitType() && !((Cast) arg).isSpmSemanticCast()
                    && arg.getDataType().isNumericType() && arg.child(0) instanceof SpmConstVar
                    && ((SpmConstVar) arg.child(0)).getValue().isNullLiteral()) {
                hasNull = true;
            } else {
                return false;
            }
        }
        return hasValue && hasNull;
    }

    private static void add(Map<Long, Set<String>> targets, long id, DataType type) {
        targets.computeIfAbsent(id, ignored -> new TreeSet<>()).add(type.toSql());
    }

    private static Long origin(Expression expression, Map<ExprId, Long> sources) {
        Expression base = stripImplicit(expression);
        if (base instanceof SpmConstVar) {
            return ((SpmConstVar) base).getId();
        }
        if (base instanceof SpmConstList) {
            return ((SpmConstList) base).getId();
        }
        return base instanceof Slot ? sources.get(((Slot) base).getExprId()) : null;
    }

    static Expression stripImplicit(Expression expression) {
        while (expression instanceof Cast) {
            Cast cast = (Cast) expression;
            if (cast.isExplicitType() || cast.isSpmSemanticCast()) {
                break;
            }
            expression = cast.isSpmImplicitCoercion() ? cast.getSpmCoercionOperand() : cast.child();
        }
        return expression;
    }
}
