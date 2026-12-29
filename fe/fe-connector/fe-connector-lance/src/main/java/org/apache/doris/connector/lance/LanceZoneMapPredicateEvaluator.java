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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.lance.LanceZoneMapPruner.EvaluationContext;
import org.apache.doris.connector.lance.LanceZoneMapValueComparator.ZoneBounds;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import org.lance.index.scalar.ZoneStats;

/** Evaluates a supported leaf predicate against one zone; unknown statistics always retain it. */
final class LanceZoneMapPredicateEvaluator {
    private final LanceZoneMapValueComparator<?> valueComparator;

    LanceZoneMapPredicateEvaluator(LanceZoneMapValueComparator<?> valueComparator) {
        this.valueComparator = valueComparator;
    }

    boolean zoneMayMatch(ConnectorExpression predicate, ZoneStats zone) {
        return zoneMayMatch(predicate, zone, new EvaluationContext(Integer.MAX_VALUE));
    }

    boolean zoneMayMatch(ConnectorExpression predicate, ZoneStats zone, EvaluationContext context) {
        if (predicate instanceof ConnectorIsNull) {
            return ((ConnectorIsNull) predicate).isNegated()
                    ? zone.getNullCount() < zone.getZoneLength() : zone.getNullCount() > 0;
        }
        if (context.isExhausted()) {
            return true;
        }
        if (predicate instanceof ConnectorIn) {
            ConnectorIn inPredicate = (ConnectorIn) predicate;
            // Bounds [1, 3] cannot distinguish {1, 1, 3, 3} from {1, 2, 2, 3}: NOT IN (1, 3)
            // matches no rows in the former and two rows in the latter. Negating IN's may-match
            // result would therefore prune matching rows. Retain zones for NOT IN conservatively;
            // special cases such as min == max in the excluded set are not optimized here.
            if (inPredicate.isNegated()) {
                return true;
            }
            ZoneBounds bounds = valueComparator.bounds(zone, context);
            return inPredicate.getInList().stream().anyMatch(value ->
                    comparisonMayMatch(zone, value, ConnectorComparison.Operator.EQ, context, bounds));
        }
        ConnectorComparison comparison = (ConnectorComparison) predicate;
        return comparisonMayMatch(zone, comparison.getRight(), comparison.getOperator(), context,
                valueComparator.bounds(zone, context));
    }

    private static boolean comparisonMayMatch(ZoneStats zone, ConnectorExpression expression,
            ConnectorComparison.Operator operator, EvaluationContext context, ZoneBounds zoneBounds) {
        if (!context.tryConsume() || !(expression instanceof ConnectorLiteral)) {
            return true;
        }
        ConnectorLiteral literal = (ConnectorLiteral) expression;
        if (literal.isNull()) {
            return operator != ConnectorComparison.Operator.EQ_FOR_NULL || zone.getNullCount() > 0;
        }
        if (zone.getNullCount() == zone.getZoneLength()) {
            return false;
        }
        return zoneBounds.compare(literal).map(bounds -> {
            switch (operator) {
                case EQ:
                case EQ_FOR_NULL:
                    return bounds.minComparedToLiteral <= 0 && bounds.maxComparedToLiteral >= 0;
                case LT:
                    return bounds.minComparedToLiteral < 0;
                case LE:
                    return bounds.minComparedToLiteral <= 0;
                case GT:
                    return bounds.maxComparedToLiteral > 0;
                case GE:
                    return bounds.maxComparedToLiteral >= 0;
                default:
                    return true;
            }
        }).orElse(true);
    }
}
