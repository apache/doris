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

package org.apache.doris.nereids.rules.expression.rules;

import org.apache.doris.nereids.rules.expression.ExpressionPatternMatcher;
import org.apache.doris.nereids.rules.expression.ExpressionPatternRuleFactory;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.combinator.StateCombinator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NonNullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * Rebuild raw STATE inputs when the target layout has no supported stored-state conversion.
 */
public class ConvertAggStateCast implements ExpressionPatternRuleFactory {

    public static ConvertAggStateCast INSTANCE = new ConvertAggStateCast();

    @Override
    public List<ExpressionPatternMatcher<? extends Expression>> buildRules() {
        return ImmutableList.of(
                matchesType(Cast.class).then(ConvertAggStateCast::convert)
                        .toRule(ExpressionRuleType.CONVERT_AGG_STATE_CAST)
        );
    }

    /** convert */
    public static Cast convert(Cast cast) {
        Expression child = cast.child();
        DataType originalType = child.getDataType();
        DataType targetType = cast.getDataType();
        if (originalType instanceof AggStateType && targetType instanceof AggStateType) {
            // TODO remove it after we refactor mv rewriter to avoid generate Alias in expression
            while (child instanceof Alias) {
                child = ((Alias) child).child();
            }
            // A supported stored-state cast belongs at this expression boundary. The BE shares
            // compatible columns or converts the Bitmap no-input marker. Do not move
            // it into IF, COMBINE, or another producer. For example, casting the
            // result of an intersection must not change its inputs before the merge.
            if (((AggStateType) targetType).canCastStoredStateFrom((AggStateType) originalType)) {
                return cast;
            }
            if (child instanceof StateCombinator) {
                AggStateType target = (AggStateType) targetType;
                ImmutableList.Builder<Expression> newChildren = ImmutableList.builderWithExpectedSize(child.arity());
                for (int i = 0; i < child.arity(); i++) {
                    Expression newChild = TypeCoercionUtils.castIfNotSameTypeStrict(
                            child.child(i), target.getSubTypes().get(i));
                    if (newChild.nullable() != target.getSubTypeNullables().get(i)) {
                        if (newChild.nullable()) {
                            newChild = new NonNullable(newChild);
                        } else {
                            newChild = new Nullable(newChild);
                        }
                    }
                    newChildren.add(newChild);
                }
                // Raw inputs can also produce older supported codecs, such as v8.
                // There is no stored-byte conversion for those versions. Rebuild only
                // a direct STATE here; stored slots and COMBINE retain their CAST.
                // Argument changes, such as AVG(INT) to AVG(DOUBLE), also need raw inputs.
                StateCombinator state = (StateCombinator) child;
                child = state.withChildrenAndBeExecVersion(newChildren.build(), target.getBeExecVersion());
                return cast.withChildren(ImmutableList.of(child));
            }
        }
        return cast;
    }
}
