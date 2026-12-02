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
import org.apache.doris.nereids.spm.SPMContextFunctions;
import org.apache.doris.nereids.spm.SPMOptimizer;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.CharLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarBinaryLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.types.VarcharType;

import com.google.common.collect.ImmutableList;
import com.google.common.io.BaseEncoding;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;

/**
 * Rewrite rule of simplify CAST expression.
 * Remove redundant cast like
 * - cast(1 as int) -> 1.
 * Merge cast like
 * - cast(cast(1 as bigint) as string) -> cast(1 as string).
 */
public class SimplifyCastRule implements ExpressionPatternRuleFactory {
    public static SimplifyCastRule INSTANCE = new SimplifyCastRule();

    @Override
    public List<ExpressionPatternMatcher<? extends Expression>> buildRules() {
        return ImmutableList.of(
                matchesType(Cast.class).then(SimplifyCastRule::simplifyCast)
                        .toRule(ExpressionRuleType.SIMPLIFY_CAST)
        );
    }

    /** simplifyCast */
    public static Expression simplifyCast(Cast cast) {
        if (cast.isSpmComparisonCoercion() || SPMContextFunctions.shouldPreserve(cast)) {
            return cast;
        }
        Expression child = cast.child();

        // remove redundant cast
        // CAST(value as type), value is type
        if (cast.getDataType().equals(child.getDataType())) {
            if (child.containsType(SpmConstVar.class)
                    || (cast.isExplicitType() && SPMOptimizer.isCaptureInProgress())) {
                // An SPM placeholder stands for a value SUBSTITUTED at rewrite time, so its
                // captured literal's type says nothing about the future value:
                // parameterizing CAST(1 AS TINYINT) types the placeholder TINYINT (the
                // literal 1 IS a tinyint), while the matching CAST(128 AS TINYINT) binds a
                // SMALLINT literal - eliminating the cast froze SQL that lost both the
                // requested conversion and the result type on that replay. Keep the
                // explicit conversion; the ordinary elimination below still applies to
                // every other expression.
                //
                // The placeholder can also reach the cast through a derived-table SLOT:
                // `SELECT CAST(kk AS TINYINT) FROM (SELECT <literal> AS kk) t` exposes a
                // slot whose type IS the captured literal's type, so the marker is not a
                // descendant of the cast and the check above cannot see it - while the
                // same substitution hazard applies unchanged. Every EXPLICIT cast met
                // during a CAPTURE optimization (SPMOptimizer.isCaptureInProgress) is
                // therefore user-visible intent that the frozen text must keep; an
                // eliminated copy silently dropped the conversion before the projects
                // merged, and the replay then substituted a wider literal unconverted.
                return cast;
            }
            return child;
        }

        if (child instanceof Literal) {
            try {
                DataType castType = cast.getDataType();
                if (castType instanceof StringType) {
                    if (child instanceof VarcharLiteral) {
                        return new StringLiteral(((VarcharLiteral) child).getValue());
                    } else if (child instanceof CharLiteral) {
                        return new StringLiteral(((CharLiteral) child).getValue());
                    }
                } else if (castType instanceof VarcharType) {
                    if (child instanceof VarcharLiteral) {
                        return new VarcharLiteral(((VarcharLiteral) child).getValue(),
                                ((VarcharType) castType).getLen());
                    } else if (child instanceof CharLiteral) {
                        return new VarcharLiteral(((CharLiteral) child).getValue(),
                                ((VarcharType) castType).getLen());
                    }
                } else if (castType instanceof DecimalV2Type) {
                    DecimalV2Type decimalV2Type = (DecimalV2Type) castType;
                    if (child instanceof TinyIntLiteral) {
                        return new DecimalLiteral(decimalV2Type, new BigDecimal(((TinyIntLiteral) child).getValue()));
                    } else if (child instanceof SmallIntLiteral) {
                        return new DecimalLiteral(decimalV2Type, new BigDecimal(((SmallIntLiteral) child).getValue()));
                    } else if (child instanceof IntegerLiteral) {
                        return new DecimalLiteral(decimalV2Type, new BigDecimal(((IntegerLiteral) child).getValue()));
                    } else if (child instanceof BigIntLiteral) {
                        return new DecimalLiteral(decimalV2Type, new BigDecimal(((BigIntLiteral) child).getValue()));
                    }
                } else if (castType instanceof DecimalV3Type) {
                    DecimalV3Type decimalV3Type = (DecimalV3Type) castType;
                    if (child instanceof TinyIntLiteral) {
                        return new DecimalV3Literal(decimalV3Type,
                                new BigDecimal(((TinyIntLiteral) child).getValue()));
                    } else if (child instanceof SmallIntLiteral) {
                        return new DecimalV3Literal(decimalV3Type,
                                new BigDecimal(((SmallIntLiteral) child).getValue()));
                    } else if (child instanceof IntegerLiteral) {
                        return new DecimalV3Literal(decimalV3Type,
                                new BigDecimal(((IntegerLiteral) child).getValue()));
                    } else if (child instanceof BigIntLiteral) {
                        return new DecimalV3Literal(decimalV3Type,
                                new BigDecimal(((BigIntLiteral) child).getValue()));
                    } else if (child instanceof DecimalV3Literal) {
                        DecimalV3Type childType = (DecimalV3Type) child.getDataType();
                        if (childType.getRange() <= decimalV3Type.getRange()) {
                            return new DecimalV3Literal(decimalV3Type,
                                    ((DecimalV3Literal) child).getValue()
                                            .setScale(decimalV3Type.getScale(), RoundingMode.HALF_UP));
                        } else {
                            return cast;
                        }
                    }
                } else if (castType instanceof VarBinaryType) {
                    String str;
                    if (child instanceof VarcharLiteral) {
                        str = ((VarcharLiteral) child).getValue();
                    } else if (child instanceof CharLiteral) {
                        str = ((CharLiteral) child).getValue();
                    } else if (child instanceof StringLiteral) {
                        str = ((StringLiteral) child).getValue();
                    } else {
                        return cast;
                    }
                    String hex = BaseEncoding.base16().encode(str.getBytes());
                    return new VarBinaryLiteral(hex);
                }
            } catch (Throwable t) {
                return cast;
            }
        }

        if (child != cast.child()) {
            return cast.withChildren(ImmutableList.of(child));
        }
        return cast;
    }
}
