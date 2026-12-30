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
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Date;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * F: a DateTime or DateTimeV2 column
 * Date(F) > 2020-01-01 => F > 2020-01-02 00:00:00
 * Date(F) >= 2020-01-01 => F > 2020-01-01 00:00:00
 *
 */
public class DateFunctionRewrite implements ExpressionPatternRuleFactory {
    public static DateFunctionRewrite INSTANCE = new DateFunctionRewrite();

    @Override
    public List<ExpressionPatternMatcher<? extends Expression>> buildRules() {
        // Route DATE(ts) = DATE '2024-01-01' and inequalities through the same entry used by statistics.
        return ImmutableList.of(matchesType(ComparisonPredicate.class).then(DateFunctionRewrite::rewrite)
                .toRule(ExpressionRuleType.DATE_FUNCTION_REWRITE));
    }

    /** Apply the same date boundary rules to a bound comparison or its selectivity estimate. */
    public static Expression rewrite(ComparisonPredicate comparison) {
        // For WHERE DATE(ts) = DATE '2024-01-01', cost the full day on the DATETIME column ts.
        // Only the estimate uses those literal bounds during capture. Replay can supply a different day.
        if (!(comparison.left() instanceof Date)) {
            return comparison;
        }
        if (comparison instanceof EqualTo) {
            return rewriteEqualTo((EqualTo) comparison);
        }
        if (comparison instanceof GreaterThan) {
            return rewriteGreaterThan((GreaterThan) comparison);
        }
        if (comparison instanceof GreaterThanEqual) {
            return rewriteGreaterThanEqual((GreaterThanEqual) comparison);
        }
        if (comparison instanceof LessThan) {
            return rewriteLessThan((LessThan) comparison);
        }
        if (comparison instanceof LessThanEqual) {
            return rewriteLessThanEqual((LessThanEqual) comparison);
        }
        return comparison;
    }

    private static Expression rewriteEqualTo(EqualTo equalTo) {
        if (isTimeStampNsDateComparison(equalTo)) {
            return rewriteTimeStampNsDateComparison(equalTo);
        }
        if (equalTo.left() instanceof Date) {
            // V1
            if (equalTo.left().child(0).getDataType() instanceof DateTimeType
                    && equalTo.right() instanceof DateLiteral) {
                DateTimeLiteral lowerBound = ((DateLiteral) equalTo.right()).toBeginOfTheDay();
                DateTimeLiteral upperBound = ((DateLiteral) equalTo.right()).toEndOfTheDay();
                Expression newLeft = equalTo.left().child(0);
                return new And(new GreaterThanEqual(newLeft, lowerBound),
                        new LessThanEqual(newLeft, upperBound));
            }
            // V2
            if (equalTo.left().child(0).getDataType() instanceof DateTimeV2Type
                    && equalTo.right() instanceof DateV2Literal) {
                DateTimeV2Literal lowerBound = ((DateV2Literal) equalTo.right()).toBeginOfTheDay(
                        (DateTimeV2Type) equalTo.left().child(0).getDataType());
                DateTimeV2Literal upperBound = ((DateV2Literal) equalTo.right()).toEndOfTheDay(
                        (DateTimeV2Type) equalTo.left().child(0).getDataType());
                Expression newLeft = equalTo.left().child(0);
                return new And(new GreaterThanEqual(newLeft, lowerBound),
                        new LessThanEqual(newLeft, upperBound));
            }
        }
        return equalTo;
    }

    private static Expression rewriteGreaterThan(GreaterThan greaterThan) {
        if (isTimeStampNsDateComparison(greaterThan)) {
            return rewriteTimeStampNsDateComparison(greaterThan);
        }
        if (greaterThan.left() instanceof Date) {
            // V1
            if (greaterThan.left().child(0).getDataType() instanceof DateTimeType
                    && greaterThan.right() instanceof DateLiteral) {
                Expression dateTime = greaterThan.left().child(0);
                DateLiteral date = (DateLiteral) greaterThan.right();
                if (isTomorrowOutOfRange(date)) {
                    return ExpressionUtils.falseOrNull(dateTime);
                }
                DateTimeLiteral newLiteral = date.toBeginOfTomorrow();
                return new GreaterThanEqual(dateTime, newLiteral);
            }

            // V2
            if (greaterThan.left().child(0).getDataType() instanceof DateTimeV2Type
                    && greaterThan.right() instanceof DateV2Literal) {
                Expression dateTime = greaterThan.left().child(0);
                DateV2Literal date = (DateV2Literal) greaterThan.right();
                if (isTomorrowOutOfRange(date)) {
                    return ExpressionUtils.falseOrNull(dateTime);
                }
                DateTimeV2Literal newLiteral = date.toBeginOfTomorrow();
                return new GreaterThanEqual(dateTime, newLiteral);
            }
        }

        return greaterThan;
    }

    private static boolean isTomorrowOutOfRange(DateLiteral date) {
        return DateLiteral.isDateOutOfRange(date.toJavaDateType().plusDays(1));
    }

    private static Expression rewriteGreaterThanEqual(GreaterThanEqual greaterThanEqual) {
        if (isTimeStampNsDateComparison(greaterThanEqual)) {
            return rewriteTimeStampNsDateComparison(greaterThanEqual);
        }
        if (greaterThanEqual.left() instanceof Date) {
            // V1
            if (greaterThanEqual.left().child(0).getDataType() instanceof DateTimeType
                    && greaterThanEqual.right() instanceof DateLiteral) {
                DateTimeLiteral newLiteral = ((DateLiteral) greaterThanEqual.right()).toBeginOfTheDay();
                return new GreaterThanEqual(greaterThanEqual.left().child(0), newLiteral);
            }

            // V2
            if (greaterThanEqual.left().child(0).getDataType() instanceof DateTimeV2Type
                    && greaterThanEqual.right() instanceof DateV2Literal) {
                DateTimeV2Literal newLiteral = ((DateV2Literal) greaterThanEqual.right()).toBeginOfTheDay();
                return new GreaterThanEqual(greaterThanEqual.left().child(0), newLiteral);
            }
        }
        return greaterThanEqual;
    }

    private static Expression rewriteLessThan(LessThan lessThan) {
        if (isTimeStampNsDateComparison(lessThan)) {
            return rewriteTimeStampNsDateComparison(lessThan);
        }
        if (lessThan.left() instanceof Date) {
            // V1
            if (lessThan.left().child(0).getDataType() instanceof DateTimeType
                    && lessThan.right() instanceof DateLiteral) {
                DateTimeLiteral newLiteral = ((DateLiteral) lessThan.right()).toBeginOfTheDay();
                return new LessThan(lessThan.left().child(0), newLiteral);
            }

            // V2
            if (lessThan.left().child(0).getDataType() instanceof DateTimeV2Type
                    && lessThan.right() instanceof DateV2Literal) {
                DateTimeV2Literal newLiteral = ((DateV2Literal) lessThan.right()).toBeginOfTheDay();
                return new LessThan(lessThan.left().child(0), newLiteral);
            }
        }
        return lessThan;
    }

    private static Expression rewriteLessThanEqual(LessThanEqual lessThanEqual) {
        if (isTimeStampNsDateComparison(lessThanEqual)) {
            return rewriteTimeStampNsDateComparison(lessThanEqual);
        }
        if (lessThanEqual.left() instanceof Date) {
            // V1
            if (lessThanEqual.left().child(0).getDataType() instanceof DateTimeType
                    && lessThanEqual.right() instanceof DateLiteral) {
                DateTimeLiteral newLiteral = ((DateLiteral) lessThanEqual.right()).toEndOfTheDay();
                return new LessThanEqual(lessThanEqual.left().child(0), newLiteral);
            }

            // V2
            if (lessThanEqual.left().child(0).getDataType() instanceof DateTimeV2Type
                    && lessThanEqual.right() instanceof DateV2Literal) {
                DateTimeV2Literal newLiteral = ((DateV2Literal) lessThanEqual.right()).toEndOfTheDay(
                            (DateTimeV2Type) lessThanEqual.left().child(0).getDataType());
                return new LessThanEqual(lessThanEqual.left().child(0), newLiteral);
            }
        }
        return lessThanEqual;
    }

    private static boolean isTimeStampNsDateComparison(ComparisonPredicate comparison) {
        return comparison.left() instanceof Date
                && comparison.left().child(0).getDataType() instanceof TimeStampNsType
                && comparison.right() instanceof DateLiteral;
    }

    private static Expression rewriteTimeStampNsDateComparison(ComparisonPredicate comparison) {
        return SimplifyComparisonPredicate.processDateTimeLikeComparisonPredicateDateLiteral(
                comparison, comparison.left().child(0), (DateLiteral) comparison.right());
    }
}
