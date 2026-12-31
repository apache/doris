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

import org.apache.doris.nereids.rules.expression.ExpressionMatchingContext;
import org.apache.doris.nereids.rules.expression.ExpressionPatternMatcher;
import org.apache.doris.nereids.rules.expression.ExpressionPatternRuleFactory;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.spm.SPMContextFunctions;
import org.apache.doris.nereids.spm.SPMOptimizer;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Hour;
import org.apache.doris.nereids.trees.expressions.functions.scalar.HourFromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Microsecond;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MicrosecondFromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Minute;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MinuteFromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Second;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SecondFromUnixtime;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.util.DateUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.collect.ImmutableList;

import java.time.Instant;
import java.time.zone.ZoneRules;
import java.util.List;

/**
 * Simplify time extraction functions with from_unixtime():
 * - hour(from_unixtime(ts)) -> hour_from_unixtime(ts)
 * - minute(from_unixtime(ts)) -> minute_from_unixtime(ts)
 * - second(from_unixtime(ts)) -> second_from_unixtime(ts)
 * - microsecond(from_unixtime(ts)) -> microsecond_from_unixtime(ts)
 */
public class SimplifyTimeFieldFromUnixtime implements ExpressionPatternRuleFactory {
    public static final SimplifyTimeFieldFromUnixtime INSTANCE = new SimplifyTimeFieldFromUnixtime();

    @Override
    public List<ExpressionPatternMatcher<? extends Expression>> buildRules() {
        return ImmutableList.of(
                matchesType(Hour.class)
                        .thenApply(SimplifyTimeFieldFromUnixtime::rewriteHour)
                        .toRule(ExpressionRuleType.SIMPLIFY_DATETIME_FUNCTION),
                matchesType(Minute.class)
                        .thenApply(SimplifyTimeFieldFromUnixtime::rewriteMinute)
                        .toRule(ExpressionRuleType.SIMPLIFY_DATETIME_FUNCTION),
                matchesType(Second.class)
                        .thenApply(SimplifyTimeFieldFromUnixtime::rewriteSecond)
                        .toRule(ExpressionRuleType.SIMPLIFY_DATETIME_FUNCTION),
                matchesType(Microsecond.class)
                        .thenApply(SimplifyTimeFieldFromUnixtime::rewriteMicrosecond)
                        .toRule(ExpressionRuleType.SIMPLIFY_DATETIME_FUNCTION)
        );
    }

    private static Expression rewriteHour(ExpressionMatchingContext<Hour> ctx) {
        Hour hour = ctx.expr;
        Expression nestedChild = removeCast(hour.child());
        // SELECT HOUR(FROM_UNIXTIME(0)) gives 0 in UTC and 8 at +08:00.
        // Keep a concrete inner call available for evaluation in the caller's time zone.
        if (!(nestedChild instanceof FromUnixtime && nestedChild.arity() == 1)
                || SPMContextFunctions.shouldPreserve(nestedChild)) {
            return hour;
        }

        FromUnixtime fromUnixtime = (FromUnixtime) nestedChild;
        Expression tsArg = fromUnixtime.child(0);
        if (!tsArg.getDataType().isNumericType() && !tsArg.isNullLiteral()) {
            return hour;
        }
        Expression bigintArg = TypeCoercionUtils.castIfNotSameType(tsArg, BigIntType.INSTANCE);
        Expression rewritten = new HourFromUnixtime(bigintArg);
        return TypeCoercionUtils.ensureSameResultType(hour, rewritten, ctx.rewriteContext);
    }

    private static Expression rewriteMinute(ExpressionMatchingContext<Minute> ctx) {
        Minute minute = ctx.expr;
        Expression nestedChild = removeCast(minute.child());
        // MINUTE(FROM_UNIXTIME(0)) is 30 at +05:30. The shortcut computes UTC minutes.
        // A baseline captured at UTC can be replayed in any zone, even for a column or a parameter.
        if (!(nestedChild instanceof FromUnixtime && nestedChild.arity() == 1)
                || SPMOptimizer.isCaptureInProgress() || !hasWholeHourOffsets(DateUtils.getTimeZone().getRules())) {
            return minute;
        }

        FromUnixtime fromUnixtime = (FromUnixtime) nestedChild;
        Expression tsArg = fromUnixtime.child(0);
        if (!tsArg.getDataType().isNumericType() && !tsArg.isNullLiteral()) {
            return minute;
        }
        Expression bigintArg = TypeCoercionUtils.castIfNotSameType(tsArg, BigIntType.INSTANCE);
        Expression rewritten = new MinuteFromUnixtime(bigintArg);
        return TypeCoercionUtils.ensureSameResultType(minute, rewritten, ctx.rewriteContext);
    }

    // FROM_UNIXTIME accepts nonnegative epochs. Check historical and recurring offsets since
    // 1970: e.g. Australia/Lord_Howe alternates between +10:30 and +11:00.
    private static boolean hasWholeHourOffsets(ZoneRules rules) {
        return rules.getOffset(Instant.EPOCH).getTotalSeconds() % 3600 == 0
                && (rules.isFixedOffset() || (rules.getTransitions().stream()
                    .noneMatch(t -> t.toEpochSecond() >= 0 && t.getOffsetAfter().getTotalSeconds() % 3600 != 0)
                    && rules.getTransitionRules().stream()
                        .allMatch(t -> t.getOffsetAfter().getTotalSeconds() % 3600 == 0)));
    }

    private static Expression rewriteSecond(ExpressionMatchingContext<Second> ctx) {
        Second second = ctx.expr;
        Expression nestedChild = removeCast(second.child());
        // For SELECT SECOND(FROM_UNIXTIME(61)), keep the protected call intact.
        // Replacing it with SECOND_FROM_UNIXTIME would hide it from context-function tracking.
        if (!(nestedChild instanceof FromUnixtime && nestedChild.arity() == 1)
                || SPMContextFunctions.shouldPreserve(nestedChild)) {
            return second;
        }

        FromUnixtime fromUnixtime = (FromUnixtime) nestedChild;
        Expression tsArg = fromUnixtime.child(0);
        if (!tsArg.getDataType().isNumericType() && !tsArg.isNullLiteral()) {
            return second;
        }
        Expression bigintArg = TypeCoercionUtils.castIfNotSameType(tsArg, BigIntType.INSTANCE);
        Expression rewritten = new SecondFromUnixtime(bigintArg);
        return TypeCoercionUtils.ensureSameResultType(second, rewritten, ctx.rewriteContext);
    }

    private static Expression rewriteMicrosecond(ExpressionMatchingContext<Microsecond> ctx) {
        Microsecond microsecond = ctx.expr;
        Expression nestedChild = removeCast(microsecond.child());
        // For SELECT MICROSECOND(FROM_UNIXTIME(1)), preserve the inner call during capture
        // before this rewrite adds its own DECIMAL(18,6) conversion.
        if (!(nestedChild instanceof FromUnixtime && nestedChild.arity() == 1)
                || SPMContextFunctions.shouldPreserve(nestedChild)) {
            return microsecond;
        }

        FromUnixtime fromUnixtime = (FromUnixtime) nestedChild;
        Expression tsArg = fromUnixtime.child(0);
        if (!tsArg.getDataType().isNumericType() && !tsArg.isNullLiteral()) {
            return microsecond;
        }
        Expression decimalArg = TypeCoercionUtils.castIfNotSameType(tsArg,
                                        DecimalV3Type.createDecimalV3Type(18, 6));
        Expression rewritten = new MicrosecondFromUnixtime(decimalArg);
        return TypeCoercionUtils.ensureSameResultType(microsecond, rewritten, ctx.rewriteContext);
    }

    private static Expression removeCast(Expression expr) {
        Expression current = expr;
        if (current instanceof Cast) {
            DataType nestedType = current.getDataType();
            if (nestedType.isDateTimeType() || nestedType.isDateTimeV2Type()) {
                current = ((Cast) current).child();
            }
        }
        return current;
    }
}
