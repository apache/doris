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

package org.apache.doris.nereids.trees.expressions.functions;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.TryCast;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * Signature search for the {@code *_diff} functions, which list {@code (TIMESTAMPTZ, TIMESTAMPTZ)} first.
 *
 * <p>{@link SearchSignature} scores a string literal against the TIMESTAMPTZ overload by whether it
 * carries a time zone, and breaks a remaining tie between the temporal overloads by list order. A
 * string-typed argument that is not a literal, such as a VARCHAR column or a subquery or UNION
 * output slot, gives it nothing to score, so the call bound TIMESTAMPTZ by list order and the value
 * was cast through the session time zone (apache/doris#66120).
 *
 * <p>For that case only, when the call has a string-typed argument and no string literal to inspect,
 * the TIMESTAMPTZ overload is tried after the others, so the call binds DATETIMEV2 as it does for
 * zone-less literals. A call with an inspectable string literal is searched in list order with the
 * usual score, so results for zoned, zone-less and mixed literals do not change.
 *
 * <p>A string column can hold zoned and zone-less rows together, so the overload alone does not suit
 * every row: the DATETIME string parser rejects zone offsets that the TIMESTAMPTZ one accepts, such as
 * {@code -14:21}. A call whose overload moves away from TIMESTAMPTZ therefore converts each string
 * argument through TIMESTAMPTZ, the cast it got before the move, and then to DATETIMEV2 with a try
 * cast, which reads the instant back in the session time zone. The rows TIMESTAMPTZ parses are still
 * parsed, and a zone-less row keeps its wall-clock time.
 *
 * <p>A valid instant near year 0000 or 9999 can have no session-local time in the DATETIMEV2 years,
 * such as {@code 9999-12-31 23:00:00+00:00} under {@code +08:00}. The try cast reads it as NULL in
 * either cast mode, and the converted call is wrapped as {@code coalesce(converted, before)}, where
 * {@code before} is the TIMESTAMPTZ call it was before the move. Such a row keeps the result it had,
 * so every input that computed before the move still computes.
 *
 * <p>The converted call evaluates every argument in both of its calls, so the TIMESTAMPTZ overload is
 * tried last only when every argument can be evaluated twice. A non-deterministic argument, such as
 * {@code if(rand() > 0.5, null, a)}, could read differently in the fallback where no common
 * subexpression is shared. A subquery argument would be copied before subqueries are unnested, and a
 * join condition is unnested only when it holds exactly one subquery. A call with such an argument is
 * searched in list order, so it binds and is coerced as on master and evaluates each argument once.
 */
public interface SearchSignatureForDateDiff extends ExplicitlyCastableSignature {

    @Override
    default FunctionSignature searchSignature(List<FunctionSignature> signatures) {
        if (searchesTimeStampTzLast(getArguments())) {
            return ExplicitlyCastableSignature.super.searchSignature(withTimeStampTzLast(signatures));
        }
        return ExplicitlyCastableSignature.super.searchSignature(signatures);
    }

    @Override
    default Expression prepareBeforeTypeCoercion() {
        if (!searchesTimeStampTzLast(getArguments())) {
            return (Expression) this;
        }
        // convert only when trying TIMESTAMPTZ last is what moves the overload: beside a typed temporal
        // argument the number of casts decides, the call binds as it did, and so does its coercion
        List<FunctionSignature> signatures = getSignatures();
        if (!hasTimeStampTzArgument(ExplicitlyCastableSignature.super.searchSignature(signatures))
                || hasTimeStampTzArgument(
                        ExplicitlyCastableSignature.super.searchSignature(withTimeStampTzLast(signatures)))) {
            return (Expression) this;
        }
        // neither call has a string argument left, so preparing either one again changes nothing
        Expression wallClock = withChildren(argument -> argument.getDataType().isStringLikeType()
                ? new TryCast(asTimeStampTz(argument), DateTimeV2Type.MAX)
                : argument);
        Expression instant = withChildren(argument -> argument.getDataType().isStringLikeType()
                ? asTimeStampTz(argument)
                : argument);
        return new Coalesce(TypeCoercionUtils.processBoundFunction((BoundFunction) wallClock),
                TypeCoercionUtils.processBoundFunction((BoundFunction) instant));
    }

    /** the cast a string argument got before the overload moved */
    static Expression asTimeStampTz(Expression argument) {
        return TypeCoercionUtils.castIfNotSameType(argument, TimeStampTzType.MAX);
    }

    /**
     * whether the call has a string-typed argument, no string literal to inspect, and only arguments
     * that its conversion can evaluate twice
     */
    static boolean searchesTimeStampTzLast(List<Expression> arguments) {
        return hasStringArgument(arguments) && !hasInspectableStringLiteral(arguments)
                && canEvaluateTwice(arguments);
    }

    /** whether no argument is non-deterministic or holds a subquery, either of which the conversion would copy */
    static boolean canEvaluateTwice(List<Expression> arguments) {
        return arguments.stream().noneMatch(argument -> argument.containsNondeterministic()
                || argument.containsType(SubqueryExpr.class));
    }

    /** whether the signature takes a TIMESTAMPTZ argument */
    static boolean hasTimeStampTzArgument(FunctionSignature signature) {
        return signature.argumentsTypes.stream().anyMatch(DataType::isTimeStampTzType);
    }

    /** whether any argument is string typed */
    static boolean hasStringArgument(List<Expression> arguments) {
        return arguments.stream().anyMatch(argument -> argument.getDataType().isStringLikeType());
    }

    /** whether any argument is a string literal that SearchSignature scores, by its own test */
    static boolean hasInspectableStringLiteral(List<Expression> arguments) {
        return arguments.stream().anyMatch(argument -> !argument.isNullLiteral()
                && argument.getDataType().isStringLikeType()
                && ExpressionUtils.getLiteralAfterUnwrapNullable(argument).isPresent());
    }

    /** the same signatures, with every TIMESTAMPTZ overload moved behind the others in order */
    static List<FunctionSignature> withTimeStampTzLast(List<FunctionSignature> signatures) {
        ImmutableList.Builder<FunctionSignature> others = ImmutableList.builder();
        ImmutableList.Builder<FunctionSignature> timeStampTz = ImmutableList.builder();
        for (FunctionSignature signature : signatures) {
            if (hasTimeStampTzArgument(signature)) {
                timeStampTz.add(signature);
            } else {
                others.add(signature);
            }
        }
        return others.addAll(timeStampTz.build()).build();
    }
}
