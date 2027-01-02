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

package org.apache.doris.nereids.trees.expressions.functions.scalar;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.AlwaysNotNullable;
import org.apache.doris.nereids.trees.expressions.functions.CustomSignature;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.Utils;

import com.google.common.base.Preconditions;

import java.util.ArrayList;
import java.util.List;

/**
 * ScalarFunction 'hash_128'.
 *
 * <p>Computes a deterministic, non-null 128-bit hash (LARGEINT) directly over the typed binary
 * representations of one or more columns without casting values to strings. NULL inputs do not
 * propagate NULL; instead, per-argument NULL positions are encoded via a NULL bitmap into the
 * final 128-bit hash state.
 */
public class Hash128 extends ScalarFunction
        implements CustomSignature, AlwaysNotNullable {

    /**
     * constructor with 1 or more arguments.
     */
    public Hash128(Expression arg, Expression... varArgs) {
        this(ExpressionUtils.mergeArguments(arg, varArgs));
    }

    /** constructor with list arguments. */
    public Hash128(List<Expression> args) {
        super("hash_128", Utils.fastToImmutableList(args));
    }

    /** constructor for withChildren and reuse signature. */
    private Hash128(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    /**
     * Returns whether the given Nereids DataType is natively supported by {@code hash_128}
     * without string conversion.
     */
    public static boolean isSupportedType(DataType type) {
        return type.isNullType()
                || type.isBooleanType()
                || type.isIntegralType()
                || type.isFloatType()
                || type.isDoubleType()
                || type.isTimeType()
                || type.isDecimalV2Type()
                || type.isDecimalV3Type()
                || type.isDateV2Type()
                || type.isDateTimeV2Type()
                || type.isTimeStampTzType()
                || type.isTimeStampNsType()
                || type.isIPv4Type()
                || type.isIPv6Type()
                || type.isUuidType()
                || type.isStringLikeType()
                || type.isVarBinaryType();
    }

    @Override
    public FunctionSignature customSignature() {
        List<DataType> arguments = new ArrayList<>(arity());
        for (int i = 0; i < arity(); i++) {
            arguments.add(getArgumentType(i));
        }
        return FunctionSignature.of(LargeIntType.INSTANCE, arguments);
    }

    @Override
    public FunctionSignature computeSignature(FunctionSignature signature) {
        // Preserve each argument's exact analyzed type instead of running default precision
        // promotion (which would widen/round mixed-scale DECIMALV3 or temporal columns and
        // cause distinct values to collide before BE hashing).
        return signature;
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        if (arity() == 0) {
            throw new AnalysisException("hash_128 requires at least one argument");
        }
        for (int i = 0; i < arity(); i++) {
            DataType argType = getArgumentType(i);
            if (!isSupportedType(argType)) {
                throw new AnalysisException(
                        "hash_128 does not support argument type: " + argType.toSql());
            }
        }
    }

    @Override
    public Hash128 withChildren(List<Expression> children) {
        Preconditions.checkArgument(!children.isEmpty());
        return new Hash128(getFunctionParams(children));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitHash128(this, context);
    }
}
