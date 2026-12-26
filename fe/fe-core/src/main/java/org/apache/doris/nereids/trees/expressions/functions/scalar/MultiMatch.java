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
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.AlwaysNotNullable;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.shape.BinaryExpression;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.List;

/**
 * ScalarFunction 'multi_match'.
 */
public class MultiMatch extends ScalarFunction
        implements BinaryExpression, ExplicitlyCastableSignature, AlwaysNotNullable {

    public static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(BooleanType.INSTANCE).varArgs(StringType.INSTANCE)
    );

    public MultiMatch(Expression ...varArgs) {
        super("multi_match", varArgs);
    }

    /** constructor for withChildren and reuse signature */
    private MultiMatch(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public MultiMatch withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() >= 3);
        return new MultiMatch(getFunctionParams(children));
    }

    // A derived path alias (SELECT v['x'] AS x) has no catalog column until filter pushdown.
    private static boolean isKnownRoot(Expression arg) {
        return Match.isVariantRootSlot(arg) && ((SlotReference) arg).getOriginalColumn().isPresent();
    }

    /** Include path slots and the source slots of casts, even when the result type is STRING. */
    public boolean hasVariantSearchColumn() {
        for (int i = 0; i < arity() - 2; i++) {
            if (getArgument(i).getInputSlots().stream().anyMatch(slot -> slot.getDataType().isVariantType()
                    || (slot instanceof SlotReference && ((SlotReference) slot).hasSubColPath()))) {
                return true;
            }
        }
        return false;
    }

    @Override
    public List<DataType> expectedInputTypes() {
        List<DataType> types = new ArrayList<>(super.expectedInputTypes());
        // Preserve root slots so the BE can read their values indexes without a STRING cast.
        for (int i = 0; i < arity() - 2; i++) {
            Expression arg = getArgument(i);
            if (isKnownRoot(arg)) {
                types.set(i, arg.getDataType());
            }
        }
        return types;
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        boolean hasRoot = false;
        for (int i = 0; i < arity() - 2; i++) {
            Expression arg = getArgument(i);
            if (isKnownRoot(arg)) {
                hasRoot = true;
                if (!Match.hasVariantValuesIndex(arg)) {
                    throw new AnalysisException("multi_match requires a values index on " + arg.toSql());
                }
            }
        }
        if (hasRoot) {
            Expression arg = ExpressionUtils.foldConstantArgument(getArgument(arity() - 2));
            String mode = arg instanceof Literal ? ((Literal) arg).getStringValue() : null;
            if (!"any".equals(mode) && !"all".equals(mode) && !isUnboundMode(mode)) {
                throw new AnalysisException("multi_match on VARIANT supports only 'any' and 'all'");
            }
        }
        // A path can use other modes, but the BE still needs one query term for the whole scan.
        if ((hasRoot || hasVariantSearchColumn()) && !getArgument(arity() - 1).isConstant()) {
            throw new AnalysisException(hasRoot
                    ? "multi_match on VARIANT requires a constant query"
                    : "multi_match requires a constant mode and query");
        }
    }

    private static boolean isUnboundMode(String mode) {
        // MySQL metadata planning substitutes the parameter ordinal. EXECUTE checks the bound value.
        ConnectContext ctx = ConnectContext.get();
        return ctx != null && ctx.getStatementContext() != null && ctx.getStatementContext().isPrepareStage()
                && ctx.getStatementContext().getPlaceholders().stream()
                    .anyMatch(p -> String.valueOf(p.getPlaceholderId().asInt()).equals(mode));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitMultiMatch(this, context);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }
}
