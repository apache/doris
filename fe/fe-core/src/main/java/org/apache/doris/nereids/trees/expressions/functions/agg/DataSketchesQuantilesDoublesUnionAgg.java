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

package org.apache.doris.nereids.trees.expressions.functions.agg;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.FlightSqlPlaceholder;
import org.apache.doris.nereids.trees.expressions.functions.AlwaysNullable;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.RewriteWhenAnalyze;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NumericLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Locale;

/** Merges serialized Classic Quantiles DoublesSketch inputs and returns a single quantile. */
public class DataSketchesQuantilesDoublesUnionAgg extends AggregateFunction
        implements AlwaysNullable, ExplicitlyCastableSignature, NullIgnoringAggregateFunction,
        NotSupportAggState, RewriteWhenAnalyze {

    public static final String NAME = "datasketches_quantiles_doubles_union_agg";
    public static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(DoubleType.INSTANCE).args(StringType.INSTANCE, DoubleType.INSTANCE),
            FunctionSignature.ret(DoubleType.INSTANCE).args(VarcharType.SYSTEM_DEFAULT, DoubleType.INSTANCE),
            FunctionSignature.ret(DoubleType.INSTANCE).args(VarBinaryType.INSTANCE, DoubleType.INSTANCE),
            FunctionSignature.ret(DoubleType.INSTANCE)
                    .args(StringType.INSTANCE, DoubleType.INSTANCE, VarcharType.SYSTEM_DEFAULT),
            FunctionSignature.ret(DoubleType.INSTANCE)
                    .args(VarcharType.SYSTEM_DEFAULT, DoubleType.INSTANCE, VarcharType.SYSTEM_DEFAULT),
            FunctionSignature.ret(DoubleType.INSTANCE)
                    .args(VarBinaryType.INSTANCE, DoubleType.INSTANCE, VarcharType.SYSTEM_DEFAULT)
    );

    public DataSketchesQuantilesDoublesUnionAgg(Expression sketch, Expression rank) {
        this(false, sketch, rank);
    }

    public DataSketchesQuantilesDoublesUnionAgg(Expression sketch, Expression rank, Expression criteria) {
        this(false, sketch, rank, criteria);
    }

    public DataSketchesQuantilesDoublesUnionAgg(boolean distinct, Expression sketch, Expression rank) {
        super(NAME, distinct, sketch, rank);
    }

    public DataSketchesQuantilesDoublesUnionAgg(boolean distinct, Expression sketch, Expression rank,
            Expression criteria) {
        super(NAME, distinct, sketch, rank, criteria);
    }

    private DataSketchesQuantilesDoublesUnionAgg(AggregateFunctionParams params) {
        super(params);
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        checkDistinct();
        if (FlightSqlPlaceholder.hasUnboundValue(this)) {
            return;
        }
        DataType input = getArgumentType(0);
        if (!(input.isStringType() || input.isVarcharType() || input.isVarBinaryType() || input.isNullType())) {
            throw new AnalysisException(NAME + " requires a STRING, VARCHAR or VARBINARY sketch, got " + input);
        }
        boolean deferMysqlPrepareTypes = isMysqlPrepareWithPlaceholders();
        if (!getArgument(1).isConstant() || (!deferMysqlPrepareTypes && !getArgumentType(1).isNumericType())) {
            throw invalidRank();
        }
        if (arity() == 3 && (!getArgument(2).isConstant()
                || (!deferMysqlPrepareTypes && !getArgumentType(2).isStringLikeType()))) {
            throw invalidCriteria();
        }
    }

    private boolean isMysqlPrepareWithPlaceholders() {
        ConnectContext context = ConnectContext.get();
        if (context == null || context.getConnectType() == ConnectContext.ConnectType.ARROW_FLIGHT_SQL) {
            return false;
        }
        StatementContext statementContext = context.getStatementContext();
        return statementContext != null && statementContext.isPrepareStage()
                && !statementContext.getPlaceholders().isEmpty();
    }

    private boolean hasUnboundPrepareParameter() {
        return FlightSqlPlaceholder.hasUnboundValue(this) || isMysqlPrepareWithPlaceholders();
    }

    private void checkDistinct() {
        if (isDistinct()) {
            throw new AnalysisException(NAME + " does not support DISTINCT");
        }
    }

    private AnalysisException invalidRank() {
        return new AnalysisException(NAME + " requires rank to be a finite numeric constant in [0, 1]");
    }

    private AnalysisException invalidCriteria() {
        return new AnalysisException(NAME + " requires search_criteria to be a constant 'INCLUSIVE' or 'EXCLUSIVE'");
    }

    private DoubleLiteral checkedRank() {
        Expression folded = ExpressionUtils.foldConstantArgument(getArgument(1));
        if (!(folded instanceof NumericLiteral)) {
            throw invalidRank();
        }
        double rank = ((Number) ((NumericLiteral) folded).getValue()).doubleValue();
        if (!Double.isFinite(rank) || rank < 0 || rank > 1) {
            throw invalidRank();
        }
        return new DoubleLiteral(rank == 0 ? 0.0 : rank);
    }

    private VarcharLiteral checkedCriteria() {
        Expression folded = ExpressionUtils.foldConstantArgument(getArgument(2));
        if (!(folded instanceof StringLikeLiteral)) {
            throw invalidCriteria();
        }
        String criteria = ((StringLikeLiteral) folded).getValue().toUpperCase(Locale.ROOT);
        if (!criteria.equals("INCLUSIVE") && !criteria.equals("EXCLUSIVE")) {
            throw invalidCriteria();
        }
        return new VarcharLiteral(criteria);
    }

    @Override
    public Expression rewriteWhenAnalyze() {
        checkDistinct();
        if (hasUnboundPrepareParameter()) {
            return this;
        }
        // Bind the validated literals even when general constant folding is disabled.
        DoubleLiteral rank = checkedRank();
        if (arity() == 2) {
            return withChildren(ImmutableList.of(getArgument(0), rank));
        }
        return withChildren(ImmutableList.of(getArgument(0), rank, checkedCriteria()));
    }

    @Override
    public void checkLegalityAfterRewrite() {
        checkDistinct();
        if (hasUnboundPrepareParameter()) {
            return;
        }
        checkedRank();
        if (arity() == 3) {
            checkedCriteria();
        }
    }

    @Override
    protected List<DataType> intermediateTypes() {
        return ImmutableList.of(StringType.INSTANCE);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }

    @Override
    public DataSketchesQuantilesDoublesUnionAgg withDistinctAndChildren(boolean distinct, List<Expression> children) {
        Preconditions.checkArgument(children.size() == 2 || children.size() == 3);
        return new DataSketchesQuantilesDoublesUnionAgg(getFunctionParams(distinct, children));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitDataSketchesQuantilesDoublesUnionAgg(this, context);
    }
}
