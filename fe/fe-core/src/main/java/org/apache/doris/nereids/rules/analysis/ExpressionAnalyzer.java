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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.analysis.MatchPredicate.Operator;
import org.apache.doris.analysis.SetType;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.connector.converter.ConnectorSpatialWriteNormalizer;
import org.apache.doris.datasource.connector.converter.ConnectorSpatialWriteNormalizer.SpatialMergeBranchCast;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.analyzer.Scope;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.analyzer.UnboundVariable;
import org.apache.doris.nereids.analyzer.UnboundVariable.VariableType;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.Origin;
import org.apache.doris.nereids.rules.expression.AbstractExpressionRewriteRule;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference.ArrayItemSlot;
import org.apache.doris.nereids.trees.expressions.Between;
import org.apache.doris.nereids.trees.expressions.BinaryArithmetic;
import org.apache.doris.nereids.trees.expressions.BitNot;
import org.apache.doris.nereids.trees.expressions.BoundStar;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.CompoundPredicate;
import org.apache.doris.nereids.trees.expressions.DereferenceExpression;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.EqualPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.FlightSqlPlaceholder;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.InSubquery;
import org.apache.doris.nereids.trees.expressions.IntegralDivide;
import org.apache.doris.nereids.trees.expressions.IsFalse;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.IsTrue;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.Variable;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.LambdaBinding;
import org.apache.doris.nereids.trees.expressions.functions.LambdaBindingSpec;
import org.apache.doris.nereids.trees.expressions.functions.RewriteWhenAnalyze;
import org.apache.doris.nereids.trees.expressions.functions.Udf;
import org.apache.doris.nereids.trees.expressions.functions.agg.AIAgg;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.NullableAggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.SupportMultiDistinct;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.GroupingScalarFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.IvmPlanSignatureFunc;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ScalarFunction;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdfBuilder;
import org.apache.doris.nereids.trees.expressions.functions.udf.UdfBuilder;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NumericLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.typecoercion.ImplicitCastInputTypes;
import org.apache.doris.nereids.trees.plans.PlaceholderId;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.NestedColumnPrunable;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.qe.VariableVarConverters;
import org.apache.doris.qe.cache.CacheAnalyzer;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableList.Builder;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/** ExpressionAnalyzer */
public class ExpressionAnalyzer extends SubExprAnalyzer<ExpressionRewriteContext> {
    // This rule only used in unit test
    @VisibleForTesting
    public static final AbstractExpressionRewriteRule FUNCTION_ANALYZER_RULE = new AbstractExpressionRewriteRule() {
        @Override
        public Expression rewrite(Expression expr, ExpressionRewriteContext ctx) {
            return new ExpressionAnalyzer(null, new Scope(ImmutableList.of()), null, false, false) {
                @Override
                protected Expression processCompoundNewChildren(CompoundPredicate cp, List<Expression> newChildren) {
                    // ExpressionUtils.and/ExpressionUtils.or will remove duplicate children, and simplify FALSE / TRUE.
                    // But we don't want to simplify them in unit test.
                    return cp.withChildren(newChildren);
                }
            }.analyze(expr, ctx);
        }
    };

    private final Plan currentPlan;
    /*
    bounded={table.a, a}
    unbound=a
    if enableExactMatch, 'a' is bound to bounded 'a',
    if not enableExactMatch, 'a' is ambiguous
    in order to be compatible to original planner,
    exact match mode is not enabled for having clause
    but enabled for order by clause
    TODO after remove original planner, always enable exact match mode.
     */
    private final boolean enableExactMatch;
    private final boolean bindSlotInOuterScope;
    private final boolean wantToParseSqlFromSqlCache;

    /** ExpressionAnalyzer */
    public ExpressionAnalyzer(Plan currentPlan, Scope scope,
            @Nullable CascadesContext cascadesContext, boolean enableExactMatch, boolean bindSlotInOuterScope) {
        super(scope, cascadesContext);
        this.currentPlan = currentPlan;
        this.enableExactMatch = enableExactMatch;
        this.bindSlotInOuterScope = bindSlotInOuterScope;
        this.wantToParseSqlFromSqlCache = cascadesContext != null
                && CacheAnalyzer.canUseSqlCache(cascadesContext.getConnectContext().getSessionVariable());
    }

    /** analyzeFunction */
    public static Expression analyzeFunction(
            @Nullable LogicalPlan plan, @Nullable CascadesContext cascadesContext, Expression expression) {
        ExpressionAnalyzer analyzer = new ExpressionAnalyzer(plan, new Scope(ImmutableList.of()),
                cascadesContext, false, false);
        return analyzer.analyze(
                expression,
                cascadesContext == null ? null : new ExpressionRewriteContext(plan, cascadesContext)
        );
    }

    /** analyze */
    public Expression analyze(Expression expression) {
        CascadesContext cascadesContext = getCascadesContext();
        ExpressionRewriteContext rewriteContext;
        if (cascadesContext == null) {
            rewriteContext = null;
        } else if (currentPlan == null) {
            rewriteContext = new ExpressionRewriteContext(cascadesContext);
        } else {
            rewriteContext = new ExpressionRewriteContext(currentPlan, cascadesContext);
        }
        return analyze(expression, rewriteContext);
    }

    /** analyze */
    public Expression analyze(Expression expression, ExpressionRewriteContext context) {
        Expression analyzed = expression.accept(this, context);
        // Inspect the bound tree to include parser-bound functions and expanded alias UDF bodies.
        if (context != null && analyzed.containsNondeterministic()) {
            context.cascadesContext.getStatementContext().setHasNondeterministic(true);
        }
        return analyzed;
    }

    @Override
    public Expression visit(Expression expr, ExpressionRewriteContext context) {
        expr = super.visit(expr, context);

        expr = expr.prepareBeforeTypeCoercion();
        // An unbound Flight parameter carries a type but has no value to validate during Prepare.
        if (!FlightSqlPlaceholder.hasUnboundValue(expr)) {
            expr.checkLegalityBeforeTypeCoercion();
        }
        // this cannot be removed, because some function already construct in parser.
        if (expr instanceof ImplicitCastInputTypes) {
            List<DataType> expectedInputTypes = ((ImplicitCastInputTypes) expr).expectedInputTypes();
            if (!expectedInputTypes.isEmpty()) {
                return TypeCoercionUtils.implicitCastInputTypes(expr, expectedInputTypes);
            }
        }
        return expr;
    }

    /* ********************************************************************************************
     * bind slot
     * ******************************************************************************************** */
    @Override
    public Expression visitUnboundVariable(UnboundVariable unboundVariable, ExpressionRewriteContext context) {
        Variable variable = resolveUnboundVariable(unboundVariable);
        if (wantToParseSqlFromSqlCache) {
            getCascadesContext().getStatementContext().getSqlCacheContext()
                    .ifPresent(sqlCacheContext -> sqlCacheContext.addUsedVariable(variable));
        }
        return variable.getRealExpression();
    }

    /** resolveUnboundVariable */
    public static Variable resolveUnboundVariable(UnboundVariable unboundVariable) throws AnalysisException {
        String name = unboundVariable.getName();
        SessionVariable sessionVariable = ConnectContext.get().getSessionVariable();
        Literal literal = null;
        if (unboundVariable.getType() == VariableType.DEFAULT) {
            literal = VariableMgr.getLiteral(sessionVariable, name, SetType.DEFAULT);
        } else if (unboundVariable.getType() == VariableType.SESSION) {
            literal = VariableMgr.getLiteral(sessionVariable, name, SetType.SESSION);
        } else if (unboundVariable.getType() == VariableType.GLOBAL) {
            literal = VariableMgr.getLiteral(sessionVariable, name, SetType.GLOBAL);
        } else if (unboundVariable.getType() == VariableType.USER) {
            literal = ConnectContext.get().getLiteralForUserVar(name);
        }
        if (literal == null) {
            throw new AnalysisException("Unsupported system variable: " + unboundVariable.getName());
        }
        if (!Strings.isNullOrEmpty(name) && VariableVarConverters.hasConverter(name)) {
            try {
                Preconditions.checkArgument(literal instanceof IntegerLikeLiteral);
                IntegerLikeLiteral integerLikeLiteral = (IntegerLikeLiteral) literal;
                literal = new StringLiteral(VariableVarConverters.decode(name, integerLikeLiteral.getLongValue()));
            } catch (DdlException e) {
                throw new AnalysisException(e.getMessage());
            }
        }
        return new Variable(unboundVariable.getName(), unboundVariable.getType(), literal);
    }

    @Override
    public Expression visitUnboundAlias(UnboundAlias unboundAlias, ExpressionRewriteContext context) {
        Expression child = unboundAlias.child().accept(this, context);
        if (unboundAlias.getAlias().isPresent()) {
            return new Alias(child, unboundAlias.getAlias().get(), unboundAlias.isNameFromChild());
        } else {
            return new Alias(child);
        }
    }

    @Override
    public Expression visitDereferenceExpression(DereferenceExpression dereferenceExpression,
            ExpressionRewriteContext context) {
        Expression expression = dereferenceExpression.child(0).accept(this, context);
        DataType dataType = expression.getDataType();
        if (dataType.isStructType()) {
            StructType structType = (StructType) dataType;
            StructField field = structType.getField(dereferenceExpression.fieldName);
            if (field != null) {
                // This newly constructed node returns directly and will not be revisited by visitElementAt.
                return canonicalizeStructSelector(
                        new ElementAt(expression, dereferenceExpression.child(1)));
            }
        } else if (dataType.isMapType()) {
            return new ElementAt(expression, dereferenceExpression.child(1));
        } else if (dataType.isVariantType()) {
            return new ElementAt(expression, dereferenceExpression.child(1));
        }
        throw new AnalysisException("Can not dereference field: " + dereferenceExpression.fieldName);
    }

    @Override
    public Expression visitElementAt(ElementAt elementAt, ExpressionRewriteContext context) {
        Expression left = elementAt.left().accept(this, context);
        Expression right = elementAt.right().accept(this, context);
        elementAt = (ElementAt) elementAt.withChildren(left, right);
        elementAt = canonicalizeStructSelector(elementAt);
        return TypeCoercionUtils.processBoundFunction(elementAt);
    }

    @Override
    public Expression visitUnboundSlot(UnboundSlot unboundSlot, ExpressionRewriteContext context) {
        Optional<Scope> outerScope = getScope().getOuterScope();
        List<? extends Expression> bounded = ImmutableList.of();
        boolean foundInThisScope = false;
        boolean canBindOuterScope = bindSlotInOuterScope && outerScope.isPresent();
        boolean isLambdaSubquery = outerScope.orElse(null) instanceof LambdaSubqueryScope;
        boolean relationQualifierOccupied = false;

        // A multipart name can be either a relation-qualified column (t.col) or a nested field
        // reference (col.field). Try the relation-qualified interpretation in every visible scope
        // first, so a nearer name "t" does not hide a farther relation alias "t". The visible scopes
        // are the local ones, which HAVING, QUALIFY and ORDER BY layer from the select output and its
        // child output in a clause specific order, and then the outer scope of a correlated subquery:
        //   select q.v as q from t q order by q.v  -- q.v is the column of relation q, not alias q
        if (shouldPrioritizeRelationQualifier() && unboundSlot.getNameParts().size() > 1) {
            SlotBinding localRelationBinding = bindSlotByRelationQualifierInThisScope(unboundSlot);
            bounded = localRelationBinding.getBoundSlots();
            foundInThisScope = !bounded.isEmpty();
            if (!foundInThisScope && canBindOuterScope) {
                relationQualifierOccupied = localRelationBinding.isRelationQualifierOccupied();
                // A lambda subquery uses outer names only to diagnose captures after local field lookup.
                if (!relationQualifierOccupied && !isLambdaSubquery) {
                    bounded = bindSlotsByRelationQualifier(unboundSlot, outerScope.get());
                }
            }
        }

        if (bounded.isEmpty()) {
            bounded = bindSlotByThisScope(unboundSlot);
            foundInThisScope = !bounded.isEmpty();
        }
        // Currently only looking for symbols on the previous level.
        if (canBindOuterScope && bounded.isEmpty() && !relationQualifierOccupied) {
            bounded = bindSlotByScope(unboundSlot, outerScope.get());
        }
        // ArrayItemSlot is excluded from getInputSlots(). Reject captures at name resolution,
        // before the subquery can be folded or rewritten into a join outside the lambda.
        if (isLambdaSubquery && !foundInThisScope && !bounded.isEmpty()) {
            throw new AnalysisException("Correlated subqueries are not supported in lambda expressions");
        }
        // it is heavy to deduplicate slots in scope. So we deduplicates bounded here
        if (bounded.size() > 1) {
            bounded = bounded.stream().distinct().collect(Collectors.toList());
        }
        switch (bounded.size()) {
            case 0:
                String tableName = StringUtils.join(unboundSlot.getQualifier(), ".");
                if (tableName.isEmpty()) {
                    tableName = "table list";
                }
                couldNotFoundColumn(unboundSlot, tableName);
                return unboundSlot;
            case 1:
                Expression firstBound = bounded.get(0);
                Set<Slot> inputSlots = firstBound.getInputSlots();
                if (!foundInThisScope
                        && !outerScope.get().getCorrelatedSlots().containsAll(inputSlots)) {
                    if (currentPlan instanceof LogicalJoin) {
                        throw new AnalysisException(
                                "Unsupported correlated subquery with correlated slot in join conjuncts "
                                        + currentPlan);
                    }
                    outerScope.get().getCorrelatedSlots().addAll(inputSlots);
                }
                if (firstBound.getDataType() instanceof NestedColumnPrunable
                        || firstBound.getDataType().isVariantType()) {
                    context.cascadesContext.getStatementContext().setHasNestedColumns(true);
                } else if (firstBound.containsType(ElementAt.class)) {
                    context.cascadesContext.getStatementContext().setHasNestedColumns(true);
                }
                return firstBound;
            default:
                if (enableExactMatch) {
                    // select t1.k k, t2.k
                    // from t1 join t2 order by k
                    //
                    // 't1.k k' is denoted by alias_k, its full name is 'k'
                    // 'order by k' is denoted as order_k, it full name is 'k'
                    // 't2.k' in select list, its full name is 't2.k'
                    //
                    // order_k can be bound on alias_k and t2.k
                    // alias_k is exactly matched, since its full name is exactly match full name of order_k
                    // t2.k is not exactly matched, since t2.k's full name is larger than order_k
                    List<Slot> exactMatch = bounded.stream()
                            .filter(Slot.class::isInstance)
                            .map(Slot.class::cast)
                            .filter(bound -> unboundSlot.getNameParts().size() == bound.getQualifier().size() + 1)
                            .collect(Collectors.toList());
                    if (exactMatch.size() == 1) {
                        if (exactMatch.get(0).getDataType() instanceof NestedColumnPrunable
                                || exactMatch.get(0).getDataType().isVariantType()) {
                            context.cascadesContext.getStatementContext().setHasNestedColumns(true);
                        }
                        return exactMatch.get(0);
                    }
                }
                throw new AnalysisException(String.format("%s is ambiguous: %s.",
                        unboundSlot.toSql(),
                        bounded.stream()
                                .map(Expression::toString)
                                .collect(Collectors.joining(", "))));
        }
    }

    protected void couldNotFoundColumn(UnboundSlot unboundSlot, String tableName) {
        String message = "Unknown column '"
                + unboundSlot.getNameParts().get(unboundSlot.getNameParts().size() - 1)
                + "' in '" + tableName;
        if (currentPlan != null) {
            message += "' in " + currentPlan.getType().toString().substring("LOGICAL_".length()) + " clause";
        }
        Optional<Origin> origin = unboundSlot.getOrigin();
        if (origin.isPresent()) {
            message += "(" + origin.get() + ")";
        }
        throw new AnalysisException(message);
    }

    @Override
    public Expression visitUnboundStar(UnboundStar unboundStar, ExpressionRewriteContext context) {
        List<String> qualifier = unboundStar.getQualifier();
        boolean showHidden = Util.showHiddenColumns();

        List<Slot> scopeSlots = qualifier.isEmpty() ? getScope().getAsteriskSlots() : getScope().getSlots();
        ImmutableList.Builder<Slot> showSlots = ImmutableList.builderWithExpectedSize(scopeSlots.size());
        for (Slot slot : scopeSlots) {
            if (!(slot instanceof SlotReference) || (((SlotReference) slot).isVisible()) || showHidden) {
                showSlots.add(slot);
            }
            if (slot.getDataType() instanceof NestedColumnPrunable) {
                context.cascadesContext.getStatementContext().setHasNestedColumns(true);
            }
        }
        ImmutableList<Slot> slots = showSlots.build();
        switch (qualifier.size()) {
            case 0: // select *
                return new BoundStar(slots);
            case 1: // select table.*
            case 2: // select db.table.*
            case 3: // select catalog.db.table.*
                return bindQualifiedStar(qualifier, slots);
            default:
                throw new AnalysisException("Not supported qualifier: "
                        + StringUtils.join(qualifier, "."));
        }
    }

    /* ********************************************************************************************
     * bind function
     * ******************************************************************************************** */
    private UnboundFunction processHighOrderFunction(UnboundFunction unboundFunction,
            LambdaBindingSpec bindingSpec, ExpressionRewriteContext context) {
        int childrenSize = unboundFunction.children().size();
        List<Expression> subChildren = new ArrayList<>();
        for (int i = 1; i < childrenSize; i++) {
            subChildren.add(unboundFunction.child(i).accept(this, context));
        }

        // bindLambdaFunction
        Lambda lambda = (Lambda) unboundFunction.children().get(0);
        Expression lambdaFunction = lambda.getLambdaFunction();
        LambdaBinding binding = bindingSpec.bind(unboundFunction.getName(), lambda, subChildren);
        lambdaFunction = analyzeLambdaFunction(lambdaFunction, binding.getAnalysisSlots(), context);
        Lambda lambdaClosure = binding.close(lambdaFunction);

        // The array inputs live in the lambda argument references, so they are not added as
        // function children. A binding may still keep a scalar configuration input, such as the
        // ascending flag of array_sorted_merge.
        ImmutableList.Builder<Expression> functionChildren = ImmutableList.builder();
        functionChildren.add(lambdaClosure);
        functionChildren.addAll(binding.getExtraInputs());
        return unboundFunction.withChildren(functionChildren.build());
    }

    private Expression analyzeLambdaFunction(Expression lambdaFunction,
            List<Slot> boundedSlots, ExpressionRewriteContext context) {
        ExpressionAnalyzer enclosingAnalyzer = this;
        ExpressionAnalyzer lambdaAnalyzer = new ExpressionAnalyzer(currentPlan, new Scope(Optional.of(getScope()),
                boundedSlots), context == null ? null : context.cascadesContext,
                true, true) {
            // Check each call before its parent can simplify it away, e.g. FALSE AND sum(x) > 0.
            @Override
            public Expression visitUnboundFunction(UnboundFunction function, ExpressionRewriteContext context) {
                Expression bound = super.visitUnboundFunction(function, context);
                if (bound instanceof BoundFunction) {
                    checkScalarFunction((BoundFunction) bound);
                }
                return bound;
            }

            @Override
            public Expression visitBoundFunction(BoundFunction function, ExpressionRewriteContext context) {
                // The parser already binds some calls, such as count(*).
                checkScalarFunction(function);
                return super.visitBoundFunction(function, context);
            }

            private void checkScalarFunction(BoundFunction function) {
                if (function instanceof AggregateFunction) {
                    throw new AnalysisException("Aggregate functions are not supported in lambda expressions");
                }
                if (!(function instanceof ScalarFunction) || function instanceof GroupingScalarFunction) {
                    throw new AnalysisException("Function " + function.getName()
                            + " is not supported in lambda expressions");
                }
            }

            @Override
            public Expression visitUnboundSlot(UnboundSlot unboundSlot, ExpressionRewriteContext context) {
                // The lambda arguments are the nearest lexical scope. Every other name is resolved by the
                // enclosing analyzer rather than by its default scope, because ORDER BY, HAVING and QUALIFY
                // layer several local scopes and a correlated subquery sees its outer scope:
                //   select id from t order by array_sum(array_map(x -> x + v, arr))  -- v is not in the output
                if (bindSlotByThisScope(unboundSlot).isEmpty()) {
                    return enclosingAnalyzer.visitUnboundSlot(unboundSlot, context);
                }
                return super.visitUnboundSlot(unboundSlot, context);
            }

            @Override
            protected boolean shouldPrioritizeRelationQualifier() {
                // a name that starts with a lambda argument is a field of it, even if a relation of the
                // enclosing scope has the same name: array_map(x -> x.value, x.items) from t x
                return false;
            }

            @Override
            protected Scope newSubqueryScope() {
                return new LambdaSubqueryScope(getScope());
            }

            @Override
            public Expression visitInSubquery(InSubquery expr, ExpressionRewriteContext context) {
                InSubquery bound = (InSubquery) super.visitInSubquery(expr, context);
                // IN also moves its left operand into the join, even when the query is independent.
                Expression operand = bound.getCompareExpr();
                if (operand.containsType(ArrayItemSlot.class)
                        && operand.anyMatch(e -> e instanceof ArrayItemSlot && isLambdaArgument((Slot) e))) {
                    throw new AnalysisException("IN subqueries cannot compare lambda arguments");
                }
                return bound;
            }

            private boolean isLambdaArgument(Slot slot) {
                for (Scope scope = getScope(); scope != null; scope = scope.getOuterScope().orElse(null)) {
                    if (scope.getSlots().contains(slot)) {
                        return true;
                    }
                }
                return false;
            }
        };
        if (lambdaFunction.containsType(WindowExpression.class)) {
            throw new AnalysisException("Window functions are not supported in lambda expressions");
        }
        return lambdaAnalyzer.analyze(lambdaFunction, context);
    }

    // Local columns in the subquery take precedence. Expose enclosing names only to diagnose
    // correlation, including references to an enclosing lambda or to the original query.
    private static class LambdaSubqueryScope extends Scope {
        LambdaSubqueryScope(Scope scope) {
            super(enclosingSlots(scope));
        }

        private static List<Slot> enclosingSlots(Scope scope) {
            ImmutableList.Builder<Slot> slots = ImmutableList.builder();
            for (; scope != null; scope = scope.getOuterScope().orElse(null)) {
                slots.addAll(scope.getSlots());
            }
            return slots.build();
        }
    }

    /** Whether relation-qualified columns should be resolved across scopes before nested fields. */
    protected boolean shouldPrioritizeRelationQualifier() {
        return true;
    }

    UnboundFunction preProcessUnboundFunction(UnboundFunction unboundFunction, ExpressionRewriteContext context) {
        // NOTICE: some trick code here. because for time arithmetic functions,
        //  the first argument of them is TimeUnit, but is cannot distinguish with UnboundSlot in parser.
        //  So, convert the UnboundSlot to a fake SlotReference with ExprId = -1 here
        //  And, the SlotReference will be processed in DatetimeFunctionBinder
        if (StringUtils.isEmpty(unboundFunction.getDbName())
                && DatetimeFunctionBinder.isDatetimeArithmeticFunction(unboundFunction.getName())
                && unboundFunction.arity() == 3
                && unboundFunction.child(0) instanceof UnboundSlot) {
            SlotReference slotReference = new SlotReference(new ExprId(-1),
                    ((UnboundSlot) unboundFunction.child(0)).getName(),
                    TinyIntType.INSTANCE, false, ImmutableList.of());
            ImmutableList.Builder<Expression> newChildrenBuilder = ImmutableList.builder();
            newChildrenBuilder.add(slotReference);
            for (int i = 1; i < unboundFunction.arity(); i++) {
                newChildrenBuilder.add(unboundFunction.child(i));
            }
            unboundFunction = unboundFunction.withChildren(newChildrenBuilder.build());
        } else if (StringUtils.isEmpty(unboundFunction.getDbName())
                && "get_format".equalsIgnoreCase(unboundFunction.getName())
                && unboundFunction.arity() == 2
                && unboundFunction.child(0) instanceof UnboundSlot) {
            SlotReference slotReference = new SlotReference(new ExprId(-1),
                    ((UnboundSlot) unboundFunction.child(0)).getName(),
                    StringType.INSTANCE, false, ImmutableList.of());
            ImmutableList.Builder<Expression> newChildrenBuilder = ImmutableList.builder();
            newChildrenBuilder.add(slotReference);
            for (int i = 1; i < unboundFunction.arity(); i++) {
                newChildrenBuilder.add(unboundFunction.child(i));
            }
            unboundFunction = unboundFunction.withChildren(newChildrenBuilder.build());
        }
        return (UnboundFunction) super.visit(unboundFunction, context);
    }

    List<Object> constructUnboundFunctionArguments(UnboundFunction unboundFunction) {
        ImmutableList.Builder<Object> argumentsBuilder
                = ImmutableList.builderWithExpectedSize(unboundFunction.arity() + 1);
        if (unboundFunction.isDistinct()) {
            argumentsBuilder.add(unboundFunction.isDistinct());
        }
        for (Expression argument : unboundFunction.getArguments()) {
            if (argument instanceof BoundStar) {
                BoundStar boundStar = (BoundStar) argument;
                for (Slot slot : boundStar.getSlots()) {
                    argumentsBuilder.add(new StringLiteral(slot.getName()));
                    argumentsBuilder.add(slot);
                }
            } else {
                argumentsBuilder.add(argument);
            }
        }
        return argumentsBuilder.build();
    }

    @Override
    public Expression visitUnboundFunction(UnboundFunction unboundFunction, ExpressionRewriteContext context) {
        FunctionRegistry functionRegistry = Env.getCurrentEnv().getFunctionRegistry();
        FunctionBuilder builder = null;
        if (unboundFunction.isHighOrder()) {
            String lambdaFunctionName = unboundFunction.getName();
            builder = functionRegistry.findFunctionBuilder(
                    unboundFunction.getDbName(), lambdaFunctionName,
                    ImmutableList.of(unboundFunction.child(0)));
            LambdaBindingSpec bindingSpec = builder.getLambdaBindingSpec()
                    .orElseThrow(() -> new AnalysisException(String.format(
                            "Function %s does not support lambda arguments", lambdaFunctionName)));
            unboundFunction = processHighOrderFunction(unboundFunction, bindingSpec, context);
        } else {
            unboundFunction = preProcessUnboundFunction(unboundFunction, context);
        }

        // bind function
        List<Object> arguments = constructUnboundFunctionArguments(unboundFunction);
        String dbName = unboundFunction.getDbName();
        if (StringUtils.isEmpty(dbName)) {
            // we will change arithmetic function like add(), subtract(), bitnot()
            // to the corresponding objects rather than BoundFunction.
            if (ArithmeticFunctionBinder.INSTANCE.isBinaryArithmetic(unboundFunction.getName())) {
                Expression ret = ArithmeticFunctionBinder.INSTANCE.bindBinaryArithmetic(
                        unboundFunction.getName(), unboundFunction.children());
                if (ret instanceof Divide) {
                    return TypeCoercionUtils.processDivide((Divide) ret);
                } else if (ret instanceof IntegralDivide) {
                    return TypeCoercionUtils.processIntegralDivide((IntegralDivide) ret);
                } else if ((ret instanceof BinaryArithmetic)) {
                    return TypeCoercionUtils.processBinaryArithmetic((BinaryArithmetic) ret);
                } else if (ret instanceof BitNot) {
                    return TypeCoercionUtils.processBitNot((BitNot) ret);
                } else {
                    return ret;
                }
            }
            if (GetFormatFunctionBinder.isGetFormatFunction(unboundFunction.getName())) {
                Expression ret = GetFormatFunctionBinder.INSTANCE.bind(unboundFunction);
                if (ret instanceof BoundFunction) {
                    return TypeCoercionUtils.processBoundFunction((BoundFunction) ret);
                } else {
                    return ret;
                }
            }
            if (DatetimeFunctionBinder.isDatetimeFunction(unboundFunction.getName())) {
                Expression ret = DatetimeFunctionBinder.INSTANCE.bind(unboundFunction);
                if (ret instanceof BoundFunction) {
                    return TypeCoercionUtils.processBoundFunction((BoundFunction) ret);
                } else {
                    return ret;
                }
            }
        }

        String functionName = unboundFunction.getName();
        if (builder == null) {
            builder = functionRegistry.findFunctionBuilder(dbName, functionName, arguments);
        }
        // for create view stmt
        if (builder instanceof UdfBuilder) {
            unboundFunction.getIndexInSqlString().ifPresent(index -> {
                ConnectContext.get().getStatementContext().addIndexInSqlToString(index,
                        Utils.qualifiedNameWithBackquote(ImmutableList.of(null == dbName
                                ? ConnectContext.get().getDatabase() : dbName, functionName)));
            });
        }

        if (builder instanceof AliasUdfBuilder && context != null) {
            context.cascadesContext.getStatementContext().recordAliasUdf();
        }
        Pair<? extends Expression, ? extends BoundFunction> buildResult = builder.build(functionName, arguments);
        buildResult.second.checkOrderExprIsValid();
        Optional<SqlCacheContext> sqlCacheContext = Optional.empty();

        if (wantToParseSqlFromSqlCache) {
            sqlCacheContext = context.cascadesContext.getStatementContext().getSqlCacheContext();
        }
        disableSqlCacheForUnsupportedFunction(buildResult.second);
        if (unboundFunction.isSkew() && unboundFunction.isDistinct() && buildResult.first instanceof AggregateFunction
                && buildResult.first instanceof SupportMultiDistinct) {
            Expression bound = ((AggregateFunction) buildResult.first).withIsSkew(true);
            buildResult = Pair.of(bound, (BoundFunction) bound);
        }

        if (builder instanceof AliasUdfBuilder) {
            if (sqlCacheContext.isPresent()) {
                sqlCacheContext.get().setCannotProcessExpression(true);
            }
            // we do type coercion in build function in alias function, so it's ok to return directly.
            return buildResult.first;
        } else {
            BoundFunction boundFunction = (BoundFunction) buildResult.first;
            if (boundFunction instanceof ElementAt) {
                // SQL function syntax binds here directly and therefore does not visit visitElementAt above.
                boundFunction = canonicalizeStructSelector((ElementAt) boundFunction);
            }
            Expression castFunction = TypeCoercionUtils.processBoundFunction(boundFunction);
            if (castFunction instanceof RewriteWhenAnalyze) {
                castFunction = ((RewriteWhenAnalyze) castFunction).rewriteWhenAnalyze();
            }
            return castFunction;
        }
    }

    @Override
    public Expression visitBoundFunction(BoundFunction boundFunction, ExpressionRewriteContext context) {
        boundFunction = (BoundFunction) super.visitBoundFunction(boundFunction, context);
        disableSqlCacheForUnsupportedFunction(boundFunction);
        return TypeCoercionUtils.processBoundFunction(boundFunction);
    }

    private void disableSqlCacheForUnsupportedFunction(BoundFunction function) {
        if (wantToParseSqlFromSqlCache
                && (function instanceof Udf || function instanceof AIFunction || function instanceof AIAgg
                        || function instanceof IvmPlanSignatureFunc)) {
            getCascadesContext().getStatementContext().getSqlCacheContext()
                    .ifPresent(cache -> cache.setCannotProcessExpression(true));
        }
    }

    private ElementAt canonicalizeStructSelector(ElementAt elementAt) {
        Expression left = elementAt.left();
        Expression right = elementAt.right();
        if (left.getDataType() instanceof StructType && right instanceof StringLikeLiteral) {
            String selector = ((StringLikeLiteral) right).getStringValue();
            StructField field = ((StructType) left.getDataType()).getField(selector);
            if (field != null && !field.getName().equals(selector)) {
                // BE struct names use the normalized thrift identity and cannot Unicode-fold external spelling.
                return (ElementAt) elementAt.withChildren(left, new StringLiteral(field.getName()));
            }
        }
        return elementAt;
    }

    @Override
    public Expression visitWindow(WindowExpression windowExpression, ExpressionRewriteContext context) {
        windowExpression = (WindowExpression) super.visitWindow(windowExpression, context);
        Expression function = windowExpression.getFunction();
        if (function instanceof NullableAggregateFunction) {
            return windowExpression.withFunction(((NullableAggregateFunction) function).withAlwaysNullable(true));
        }
        return windowExpression;
    }

    /* ********************************************************************************************
     * type coercion
     * ******************************************************************************************** */

    @Override
    public Expression visitBitNot(BitNot bitNot, ExpressionRewriteContext context) {
        Expression child = bitNot.child().accept(this, context);
        return TypeCoercionUtils.processBitNot((BitNot) bitNot.withChildren(child));
    }

    @Override
    public Expression visitDivide(Divide divide, ExpressionRewriteContext context) {
        Expression left = divide.left().accept(this, context);
        Expression right = divide.right().accept(this, context);
        divide = (Divide) divide.withChildren(left, right);
        // type coercion
        return TypeCoercionUtils.processDivide(divide);
    }

    @Override
    public Expression visitIntegralDivide(IntegralDivide integralDivide, ExpressionRewriteContext context) {
        Expression left = integralDivide.left().accept(this, context);
        Expression right = integralDivide.right().accept(this, context);
        integralDivide = (IntegralDivide) integralDivide.withChildren(left, right);
        // type coercion
        return TypeCoercionUtils.processIntegralDivide(integralDivide);
    }

    @Override
    public Expression visitBinaryArithmetic(BinaryArithmetic binaryArithmetic, ExpressionRewriteContext context) {
        Expression left = binaryArithmetic.left().accept(this, context);
        Expression right = binaryArithmetic.right().accept(this, context);
        binaryArithmetic = (BinaryArithmetic) binaryArithmetic.withChildren(left, right);
        return TypeCoercionUtils.processBinaryArithmetic(binaryArithmetic);
    }

    @Override
    public Expression visitOr(Or or, ExpressionRewriteContext context) {
        List<Expression> children = ExpressionUtils.extractDisjunction(or);
        List<Expression> newChildren = Lists.newArrayListWithCapacity(children.size());
        boolean hasNewChild = false;
        for (Expression child : children) {
            Expression newChild = child.accept(this, context);
            if (newChild == null) {
                newChild = child;
            }
            if (newChild.getDataType().isNullType()) {
                newChild = NullLiteral.BOOLEAN_INSTANCE;
            } else {
                newChild = TypeCoercionUtils.castIfNotSameType(newChild, BooleanType.INSTANCE);
            }

            if (!child.equals(newChild)) {
                hasNewChild = true;
            }
            newChildren.add(newChild);
        }
        if (hasNewChild) {
            return processCompoundNewChildren(or, newChildren);
        } else {
            return or;
        }
    }

    @Override
    public Expression visitAnd(And and, ExpressionRewriteContext context) {
        List<Expression> children = ExpressionUtils.extractConjunction(and);
        List<Expression> newChildren = Lists.newArrayListWithCapacity(children.size());
        boolean hasNewChild = false;
        for (Expression child : children) {
            Expression newChild = child.accept(this, context);
            if (newChild == null) {
                newChild = child;
            }
            if (newChild.getDataType().isNullType()) {
                newChild = NullLiteral.BOOLEAN_INSTANCE;
            } else {
                newChild = TypeCoercionUtils.castIfNotSameType(newChild, BooleanType.INSTANCE);
            }

            if (!child.equals(newChild)) {
                hasNewChild = true;
            }
            newChildren.add(newChild);
        }
        if (hasNewChild) {
            return processCompoundNewChildren(and, newChildren);
        } else {
            return and;
        }
    }

    protected Expression processCompoundNewChildren(CompoundPredicate cp, List<Expression> newChildren) {
        if (cp instanceof And) {
            return ExpressionUtils.and(newChildren);
        } else {
            return ExpressionUtils.or(newChildren);
        }
    }

    @Override
    public Expression visitNot(Not not, ExpressionRewriteContext context) {
        // maybe is `not subquery`, we should bind it first
        Expression expr = super.visitNot(not, context);

        // expression is not subquery
        if (expr instanceof Not) {
            Expression child = not.child().accept(this, context);
            Expression newChild = TypeCoercionUtils.castIfNotSameType(child, BooleanType.INSTANCE);
            if (child != newChild) {
                return expr.withChildren(newChild);
            }
        }
        return expr;
    }

    @Override
    public Expression visitPlaceholder(Placeholder placeholder, ExpressionRewriteContext context) {
        if (context == null) {
            return super.visitPlaceholder(placeholder, context);
        }
        Expression realExpr = context.cascadesContext.getStatementContext()
                    .getIdToPlaceholderRealExpr().get(placeholder.getPlaceholderId());
        // In prepare stage, the realExpr has not been set, set it to StringLiteral so that we can plan the statement
        // and get the output slots in prepare stage, which is required by Mysql api definition.
        if (realExpr == null && context.cascadesContext.getStatementContext().isPrepareStage()) {
            realExpr = new StringLiteral(String.valueOf(placeholder.getPlaceholderId().asInt()));
        }
        return visit(realExpr, context);
    }

    // Register prepared statement placeholder id to related slot in comparison predicate.
    // Used to replace expression in ShortCircuit plan
    private void registerPlaceholderIdToSlot(ComparisonPredicate cp,
                    ExpressionRewriteContext context, Expression left, Expression right) {
        if (ConnectContext.get() != null
                && (ConnectContext.get().getCommand() == MysqlCommand.COM_STMT_EXECUTE
                || isFlightParameterAnalysis(context))) {
            // Used to replace expression in ShortCircuit plan
            if (cp.right() instanceof Placeholder && left instanceof SlotReference) {
                PlaceholderId id = ((Placeholder) cp.right()).getPlaceholderId();
                context.cascadesContext.getStatementContext().getIdToComparisonSlot().put(id, (SlotReference) left);
            } else if (cp.left() instanceof Placeholder && right instanceof SlotReference) {
                PlaceholderId id = ((Placeholder) cp.left()).getPlaceholderId();
                context.cascadesContext.getStatementContext().getIdToComparisonSlot().put(id, (SlotReference) right);
            }
        }
    }

    private boolean isFlightParameterAnalysis(ExpressionRewriteContext context) {
        return context != null && ConnectContext.get() != null
                && ConnectContext.get().getConnectType() == ConnectContext.ConnectType.ARROW_FLIGHT_SQL
                && !context.cascadesContext.getStatementContext().getPlaceholders().isEmpty();
    }

    private void registerFlightPredicateOperand(Expression operand, Expression compared,
            ExpressionRewriteContext context) {
        if (operand instanceof Placeholder && compared instanceof SlotReference) {
            // Record the native comparison type while the placeholder is still distinguishable.
            context.cascadesContext.getStatementContext().getIdToComparisonSlot().put(
                    ((Placeholder) operand).getPlaceholderId(), (SlotReference) compared);
        }
    }

    @Override
    public Expression visitComparisonPredicate(ComparisonPredicate cp, ExpressionRewriteContext context) {
        Expression left = cp.left().accept(this, context);
        Expression right = cp.right().accept(this, context);
        // Used to replace expression in ShortCircuit plan
        registerPlaceholderIdToSlot(cp, context, left, right);
        cp = (ComparisonPredicate) cp.withChildren(left, right);
        return isEqualityBetweenJoinChildren(cp)
                ? TypeCoercionUtils.processJoinComparisonPredicate(cp)
                : processScalarComparisonPredicate(cp);
    }

    private static Expression processScalarComparisonPredicate(ComparisonPredicate cp) {
        return foldOutOfRangeDecimalComparison(cp)
                .orElseGet(() -> TypeCoercionUtils.processComparisonPredicate(cp));
    }

    static Optional<Expression> foldOutOfRangeDecimalComparison(ComparisonPredicate predicate) {
        ComparisonPredicate cp = predicate.left() instanceof NumericLiteral ? predicate.commute() : predicate;
        if (!cp.left().isColumnFromTable() || !(cp.left().getDataType() instanceof DecimalV3Type)
                || !(cp.right() instanceof DecimalV3Literal || cp.right() instanceof IntegerLikeLiteral)) {
            return Optional.empty();
        }
        DecimalV3Type type = (DecimalV3Type) cp.left().getDataType();
        if (!DecimalV3Type.narrowToDecimal128IfDisabled(type).equals(type)) {
            return Optional.empty();
        }
        Optional<Pair<BigDecimal, BigDecimal>> range = TypeCoercionUtils.getDataTypeMinMaxValue(type);
        if (!range.isPresent()) {
            return Optional.empty();
        }
        BigDecimal value = ((NumericLiteral) cp.right()).getBigDecimalValue();
        boolean below = value.compareTo(range.get().first) < 0;
        boolean above = value.compareTo(range.get().second) > 0;
        if (!below && !above) {
            return Optional.empty();
        }
        // Decide against the original column range before a coercion cast rounds an impossible value into it.
        if (cp instanceof NullSafeEqual) {
            return Optional.of(BooleanLiteral.FALSE);
        }
        boolean result = (below && (cp instanceof GreaterThan || cp instanceof GreaterThanEqual))
                || (above && (cp instanceof LessThan || cp instanceof LessThanEqual));
        return Optional.of(result ? ExpressionUtils.trueOrNull(cp.left()) : ExpressionUtils.falseOrNull(cp.left()));
    }

    private boolean isEqualityBetweenJoinChildren(ComparisonPredicate comparisonPredicate) {
        if (!(comparisonPredicate instanceof EqualPredicate) || !(currentPlan instanceof LogicalJoin)) {
            return false;
        }
        LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) currentPlan;
        Set<Slot> leftInputs = comparisonPredicate.left().getInputSlots();
        Set<Slot> rightInputs = comparisonPredicate.right().getInputSlots();
        if (leftInputs.isEmpty() || rightInputs.isEmpty()) {
            return false;
        }
        Set<Slot> leftOutputs = join.left().getOutputSet();
        Set<Slot> rightOutputs = join.right().getOutputSet();
        return (leftOutputs.containsAll(leftInputs) && rightOutputs.containsAll(rightInputs))
                || (rightOutputs.containsAll(leftInputs) && leftOutputs.containsAll(rightInputs));
    }

    @Override
    public Expression visitCaseWhen(CaseWhen caseWhen, ExpressionRewriteContext context) {
        if (caseWhen.getValue().isPresent()) {
            // Simple case: CASE value WHEN cond THEN result ...
            // Analyze value once, then construct EqualTo(analyzedValue, analyzedCond) per WhenClause
            Expression analyzedValue = caseWhen.getValue().get().accept(this, context);

            List<WhenClause> newWhenClauses = new ArrayList<>();
            for (WhenClause whenClause : caseWhen.getWhenClauses()) {
                Expression operand = whenClause.getOperand().accept(this, context);
                Expression result = whenClause.getResult().accept(this, context);
                Expression equalTo = processScalarComparisonPredicate(
                        new EqualTo(analyzedValue, operand));
                newWhenClauses.add(new WhenClause(equalTo, result));
            }

            CaseWhen newCaseWhen;
            if (caseWhen.getDefaultValue().isPresent()) {
                Expression analyzedDefault = caseWhen.getDefaultValue().get().accept(this, context);
                newCaseWhen = new CaseWhen(newWhenClauses, analyzedDefault);
            } else {
                newCaseWhen = new CaseWhen(newWhenClauses);
            }
            newCaseWhen.checkLegalityBeforeTypeCoercion();
            return TypeCoercionUtils.processCaseWhen(newCaseWhen);
        }

        // Searched case: standard handling
        Builder<Expression> rewrittenChildren = ImmutableList.builderWithExpectedSize(caseWhen.arity());
        for (Expression child : caseWhen.children()) {
            rewrittenChildren.add(child.accept(this, context));
        }
        CaseWhen newCaseWhen = caseWhen.withChildren(rewrittenChildren.build());
        newCaseWhen.checkLegalityBeforeTypeCoercion();
        return TypeCoercionUtils.processCaseWhen(newCaseWhen);
    }

    @Override
    public Expression visitWhenClause(WhenClause whenClause, ExpressionRewriteContext context) {
        Expression operand = whenClause.getOperand().accept(this, context);
        Expression result = whenClause.getResult().accept(this, context);
        return whenClause.withChildren(TypeCoercionUtils.castIfNotSameType(operand, BooleanType.INSTANCE), result);
    }

    private void registerFlightPredicateTypes(Expression predicate, List<Expression> resolved,
            ExpressionRewriteContext context) {
        Expression compared = resolved.get(0);
        if (predicate.child(0) instanceof Placeholder) {
            // Use only known columns. A value bound to another marker must not change the
            // inferred type between Prepare and execution, nor should the order of mixed columns.
            compared = null;
            for (int i = 1; i < resolved.size(); i++) {
                Expression peer = resolved.get(i);
                if (predicate.child(i) instanceof Placeholder || peer.getDataType().isNullType()) {
                    continue;
                }
                if (!(peer instanceof SlotReference)
                        || (compared != null && !compared.getDataType().equals(peer.getDataType()))) {
                    return;
                }
                compared = peer;
            }
        }
        for (Expression operand : predicate.children()) {
            registerFlightPredicateOperand(operand, compared, context);
        }
    }

    @Override
    public Expression visitInPredicate(InPredicate inPredicate, ExpressionRewriteContext context) {
        List<Expression> rewrittenChildren = inPredicate.children().stream()
                .map(e -> e.accept(this, context)).collect(Collectors.toList());
        if (isFlightParameterAnalysis(context)) {
            registerFlightPredicateTypes(inPredicate, rewrittenChildren, context);
        }
        InPredicate newInPredicate = inPredicate.withChildren(rewrittenChildren);
        if (rewrittenChildren.size() == 2) {
            Optional<Expression> outOfRange = foldOutOfRangeDecimalComparison(
                    new EqualTo(rewrittenChildren.get(0), rewrittenChildren.get(1)));
            if (outOfRange.isPresent()) {
                return outOfRange.get();
            }
        }
        return TypeCoercionUtils.processInPredicate(newInPredicate);
    }

    @Override
    public Expression visitBetween(Between between, ExpressionRewriteContext context) {
        Expression compareExpr = between.getCompareExpr().accept(this, context);
        Expression lowerBound = between.getLowerBound().accept(this, context);
        Expression upperBound = between.getUpperBound().accept(this, context);
        if (isFlightParameterAnalysis(context)) {
            registerFlightPredicateTypes(between, List.of(compareExpr, lowerBound, upperBound), context);
        }
        if (lowerBound.equals(upperBound)) {
            // rewrite `x between a and a` to `x = a`
            return processScalarComparisonPredicate(new EqualTo(compareExpr, lowerBound));
        } else {
            return new And(
                    processScalarComparisonPredicate(new GreaterThanEqual(compareExpr, lowerBound)),
                    processScalarComparisonPredicate(new LessThanEqual(compareExpr, upperBound)));
        }
    }

    @Override
    public Expression visitIsTrue(IsTrue isTrue, ExpressionRewriteContext context) {
        Expression child = isTrue.child().accept(this, context);
        if (!child.getDataType().isBooleanType()) {
            child = new Cast(child, BooleanType.INSTANCE);
        }
        return new And(child, new Not(new IsNull(child)));
    }

    @Override
    public Expression visitIsFalse(IsFalse isFalse, ExpressionRewriteContext context) {
        Expression child = isFalse.child().accept(this, context);
        if (!child.getDataType().isBooleanType()) {
            child = new Cast(child, BooleanType.INSTANCE);
        }
        return new And(new Not(child), new Not(new IsNull(child)));
    }

    @Override
    public Expression visitInSubquery(InSubquery inSubquery, ExpressionRewriteContext context) {
        // Analysis replaces a marker with its literal. Keep the original operand so Flight
        // can track the subquery column before comparison coercion widens its type.
        Expression operand = inSubquery.getCompareExpr();
        inSubquery = (InSubquery) super.visitInSubquery(inSubquery, context);

        // compareExpr already analyze when invoke super.visitInSubquery
        Expression newCompareExpr = inSubquery.getCompareExpr();
        Optional<Expression> typeCoercionExpr = inSubquery.getTypeCoercionExpr();

        // ATTN: support a trick usage of Doris: integral type in bitmap union column. For example:
        //   SELECT 1 IN (SELECT bitmap_empty() FROM DUAL);
        if (inSubquery.getSubqueryOutput().getDataType().isBitmapType()) {
            if (!newCompareExpr.getDataType().isBigIntType()) {
                newCompareExpr = new Cast(newCompareExpr, BigIntType.INSTANCE);
            }
        } else {
            if (isFlightParameterAnalysis(context)) {
                registerFlightPredicateOperand(operand, inSubquery.getQueryPlan().getOutput().get(0), context);
            }
            ComparisonPredicate afterTypeCoercion = (ComparisonPredicate) TypeCoercionUtils.processComparisonPredicate(
                    new EqualTo(newCompareExpr, inSubquery.getSubqueryOutput()));
            newCompareExpr = afterTypeCoercion.left();
            if (afterTypeCoercion.right() != inSubquery.getSubqueryOutput()) {
                typeCoercionExpr = Optional.of(afterTypeCoercion.right());
            }
        }
        if (getScope().getOuterScope().isPresent()) {
            Scope outerScope = getScope().getOuterScope().get();
            for (Slot slot : newCompareExpr.getInputSlots()) {
                if (outerScope.getCorrelatedSlots().contains(slot)) {
                    throw new AnalysisException(
                            String.format("access outer query column %s in expression %s is not supported",
                                    slot, inSubquery));
                }
            }
        }
        return new InSubquery(newCompareExpr, inSubquery.getQueryPlan(),
                inSubquery.getCorrelateSlots(), typeCoercionExpr,
                inSubquery.isNot());
    }

    @Override
    public Expression visitMatch(Match match, ExpressionRewriteContext context) {
        Expression left = match.left().accept(this, context);
        Expression right = match.right().accept(this, context);

        // check child type
        if (!left.getDataType().isStringLikeType()
                && !(left.getDataType() instanceof ArrayType
                && ((ArrayType) left.getDataType()).getItemType().isStringLikeType())
                && !left.getDataType().isVariantType()) {
            throw new AnalysisException(String.format(
                    "left operand '%s' part of predicate "
                            + "'%s' should return type 'STRING', 'ARRAY<STRING> or VARIANT' but "
                            + "returns type '%s'.",
                    left.toSql(), match.toSql(), left.getDataType()));
        }

        if (!right.getDataType().isStringLikeType() && !right.getDataType().isNullType()) {
            throw new AnalysisException(String.format(
                    "right operand '%s' part of predicate " + "'%s' should return type 'STRING' but "
                            + "returns type '%s'.",
                    right.toSql(), match.toSql(), right.getDataType()));
        }

        if (left.getDataType().isVariantType()) {
            if (Match.hasVariantValuesIndex(left)) {
                if (match.op() != Operator.MATCH_ANY && match.op() != Operator.MATCH_ALL) {
                    throw new AnalysisException("VARIANT root column supports only MATCH, MATCH_ANY, and MATCH_ALL. "
                            + "Please query a subcolumn for " + match);
                }
                if (!right.isConstant()) {
                    throw new AnalysisException("VARIANT root MATCH requires a constant query expression: "
                            + right.toSql());
                }
            } else {
                left = new Cast(left, right.getDataType());
            }
        }

        return match.withChildren(left, right);
    }

    @Override
    public Expression visitCast(Cast cast, ExpressionRewriteContext context) {
        cast = (Cast) super.visitCast(cast, context);
        if (cast instanceof SpatialMergeBranchCast) {
            Expression value = ConnectorSpatialWriteNormalizer.normalizeBoundSpatialNulls(
                    cast.child(), cast.getDataType());
            return TypeCoercionUtils.castIfNotSameType(value, cast.getDataType());
        }
        cast = cast.withTargetType(TypeCoercionUtils.resolveAggStateDeclarations(cast.getDataType()));

        // NOTICE: just for compatibility with legacy planner.
        if (cast.child().getDataType().isComplexType() || cast.getDataType().isComplexType()) {
            TypeCoercionUtils.checkCanCastTo(cast.child().getDataType(), cast.getDataType());
        }
        return cast;
    }

    private BoundStar bindQualifiedStar(List<String> qualifierStar, List<Slot> boundSlots) {
        // FIXME: compatible with previous behavior:
        // https://github.com/apache/doris/pull/10415/files/3fe9cb0c3f805ab3a9678033b281b16ad93ec60a#r910239452
        List<Slot> slots = boundSlots.stream().filter(boundSlot -> {
            switch (qualifierStar.size()) {
                // table.*
                case 1:
                    List<String> boundSlotQualifier = boundSlot.getQualifier();
                    switch (boundSlotQualifier.size()) {
                        // bound slot is `column` and no qualified
                        case 0:
                            return false;
                        case 1: { // bound slot is `table`.`column`
                            String catName = extractCatalogName(boundSlotQualifier);
                            int lct = resolveLowerCaseTableNames(catName);
                            return sameTableName(qualifierStar.get(0), boundSlotQualifier.get(0), lct);
                        }
                        case 2: { // bound slot is `db`.`table`.`column`
                            String catName = extractCatalogName(boundSlotQualifier);
                            int lct = resolveLowerCaseTableNames(catName);
                            return sameTableName(qualifierStar.get(0), boundSlotQualifier.get(1), lct);
                        }
                        case 3: { // bound slot is `catalog`.`db`.`table`.`column`
                            String catName = extractCatalogName(boundSlotQualifier);
                            int lct = resolveLowerCaseTableNames(catName);
                            return sameTableName(qualifierStar.get(0), boundSlotQualifier.get(2), lct);
                        }
                        default:
                            throw new AnalysisException("Not supported qualifier: "
                                    + StringUtils.join(qualifierStar, "."));
                    }
                case 2: // db.table.*
                    boundSlotQualifier = boundSlot.getQualifier();
                    switch (boundSlotQualifier.size()) {
                        // bound slot is `column` and no qualified
                        case 0:
                        case 1: // bound slot is `table`.`column`
                            return false;
                        case 2: { // bound slot is `db`.`table`.`column`
                            String catName = extractCatalogName(boundSlotQualifier);
                            int lct = resolveLowerCaseTableNames(catName);
                            int lcdb = resolveLowerCaseDatabaseNames(catName);
                            return compareDbNameIgnoreClusterName(
                                        qualifierStar.get(0), boundSlotQualifier.get(0), lcdb)
                                    && sameTableName(qualifierStar.get(1), boundSlotQualifier.get(1), lct);
                        }
                        case 3: { // bound slot is `catalog`.`db`.`table`.`column`
                            String catName = extractCatalogName(boundSlotQualifier);
                            int lct = resolveLowerCaseTableNames(catName);
                            int lcdb = resolveLowerCaseDatabaseNames(catName);
                            return compareDbNameIgnoreClusterName(
                                        qualifierStar.get(0), boundSlotQualifier.get(1), lcdb)
                                    && sameTableName(qualifierStar.get(1), boundSlotQualifier.get(2), lct);
                        }
                        default:
                            throw new AnalysisException("Not supported qualifier: "
                                    + StringUtils.join(qualifierStar, ".") + ".*");
                    }
                case 3: // catalog.db.table.*
                    boundSlotQualifier = boundSlot.getQualifier();
                    switch (boundSlotQualifier.size()) {
                        // bound slot is `column` and no qualified
                        case 0:
                        case 1: // bound slot is `table`.`column`
                        case 2: // bound slot is `db`.`table`.`column`
                            return false;
                        case 3: { // bound slot is `catalog`.`db`.`table`.`column`
                            String catName = extractCatalogName(boundSlotQualifier);
                            int lct = resolveLowerCaseTableNames(catName);
                            int lcdb = resolveLowerCaseDatabaseNames(catName);
                            return qualifierStar.get(0).equalsIgnoreCase(boundSlotQualifier.get(0))
                                    && compareDbNameIgnoreClusterName(
                                            qualifierStar.get(1), boundSlotQualifier.get(1), lcdb)
                                    && sameTableName(qualifierStar.get(2), boundSlotQualifier.get(2), lct);
                        }
                        default:
                            throw new AnalysisException("Not supported qualifier: "
                                    + StringUtils.join(qualifierStar, ".") + ".*");
                    }
                default:
                    throw new AnalysisException("Not supported name: "
                            + StringUtils.join(qualifierStar, ".") + ".*");
            }
        }).collect(Collectors.toList());

        if (slots.isEmpty()) {
            throw new AnalysisException("unknown qualifier: " + StringUtils.join(qualifierStar, ".") + ".*");
        }
        return new BoundStar(slots);
    }

    protected List<? extends Expression> bindSlotByThisScope(UnboundSlot unboundSlot) {
        return bindSlotByScope(unboundSlot, getScope());
    }

    protected SlotBinding bindSlotByRelationQualifierInThisScope(UnboundSlot unboundSlot) {
        return bindSlotByRelationQualifier(unboundSlot, getScope());
    }

    protected List<Expression> bindExactSlotsByThisScope(UnboundSlot unboundSlot, Scope scope) {
        return bindExactSlotsByThisScope(unboundSlot, scope, false).getBoundSlots();
    }

    protected SlotBinding bindExactSlotsByThisScope(
            UnboundSlot unboundSlot, Scope scope, boolean bindRelationQualifierOnly) {
        SlotBinding binding = bindSlotByScope(unboundSlot, scope, bindRelationQualifierOnly);
        List<Expression> candidates = binding.getBoundSlots();
        if (candidates.size() == 1) {
            return binding;
        }
        List<Expression> extractSlots = Utils.filterImmutableList(candidates, bound ->
                bound instanceof Slot && unboundSlot.getNameParts().size() == ((Slot) bound).getQualifier().size() + 1
        );
        // we should return origin candidates slots if extract slots is empty,
        // and then throw an ambiguous exception
        return binding.withBoundSlots(!extractSlots.isEmpty() ? extractSlots : candidates);
    }

    private List<Slot> addSqlIndexInfo(List<Slot> slots, Optional<Pair<Integer, Integer>> indexInSql) {
        if (!indexInSql.isPresent()) {
            return slots;
        }
        List<Slot> newSlots = new ArrayList<>();
        for (Slot slot : slots) {
            newSlots.add(slot.withIndexInSql(indexInSql.get()));
        }
        return newSlots;
    }

    /** bindSlotByScope */
    public List<Expression> bindSlotByScope(UnboundSlot unboundSlot, Scope scope) {
        List<String> nameParts = unboundSlot.getNameParts();
        Optional<Pair<Integer, Integer>> idxInSql = unboundSlot.getIndexInSqlString();
        int namePartSize = nameParts.size();
        switch (namePartSize) {
            // column
            case 1: {
                return (List<Expression>) bindExpressionByColumn(unboundSlot, nameParts, idxInSql, scope);
            }
            // table.column
            case 2: {
                return (List<Expression>) bindExpressionByTableColumn(unboundSlot, nameParts, idxInSql, scope);
            }
            // db.table.column
            case 3: {
                return (List<Expression>) bindExpressionByDbTableColumn(unboundSlot, nameParts, idxInSql, scope);
            }
            // catalog.db.table.column
            default: {
                return (List<Expression>) bindExpressionByCatalogDbTableColumn(unboundSlot, nameParts, idxInSql, scope);
            }
        }
    }

    protected SlotBinding bindSlotByScope(
            UnboundSlot unboundSlot, Scope scope, boolean bindRelationQualifierOnly) {
        return bindRelationQualifierOnly
                ? bindSlotByRelationQualifier(unboundSlot, scope)
                : new SlotBinding(bindSlotByScope(unboundSlot, scope), false);
    }

    /** Bind a multipart slot as a relation-qualified column, without treating its first part as a column. */
    protected SlotBinding bindSlotByRelationQualifier(UnboundSlot unboundSlot, Scope scope) {
        List<? extends Expression> bounded = bindSlotsByRelationQualifier(unboundSlot, scope);
        return bounded.isEmpty()
                ? new SlotBinding(bounded,
                        () -> containsRelationQualifier(unboundSlot.getNameParts(), scope))
                : new SlotBinding(bounded, false);
    }

    private List<? extends Expression> bindSlotsByRelationQualifier(UnboundSlot unboundSlot, Scope scope) {
        List<String> nameParts = unboundSlot.getNameParts();
        Optional<Pair<Integer, Integer>> idxInSql = unboundSlot.getIndexInSqlString();
        List<? extends Expression> bounded;
        switch (nameParts.size()) {
            case 1:
                bounded = ImmutableList.of();
                break;
            case 2:
                bounded = bindExpressionByTableColumn(
                        unboundSlot, nameParts, idxInSql, scope, false);
                break;
            case 3:
                bounded = bindExpressionByDbTableColumn(
                        unboundSlot, nameParts, idxInSql, scope, false);
                break;
            default:
                bounded = bindExpressionByCatalogDbTableColumn(
                        unboundSlot, nameParts, idxInSql, scope, false);
                break;
        }
        return bounded;
    }

    private boolean containsRelationQualifier(List<String> nameParts, Scope scope) {
        int lastRelationNameIndex = Math.min(2, nameParts.size() - 2);
        for (int relationNameIndex = 0; relationNameIndex <= lastRelationNameIndex; relationNameIndex++) {
            for (List<String> qualifier
                    : scope.findRelationQualifiersIgnoreCase(nameParts.get(relationNameIndex))) {
                String catalogName = extractCatalogName(qualifier);
                int lowerCaseTableNames = resolveLowerCaseTableNames(catalogName);
                int lowerCaseDatabaseNames = resolveLowerCaseDatabaseNames(catalogName);
                if (nameParts.size() >= 4 && qualifier.size() >= 3
                        && qualifier.get(qualifier.size() - 3).equalsIgnoreCase(nameParts.get(0))
                        && compareDbNameIgnoreClusterName(qualifier.get(qualifier.size() - 2),
                                nameParts.get(1), lowerCaseDatabaseNames)
                        && sameTableName(qualifier.get(qualifier.size() - 1),
                                nameParts.get(2), lowerCaseTableNames)) {
                    return true;
                }
                if (nameParts.size() >= 3 && qualifier.size() >= 2
                        && compareDbNameIgnoreClusterName(qualifier.get(qualifier.size() - 2),
                                nameParts.get(0), lowerCaseDatabaseNames)
                        && sameTableName(qualifier.get(qualifier.size() - 1),
                                nameParts.get(1), lowerCaseTableNames)) {
                    return true;
                }
                if (sameTableName(qualifier.get(qualifier.size() - 1),
                        nameParts.get(0), lowerCaseTableNames)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Relation-qualified binding candidates and whether that qualifier exists in the searched scope. */
    protected static class SlotBinding {
        private final List<Expression> boundSlots;
        private final Supplier<Boolean> relationQualifierOccupied;

        protected SlotBinding(List<? extends Expression> boundSlots, boolean relationQualifierOccupied) {
            this(boundSlots, () -> relationQualifierOccupied);
        }

        private SlotBinding(List<? extends Expression> boundSlots, Supplier<Boolean> relationQualifierOccupied) {
            this.boundSlots = ImmutableList.copyOf(boundSlots);
            this.relationQualifierOccupied = relationQualifierOccupied;
        }

        protected List<Expression> getBoundSlots() {
            return boundSlots;
        }

        protected boolean isRelationQualifierOccupied() {
            return relationQualifierOccupied.get();
        }

        protected SlotBinding firstOrEmpty() {
            return boundSlots.isEmpty()
                    ? this
                    : new SlotBinding(ImmutableList.of(boundSlots.get(0)), relationQualifierOccupied);
        }

        private SlotBinding withBoundSlots(List<? extends Expression> boundSlots) {
            return new SlotBinding(boundSlots, relationQualifierOccupied);
        }

        protected SlotBinding withQualifierOccupancyFrom(SlotBinding other) {
            return new SlotBinding(boundSlots,
                    () -> relationQualifierOccupied.get() || other.relationQualifierOccupied.get());
        }
    }

    private List<? extends Expression> bindExpressionByCatalogDbTableColumn(
            UnboundSlot unboundSlot, List<String> nameParts, Optional<Pair<Integer, Integer>> idxInSql, Scope scope) {
        return bindExpressionByCatalogDbTableColumn(unboundSlot, nameParts, idxInSql, scope, true);
    }

    private List<? extends Expression> bindExpressionByCatalogDbTableColumn(
            UnboundSlot unboundSlot, List<String> nameParts, Optional<Pair<Integer, Integer>> idxInSql,
            Scope scope, boolean fallbackToColumn) {
        List<Slot> slots = bindSingleSlotByCatalog(
                        nameParts.get(0), nameParts.get(1), nameParts.get(2), nameParts.get(3), scope);
        if (slots.isEmpty()) {
            return bindExpressionByDbTableColumn(unboundSlot, nameParts, idxInSql, scope, fallbackToColumn);
        } else if (slots.size() > 1) {
            return addSqlIndexInfo(slots, idxInSql);
        }
        if (nameParts.size() == 4) {
            return addSqlIndexInfo(slots, idxInSql);
        }

        Optional<Expression> expression = bindNestedFields(
                unboundSlot, slots.get(0), nameParts.subList(4, nameParts.size())
        );
        if (!expression.isPresent()) {
            return addSqlIndexInfo(slots, idxInSql);
        }
        return ImmutableList.of(expression.get());
    }

    private List<? extends Expression> bindExpressionByDbTableColumn(
            UnboundSlot unboundSlot, List<String> nameParts, Optional<Pair<Integer, Integer>> idxInSql, Scope scope) {
        return bindExpressionByDbTableColumn(unboundSlot, nameParts, idxInSql, scope, true);
    }

    private List<? extends Expression> bindExpressionByDbTableColumn(
            UnboundSlot unboundSlot, List<String> nameParts, Optional<Pair<Integer, Integer>> idxInSql,
            Scope scope, boolean fallbackToColumn) {
        List<Slot> slots = bindSingleSlotByDb(nameParts.get(0), nameParts.get(1), nameParts.get(2), scope);
        if (slots.isEmpty()) {
            return bindExpressionByTableColumn(unboundSlot, nameParts, idxInSql, scope, fallbackToColumn);
        } else if (slots.size() > 1) {
            return addSqlIndexInfo(slots, idxInSql);
        }
        if (nameParts.size() == 3) {
            return addSqlIndexInfo(slots, idxInSql);
        }

        Optional<Expression> expression = bindNestedFields(
                unboundSlot, slots.get(0), nameParts.subList(3, nameParts.size())
        );
        if (!expression.isPresent()) {
            return addSqlIndexInfo(slots, idxInSql);
        }
        return ImmutableList.of(expression.get());
    }

    private List<? extends Expression> bindExpressionByTableColumn(
            UnboundSlot unboundSlot, List<String> nameParts, Optional<Pair<Integer, Integer>> idxInSql, Scope scope) {
        return bindExpressionByTableColumn(unboundSlot, nameParts, idxInSql, scope, true);
    }

    private List<? extends Expression> bindExpressionByTableColumn(
            UnboundSlot unboundSlot, List<String> nameParts, Optional<Pair<Integer, Integer>> idxInSql,
            Scope scope, boolean fallbackToColumn) {
        List<Slot> slots = bindSingleSlotByTable(nameParts.get(0), nameParts.get(1), scope);
        if (slots.isEmpty()) {
            return fallbackToColumn
                    ? bindExpressionByColumn(unboundSlot, nameParts, idxInSql, scope)
                    : ImmutableList.of();
        } else if (slots.size() > 1) {
            return addSqlIndexInfo(slots, idxInSql);
        }
        if (nameParts.size() == 2) {
            return addSqlIndexInfo(slots, idxInSql);
        }

        Optional<Expression> expression = bindNestedFields(
                unboundSlot, slots.get(0), nameParts.subList(2, nameParts.size())
        );
        if (!expression.isPresent()) {
            return addSqlIndexInfo(slots, idxInSql);
        }
        return ImmutableList.of(expression.get());
    }

    private List<? extends Expression> bindExpressionByColumn(
            UnboundSlot unboundSlot, List<String> nameParts, Optional<Pair<Integer, Integer>> idxInSql, Scope scope) {
        List<Slot> slots = bindSingleSlotByName(nameParts.get(0), scope);
        if (slots.size() != 1) {
            return addSqlIndexInfo(slots, idxInSql);
        }
        if (nameParts.size() == 1) {
            return addSqlIndexInfo(slots, idxInSql);
        }
        Optional<Expression> expression = bindNestedFields(
                unboundSlot, slots.get(0), nameParts.subList(1, nameParts.size())
        );
        if (!expression.isPresent()) {
            return addSqlIndexInfo(slots, idxInSql);
        }
        return ImmutableList.of(expression.get());
    }

    private Optional<Expression> bindNestedFields(UnboundSlot unboundSlot, Slot slot, List<String> fieldNames) {
        Expression expression = slot;
        String lastFieldName = slot.getName();
        for (String fieldName : fieldNames) {
            DataType dataType = expression.getDataType();
            if (dataType.isStructType()) {
                StructType structType = (StructType) dataType;
                StructField field = structType.getField(fieldName);
                if (field == null) {
                    throw new AnalysisException("No such struct field '" + fieldName + "' in '" + lastFieldName + "'");
                }
                lastFieldName = fieldName;
                // Dereference-created selectors also cross the thrift boundary and must use runtime identity.
                expression = new ElementAt(expression, new StringLiteral(field.getName()));
                continue;
            } else if (dataType.isMapType()) {
                expression = new ElementAt(expression, new StringLiteral(fieldName));
                continue;
            } else if (dataType.isVariantType()) {
                expression = new ElementAt(expression, new StringLiteral(fieldName));
                continue;
            }
            throw new AnalysisException("No such field '" + fieldName + "' in '" + lastFieldName + "'");
        }
        addNestedFieldsSqlIndexInfo(unboundSlot, slot, fieldNames);
        return Optional.of(new Alias(expression, unboundSlot.getName(), slot.getQualifier()));
    }

    private void addNestedFieldsSqlIndexInfo(UnboundSlot unboundSlot, Slot slot, List<String> fieldNames) {
        Optional<Pair<Integer, Integer>> indexInSql = unboundSlot.getIndexInSqlString();
        if (!indexInSql.isPresent()) {
            return;
        }
        ConnectContext connectContext = ConnectContext.get();
        if (connectContext == null || connectContext.getStatementContext() == null) {
            return;
        }
        List<String> fullName = new ArrayList<>(slot.getQualifier());
        fullName.add(slot.getName());
        fullName.addAll(fieldNames);
        connectContext.getStatementContext().addIndexInSqlToString(indexInSql.get(),
                Utils.qualifiedNameWithBackquote(fullName));
    }

    public static boolean sameTableName(String boundSlot, String unboundSlot, int lowerCaseTableNames) {
        if (lowerCaseTableNames == 0) {
            return boundSlot.equals(unboundSlot);
        } else {
            return boundSlot.equalsIgnoreCase(unboundSlot);
        }
    }

    /** Extract catalog name from bound slot qualifier, fallback to current catalog */
    private String extractCatalogName(List<String> boundSlotQualifier) {
        if (boundSlotQualifier.size() >= 3) {
            return boundSlotQualifier.get(boundSlotQualifier.size() - 3);
        }
        ConnectContext ctx = ConnectContext.get();
        return (ctx != null) ? ctx.getDefaultCatalog() : null;
    }

    private int resolveLowerCaseTableNames(String catalogName) {
        CascadesContext cascadesCtx = getCascadesContext();
        if (cascadesCtx != null) {
            return cascadesCtx.getStatementContext().getLowerCaseTableNames(catalogName);
        }
        return Env.getLowerCaseTableNames(catalogName);
    }

    private int resolveLowerCaseDatabaseNames(String catalogName) {
        CascadesContext cascadesCtx = getCascadesContext();
        if (cascadesCtx != null) {
            return cascadesCtx.getStatementContext().getLowerCaseDatabaseNames(catalogName);
        }
        return Env.getLowerCaseDatabaseNames(catalogName);
    }

    private boolean shouldBindSlotBy(int namePartSize, Slot boundSlot) {
        return namePartSize <= boundSlot.getQualifier().size() + 1;
    }

    private List<Slot> bindSingleSlotByName(String name, Scope scope) {
        int namePartSize = 1;
        Builder<Slot> usedSlots = ImmutableList.builderWithExpectedSize(1);
        for (Slot boundSlot : scope.findSlotIgnoreCase(name, false)) {
            if (!shouldBindSlotBy(namePartSize, boundSlot)) {
                continue;
            }
            // set sql case as alias
            usedSlots.add(boundSlot.withName(name));
        }
        return usedSlots.build();
    }

    private List<Slot> bindSingleSlotByTable(String table, String name, Scope scope) {
        int namePartSize = 2;
        Builder<Slot> usedSlots = ImmutableList.builderWithExpectedSize(1);
        for (Slot boundSlot : scope.findSlotIgnoreCase(name, true)) {
            if (!shouldBindSlotBy(namePartSize, boundSlot)) {
                continue;
            }
            List<String> boundSlotQualifier = boundSlot.getQualifier();
            String boundSlotTable = boundSlotQualifier.get(boundSlotQualifier.size() - 1);
            String catalogName = extractCatalogName(boundSlotQualifier);
            int lctNames = resolveLowerCaseTableNames(catalogName);
            if (!sameTableName(boundSlotTable, table, lctNames)) {
                continue;
            }
            // set sql case as alias
            usedSlots.add(boundSlot.withName(name));
        }
        return usedSlots.build();
    }

    private List<Slot> bindSingleSlotByDb(String db, String table, String name, Scope scope) {
        int namePartSize = 3;
        Builder<Slot> usedSlots = ImmutableList.builderWithExpectedSize(1);
        for (Slot boundSlot : scope.findSlotIgnoreCase(name, true)) {
            if (!shouldBindSlotBy(namePartSize, boundSlot)) {
                continue;
            }
            List<String> boundSlotQualifier = boundSlot.getQualifier();
            String boundSlotDb = boundSlotQualifier.get(boundSlotQualifier.size() - 2);
            String boundSlotTable = boundSlotQualifier.get(boundSlotQualifier.size() - 1);
            String catalogName = extractCatalogName(boundSlotQualifier);
            int lctNames = resolveLowerCaseTableNames(catalogName);
            int lcdbNames = resolveLowerCaseDatabaseNames(catalogName);
            if (!compareDbNameIgnoreClusterName(boundSlotDb, db, lcdbNames)
                    || !sameTableName(boundSlotTable, table, lctNames)) {
                continue;
            }
            // set sql case as alias
            usedSlots.add(boundSlot.withName(name));
        }
        return usedSlots.build();
    }

    private List<Slot> bindSingleSlotByCatalog(String catalog, String db, String table, String name, Scope scope) {
        int namePartSize = 4;
        Builder<Slot> usedSlots = ImmutableList.builderWithExpectedSize(1);
        for (Slot boundSlot : scope.findSlotIgnoreCase(name, true)) {
            if (!shouldBindSlotBy(namePartSize, boundSlot)) {
                continue;
            }
            List<String> boundSlotQualifier = boundSlot.getQualifier();
            String boundSlotCatalog = boundSlotQualifier.get(boundSlotQualifier.size() - 3);
            String boundSlotDb = boundSlotQualifier.get(boundSlotQualifier.size() - 2);
            String boundSlotTable = boundSlotQualifier.get(boundSlotQualifier.size() - 1);
            String catalogName = extractCatalogName(boundSlotQualifier);
            int lctNames = resolveLowerCaseTableNames(catalogName);
            int lcdbNames = resolveLowerCaseDatabaseNames(catalogName);
            if (!boundSlotCatalog.equalsIgnoreCase(catalog)
                    || !compareDbNameIgnoreClusterName(boundSlotDb, db, lcdbNames)
                    || !sameTableName(boundSlotTable, table, lctNames)) {
                continue;
            }
            // set sql case as alias
            usedSlots.add(boundSlot.withName(name));
        }
        return usedSlots.build();
    }

    /**compareDbNameIgnoreClusterName.*/
    public static boolean compareDbNameIgnoreClusterName(String name1, String name2,
            int lowerCaseDatabaseNames) {
        boolean ignoreCase = (lowerCaseDatabaseNames != 0);
        if (ignoreCase ? name1.equalsIgnoreCase(name2) : name1.equals(name2)) {
            return true;
        }
        // Strip cluster namespace prefix (before ':')
        String stripped1 = name1;
        int idx1 = name1.indexOf(":");
        if (idx1 > -1) {
            stripped1 = name1.substring(idx1 + 1);
        }
        String stripped2 = name2;
        int idx2 = name2.indexOf(":");
        if (idx2 > -1) {
            stripped2 = name2.substring(idx2 + 1);
        }
        return ignoreCase ? stripped1.equalsIgnoreCase(stripped2) : stripped1.equals(stripped2);
    }
}
