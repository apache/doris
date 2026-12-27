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

package org.apache.doris.nereids.analyzer;

import org.apache.doris.catalog.FunctionLookupScope;
import org.apache.doris.nereids.exceptions.UnboundException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.shape.UnaryExpression;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DataType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * The expression of a data policy - a row filter conjunct or a data mask - between the place it is parsed from
 * the policy's text (LogicalCheckPolicy.findPolicy) and the binder.
 *
 * <p>Every visit of it opens a {@link FunctionLookupScope} for {@link #getDatabase()} around the visit of the
 * whole subtree, so the function names in the policy are resolved by the rule of that scope, the same in every
 * session: nested calls and the subqueries the expression holds are bound inside it, while the body of a view or
 * of an alias function that the expression reaches binds by its own rule, with the scope suspended
 * ({@link FunctionLookupScope#suspend()}, {@link FunctionLookupScope#suspendForAliasBody()}); in the body of an
 * alias function a qualified name is looked up with no privilege test of the reading account.
 * The binder (ExpressionAnalyzer) returns the bound child without this node, so nothing
 * after analysis ever sees it; it is {@link Unbound} so that a plan still holding one is never taken for bound.
 *
 * <p>Type, nullability and SQL are the child's.
 */
public class PolicyExpressionScope extends Expression implements UnaryExpression, Unbound {

    @Nullable
    private final String database;

    /**
     * Puts the expression of a policy in the lookup scope of the table the policy is on.
     *
     * @param child the expression as the policy's text was parsed
     * @param database the database of the table the policy is on when that table is in the internal catalog,
     *         else null
     */
    public PolicyExpressionScope(Expression child, @Nullable String database) {
        super(ImmutableList.of(child));
        this.database = database;
    }

    /** The database an unqualified user function in the policy may come from; null for global functions only. */
    @Nullable
    public String getDatabase() {
        return database;
    }

    /**
     * input: scope(scope(child)) -> child; input: child -> child.
     */
    public static Expression unwrap(Expression expression) {
        while (expression instanceof PolicyExpressionScope) {
            expression = expression.child(0);
        }
        return expression;
    }

    @Override
    public boolean nullable() {
        return child().nullable();
    }

    @Override
    public DataType getDataType() throws UnboundException {
        return child().getDataType();
    }

    @Override
    public String computeToSql() {
        return child().toSql();
    }

    @Override
    public String shapeInfo() {
        return child().shapeInfo();
    }

    @Override
    public String toDigest() {
        return child().toDigest();
    }

    @Override
    public String toString() {
        return child().toString();
    }

    @Override
    public Expression withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == 1, "PolicyExpressionScope must have exactly one child");
        return new PolicyExpressionScope(children.get(0), database);
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        try (FunctionLookupScope ignored = FunctionLookupScope.open(database)) {
            return visitor.visitPolicyExpressionScope(this, context);
        }
    }

    @Override
    protected boolean extraEquals(Expression that) {
        return Objects.equals(database, ((PolicyExpressionScope) that).database);
    }

    @Override
    protected int computeHashCode() {
        return Objects.hash(super.computeHashCode(), database);
    }
}
