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

package org.apache.doris.nereids.trees.expressions;

import org.apache.doris.nereids.analyzer.Unbound;
import org.apache.doris.nereids.trees.expressions.functions.PropagateNullable;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.shape.BinaryExpression;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.util.Utils;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/** DereferenceExpression*/
public class DereferenceExpression extends Expression implements BinaryExpression, PropagateNullable, Unbound {
    public final String fieldName;

    public DereferenceExpression(Expression expression, StringLiteral fieldName) {
        super(ImmutableList.of(expression, fieldName));
        this.fieldName = fieldName.getValue();
    }

    @Override
    protected String computeToSql() {
        return child(0).toSql() + ".`" + Utils.quoteIfNeeded(fieldName) + "`";
    }

    @Override
    public DereferenceExpression withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == 2 && children.get(1) instanceof StringLiteral);
        return new DereferenceExpression(children.get(0), (StringLiteral) children.get(1));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitDereferenceExpression(this, context);
    }
}
