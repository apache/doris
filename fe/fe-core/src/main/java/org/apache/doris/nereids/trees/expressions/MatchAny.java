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

import org.apache.doris.analysis.MatchOptions;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;

import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * like expression: a MATCH_ANY 'hello'.
 */
public class MatchAny extends Match {
    public MatchAny(Expression left, Expression right) {
        this(left, right, null);
    }

    public MatchAny(Expression left, Expression right, String analyzer) {
        super(ImmutableList.of(left, right), "MATCH_ANY", analyzer);
    }

    public MatchAny(List<Expression> children, MatchOptions options) {
        super(children, "MATCH_ANY", options.getIndexAnalyzer(), options);
    }

    @Override
    protected MatchAny createInstance(List<Expression> children, String analyzer) {
        return getOptions() == null
                ? new MatchAny(children.get(0), children.get(1), analyzer) : new MatchAny(children, getOptions());
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitMatchAny(this, context);
    }
}
