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

package org.apache.doris.nereids.trees.expressions.literal;

import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.qe.ConnectContext;

/**
 * Marks a MySQL Prepare placeholder lowered to a string literal before parameter values are bound.
 */
public final class PreparePlaceholderLiteral extends StringLiteral {

    public PreparePlaceholderLiteral(String value) {
        super(value);
    }

    /** Avoid a tree walk during normal execution and Arrow Flight SQL Prepare. */
    public static boolean hasUnboundValue(Expression expression) {
        ConnectContext context = ConnectContext.get();
        if (context == null || context.getConnectType() == ConnectContext.ConnectType.ARROW_FLIGHT_SQL) {
            return false;
        }
        StatementContext statementContext = context.getStatementContext();
        return statementContext != null && statementContext.isPrepareStage()
                && expression.containsType(PreparePlaceholderLiteral.class);
    }
}
