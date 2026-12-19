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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.common.Pair;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.TVFRelation;
import org.apache.doris.nereids.trees.plans.commands.info.BaseViewInfo;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTE;

import java.util.TreeMap;

/**
 * NeedAuditEncryption
 */
public interface NeedAuditEncryption {
    String AUDIT_SQL_UNAVAILABLE = "/* audit SQL unavailable */";

    boolean needAuditEncryption();

    /**
     * gene encryption SQL
     */
    default String geneEncryptionSQL(String sql) {
        if (!needAuditEncryption()) {
            return sql;
        }
        return maskSql(sql, false);
    }

    /** Keep the audit event when SQL masking cannot safely recover the statement. */
    static String maskSqlForAudit(String sql) {
        try {
            TreeMap<Pair<Integer, Integer>, String> ranges = new TreeMap<>(new Pair.PairComparator<>());
            new NereidsParser().parseAuditStatementsForEncryption(sql, ranges);
            return BaseViewInfo.rewriteSql(ranges, sql);
        } catch (RuntimeException e) {
            return AUDIT_SQL_UNAVAILABLE;
        }
    }

    /** Apply audit masking rules, optionally retaining source formatting for FE logs. */
    static String maskSql(String sql, boolean preserveFormatting) {
        TreeMap<Pair<Integer, Integer>, String> indexInSqlToString = new TreeMap<>(new Pair.PairComparator<>());
        NereidsParser parser = new NereidsParser();
        parser.parseForEncryption(sql, indexInSqlToString, preserveFormatting);
        // Parser ranges count code points; the shared rewriter converts them to UTF-16 exactly once.
        return BaseViewInfo.rewriteSql(indexInSqlToString, sql);
    }

    /**
     * Whether the plan reads a table-valued function, whose properties can hold credentials: as a relation, in a CTE
     * or in a subquery. The queries of a CTE and of a subquery are not children of the plan nodes that hold them.
     */
    static boolean readsTableValuedFunction(Plan plan) {
        return plan.anyMatch(node -> node instanceof TVFRelation
                || (node instanceof LogicalCTE && ((LogicalCTE<?>) node).getAliasQueries().stream()
                        .anyMatch(NeedAuditEncryption::readsTableValuedFunction))
                || ((Plan) node).getExpressions().stream()
                        .anyMatch(NeedAuditEncryption::subqueryReadsTableValuedFunction));
    }

    /** Whether the expression holds a subquery that reads a table-valued function */
    static boolean subqueryReadsTableValuedFunction(Expression expression) {
        return expression.anyMatch(node -> node instanceof SubqueryExpr
                && readsTableValuedFunction(((SubqueryExpr) node).getQueryPlan()));
    }
}
