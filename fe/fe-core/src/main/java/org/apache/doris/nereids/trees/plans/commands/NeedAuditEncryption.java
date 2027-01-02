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
import org.apache.doris.nereids.parser.AuditSqlRedactor;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.info.BaseViewInfo;

import java.util.TreeMap;

/**
 * NeedAuditEncryption
 */
public interface NeedAuditEncryption {
    String AUDIT_SQL_UNAVAILABLE = "/* audit SQL unavailable */";
    String LOG_SQL_UNAVAILABLE = "/* masked statement unavailable */";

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

    /** SQL for the FE log. A log line must neither show the SQL nor fail the request when masking fails. */
    static String maskSqlForLog(String sql) {
        try {
            return maskSql(sql, true);
        } catch (Exception | StackOverflowError e) {
            // The parser is recursive, so deeply nested SQL can exhaust the stack.
            return LOG_SQL_UNAVAILABLE;
        }
    }

    /** Apply audit masking rules, optionally retaining source formatting for FE logs. */
    static String maskSql(String sql, boolean preserveFormatting) {
        return AuditSqlRedactor.redactStatements(sql, !preserveFormatting).sql();
    }
}
