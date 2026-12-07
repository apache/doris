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

package org.apache.doris.plugin;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.nereids.parser.Dialect;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableSet;

import java.util.List;
import javax.annotation.Nullable;

/**
 * Sql dialect adapter interface.
 */
public interface DialectConverterPlugin {

    /**
     * Set dialect set which this plugin can handle
     */
    ImmutableSet<Dialect> acceptDialects();

    /**
     * <pre>
     * Override this method if you want to convert sql before parse.
     * Fallback to next dialect plugin if this method returns null, empty string or any exception throws.
     * If all plugins fail to convert (returns null, empty string or any exception throws),
     * Nereids parser will use the original SQL.
     * </pre>
     * */
    default @Nullable String convertSql(String originSql, SessionVariable sessionVariable) {
        return null;
    }

    /**
     * Selection priority among active plugins for the same dialect (higher runs first).
     * External and custom plugins default to 0; built-in fallback plugins use negative priorities.
     */
    default int priority() {
        return 0;
    }

    /**
     * Whether this plugin is actively configured to handle conversion during the SQL text rewrite
     * phase ({@link #convertSql(String, SessionVariable)}) rather than {@link #parseSqlWithDialect}.
     *
     * <p>Plugins that rewrite SQL text via {@code convertSql} should override this method to return
     * {@code true} whenever active so that lower-priority parse-phase plugins (such as embedded
     * converters) are skipped across all parse and reparse paths—including Follower-to-Master
     * forwarding and prepared-statement plan refresh—preventing already-rewritten Doris SQL from
     * being reinterpreted as the source dialect.
     */
    default boolean handlesViaSqlRewrite(SessionVariable sessionVariable) {
        return false;
    }

    /**
     * <pre>
     * Parse sql with dialect.
     * Fallback to next dialect plugin if this method returns null, empty list or throws a non-fatal
     * exception. Throwing {@link org.apache.doris.nereids.exceptions.DialectConversionException}
     * fails closed and stops fallback.
     * If all plugins fail to parse without a fail-closed exception,
     * Nereids parser will fallback to invoke {@link org.apache.doris.nereids.parser.NereidsParser#parseSQL(String)}.
     * Use Dialect.getByName(sessionVariable.getSqlDialect()) to extract the dialect parameter.
     * </pre>
     * */
    @Nullable List<StatementBase> parseSqlWithDialect(String sql, SessionVariable sessionVariable);
}
