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

package org.apache.doris.nereids.parser;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.nereids.exceptions.DialectConversionException;
import org.apache.doris.qe.SessionVariable;

import java.util.List;
import java.util.Optional;

/**
 * Embedded SQL dialect converter contract. Each dialect decides which statements it handles and
 * reports failures directly via {@link DialectConversionException} rather than falling back to the
 * native parser.
 */
public interface SqlDialectConverter {
    /** The SQL dialect handled by this converter. */
    Dialect getDialect();

    /**
     * Classifies and converts a SQL payload for this dialect.
     *
     * @return {@link Optional#empty()} when this dialect explicitly delegates the statement to the
     *         native Doris parser, or a non-empty list of converted statements
     * @throws DialectConversionException when the statement belongs to this dialect and cannot be
     *         converted (fail-closed)
     */
    Optional<List<StatementBase>> convert(String sql, SessionVariable sessionVariable);
}
