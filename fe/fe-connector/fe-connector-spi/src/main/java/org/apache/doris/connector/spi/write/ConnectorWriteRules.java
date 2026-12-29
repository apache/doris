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

package org.apache.doris.connector.spi.write;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Row expressions for one statement and one pinned write schema. The engine resolves unqualified
 * names against the final, coerced target row. Only supported deterministic expressions are accepted.
 * An explicit value for a generated column must compare equal under null-safe equality.
 *
 * <p>A provider must never cache this object across statements. Retain it in the statement scope
 * and require a successful binding before planning a sink that needs these rules.</p>
 */
public final class ConnectorWriteRules {
    private final Map<String, String> generatedColumns;
    private final Map<String, String> checks;
    private final Set<String> emptyAsNullColumns;
    private volatile boolean bound;

    public ConnectorWriteRules(Map<String, String> generatedColumns, Map<String, String> checks) {
        this(generatedColumns, checks, Set.of());
    }

    public ConnectorWriteRules(Map<String, String> generatedColumns, Map<String, String> checks,
            Set<String> emptyAsNullColumns) {
        this.emptyAsNullColumns = Set.copyOf(emptyAsNullColumns);
        this.generatedColumns = Collections.unmodifiableMap(new LinkedHashMap<>(generatedColumns));
        this.checks = Collections.unmodifiableMap(new LinkedHashMap<>(checks));
    }

    public Map<String, String> getGeneratedColumns() {
        return generatedColumns;
    }

    /** String or binary columns whose storage representation normalizes empty values to null. */
    public Set<String> getEmptyAsNullColumns() {
        return emptyAsNullColumns;
    }

    public Map<String, String> getChecks() {
        return checks;
    }

    /** Called by the engine only after constructing all required projections and assertions. */
    public void markBound() {
        bound = true;
    }

    public boolean isBound() {
        return bound;
    }
}
