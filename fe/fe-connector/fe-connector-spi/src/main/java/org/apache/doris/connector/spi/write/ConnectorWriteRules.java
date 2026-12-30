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

import org.apache.doris.connector.spi.DorisConnectorException;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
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
    private final Map<String, String> inputProjections;
    private final Map<String, String> generatedColumns;
    private final List<ConnectorWriteAssertion> assertions;
    private final Set<String> generatedNames;
    private final String unsupportedReason;
    private volatile boolean bound;

    /** All expressions use fixed-mode Doris SQL. Keys are unquoted logical column names. */
    public ConnectorWriteRules(Map<String, String> inputProjections, Map<String, String> generatedColumns,
            List<ConnectorWriteAssertion> assertions) {
        this.inputProjections = Collections.unmodifiableMap(new LinkedHashMap<>(inputProjections));
        this.generatedColumns = Collections.unmodifiableMap(new LinkedHashMap<>(generatedColumns));
        this.assertions = List.copyOf(assertions);
        this.generatedNames = this.generatedColumns.keySet();
        this.unsupportedReason = null;
    }

    private ConnectorWriteRules(Set<String> generatedNames, String reason) {
        this.inputProjections = Map.of();
        this.generatedColumns = Map.of();
        this.assertions = List.of();
        this.generatedNames = Set.copyOf(generatedNames);
        this.unsupportedReason = Objects.requireNonNull(reason);
    }

    /** Metadata-only deletes still need column roles for DEFAULT references in MERGE predicates. */
    public static ConnectorWriteRules unsupported(Set<String> generatedNames, String reason) {
        return new ConnectorWriteRules(generatedNames, reason);
    }

    /** Simultaneous assignments on the original typed target row, before generation. */
    public Map<String, String> getInputProjections() {
        return inputProjections;
    }

    public Set<String> getGeneratedColumnNames() {
        return generatedNames;
    }

    public Map<String, String> getGeneratedColumns() {
        if (unsupportedReason != null) {
            throw new DorisConnectorException(unsupportedReason);
        }
        return generatedColumns;
    }

    public List<ConnectorWriteAssertion> getAssertions() {
        return assertions;
    }

    /** Called by the engine only after constructing all required projections and assertions. */
    public void markBound() {
        bound = true;
    }

    public boolean isBound() {
        return bound;
    }
}
