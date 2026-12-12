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

package org.apache.doris.connector.spi;

import java.util.Objects;

/**
 * Stores one dialect's SQL in a new version of a view, for {@link ConnectorViewOps#alterViewDialect}.
 *
 * <p>{@link Operation#ADD} appends the SQL after the stored representations and requires that none of them has the
 * dialect; {@link Operation#MODIFY} replaces the SQL of the one that has it, in place and keeping its stored dialect
 * spelling, and requires that one exists. Dialects compare case-insensitively ({@link java.util.Locale#ROOT}). The new
 * version keeps everything else of the current one: its schema, its default catalog and namespace, and the other
 * representations in their order. A MODIFY whose SQL equals the stored one writes no version. When the view still
 * keeps a version that differs from the new one only in its id and timestamp, such as after a MODIFY back to SQL it
 * stored before, a connector whose format reuses such a version makes that one current again instead.</p>
 *
 * <p>{@code base} is the version the engine validated the SQL against, as {@link ConnectorViewOps#getViewMetadata}
 * read it, including its opaque {@link ConnectorViewMetadata.Version#revision() revision}. The connector writes the new
 * version only if the view is still at that version, and never retries against a newer one. {@code engineName} and
 * {@code engineVersion} name the engine that writes the version.</p>
 */
public record ConnectorViewDialectChange(Operation operation, String dialect, String sql,
        ConnectorViewMetadata.Version base, String engineName, String engineVersion) {

    public ConnectorViewDialectChange {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(dialect, "dialect");
        Objects.requireNonNull(sql, "sql");
        Objects.requireNonNull(base, "base");
        Objects.requireNonNull(engineName, "engineName");
        Objects.requireNonNull(engineVersion, "engineVersion");
    }

    /** Whether the SQL is added as a new representation or replaces the stored one of its dialect. */
    public enum Operation {
        ADD,
        MODIFY
    }
}
