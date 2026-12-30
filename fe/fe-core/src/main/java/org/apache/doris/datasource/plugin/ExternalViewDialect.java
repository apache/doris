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

package org.apache.doris.datasource.plugin;

import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.ConnectorViewMetadata.Representation;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Selects one stored SQL representation without parsing it or running a converter. */
public final class ExternalViewDialect {
    /** The dialect of the SQL Doris runs as it is, compared case-insensitively. */
    public static final String DORIS = "doris";

    private ExternalViewDialect() {
    }

    public record Selection(String label, String sql, String diagnostic) {
    }

    public static Selection select(ConnectorViewMetadata view, Set<String> enabledConverters) {
        if (view.legacyDefinition() != null) {
            return new Selection(view.legacyDefinition().getDialect(), view.legacyDefinition().getSql(), null);
        }
        Map<String, Representation> sqlRepresentations = new LinkedHashMap<>();
        String defect = collectSqlRepresentations(view, sqlRepresentations);
        if (defect != null) {
            return unavailable(view, defect);
        }
        Representation selected = sqlRepresentations.get(DORIS);
        if (selected != null) {
            return new Selection(selected.dialect(), selected.sql(), null);
        }
        for (String dialect : view.compatibleDialects()) {
            if (enabledConverters.contains(dialect) && sqlRepresentations.containsKey(dialect)) {
                selected = sqlRepresentations.get(dialect);
                return new Selection(selected.dialect(), selected.sql(), null);
            }
        }
        return unavailable(view, "no executable SQL representation. Stored dialects: " + sqlRepresentations.keySet()
                + ", enabled converters: " + enabledConverters);
    }

    /**
     * The Doris SQL a view read through its representations stores: its stored label and SQL, both null when it stores
     * none. The representations are checked as {@link #select} checks them, and a defect that makes the view
     * unreadable, such as a dialect stored twice, is returned as the diagnostic instead.
     */
    public static Selection storedDoris(ConnectorViewMetadata view) {
        Map<String, Representation> sqlRepresentations = new LinkedHashMap<>();
        String defect = collectSqlRepresentations(view, sqlRepresentations);
        if (defect != null) {
            return unavailable(view, defect);
        }
        Representation doris = sqlRepresentations.get(DORIS);
        return doris == null ? new Selection(null, null, null) : new Selection(doris.dialect(), doris.sql(), null);
    }

    /**
     * Puts a view's SQL representations into {@code byDialect} under their lower-cased dialects, in stored order, and
     * returns why they cannot be read: an empty dialect or SQL, or a dialect stored twice. Null when they can.
     */
    private static String collectSqlRepresentations(ConnectorViewMetadata view,
            Map<String, Representation> byDialect) {
        for (Representation representation : view.representations()) {
            if (!"sql".equalsIgnoreCase(representation.type())) {
                continue;
            }
            String label = representation.dialect();
            if (label == null || label.isBlank() || representation.sql() == null || representation.sql().isBlank()) {
                return "invalid SQL representation with an empty dialect or SQL";
            }
            if (byDialect.putIfAbsent(label.toLowerCase(Locale.ROOT), representation) != null) {
                return "duplicate SQL dialect " + label;
            }
        }
        return null;
    }

    private static Selection unavailable(ConnectorViewMetadata view, String reason) {
        return new Selection(null, null, "View " + view.name() + ": " + reason);
    }
}
