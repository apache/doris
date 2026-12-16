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
    private ExternalViewDialect() {
    }

    public record Selection(String label, String sql, String diagnostic) {
    }

    public static Selection select(ConnectorViewMetadata view, Set<String> enabledConverters) {
        if (view.legacyDefinition() != null) {
            return new Selection(view.legacyDefinition().getDialect(), view.legacyDefinition().getSql(), null);
        }
        Map<String, Representation> sqlRepresentations = new LinkedHashMap<>();
        for (Representation representation : view.representations()) {
            if (!"sql".equalsIgnoreCase(representation.type())) {
                continue;
            }
            String label = representation.dialect();
            if (label == null || label.isBlank() || representation.sql() == null || representation.sql().isBlank()) {
                return unavailable(view, "invalid SQL representation with an empty dialect or SQL");
            }
            if (sqlRepresentations.putIfAbsent(label.toLowerCase(Locale.ROOT), representation) != null) {
                return unavailable(view, "duplicate SQL dialect " + label);
            }
        }
        Representation selected = sqlRepresentations.get("doris");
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

    private static Selection unavailable(ConnectorViewMetadata view, String reason) {
        return new Selection(null, null, "View " + view.name() + ": " + reason);
    }
}
