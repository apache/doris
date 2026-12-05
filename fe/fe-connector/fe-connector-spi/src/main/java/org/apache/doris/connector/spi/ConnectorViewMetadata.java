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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * One read of an external view. Namespace components and stored dialect spelling are preserved.
 * An unversioned view has no version. The opaque revision is for connector operations, never for display.
 */
public record ConnectorViewMetadata(Kind kind, String name, List<String> namespace, List<ConnectorColumn> columns,
        List<Representation> representations, Version version, String defaultCatalog, List<String> defaultNamespace,
        String backendCatalog, Map<String, String> catalogMapping, List<String> compatibleDialects,
        ConnectorViewDefinition legacyDefinition, boolean requiresDefinerRights) {

    public ConnectorViewMetadata {
        namespace = List.copyOf(namespace);
        columns = List.copyOf(columns);
        representations = List.copyOf(representations);
        defaultNamespace = List.copyOf(defaultNamespace);
        catalogMapping = Map.copyOf(catalogMapping);
        compatibleDialects = List.copyOf(compatibleDialects);
    }

    /** The old SPI has no creation namespace or version and still uses legacy analysis. */
    public static ConnectorViewMetadata unversioned(
            Kind kind, String dbName, String name, ConnectorViewDefinition definition) {
        return new ConnectorViewMetadata(kind, name, List.of(dbName), definition.getColumns(),
                List.of(new Representation("sql", definition.getDialect(), definition.getSql())), null,
                null, List.of(), null, Map.of(), List.of(), definition, false);
    }

    /** Encodes namespace components into a Doris database name without conflating literal dots with separators. */
    public static String namespaceName(List<String> components) {
        return String.join(".", components.stream()
                .map(part -> part.replace("\\", "\\\\").replace(".", "\\.")).toList());
    }

    /** Decodes a database name emitted by {@link #namespaceName}. */
    public static List<String> namespaceParts(String name) {
        List<String> parts = new ArrayList<>();
        StringBuilder part = new StringBuilder();
        for (int i = 0; i < name.length(); i++) {
            char ch = name.charAt(i);
            if (ch == '\\' && i + 1 < name.length()) {
                part.append(name.charAt(++i));
            } else if (ch == '.') {
                parts.add(part.toString());
                part.setLength(0);
            } else {
                part.append(ch);
            }
        }
        parts.add(part.toString());
        return parts;
    }

    public enum Kind {
        LEGACY,
        HIVE_VIEW,
        ICEBERG_VIEW
    }

    /** A non-SQL representation has no dialect or SQL text. */
    public record Representation(String type, String dialect, String sql) {
    }

    public record Version(String uuid, int versionId, int schemaId, String revision, Map<String, String> summary) {
        public Version {
            summary = Map.copyOf(summary);
        }
    }
}
