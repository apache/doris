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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.write.ConnectorWriteAssertion;
import org.apache.doris.connector.spi.write.ConnectorWriteRules;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Snapshot;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/** Per-statement rules. A cached table schema is not proof that the required write projections were bound. */
final class DeltaLakeWriteRules {
    static final String GENERATION = "delta.generationExpression";
    static final String INVARIANT = "delta.invariants";
    private static final String CHECK_PREFIX = "delta.constraints.";
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
    static final String NAMESPACE = "deltalake.write-rules";

    private DeltaLakeWriteRules() {
    }

    static boolean required(Snapshot snapshot) {
        return snapshot.getTableProperties().keySet().stream().anyMatch(DeltaLakeWriteRules::isCheckProperty)
                || snapshot.getSchema().fields().stream().anyMatch(field ->
                        field.getMetadata().contains(GENERATION) || field.getMetadata().contains(INVARIANT));
    }

    // Spark matches the prefix case-insensitively. Keep the original keys for metadata updates.
    static boolean isCheckProperty(String key) {
        return key.regionMatches(true, 0, CHECK_PREFIX, 0, CHECK_PREFIX.length());
    }

    static Map<String, String> checks(Map<String, String> properties) {
        Map<String, String> checks = new LinkedHashMap<>();
        Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        properties.forEach((key, sql) -> {
            if (isCheckProperty(key)) {
                String name = key.substring(CHECK_PREFIX.length());
                if (name.isBlank() || sql == null || sql.isBlank() || !names.add(name)) {
                    throw new DorisConnectorException("Invalid or repeated Delta Lake checkConstraints key " + key);
                }
                checks.put(key, sql);
            }
        });
        return checks;
    }

    static String invariant(StructField field) {
        Object raw = field.getMetadata().get(INVARIANT);
        if (raw instanceof String text) {
            try {
                var expression = JSON.readTree(text).path("expression").path("expression");
                if (expression.isTextual() && !expression.textValue().isBlank()) {
                    return expression.textValue();
                }
            } catch (JsonProcessingException e) {
                throw new DorisConnectorException("Invalid delta.invariants on column " + field.getName(), e);
            }
        }
        throw new DorisConnectorException("Invalid delta.invariants on column " + field.getName());
    }

    static Optional<ConnectorWriteRules> resolve(ConnectorSession session, DeltaLakeTableHandle table,
            Snapshot snapshot) {
        if (!required(snapshot)) {
            return Optional.empty();
        }
        return Optional.of(ConnectorStatementScopes.resolveInStatement(session, NAMESPACE, table.getDatabase(),
                key(table, snapshot), () -> build(snapshot)));
    }

    private static String key(DeltaLakeTableHandle table, Snapshot snapshot) {
        return table.getTable() + ":" + table.getTableId() + ":" + snapshot.getVersion();
    }

    private static ConnectorWriteRules build(Snapshot snapshot) {
        return build(snapshot.getSchema(), DeltaLakePartitionValues.fields(snapshot), snapshot.getTableProperties());
    }

    static ConnectorWriteRules build(StructType schema, List<StructField> partitions, Map<String, String> properties) {
        Map<String, String> generated = new LinkedHashMap<>();
        Map<String, String> projections = new LinkedHashMap<>();
        List<ConnectorWriteAssertion> assertions = new ArrayList<>();
        Map<String, StructField> definitions = new LinkedHashMap<>();
        for (StructField field : schema.fields()) {
            if (field.getMetadata().contains(GENERATION)) {
                definitions.put(field.getName(), field);
            }
        }
        // Bad metadata is always an error. Only unsupported SQL may be deferred until binding
        // a post-image. Even delete-only MERGE needs every generated name to reject DEFAULT(g).
        Map<String, String> predicates = checks(properties);
        for (StructField field : schema.fields()) {
            if (field.getMetadata().contains(INVARIANT)) {
                predicates.put(INVARIANT + " on column " + field.getName(), invariant(field));
            }
        }
        String source = null;
        try {
            for (var entry : definitions.entrySet()) {
                source = entry.getKey();
                generated.put(source, DeltaLakeGenerationExpressions.forWrite(schema, entry.getValue()));
            }
            for (var entry : predicates.entrySet()) {
                String key = entry.getKey();
                source = isCheckProperty(key) ? key.substring(CHECK_PREFIX.length()) : key;
                assertions.add(new ConnectorWriteAssertion(
                        DeltaLakeGenerationExpressions.checkForWrite(schema, entry.getValue()),
                        "Check constraint failed: " + source));
            }
        } catch (DorisConnectorException e) {
            return ConnectorWriteRules.unsupported(definitions.keySet(), e.getMessage() + " for " + source);
        }
        for (StructField field : partitions) {
            if (field.getDataType() instanceof StringType || field.getDataType() instanceof BinaryType) {
                String name = field.getName();
                String ref = "`" + name.replace("`", "``") + "`";
                if (generated.containsKey(name)) {
                    // Compare an explicit value as supplied. Normalizing '' first would match a computed NULL.
                    assertions.add(new ConnectorWriteAssertion(ref + " IS NULL OR LENGTH(" + ref + ") > 0",
                            "Empty generated partition value: " + name));
                } else {
                    projections.put(name, "IF(LENGTH(" + ref + ") = 0, NULL, " + ref + ")");
                }
            }
        }
        return new ConnectorWriteRules(projections, generated, assertions);
    }

    static void requireBound(ConnectorSession session, DeltaLakeTableHandle table, Snapshot snapshot) {
        if (required(snapshot)) {
            ConnectorWriteRules rules = ConnectorStatementScopes.getIfPresent(session, NAMESPACE,
                    table.getDatabase(), key(table, snapshot));
            if (rules == null || !rules.isBound()) {
                throw new DorisConnectorException("Delta Lake generatedColumns, checkConstraints or invariants "
                        + "require bound write expressions for " + table.getTable());
            }
        }
    }
}
