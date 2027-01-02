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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.spi.index.ConnectorIndex;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.lang3.StringUtils;
import org.lance.Dataset;
import org.lance.index.Index;
import org.lance.index.IndexDescription;
import org.lance.schema.LanceField;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/**
 * What {@code SHOW INDEX} and {@code lance_index_entries()} show of the indexes of an open dataset: the logical
 * indexes with their column paths, types and allowlisted details, and the physical index entries (segments). Every
 * read is all-or-error, and bounded before anything is copied. Query planning reads index segments through
 * {@link LanceIndexMetadata} instead.
 */
final class LanceIndexInspection {
    static final int MAX_LOGICAL_INDEXES = LanceDatasetIndexDiscovery.MAX_LOGICAL_INDEXES;
    static final int MAX_PHYSICAL_INDEX_ENTRIES = LanceDatasetIndexDiscovery.MAX_PHYSICAL_INDEX_ENTRIES;
    static final int MAX_EXTERNAL_STRING_BYTES = LanceDatasetIndexDiscovery.MAX_EXTERNAL_STRING_BYTES;
    static final int MAX_COLUMNS_PER_INDEX = 64;
    static final int MAX_COLUMN_NAMES_BYTES = 16 * 1024;
    static final int MAX_SCHEMA_FIELDS = MAX_LOGICAL_INDEXES * MAX_COLUMNS_PER_INDEX;
    static final int MAX_SCHEMA_DEPTH = 64;
    /** The width of SHOW INDEX's Properties column. */
    static final int MAX_PROPERTIES_BYTES = 400;

    private static final Set<String> TOP_LEVEL_PROPERTY_ALLOWLIST = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList("metric_type", "target_partition_size")));
    private static final Set<String> HNSW_PROPERTY_ALLOWLIST = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList("construction_ef", "max_connections", "max_level")));
    private static final Set<String> COMPRESSION_PROPERTY_ALLOWLIST = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList("type", "num_bits", "num_sub_vectors", "rotation_type")));
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private LanceIndexInspection() {
    }

    /** The dataset's user indexes as SHOW INDEX shows them, sorted by name, with their columns of the same snapshot. */
    static List<ConnectorIndex> readIndexesForShow(Dataset dataset) {
        Map<Integer, String> fieldNames = buildFieldNamesById(dataset.getLanceSchema().fields());
        return normalize(LanceDatasetIndexDiscovery.discover(dataset).descriptions, fieldNames);
    }

    /**
     * The dataset's physical index entries, sorted by name and then UUID, without the system indexes. Every raw entry,
     * the system ones included, is validated first: a malformed system entry, or a UUID shared between a system and a
     * user entry, fails the read rather than hides behind the filter.
     */
    static List<LancePhysicalIndexEntry> readPhysicalEntries(Dataset dataset) {
        return toPhysicalEntries(dataset.getIndexes());
    }

    /** {@link #readPhysicalEntries} of the raw entries {@code Dataset.getIndexes()} returned. */
    static List<LancePhysicalIndexEntry> toPhysicalEntries(List<Index> indexes) {
        if (indexes == null) {
            throw new IllegalArgumentException(
                    "Lance physical index entries must not be null: Dataset.getIndexes() returned null");
        }
        // Bound the raw provider response before any filtering so a flood of system
        // entries still fails closed instead of consuming unbounded memory.
        if (indexes.size() > MAX_PHYSICAL_INDEX_ENTRIES) {
            throw new IllegalArgumentException(
                    "Lance physical index entry count exceeds limit "
                            + MAX_PHYSICAL_INDEX_ENTRIES + " (actual=" + indexes.size() + ")");
        }
        List<LancePhysicalIndexEntry> entries = new ArrayList<>(indexes.size());
        Set<String> seenUuids = new HashSet<>();
        for (int position = 0; position < indexes.size(); ++position) {
            Index index = indexes.get(position);
            if (index == null) {
                throw new IllegalArgumentException(
                        "Lance physical index entry must not be null (entry_position=" + position
                                + ", total_entries=" + indexes.size() + ", positions are zero-based)");
            }
            String name = requireExternalString(
                    index.name(), "Lance physical index entry name at position " + position);
            UUID uuid = index.uuid();
            if (uuid == null) {
                throw new IllegalArgumentException(
                        "Lance physical index entry uuid must not be null for index '" + name + "'");
            }
            long datasetVersion = index.datasetVersion();
            if (datasetVersion <= 0) {
                throw new IllegalArgumentException(
                        "Lance physical index entry dataset version must be positive for index '"
                                + name + "' (uuid=" + uuid + ", actual=" + datasetVersion + ")");
            }
            String uuidString = uuid.toString();
            if (!seenUuids.add(uuidString)) {
                throw new IllegalArgumentException(
                        "Duplicate Lance physical index entry uuid '" + uuidString
                                + "' at index '" + name + "'; each physical segment must have a unique UUID");
            }
            if (LanceDatasetIndexDiscovery.SYSTEM_INDEX_NAMES.contains(name)) {
                continue;
            }
            entries.add(new LancePhysicalIndexEntry(name, uuidString, datasetVersion));
        }
        entries.sort(Comparator.comparing(LancePhysicalIndexEntry::getName)
                .thenComparing(LancePhysicalIndexEntry::getUuid));
        return Collections.unmodifiableList(entries);
    }

    /** The column path of every field of the schema, nested ones included, by field id. */
    static Map<Integer, String> buildFieldNamesById(List<LanceField> fields) {
        if (fields == null) {
            throw new IllegalArgumentException("Lance schema fields must not be null: "
                    + "expected the schema field list for resolving index column IDs");
        }
        if (fields.size() > MAX_SCHEMA_FIELDS) {
            throw new IllegalArgumentException(
                    "Lance schema field count exceeds limit " + MAX_SCHEMA_FIELDS
                            + " (actual=" + fields.size() + ")");
        }
        Map<Integer, String> fieldNames = new HashMap<>();
        int[] fieldCount = {0};
        for (LanceField field : fields) {
            collectFieldNames(field, "", 1, fieldNames, fieldCount);
        }
        return fieldNames;
    }

    private static void collectFieldNames(LanceField field, String parentPath, int depth,
            Map<Integer, String> fieldNames, int[] fieldCount) {
        if (depth > MAX_SCHEMA_DEPTH) {
            throw new IllegalArgumentException(
                    "Lance schema depth exceeds limit " + MAX_SCHEMA_DEPTH
                            + " (observed=" + depth + ", parent_path='" + parentPath + "')");
        }
        if (field == null) {
            throw new IllegalArgumentException("Lance schema field must not be null "
                    + "(parent_path='" + parentPath + "', depth=" + depth + ")");
        }
        ++fieldCount[0];
        if (fieldCount[0] > MAX_SCHEMA_FIELDS) {
            throw new IllegalArgumentException(
                    "Lance schema field count exceeds limit " + MAX_SCHEMA_FIELDS
                            + " (observed=" + fieldCount[0] + ", parent_path='"
                            + parentPath + "'); the limit includes nested fields");
        }
        String segment = formatFieldPathSegment(
                requireExternalString(field.getName(), "Lance schema field name for field ID " + field.getId()));
        String path = requireExternalString(
                parentPath.isEmpty() ? segment : parentPath + "." + segment,
                "Lance schema field path for field ID " + field.getId());
        String previousPath = fieldNames.put(field.getId(), path);
        if (previousPath != null) {
            throw new IllegalArgumentException("Duplicate Lance schema field id " + field.getId()
                    + " (first_path='" + previousPath + "', duplicate_path='" + path + "')");
        }
        List<LanceField> children = field.getChildren();
        if (children == null) {
            throw new IllegalArgumentException("Lance schema field children must not be null for field '"
                    + path + "' (field_id=" + field.getId() + "); expected an empty list for a leaf field");
        }
        for (LanceField child : children) {
            collectFieldNames(child, path, depth + 1, fieldNames, fieldCount);
        }
    }

    /**
     * One part of a column path as a user writes it in SQL: quoted with backticks, inner backticks doubled, unless
     * it has only letters, digits and underscores.
     */
    static String formatFieldPathSegment(String segment) {
        boolean requiresQuoting = segment.codePoints()
                .anyMatch(codePoint -> !Character.isLetterOrDigit(codePoint) && codePoint != '_');
        if (requiresQuoting) {
            return "`" + segment.replace("`", "``") + "`";
        }
        return segment;
    }

    /** Converts the provider's descriptions into bounded, sorted indexes. */
    static List<ConnectorIndex> normalize(List<IndexDescription> descriptions, Map<Integer, String> fieldNames) {
        if (descriptions == null) {
            throw new IllegalArgumentException("Lance index descriptions must not be null: "
                    + "expected a list of logical index descriptions to normalize");
        }
        if (descriptions.size() > MAX_LOGICAL_INDEXES) {
            throw new IllegalArgumentException(
                    "Lance logical index count exceeds limit " + MAX_LOGICAL_INDEXES
                            + " (actual=" + descriptions.size() + ")");
        }

        List<ConnectorIndex> normalized = new ArrayList<>(descriptions.size());
        Set<String> logicalIndexNames = new HashSet<>();
        int aggregateColumnNamesBytes = 0;
        for (int position = 0; position < descriptions.size(); ++position) {
            IndexDescription description = descriptions.get(position);
            if (description == null) {
                throw new IllegalArgumentException("Lance logical index description must not be null "
                        + "(description_position=" + position + ", total_descriptions="
                        + descriptions.size() + ", positions are zero-based)");
            }

            String name = requireExternalString(
                    description.getName(), "Lance logical index name at description position " + position);
            String indexType = requireExternalString(
                    description.getIndexType(), "Lance logical index type for index '" + name + "'");
            List<Integer> fieldIds = description.getFieldIds();
            if (fieldIds == null || fieldIds.isEmpty()) {
                throw new IllegalArgumentException(
                        "Lance logical index field IDs must not be null or empty for index '" + name
                                + "' (actual=" + (fieldIds == null ? "null" : "empty list") + ")");
            }
            if (fieldIds.size() > MAX_COLUMNS_PER_INDEX) {
                throw new IllegalArgumentException(
                        "Lance logical index column count exceeds limit " + MAX_COLUMNS_PER_INDEX
                                + " (actual=" + fieldIds.size() + ", index='" + name + "')");
            }

            List<String> columns = new ArrayList<>(fieldIds.size());
            Set<Integer> uniqueFieldIds = new HashSet<>();
            for (Integer fieldId : fieldIds) {
                if (fieldId == null) {
                    throw new IllegalArgumentException(
                            "Lance logical index field ID must not be null for index '" + name + "'");
                }
                if (!uniqueFieldIds.add(fieldId)) {
                    throw new IllegalArgumentException(
                            "Duplicate field id " + fieldId + " in Lance logical index metadata for index '"
                                    + name + "'; each indexed column must appear only once");
                }
                if (!fieldNames.containsKey(fieldId)) {
                    throw new IllegalArgumentException(
                            "Lance index metadata references unknown field id " + fieldId
                                    + " for index '" + name + "'; this ID is absent from the dataset schema");
                }
                String column = fieldNames.get(fieldId);
                aggregateColumnNamesBytes += utf8Length(column);
                if (aggregateColumnNamesBytes > MAX_COLUMN_NAMES_BYTES) {
                    throw new IllegalArgumentException(
                            "Lance logical index column names exceed aggregate limit "
                                    + MAX_COLUMN_NAMES_BYTES + " UTF-8 bytes (observed="
                                    + aggregateColumnNamesBytes + ", index='" + name + "', column='"
                                    + column + "'); the limit covers column names across all logical indexes");
                }
                columns.add(column);
            }

            if (!logicalIndexNames.add(name)) {
                throw new IllegalArgumentException(
                        "Duplicate Lance logical index name '" + name
                                + "'; same-name physical segments must belong to one logical description");
            }
            normalized.add(new ConnectorIndex(name, columns, indexType,
                    normalizeProperties(name, description.getDetailsJson())));
        }
        normalized.sort(Comparator.comparing(ConnectorIndex::getName));
        return Collections.unmodifiableList(normalized);
    }

    /**
     * The allowlisted part of an index's details as compact JSON with sorted keys, {@code {}} without details. The
     * details may hold anything the writer put there, credentials included, so a value outside the allowlist is never
     * copied, and a parser message, which may quote the input, is never reported.
     */
    static String normalizeProperties(String indexName, String detailsJson) {
        if (detailsJson == null) {
            return "{}";
        }
        if (utf8Length(detailsJson) > MAX_EXTERNAL_STRING_BYTES) {
            throw new IllegalArgumentException(
                    "Lance index details JSON exceeds limit "
                            + MAX_EXTERNAL_STRING_BYTES + " UTF-8 bytes (actual="
                            + utf8Length(detailsJson) + ", index='" + indexName + "')");
        }
        if (StringUtils.isBlank(detailsJson)) {
            return "{}";
        }

        JsonNode parsed;
        try {
            parsed = JSON.readTree(detailsJson);
        } catch (JsonProcessingException | RuntimeException e) {
            throw invalidDetailsJson(indexName, "expected one well-formed JSON object without trailing content");
        }
        if (parsed == null || !parsed.isObject()) {
            throw invalidDetailsJson(indexName, "expected a JSON object at the root");
        }

        TreeMap<String, JsonNode> allowedProperties = new TreeMap<>();
        copyPrimitiveProperties(parsed, TOP_LEVEL_PROPERTY_ALLOWLIST, allowedProperties, indexName);
        copyNestedProperties(parsed, "compression", COMPRESSION_PROPERTY_ALLOWLIST, allowedProperties, indexName);
        copyNestedProperties(parsed, "hnsw", HNSW_PROPERTY_ALLOWLIST, allowedProperties, indexName);

        String properties = toJson(allowedProperties);
        if (utf8Length(properties) > MAX_PROPERTIES_BYTES) {
            throw new IllegalArgumentException(
                    "Lance index properties exceed limit "
                            + MAX_PROPERTIES_BYTES + " UTF-8 bytes (actual="
                            + utf8Length(properties) + ", index='" + indexName + "')");
        }
        return properties;
    }

    private static void copyNestedProperties(JsonNode source, String propertyName, Set<String> allowlist,
            Map<String, JsonNode> target, String indexName) {
        JsonNode nested = source.get(propertyName);
        if (nested == null || nested.isNull()) {
            return;
        }
        if (!nested.isObject()) {
            throw invalidDetailsJson(indexName, "property '" + propertyName + "' must be a JSON object");
        }
        TreeMap<String, JsonNode> allowedNested = new TreeMap<>();
        copyPrimitiveProperties(nested, allowlist, allowedNested, indexName);
        if (allowedNested.isEmpty()) {
            return;
        }
        ObjectNode normalizedNested = JSON.createObjectNode();
        for (Map.Entry<String, JsonNode> entry : allowedNested.entrySet()) {
            normalizedNested.set(entry.getKey(), entry.getValue());
        }
        target.put(propertyName, normalizedNested);
    }

    private static void copyPrimitiveProperties(JsonNode source, Set<String> allowlist,
            Map<String, JsonNode> target, String indexName) {
        Iterator<Map.Entry<String, JsonNode>> fields = source.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            if (!allowlist.contains(entry.getKey())) {
                continue;
            }
            JsonNode value = entry.getValue();
            if (value == null || value.isNull()) {
                continue;
            }
            if (!value.isValueNode()) {
                throw invalidDetailsJson(indexName, "property '" + entry.getKey()
                        + "' must be a string, number or boolean");
            }
            target.put(entry.getKey(), value);
        }
    }

    private static String toJson(TreeMap<String, JsonNode> properties) {
        ObjectNode object = JSON.createObjectNode();
        for (Map.Entry<String, JsonNode> entry : properties.entrySet()) {
            object.set(entry.getKey(), entry.getValue());
        }
        try {
            return JSON.writeValueAsString(object);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize Lance index properties", e);
        }
    }

    private static IllegalArgumentException invalidDetailsJson(String indexName, String reason) {
        return new IllegalArgumentException(
                "Invalid Lance index details JSON for '" + indexName + "': " + reason);
    }

    private static String requireExternalString(String value, String valueType) {
        return LanceDatasetIndexDiscovery.requireExternalString(value, valueType);
    }

    private static int utf8Length(String value) {
        return value.getBytes(StandardCharsets.UTF_8).length;
    }
}
