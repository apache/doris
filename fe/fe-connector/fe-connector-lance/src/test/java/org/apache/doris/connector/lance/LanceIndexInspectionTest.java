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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.lance.index.Index;
import org.lance.index.IndexDescription;
import org.lance.index.IndexType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** The bounds and formatting of SHOW INDEX rows and index entries, on values a dataset would return. */
class LanceIndexInspectionTest {

    private static final UUID FIRST = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final UUID SECOND = UUID.fromString("00000000-0000-0000-0000-000000000002");
    private static final UUID THIRD = UUID.fromString("00000000-0000-0000-0000-000000000003");

    private static IndexDescription description(String name, List<Integer> fieldIds, String type, String details) {
        return new IndexDescription(name, fieldIds, "/lance.index.Test", type, 0L, Collections.emptyList(), details);
    }

    private static Index entry(String name, UUID uuid, long datasetVersion) {
        return Index.builder().name(name).uuid(uuid).datasetVersion(datasetVersion)
                .fields(Collections.singletonList(0)).indexType(IndexType.BTREE).build();
    }

    private static Map<Integer, String> fields(Object... idsAndPaths) {
        Map<Integer, String> fields = new HashMap<>();
        for (int i = 0; i < idsAndPaths.length; i += 2) {
            fields.put((Integer) idsAndPaths[i], (String) idsAndPaths[i + 1]);
        }
        return fields;
    }

    private static void assertRejected(Runnable read, String expectedMessagePart) {
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, read::run);
        Assertions.assertTrue(e.getMessage().contains(expectedMessagePart), e.getMessage());
    }

    @Test
    void segmentsAreQuotedUnlessOnlyLettersDigitsAndUnderscores() {
        Assertions.assertEquals("plain_1", LanceIndexInspection.formatFieldPathSegment("plain_1"));
        Assertions.assertEquals("列名", LanceIndexInspection.formatFieldPathSegment("列名"));
        Assertions.assertEquals("`child.with.dot`", LanceIndexInspection.formatFieldPathSegment("child.with.dot"));
        Assertions.assertEquals("`with space`", LanceIndexInspection.formatFieldPathSegment("with space"));
        Assertions.assertEquals("`a``b`", LanceIndexInspection.formatFieldPathSegment("a`b"));
    }

    @Test
    void indexesAreSortedByNameWithTheirColumnsInOrder() {
        List<ConnectorIndex> indexes = LanceIndexInspection.normalize(Arrays.asList(
                description("vec_idx", Collections.singletonList(2), "IVF_PQ",
                        "{\"metric_type\":\"L2\",\"compression\":{\"type\":\"pq\",\"num_bits\":4}}"),
                description("composite_idx", Arrays.asList(3, 1), "BTree", null)),
                fields(1, "id", 2, "embedding", 3, "attributes.`child.with.dot`"));

        Assertions.assertEquals(2, indexes.size());
        Assertions.assertEquals("composite_idx", indexes.get(0).getName());
        Assertions.assertEquals(Arrays.asList("attributes.`child.with.dot`", "id"), indexes.get(0).getColumns());
        Assertions.assertEquals("BTree", indexes.get(0).getIndexType());
        Assertions.assertEquals("{}", indexes.get(0).getProperties());
        Assertions.assertEquals("vec_idx", indexes.get(1).getName());
        Assertions.assertEquals(Collections.singletonList("embedding"), indexes.get(1).getColumns());
        Assertions.assertEquals("{\"compression\":{\"num_bits\":4,\"type\":\"pq\"},\"metric_type\":\"L2\"}",
                indexes.get(1).getProperties());
    }

    @Test
    void malformedDescriptionsFailTheWholeRead() {
        Map<Integer, String> fields = fields(1, "id", 2, "name");
        assertRejected(() -> LanceIndexInspection.normalize(Collections.singletonList(
                description("i", Collections.singletonList(9), "BTree", null)), fields), "unknown field id 9");
        assertRejected(() -> LanceIndexInspection.normalize(Collections.singletonList(
                description("i", Arrays.asList(1, 1), "BTree", null)), fields), "Duplicate field id 1");
        assertRejected(() -> LanceIndexInspection.normalize(Collections.singletonList(
                description("i", Collections.emptyList(), "BTree", null)), fields), "must not be null or empty");
        assertRejected(() -> LanceIndexInspection.normalize(Arrays.asList(
                description("i", Collections.singletonList(1), "BTree", null),
                description("i", Collections.singletonList(2), "BTree", null)), fields),
                "Duplicate Lance logical index name 'i'");
        assertRejected(() -> LanceIndexInspection.normalize(Collections.singletonList(
                description("i", Collections.singletonList(1), "", null)), fields), "Lance logical index type");
        assertRejected(() -> LanceIndexInspection.normalize(Collections.singletonList(null), fields),
                "description must not be null");
    }

    @Test
    void descriptionsAndColumnsAreBounded() {
        List<IndexDescription> tooMany = new ArrayList<>();
        for (int i = 0; i <= LanceIndexInspection.MAX_LOGICAL_INDEXES; i++) {
            tooMany.add(description("i" + i, Collections.singletonList(1), "BTree", null));
        }
        assertRejected(() -> LanceIndexInspection.normalize(tooMany, fields(1, "id")),
                "Lance logical index count exceeds limit 256");

        Map<Integer, String> wide = new HashMap<>();
        List<Integer> tooManyColumns = new ArrayList<>();
        for (int i = 0; i <= LanceIndexInspection.MAX_COLUMNS_PER_INDEX; i++) {
            wide.put(i, "c" + i);
            tooManyColumns.add(i);
        }
        assertRejected(() -> LanceIndexInspection.normalize(Collections.singletonList(
                description("i", tooManyColumns, "BTree", null)), wide), "column count exceeds limit 64");

        // 17 single-column indexes over 1000-byte column paths pass 16 KiB of column names in total.
        Map<Integer, String> longNames = new HashMap<>();
        List<IndexDescription> longColumns = new ArrayList<>();
        char[] name = new char[1000];
        Arrays.fill(name, 'c');
        for (int i = 0; i < 17; i++) {
            longNames.put(i, new String(name, 0, 999) + (char) ('a' + i));
            longColumns.add(description("i" + i, Collections.singletonList(i), "BTree", null));
        }
        assertRejected(() -> LanceIndexInspection.normalize(longColumns, longNames),
                "column names exceed aggregate limit 16384");
    }

    @Test
    void propertiesKeepOnlyTheAllowlistInSortedCompactJson() {
        Assertions.assertEquals("{}", LanceIndexInspection.normalizeProperties("i", null));
        Assertions.assertEquals("{}", LanceIndexInspection.normalizeProperties("i", "  "));
        Assertions.assertEquals("{}", LanceIndexInspection.normalizeProperties("i", "{\"secret\":\"s3cr3t\"}"));
        Assertions.assertEquals(
                "{\"compression\":{\"num_bits\":8,\"num_sub_vectors\":16,\"rotation_type\":\"fast\",\"type\":\"rq\"},"
                        + "\"hnsw\":{\"construction_ef\":150,\"max_connections\":20,\"max_level\":7},"
                        + "\"metric_type\":\"cosine\",\"target_partition_size\":8192}",
                LanceIndexInspection.normalizeProperties("i", "{\"target_partition_size\":8192,"
                        + "\"metric_type\":\"cosine\",\"storage_uri\":\"s3://bucket/key?secret=s3cr3t\","
                        + "\"hnsw\":{\"max_level\":7,\"max_connections\":20,\"construction_ef\":150,\"x\":1},"
                        + "\"compression\":{\"type\":\"rq\",\"rotation_type\":\"fast\",\"num_sub_vectors\":16,"
                        + "\"num_bits\":8,\"codebook\":[1,2]}}"));
        // A nested object with nothing allowlisted is left out, and so are JSON nulls.
        Assertions.assertEquals("{\"metric_type\":\"L2\"}", LanceIndexInspection.normalizeProperties("i",
                "{\"metric_type\":\"L2\",\"hnsw\":{\"other\":1},\"compression\":null,\"target_partition_size\":null}"));
    }

    @Test
    void malformedDetailsAreRejectedWithoutQuotingThem() {
        String secret = "s3cr3t-token";
        for (String details : Arrays.asList("{\"metric_type\":\"" + secret + "\"", "{} {\"" + secret + "\":1}",
                "[\"" + secret + "\"]", "\"" + secret + "\"")) {
            IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> LanceIndexInspection.normalizeProperties("i", details), details);
            Assertions.assertTrue(e.getMessage().startsWith("Invalid Lance index details JSON for 'i'"),
                    e.getMessage());
            Assertions.assertFalse(e.getMessage().contains(secret), e.getMessage());
            Assertions.assertNull(e.getCause(), details);
        }
        assertRejected(() -> LanceIndexInspection.normalizeProperties("i", "{\"compression\":\"pq\"}"),
                "property 'compression' must be a JSON object");
        assertRejected(() -> LanceIndexInspection.normalizeProperties("i", "{\"metric_type\":[\"L2\"]}"),
                "property 'metric_type' must be a string, number or boolean");
    }

    @Test
    void detailsAndPropertiesAreBounded() {
        char[] value = new char[1100];
        Arrays.fill(value, 'x');
        assertRejected(() -> LanceIndexInspection.normalizeProperties("i",
                "{\"other\":\"" + new String(value) + "\"}"), "details JSON exceeds limit 1024");
        // Under the 1024 bytes of details, but over the 400 bytes of the Properties column once allowlisted.
        assertRejected(() -> LanceIndexInspection.normalizeProperties("i",
                "{\"metric_type\":\"" + new String(value, 0, 500) + "\"}"), "properties exceed limit 400");
    }

    @Test
    void entriesDropSystemIndexesAndSortByNameThenUuid() {
        List<LancePhysicalIndexEntry> entries = LanceIndexInspection.toPhysicalEntries(Arrays.asList(
                entry("vec_idx", THIRD, 7),
                entry("__lance_frag_reuse", SECOND, 6),
                entry("id_idx", UUID.fromString("00000000-0000-0000-0000-000000000004"), 5),
                entry("vec_idx", FIRST, 3),
                entry("__lance_mem_wal", UUID.fromString("00000000-0000-0000-0000-000000000005"), 2)));

        Assertions.assertEquals(3, entries.size());
        Assertions.assertEquals("id_idx", entries.get(0).getName());
        Assertions.assertEquals(5, entries.get(0).getDatasetVersion());
        Assertions.assertEquals("vec_idx", entries.get(1).getName());
        Assertions.assertEquals(FIRST.toString(), entries.get(1).getUuid());
        Assertions.assertEquals(3, entries.get(1).getDatasetVersion());
        Assertions.assertEquals(THIRD.toString(), entries.get(2).getUuid());
    }

    @Test
    void malformedEntriesFailTheWholeReadEvenWhenSystemEntries() {
        assertRejected(() -> LanceIndexInspection.toPhysicalEntries(null), "must not be null");
        assertRejected(() -> LanceIndexInspection.toPhysicalEntries(Arrays.asList(entry("i", FIRST, 1), null)),
                "entry must not be null (entry_position=1");
        assertRejected(() -> LanceIndexInspection.toPhysicalEntries(Collections.singletonList(
                entry("__lance_frag_reuse", FIRST, 0))), "dataset version must be positive");
        assertRejected(() -> LanceIndexInspection.toPhysicalEntries(Collections.singletonList(
                Index.builder().name("i").datasetVersion(1).fields(Collections.singletonList(0)).build())),
                "uuid must not be null");
        // A UUID a system entry shares with a user entry is not hidden by the filter.
        assertRejected(() -> LanceIndexInspection.toPhysicalEntries(Arrays.asList(
                entry("__lance_frag_reuse", FIRST, 2), entry("i", FIRST, 3))), "Duplicate Lance physical index");

        List<Index> tooMany = new ArrayList<>();
        for (int i = 0; i <= LanceIndexInspection.MAX_PHYSICAL_INDEX_ENTRIES; i++) {
            tooMany.add(entry("i", new UUID(0, i), 1));
        }
        assertRejected(() -> LanceIndexInspection.toPhysicalEntries(tooMany), "exceeds limit 16384");
    }
}
