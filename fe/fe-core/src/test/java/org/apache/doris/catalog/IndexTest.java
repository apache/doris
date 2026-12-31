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

package org.apache.doris.catalog;

import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.common.Config;
import org.apache.doris.common.io.Text;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class IndexTest {

    @Test
    public void testBuildIndexSupported() {
        Index tokenized = new Index(31, "tokenized", List.of("col"), IndexType.INVERTED,
                Map.of("parser", "english"), "");
        Index untokenized = new Index(32, "untokenized", List.of("col"), IndexType.INVERTED, Map.of(), "");
        Index ann = new Index(33, "ann", List.of("col"), IndexType.ANN, Map.of(), "");
        Index ngram = new Index(34, "ngram", List.of("col"), IndexType.NGRAM_BF,
                Map.of("gram_size", "3", "bf_size", "256"), "");
        Index bloomFilter = new Index(35, "bf", List.of("col"), IndexType.BLOOMFILTER, Map.of(), "");

        // Local mode builds inverted and ANN indexes; bloom filter indexes have no build path.
        Assertions.assertTrue(tokenized.isBuildIndexSupported(false));
        Assertions.assertTrue(untokenized.isBuildIndexSupported(false));
        Assertions.assertTrue(ann.isBuildIndexSupported(false));
        Assertions.assertFalse(ngram.isBuildIndexSupported(false));
        Assertions.assertFalse(bloomFilter.isBuildIndexSupported(false));

        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS)) {
            config.when(Config::isCloudMode).thenReturn(true);
            config.when(Config::isNotCloudMode).thenReturn(false);
            // Cloud mode builds a tokenized inverted index only in the SNII format.
            Assertions.assertFalse(tokenized.isBuildIndexSupported(false));
            Assertions.assertTrue(tokenized.isBuildIndexSupported(true));
            Assertions.assertTrue(untokenized.isBuildIndexSupported(false));
            Assertions.assertTrue(ann.isBuildIndexSupported(false));
            Assertions.assertTrue(ngram.isBuildIndexSupported(false));
            Assertions.assertFalse(bloomFilter.isBuildIndexSupported(false));
        }
    }

    @Test
    public void testInvertedIndexPhraseDefaultsFollowTokenization() {
        Index exact = new Index(1, "exact", List.of("col"), IndexType.INVERTED, Map.of(), "");
        Assertions.assertFalse(exact.getProperties().containsKey("support_phrase"));

        Index keyword = new Index(2, "keyword", List.of("col"), IndexType.INVERTED,
                Map.of("parser", "none"), "");
        Assertions.assertFalse(keyword.getProperties().containsKey("support_phrase"));

        Index normalized = new Index(3, "normalized", List.of("col"), IndexType.INVERTED,
                Map.of("normalizer", "lowercase"), "");
        Assertions.assertFalse(normalized.getProperties().containsKey("support_phrase"));

        Index customNormalizer = new Index(7, "custom_normalizer", List.of("col"), IndexType.INVERTED,
                Map.of("normalizer", "split_norm"), "");
        Assertions.assertEquals("true", customNormalizer.getProperties().get("support_phrase"));

        Index disabledCustomNormalizer = new Index(8, "disabled_custom_normalizer", List.of("col"),
                IndexType.INVERTED, Map.of("normalizer", "split_norm", "support_phrase", "false"), "");
        Assertions.assertEquals("false", disabledCustomNormalizer.getProperties().get("support_phrase"));

        Index parsed = new Index(4, "parsed", List.of("col"), IndexType.INVERTED,
                Map.of("parser", "english"), "");
        Assertions.assertEquals("true", parsed.getProperties().get("support_phrase"));

        Index analyzed = new Index(5, "analyzed", List.of("col"), IndexType.INVERTED,
                Map.of("analyzer", "english"), "");
        Assertions.assertEquals("true", analyzed.getProperties().get("support_phrase"));

        Index disabled = new Index(6, "disabled", List.of("col"), IndexType.INVERTED,
                Map.of("parser", "english", "support_phrase", "false"), "");
        Assertions.assertEquals("false", disabled.getProperties().get("support_phrase"));
    }

    @Test
    public void testValuesAndPathIndexPersistence() throws Exception {
        List<Index> indexes = List.of(
                new Index(71, "values", List.of("V"), IndexType.INVERTED,
                        Map.of("variant_index_scope", "values", "analyzer", "english",
                                "support_phrase", "false", "lower_case", "true"), "root"),
                new Index(72, "paths", List.of("V"), IndexType.INVERTED,
                        Map.of("parser", "unicode", "lower_case", "false"), "paths"),
                new Index(73, "template", List.of("V"), IndexType.INVERTED,
                        Map.of("field_pattern", "tag*", "analyzer", "unicode"), "template"));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            for (Index index : indexes) {
                index.write(output);
            }
        }
        Column column = new Column("v", Type.VARIANT);
        column.setUniqueId(123);
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            for (Index original : indexes) {
                Index restored = Index.read(input);
                Assertions.assertEquals(original.getIndexId(), restored.getIndexId());
                Assertions.assertEquals(original.getColumns(), restored.getColumns());
                Assertions.assertEquals(original.getProperties(), restored.getProperties());
                Assertions.assertEquals(original.isVariantValuesIndex(), restored.isVariantValuesIndex());
                Assertions.assertEquals(List.of(123), restored.getColumnUniqueIds(List.of(column)));
            }
        }
        // Old serialized metadata has no scope property and must remain an ordinary path index.
        bytes.reset();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            Text.writeString(output, "{\"i\":74,\"in\":\"legacy\",\"c\":[\"V\"],"
                    + "\"it\":\"INVERTED\",\"pt\":{\"parser\":\"english\"},\"ct\":\"\"}");
        }
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            Index legacy = Index.read(input);
            Assertions.assertFalse(legacy.isVariantValuesIndex());
            Assertions.assertEquals(74, legacy.getIndexId());
            Assertions.assertEquals("english", legacy.getInvertedIndexParser());
            Assertions.assertFalse(legacy.getProperties().containsKey("variant_index_scope"));
        }
    }

    @Test
    public void testGetColumnUniqueIds() {
        // Create test columns with unique IDs
        List<Column> schema = new ArrayList<>();
        Column col1 = new Column("col1", Type.INT);
        col1.setUniqueId(101);
        Column col2 = new Column("col2", Type.VARCHAR);
        col2.setUniqueId(102);
        Column col3 = new Column("col3", Type.DOUBLE);
        col3.setUniqueId(103);
        Column specialCol = new Column("special-name!@#", Type.STRING);
        specialCol.setUniqueId(104);
        Column mixedCaseCol = new Column("MiXeD_CaSe", Type.BIGINT);
        mixedCaseCol.setUniqueId(105);

        schema.add(col1);
        schema.add(col2);
        schema.add(col3);
        schema.add(specialCol);
        schema.add(mixedCaseCol);

        // Test case 1: Basic column matching
        List<String> indexColumns1 = new ArrayList<>();
        indexColumns1.add("col1");
        indexColumns1.add("col3");
        Index index1 = new Index(1, "test_index1", indexColumns1, IndexType.BITMAP, null, null);

        List<Integer> uniqueIds1 = index1.getColumnUniqueIds(schema);
        Assertions.assertEquals(2, uniqueIds1.size());
        Assertions.assertEquals(Integer.valueOf(101), uniqueIds1.get(0));
        Assertions.assertEquals(Integer.valueOf(103), uniqueIds1.get(1));

        // Test case 2: Case-insensitive matching
        List<String> indexColumns2 = new ArrayList<>();
        indexColumns2.add("CoL1");
        indexColumns2.add("COL3");
        Index index2 = new Index(2, "test_index2", indexColumns2, IndexType.BITMAP, null, null);

        List<Integer> uniqueIds2 = index2.getColumnUniqueIds(schema);
        Assertions.assertEquals(2, uniqueIds2.size());
        Assertions.assertEquals(Integer.valueOf(101), uniqueIds2.get(0));
        Assertions.assertEquals(Integer.valueOf(103), uniqueIds2.get(1));

        // Test case 3: Non-existent column name
        List<String> indexColumns3 = new ArrayList<>();
        indexColumns3.add("col1");
        indexColumns3.add("non_existent_column");
        Index index3 = new Index(3, "test_index3", indexColumns3, IndexType.BITMAP, null, null);

        List<Integer> uniqueIds3 = index3.getColumnUniqueIds(schema);
        Assertions.assertEquals(1, uniqueIds3.size());
        Assertions.assertEquals(Integer.valueOf(101), uniqueIds3.get(0));

        // Test case 4: Null schema
        List<Integer> uniqueIds4 = index1.getColumnUniqueIds(null);
        Assertions.assertEquals(0, uniqueIds4.size());

        // Test case 5: Empty column list
        Index emptyColIndex = new Index(5, "empty_col_index", new ArrayList<>(),
                IndexType.BITMAP, null, null);
        List<Integer> emptyColUniqueIds = emptyColIndex.getColumnUniqueIds(schema);
        Assertions.assertEquals(0, emptyColUniqueIds.size());

        // Test case 6: Empty schema (non-null)
        List<Integer> emptySchemaUniqueIds = index1.getColumnUniqueIds(new ArrayList<>());
        Assertions.assertEquals(0, emptySchemaUniqueIds.size());

        // Test case 7: Duplicate column names
        List<String> dupColumns = new ArrayList<>();
        dupColumns.add("col1");
        dupColumns.add("col1");  // Duplicated
        dupColumns.add("col2");
        Index dupIndex = new Index(7, "dup_index", dupColumns, IndexType.BITMAP, null, null);

        List<Integer> dupUniqueIds = dupIndex.getColumnUniqueIds(schema);
        Assertions.assertEquals(3, dupUniqueIds.size());
        Assertions.assertEquals(Integer.valueOf(101), dupUniqueIds.get(0));
        Assertions.assertEquals(Integer.valueOf(101), dupUniqueIds.get(1));
        Assertions.assertEquals(Integer.valueOf(102), dupUniqueIds.get(2));

        // Test case 8: Special characters in column names
        List<String> specialColList = new ArrayList<>();
        specialColList.add("special-name!@#");
        Index specialIndex = new Index(8, "special_index", specialColList, IndexType.BITMAP, null, null);

        List<Integer> specialUniqueIds = specialIndex.getColumnUniqueIds(schema);
        Assertions.assertEquals(1, specialUniqueIds.size());
        Assertions.assertEquals(Integer.valueOf(104), specialUniqueIds.get(0));

        // Test case 9: Mixed case column name
        List<String> mixedCaseList = new ArrayList<>();
        mixedCaseList.add("mixed_case");  // Testing case insensitivity with underscores
        Index mixedCaseIndex = new Index(9, "mixed_case_index", mixedCaseList, IndexType.BITMAP, null, null);

        List<Integer> mixedCaseUniqueIds = mixedCaseIndex.getColumnUniqueIds(schema);
        Assertions.assertEquals(1, mixedCaseUniqueIds.size());
        Assertions.assertEquals(Integer.valueOf(105), mixedCaseUniqueIds.get(0));

        // Test case 10: Large number of columns
        List<String> largeColumnList = new ArrayList<>();
        List<Column> largeSchema = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            Column tempCol = new Column("col" + i, Type.INT);
            tempCol.setUniqueId(1000 + i);
            largeSchema.add(tempCol);

            // Add every other column to the index
            if (i % 2 == 0) {
                largeColumnList.add("col" + i);
            }
        }

        Index largeIndex = new Index(10, "large_index", largeColumnList, IndexType.BITMAP, null, null);
        List<Integer> largeUniqueIds = largeIndex.getColumnUniqueIds(largeSchema);

        Assertions.assertEquals(500, largeUniqueIds.size());
        // Check first and last elements
        Assertions.assertEquals(Integer.valueOf(1000), largeUniqueIds.get(0));
        Assertions.assertEquals(Integer.valueOf(1000 + 998), largeUniqueIds.get(499));

        // Test case 11: Order preservation - ensure column order in index is preserved in IDs
        List<String> reverseOrderColumns = new ArrayList<>();
        reverseOrderColumns.add("col3");
        reverseOrderColumns.add("col2");
        reverseOrderColumns.add("col1");

        Index reverseIndex = new Index(11, "reverse_index", reverseOrderColumns, IndexType.BITMAP, null, null);
        List<Integer> reverseUniqueIds = reverseIndex.getColumnUniqueIds(schema);

        Assertions.assertEquals(3, reverseUniqueIds.size());
        Assertions.assertEquals(Integer.valueOf(103), reverseUniqueIds.get(0));
        Assertions.assertEquals(Integer.valueOf(102), reverseUniqueIds.get(1));
        Assertions.assertEquals(Integer.valueOf(101), reverseUniqueIds.get(2));
    }

    // During a schema change the new schema names a changed column with the shadow prefix; its index still names
    // the column without it, case-insensitively, and the new tablet metadata must keep the column's unique id.
    @Test
    public void testGetColumnUniqueIdsForShadowColumn() {
        Column shadowColumn = new Column(Column.getShadowName("MiXeD_CaSe"), Type.STRING);
        shadowColumn.setUniqueId(107);
        Index index = new Index(12, "shadow_index", List.of("mixed_case"), IndexType.INVERTED, null, null);

        Assertions.assertEquals(List.of(107), index.getColumnUniqueIds(List.of(shadowColumn)));
    }
}
