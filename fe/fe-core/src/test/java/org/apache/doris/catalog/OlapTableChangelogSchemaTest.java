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

import org.apache.doris.binlog.BinlogTestUtils;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TVariantSerializeType;
import org.apache.doris.transaction.ChangelogWriteMapping;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class OlapTableChangelogSchemaTest {

    private static OlapTable newTestTable(ChangelogConfig changelogConfig) {
        Column key = new Column("k1", PrimitiveType.INT);
        key.setIsKey(true);
        Column value = new Column("v1", Type.INT, false, null, false, "7", "");
        value.setIsKey(false);
        return newTestTable(changelogConfig, Lists.newArrayList(key, value));
    }

    private static OlapTable newTestTable(ChangelogConfig changelogConfig, List<Column> baseSchema) {
        long baseIndexId = 1L;

        // Construct a minimal olap table for changelog schema generation.
        OlapTable table = new OlapTable(1L, "tbl", baseSchema, KeysType.PRIMARY_KEYS, null, null);
        table.setBaseIndexId(baseIndexId);
        MaterializedIndexMeta baseIndexMeta = new MaterializedIndexMeta(baseIndexId, baseSchema, 1, 1, (short) 1,
                TStorageType.COLUMN, KeysType.PRIMARY_KEYS, null);
        table.addIndexIdToMetaForUnitTest(baseIndexId, baseIndexMeta);
        table.addIndexNameToIdForUnitTest("base", baseIndexId);

        if (changelogConfig.isEnable()) {
            table.setChangelogConfig(changelogConfig);
            // Mock changelog meta by using generated schema to make getChangelogIndexMeta() work in pure unit test.
            long changelogIndexId = 2L;
            List<Column> changelogSchema = table.generateTableChangelogSchema();
            MaterializedIndexMeta changelogIndexMeta = new MaterializedIndexMeta(changelogIndexId, changelogSchema, 1, 1,
                    (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS, null, null, null, null);
            changelogIndexMeta.initSchemaColumnUniqueId();
            table.setChangelogIndexMeta(changelogIndexMeta, "changelog");
        }
        return table;
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void testChangelogWriteMappingUsesCreationTimeIdentities(boolean lightSchemaChange, boolean historical) {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(true, historical));
        table.setEnableLightSchemaChange(lightSchemaChange);
        table.initSchemaColumnUniqueId();
        Assertions.assertEquals(lightSchemaChange, table.getEnableLightSchemaChange());
        List<Column> source = table.getBaseSchema(true);
        List<Column> target = table.getChangelogIndexMeta().getSchema(true);
        for (List<Column> columns : List.of(source, target)) {
            Assertions.assertTrue(columns.stream().allMatch(column -> column.getUniqueId() >= 0));
            Assertions.assertEquals(columns.size(), columns.stream().map(Column::getUniqueId).distinct().count());
        }
        ChangelogWriteMapping mapping = ChangelogWriteMapping.fromColumns(source, target, historical);
        Assertions.assertEquals(2, mapping.toThrift().getEntriesSize());
        Assertions.assertEquals(historical, mapping.toThrift().getEntries().get(1).isSetBeforeColumnUniqueId());
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        Assertions.assertEquals(lightSchemaChange, restored.getEnableLightSchemaChange());
        Assertions.assertEquals(source.stream().map(Column::getUniqueId).collect(Collectors.toList()),
                restored.getBaseSchema(true).stream().map(Column::getUniqueId).collect(Collectors.toList()));
        Assertions.assertEquals(target.stream().map(Column::getUniqueId).collect(Collectors.toList()),
                restored.getChangelogIndexMeta().getSchema(true).stream()
                        .map(Column::getUniqueId).collect(Collectors.toList()));
        Assertions.assertEquals(mapping, ChangelogWriteMapping.fromColumns(restored.getBaseSchema(true),
                restored.getChangelogIndexMeta().getSchema(true), historical));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testChangelogSchemaOnEnable(boolean historical) {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(true, historical));
        Assertions.assertTrue(table.hasChangelog());
        Column source = table.getColumn("v1");
        Assertions.assertFalse(source.isAllowNull());
        Assertions.assertEquals("7", source.getDefaultValue());

        MaterializedIndexMeta index = table.getChangelogIndexMeta();
        String beforeName = Column.generateBeforeColName("v1");
        List<String> expected = historical
                ? List.of("k1", "v1", beforeName, Column.CHANGELOG_TSO_COL, Column.CHANGELOG_LSN_COL,
                        Column.CHANGELOG_OP_COL, "__DORIS_CHANGELOG_PREV_COMMIT_TSO__")
                : List.of("k1", "v1", Column.CHANGELOG_TSO_COL, Column.CHANGELOG_LSN_COL, Column.CHANGELOG_OP_COL);
        Assertions.assertEquals(expected, index.getSchema(true).stream().map(Column::getName)
                .collect(Collectors.toList()));
        assertValueColumn(source, index.getColumnByName("v1"));
        if (historical) {
            assertValueColumn(source, index.getColumnByName(beforeName));
            Column predecessor = index.getColumnByName(Column.CHANGELOG_PREV_COMMIT_TSO_COL);
            Assertions.assertEquals(Type.BIGINT, predecessor.getType());
            Assertions.assertTrue(predecessor.isAllowNull());
            Assertions.assertFalse(predecessor.isVisible());
            Assertions.assertNull(predecessor.getDefaultValue());
            Assertions.assertFalse(Column.isChangelogBeforeColumn(predecessor.getName()));
        }
    }

    private static void assertValueColumn(Column source, Column image) {
        Assertions.assertTrue(image.isAllowNull());
        Assertions.assertEquals(source.getDefaultValue(), image.getDefaultValue());
        Assertions.assertEquals(source.getDefaultValueExprDef(), image.getDefaultValueExprDef());
        Assertions.assertEquals(source.getRealDefaultValue(), image.getRealDefaultValue());
    }

    @Test
    public void testChangelogSchemaOnDisable() {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(false, false));
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertTrue(table.getBaseIndexMeta().getChangelogIndexId() <= 0);
    }

    @Test
    public void testChangelogSchemaIncludesHiddenKeyColumns() {
        Column key = new Column("k1", PrimitiveType.INT);
        key.setIsKey(true);
        Column hiddenKey = new Column("__DORIS_TEST_HIDDEN_KEY__", PrimitiveType.BIGINT);
        hiddenKey.setIsKey(true);
        hiddenKey.setIsVisible(false);
        Column value = new Column("v1", PrimitiveType.INT);
        value.setIsKey(false);
        Column hiddenValue = new Column("__DORIS_TEST_HIDDEN_VALUE__", PrimitiveType.INT);
        hiddenValue.setIsKey(false);
        hiddenValue.setIsVisible(false);

        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(true, true),
                Lists.newArrayList(key, hiddenKey, value, hiddenValue));

        List<String> columnNames = table.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName)
                .collect(Collectors.toList());
        Assertions.assertEquals("k1", columnNames.get(0));
        Assertions.assertEquals("__DORIS_TEST_HIDDEN_KEY__", columnNames.get(1));
        Assertions.assertEquals("v1", columnNames.get(2));
        Assertions.assertFalse(columnNames.contains("__DORIS_TEST_HIDDEN_VALUE__"));
        Assertions.assertTrue(columnNames.contains(Column.generateBeforeColName("v1")));
        Assertions.assertFalse(columnNames.contains(Column.generateBeforeColName("__DORIS_TEST_HIDDEN_KEY__")));
        Assertions.assertEquals(4, columnNames.indexOf(Column.CHANGELOG_TSO_COL));
        Assertions.assertEquals(5, columnNames.indexOf(Column.CHANGELOG_LSN_COL));
    }

    @Test
    public void testChangelogSchemaSkipsHiddenNonKeyColumnBeforeVisibleColumn() {
        Column key = new Column("k1", PrimitiveType.INT);
        key.setIsKey(true);
        Column hiddenValue = new Column("__DORIS_TEST_HIDDEN_VALUE__", PrimitiveType.INT);
        hiddenValue.setIsKey(false);
        hiddenValue.setIsVisible(false);
        Column value = new Column("v1", PrimitiveType.INT);
        value.setIsKey(false);

        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(true, false),
                Lists.newArrayList(key, hiddenValue, value));
        List<String> columnNames = table.getChangelogIndexMeta().getSchema(true).stream().map(Column::getName)
                .collect(Collectors.toList());
        Assertions.assertEquals("k1", columnNames.get(0));
        Assertions.assertEquals("v1", columnNames.get(1));
        Assertions.assertFalse(columnNames.contains("__DORIS_TEST_HIDDEN_VALUE__"));
        Assertions.assertEquals(2, columnNames.indexOf(Column.CHANGELOG_TSO_COL));
        Assertions.assertEquals(3, columnNames.indexOf(Column.CHANGELOG_LSN_COL));
    }

    @Test
    public void testChangelogVariantColumnsKeepEveryPathInSparse() {
        Column key = new Column("k1", PrimitiveType.INT);
        key.setIsKey(true);
        ArrayList<VariantField> fields = new ArrayList<>();
        fields.add(new VariantField("a", Type.INT, ""));
        VariantType shredded = new VariantType(fields, 2048, false, 10000, 4, false, 0L, 0, false,
                TVariantSerializeType.V2);
        VariantType noStatistics = new VariantType(new ArrayList<>(), 0, false, 0, 0, false, 0L, 0, false,
                TVariantSerializeType.V2);
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(true, true),
                Lists.newArrayList(key, new Column("v", shredded, true), new Column("d", noStatistics, true)));

        // the source columns keep their layout
        Assertions.assertSame(shredded, table.getBaseSchema(true).get(1).getType());
        Assertions.assertSame(noStatistics, table.getBaseSchema(true).get(2).getType());

        List<Column> changelogSchema = table.getChangelogIndexMeta().getSchema(true);
        for (String name : new String[] {"v", Column.generateBeforeColName("v"), "d",
                Column.generateBeforeColName("d")}) {
            VariantType type = (VariantType) changelogSchema.stream().filter(c -> c.getName().equals(name))
                    .findFirst().orElseThrow().getType();
            // both images keep every path in the sparse column, whatever the source layout
            Assertions.assertEquals(TVariantSerializeType.V2, type.getVariantSerializeType(), name);
            Assertions.assertEquals(0, type.getVariantMaxSubcolumnsCount(), name);
            Assertions.assertFalse(type.getEnableVariantDocMode(), name);
            Assertions.assertFalse(type.getEnableNestedGroup(), name);
            Assertions.assertTrue(type.getEnableTypedPathsToSparse(), name);
            // the sparse column needs a statistics size
            Assertions.assertTrue(type.getVariantMaxSparseColumnStatisticsSize() > 0, name);
        }
        // typed paths keep their declared types
        Assertions.assertEquals(fields, ((VariantType) changelogSchema.stream().filter(c -> c.getName().equals("v"))
                .findFirst().orElseThrow().getType()).getPredefinedFields());
    }
}
