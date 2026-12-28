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

package org.apache.doris.datasource.paimon;

import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.qe.ConnectContext;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.TypeUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.TimeZone;

public class PaimonWriteBindingTest {
    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void testCharPartitionMatchesPaddedRows() throws Exception {
        Map<String, Type> types = Collections.singletonMap("part", ScalarType.createCharType(3));
        String supplementary = new String(Character.toChars(0x20000));
        for (String format : new String[] {"parquet", "orc"}) {
            FileStoreTable table = mockPartitionTable(Collections.singletonMap("file.format", format),
                    DataTypes.FIELD(0, "part", DataTypes.CHAR(3)));
            Map<String, Expression> spec = Collections.singletonMap("PART", new StringLiteral("a"));
            Assert.assertEquals("a  ", PaimonWriteBinding.resolveStaticPartition(
                    table, types, spec, true, true).get("part"));
            Assert.assertEquals("a", PaimonWriteBinding.resolveStaticPartition(
                    table, types, spec, true, false).get("part"));
            Assert.assertEquals(supplementary + "  ", PaimonWriteBinding.resolveStaticPartition(
                    table, types, Collections.singletonMap("part", new StringLiteral(supplementary)),
                    true, true).get("part"));
        }
    }

    @Test
    public void testRowKindAndNullPartitionAreNotPadded() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.ROWKIND_FIELD.key(), "part");
        options.put("partition.default-name", "N");
        FileStoreTable table = mockPartitionTable(options, DataTypes.FIELD(0, "part", DataTypes.CHAR(3)));
        Map<String, Type> types = Collections.singletonMap("part", ScalarType.createCharType(3));
        Assert.assertEquals("+I", PaimonWriteBinding.resolveStaticPartition(table, types,
                Collections.singletonMap("part", new StringLiteral("+I")), true, true).get("part"));
        Assert.assertEquals("N", PaimonWriteBinding.resolveStaticPartition(table, types,
                Collections.singletonMap("part", new NullLiteral()), true, true).get("part"));
    }

    @Test
    public void testCharPaddingOnlyOnWriterCopy() throws Exception {
        TableSchema schema = new TableSchema(0L,
                Collections.singletonList(DataTypes.FIELD(0, "c", DataTypes.CHAR(2))), 0,
                Collections.emptyList(), Collections.emptyList(),
                Collections.singletonMap("file.format", "orc"), null);
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(),
                new Path(temporaryFolder.newFolder().toURI()), schema);
        for (boolean enabled : new boolean[] {true, false}) {
            FileStoreTable writer = PaimonWriteBinding.withCharPadding(table, enabled);
            Assert.assertEquals(Boolean.toString(enabled), writer.options().get("doris.write.char-padding"));
            Assert.assertEquals("orc", writer.options().get("file.format"));
            Assert.assertFalse(table.options().containsKey("doris.write.char-padding"));
        }
    }

    @Test
    public void testFullOverwriteUsesStaticSemanticsByDefault() {
        FileStoreTable table = Mockito.mock(FileStoreTable.class);
        FileStoreTable configuredTable = Mockito.mock(FileStoreTable.class);
        Mockito.when(table.options()).thenReturn(Collections.emptyMap());
        Mockito.when(table.copy(Collections.singletonMap(
                CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), Boolean.FALSE.toString())))
                .thenReturn(configuredTable);

        Assert.assertSame(configuredTable, PaimonWriteBinding.configureTableForWrite(
                table, true, Collections.emptyMap()));
    }

    @Test
    public void testFullOverwriteHonorsExplicitDynamicSemantics() {
        FileStoreTable table = Mockito.mock(FileStoreTable.class);
        Mockito.when(table.options()).thenReturn(Collections.singletonMap(
                CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), Boolean.TRUE.toString()));

        Assert.assertSame(table, PaimonWriteBinding.configureTableForWrite(
                table, true, Collections.emptyMap()));
        Mockito.verify(table, Mockito.never()).copy(Mockito.anyMap());
    }

    @Test
    public void testStaticPartitionAlwaysUsesStaticSemantics() {
        FileStoreTable table = Mockito.mock(FileStoreTable.class);
        FileStoreTable configuredTable = Mockito.mock(FileStoreTable.class);
        Mockito.when(table.options()).thenReturn(Collections.singletonMap(
                CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), Boolean.TRUE.toString()));
        Mockito.when(table.copy(Collections.singletonMap(
                CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), Boolean.FALSE.toString())))
                .thenReturn(configuredTable);

        Assert.assertSame(configuredTable, PaimonWriteBinding.configureTableForWrite(
                table, true, Collections.singletonMap("pt", "1")));
    }

    @Test
    public void testStaticPartitionUsesValueAfterTargetTypeCast()
            throws Exception {
        FileStoreTable table = mockPartitionTable(
                Collections.emptyMap(), DataTypes.FIELD(0, "part", DataTypes.INT()));
        Map<String, org.apache.doris.catalog.Type> writeTypes =
                Collections.singletonMap("part", Type.INT);
        Map<String, Expression> partition =
                Collections.singletonMap("part", BooleanLiteral.TRUE);

        Map<String, String> resolved = PaimonWriteBinding.resolveStaticPartition(
                table, writeTypes, partition, true, true);

        Assert.assertEquals("1", resolved.get("part"));
    }

    @Test
    public void testStaticPartitionNullUsesPaimonDefaultName()
            throws Exception {
        String defaultName = "__CUSTOM_DEFAULT__";
        FileStoreTable table = mockPartitionTable(
                Collections.singletonMap("partition.default-name", defaultName),
                DataTypes.FIELD(0, "part", DataTypes.STRING()));

        Map<String, String> resolved = PaimonWriteBinding.resolveStaticPartition(
                table,
                Collections.singletonMap("part", Type.STRING),
                Collections.singletonMap("part", new NullLiteral()),
                true, true);

        Assert.assertEquals(defaultName, resolved.get("part"));
    }

    @Test
    public void testStaticOverwriteRejectsLiteralDefaultName()
            throws Exception {
        String defaultName = "__CUSTOM_DEFAULT__";
        FileStoreTable table = mockPartitionTable(
                Collections.singletonMap("partition.default-name", defaultName),
                DataTypes.FIELD(0, "part", DataTypes.STRING()));

        AnalysisException exception = Assert.assertThrows(
                AnalysisException.class,
                () -> PaimonWriteBinding.resolveStaticPartition(
                        table,
                        Collections.singletonMap("part", Type.STRING),
                        Collections.singletonMap(
                                "part", new StringLiteral(defaultName)),
                        true, true));

        Assert.assertTrue(exception.getMessage().contains("cannot be represented"));
    }

    @Test
    public void testStaticLtzPartitionUsesSdkZoneAndPaimonFormat()
            throws Exception {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setTimeZone("Asia/Shanghai");
        context.setThreadLocalInfo();
        try {
            FileStoreTable table = mockPartitionTable(
                    Collections.emptyMap(),
                    DataTypes.FIELD(0, "part",
                            DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)));
            String input = "2024-01-15 08:30:45.123456";

            Map<String, String> resolved = PaimonWriteBinding.resolveStaticPartition(
                    table,
                    Collections.singletonMap(
                            "part", ScalarType.createDatetimeV2Type(6)),
                    Collections.singletonMap(
                            "part", new DateTimeV2Literal(input)),
                    true, true);

            String expected = LocalDateTime.parse(
                            input.replace(' ', 'T'), DateTimeFormatter.ISO_LOCAL_DATE_TIME)
                    .atZone(ZoneId.of("Asia/Shanghai"))
                    .withZoneSameInstant(ZoneId.systemDefault())
                    .toLocalDateTime()
                    .format(DateTimeFormatter.ISO_LOCAL_DATE_TIME)
                    .replace('T', ' ');
            String value = resolved.get("part");
            Assert.assertEquals(expected, value);
            Assert.assertFalse(value.contains("T"));
            Assert.assertNotNull(TypeUtils.castFromString(
                    value, table.rowType().getTypeAt(0)));
        } finally {
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testStaticLtzPartitionAcceptsInstantWriteBoundary() throws Exception {
        TimeZone previousZone = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            for (String value : new String[] {"2023-11-05 08:30:00.123456+00:00",
                    "2023-11-05 09:30:00.123456+00:00"}) {
                assertStaticLtzPartitionRoundTrip(value);
            }
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            assertStaticLtzPartitionRoundTrip("2023-11-05 10:30:00.123456+00:00");
        } finally {
            TimeZone.setDefault(previousZone);
        }
    }

    @Test
    public void testStaticLtzOverwriteRejectsEarlierOverlapInstant() throws Exception {
        assertStaticLtzOverlapRejected("2023-11-05 08:30:00.123456+00:00");
    }

    @Test
    public void testStaticLtzOverwriteRejectsLaterOverlapInstant() throws Exception {
        assertStaticLtzOverlapRejected("2023-11-05 09:30:00.123456+00:00");
    }

    private void assertStaticLtzOverlapRejected(String value) throws Exception {
        TimeZone previousZone = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
            FileStoreTable table = mockPartitionTable(Collections.emptyMap(),
                    DataTypes.FIELD(0, "part", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)));
            TimestampTzLiteral literal = new TimestampTzLiteral(value);
            AnalysisException error = Assert.assertThrows(AnalysisException.class,
                    () -> PaimonWriteBinding.resolveStaticPartition(table,
                            Collections.singletonMap("part", literal.getDataType().toCatalogDataType()),
                            Collections.singletonMap("part", literal), true, true));
            Assert.assertTrue(error.getMessage().contains("ambiguous"));
            Assert.assertTrue(error.getMessage().contains("America/Los_Angeles"));
            // Appends keep their typed partition values and do not use the overwrite filter.
            Assert.assertNotNull(PaimonWriteBinding.resolveStaticPartition(table,
                    Collections.singletonMap("part", literal.getDataType().toCatalogDataType()),
                    Collections.singletonMap("part", literal), false, true));
        } finally {
            TimeZone.setDefault(previousZone);
        }
    }

    private void assertStaticLtzPartitionRoundTrip(String value) throws Exception {
        FileStoreTable table = mockPartitionTable(Collections.emptyMap(),
                DataTypes.FIELD(0, "part", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)));
        TimestampTzLiteral literal = new TimestampTzLiteral(value);
        Map<String, String> resolved = PaimonWriteBinding.resolveStaticPartition(
                table, Collections.singletonMap("part", literal.getDataType().toCatalogDataType()),
                Collections.singletonMap("part", literal), true, true);
        org.apache.paimon.data.Timestamp decoded = (org.apache.paimon.data.Timestamp)
                TypeUtils.castFromString(resolved.get("part"), table.rowType().getTypeAt(0));
        Assert.assertEquals(literal.toJavaDateType().atZone(ZoneId.of("UTC")).toInstant(), decoded.toInstant());
    }

    private static FileStoreTable mockPartitionTable(
            Map<String, String> options,
            org.apache.paimon.types.DataField field) {
        FileStoreTable table = Mockito.mock(FileStoreTable.class);
        Mockito.when(table.partitionKeys())
                .thenReturn(Collections.singletonList(field.name()));
        Mockito.when(table.rowType()).thenReturn(DataTypes.ROW(field));
        Mockito.when(table.options()).thenReturn(new HashMap<>(options));
        return table;
    }
}
