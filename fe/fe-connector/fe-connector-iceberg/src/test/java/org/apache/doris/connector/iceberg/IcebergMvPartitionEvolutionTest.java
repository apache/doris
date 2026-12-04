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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

class IcebergMvPartitionEvolutionTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "event_date", Types.DateType.get()),
            Types.NestedField.optional(3, "other_date", Types.DateType.get()));

    private static Table table(PartitionSpec spec) {
        return table(SCHEMA, spec);
    }

    private static Table table(Schema schema, PartitionSpec spec) {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("partition_evolution", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        return catalog.createTable(TableIdentifier.of("db", "events"), schema, spec,
                Collections.singletonMap("format-version", "2"));
    }

    private static DataFile append(Table table, String path, Integer value) {
        PartitionSpec spec = table.spec();
        PartitionData partition = new PartitionData(spec.partitionType());
        if (!spec.fields().isEmpty()) {
            partition.set(0, value);
        }
        DataFile file = DataFiles.builder(spec).withPath(path).withFormat(FileFormat.PARQUET)
                .withPartition(partition).withFileSizeInBytes(100).withRecordCount(1).build();
        table.newAppend().appendFile(file).commit();
        return file;
    }

    private static void evolveToDay(Table table) {
        table.updateSpec().removeField("event_date").addField(Expressions.day("event_date")).commit();
    }

    @Test
    void nullTimestampDoesNotEncloseTheRestOfTheFirstDay() {
        for (Types.TimestampType type : Arrays.asList(
                Types.TimestampType.withoutZone(), Types.TimestampType.withZone())) {
            Schema schema = new Schema(Types.NestedField.optional(1, "ts", type));
            Table table = table(schema, PartitionSpec.unpartitioned());
            table.updateSpec().addField(Expressions.hour("ts")).commit();
            append(table, "null.parquet", null);
            int noon = Math.toIntExact(ChronoUnit.DAYS.between(LocalDate.of(1970, 1, 1),
                    LocalDate.of(0, 1, 1)) * 24 + 12);
            append(table, "noon.parquet", noon);
            ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1);
            Assertions.assertEquals(2, view.getPartitions().size(), type.toString());
            Assertions.assertTrue(view.getPartitions().stream()
                    .anyMatch(p -> p.getLowerBound().get(0).startsWith("0000-01-01 12:00:00")));
            append(table, "midnight.parquet", noon - 12);
            Assertions.assertEquals(2, IcebergPartitionUtils.buildMvccPartitionView(table, -1).getPartitions().size());
        }
    }

    @Test
    void maximumIdentityDateHasAnUnboundedUpperEnd() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        append(table, "maximum.parquet", Math.toIntExact(ChronoUnit.DAYS.between(
                LocalDate.of(1970, 1, 1), LocalDate.of(9999, 12, 31))));
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1);
        Assertions.assertEquals(1, view.getPartitions().size());
        Assertions.assertEquals(Collections.singletonList("9999-12-31"),
                view.getPartitions().get(0).getLowerBound());
        Assertions.assertEquals(Collections.singletonList("MAXVALUE"),
                view.getPartitions().get(0).getUpperBound());
    }

    @Test
    void ignoresUnusedUnpartitionedAndIdentitySpecsForEmptyTable() {
        Table table = table(PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.ref("event_date")).commit();
        evolveToDay(table);
        Assertions.assertEquals(3, table.specs().size());
        Assertions.assertTrue(IcebergPartitionUtils.isValidRelatedTable(table));
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        Assertions.assertTrue(view.getPartitions().isEmpty());
    }

    @Test
    void ignoresObsoleteSpecsWithoutRemovingMetadataOrSnapshots() {
        Table table = table(PartitionSpec.unpartitioned());
        DataFile oldFile = append(table, "unpartitioned.parquet", null);
        long oldSnapshot = table.currentSnapshot().snapshotId();
        table.updateSpec().addField(Expressions.ref("event_date")).commit();
        evolveToDay(table);
        append(table, "day.parquet", 100);
        table.newDelete().deleteFile(oldFile).commit();
        Assertions.assertEquals(3, table.specs().size());
        Assertions.assertNotNull(table.snapshot(oldSnapshot));

        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        Assertions.assertEquals(1, view.getPartitions().size());
        ConnectorMvccPartition partition = view.getPartitions().get(0);
        Assertions.assertEquals(Collections.singletonList("1970-04-11"), partition.getLowerBound());
        Assertions.assertEquals(Collections.singletonList("1970-04-12"), partition.getUpperBound());
        Assertions.assertEquals(table.currentSnapshot().snapshotId(), partition.getFreshnessValue());
        // Qualification and enumeration must use the same pin even when the latest layout is valid.
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                IcebergPartitionUtils.buildMvccPartitionView(table, oldSnapshot).getStyle());
    }

    @Test
    void rejectsLiveUnpartitionedFilesEvenWithDayDefault() {
        Table table = table(PartitionSpec.unpartitioned());
        append(table, "unpartitioned.parquet", null);
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1).getStyle());
    }

    @Test
    void mapsIdentityDateAndDayIncludingEqualNullPartitions() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        append(table, "identity.parquet", 100);
        append(table, "identity-null.parquet", null);
        evolveToDay(table);
        append(table, "day.parquet", 100);
        append(table, "day-null.parquet", null);

        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        List<String> lowerBounds = view.getPartitions().stream()
                .map(partition -> partition.getLowerBound().get(0)).sorted().collect(Collectors.toList());
        Assertions.assertEquals(Arrays.asList("0000-01-01", "1970-04-11"), lowerBounds);
        for (ConnectorMvccPartition partition : view.getPartitions()) {
            Assertions.assertEquals(table.currentSnapshot().snapshotId(), partition.getFreshnessValue());
        }
    }

    @Test
    void refreshTokenChangesWhenAnOlderMemberIsDeleted() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        DataFile oldFile = append(table, "identity-old.parquet", 100);
        evolveToDay(table);
        append(table, "day-new.parquet", 100);
        ConnectorMvccPartitionView before = IcebergPartitionUtils.buildMvccPartitionView(table, -1);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, before.getStyle());
        table.newDelete().deleteFile(oldFile).commit();
        ConnectorMvccPartitionView after = IcebergPartitionUtils.buildMvccPartitionView(table, -1);
        Assertions.assertEquals(1, after.getPartitions().size());
        Assertions.assertNotEquals(before.getPartitions().get(0).getFreshnessValue(),
                after.getPartitions().get(0).getFreshnessValue());
        Assertions.assertEquals(table.currentSnapshot().snapshotId(), after.getPartitions().get(0).getFreshnessValue());
    }

    @Test
    void ordinarySnapshotPinDoesNotReadMvManifests() {
        Table table = table(PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        Table noManifestIo = (Table) java.lang.reflect.Proxy.newProxyInstance(Table.class.getClassLoader(),
                new Class<?>[] {Table.class}, (proxy, method, args) -> {
                    if ("io".equals(method.getName())) {
                        throw new AssertionError("Ordinary snapshot pin must not enumerate MV manifests");
                    }
                    try {
                        return method.invoke(table, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = noManifestIo;
        IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());
        Assertions.assertDoesNotThrow(() -> metadata.beginQuerySnapshot(null,
                new IcebergTableHandle("db", "events")));
    }

    @Test
    void evolvedNamesCannotCollideWithAUserNamedLegacyPartitionField() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        DataFile identityFile = append(table, "identity.parquet", 100);
        table.updateSpec().removeField("event_date")
                .addField("spec_0/event_date", Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        IcebergMvPartitionSnapshot before = IcebergMvPartitionSnapshot.load(table, -1);
        table.newDelete().deleteFile(identityFile).commit();
        String legacyName = table.spec().fields().get(0).name() + "=100";
        for (IcebergMvPartitionSnapshot.Partition partition : before.getPartitions()) {
            Assertions.assertNotEquals(legacyName, partition.getName(),
                    "Switching freshness modes must change source partition names even for custom field names");
        }
    }

}
