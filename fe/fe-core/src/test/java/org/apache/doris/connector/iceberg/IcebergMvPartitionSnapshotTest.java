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

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

class IcebergMvPartitionSnapshotTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "event_date", Types.DateType.get()),
            Types.NestedField.optional(3, "other_date", Types.DateType.get()),
            Types.NestedField.optional(4, "event_time", Types.TimestampType.withoutZone()));

    private static Table table(PartitionSpec spec) {
        return table(SCHEMA, spec);
    }

    private static Table table(Schema schema, PartitionSpec spec) {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("mv_partition_snapshot", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        return catalog.createTable(TableIdentifier.of("db", "events"), schema, spec,
                Collections.singletonMap("format-version", "2"));
    }

    private static DataFile append(Table table, String path, Integer value) {
        PartitionData data = new PartitionData(table.spec().partitionType());
        if (!table.spec().fields().isEmpty()) {
            data.set(0, value);
        }
        DataFile file = DataFiles.builder(table.spec()).withPath(path).withPartition(data)
                .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(100).build();
        table.newAppend().appendFile(file).commit();
        return file;
    }

    @Test
    void yearZeroDateTrackingUsesTheSameConservativeDomainOnBothAdapters() {
        for (String transform : Arrays.asList("identity", "day", "month")) {
            Table table = table(PartitionSpec.unpartitioned());
            if ("identity".equals(transform)) {
                table.updateSpec().addField(Expressions.ref("event_date")).commit();
            } else if ("day".equals(transform)) {
                table.updateSpec().addField(Expressions.day("event_date")).commit();
            } else {
                table.updateSpec().addField(Expressions.month("event_date")).commit();
            }
            // Some DATE codecs encode January 31 as Gregorian February 1 in file metrics.
            append(table, "year-zero.parquet", "month".equals(transform) ? -23640 : -719497);
            Assertions.assertFalse(IcebergMvPartitionSnapshot.load(table, -1).isSupported(), transform);
        }
    }

    @Test
    void rejectsHourWhoseExclusiveEndpointIsNotADorisDate() {
        Table table = table(PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.hour("event_time")).commit();
        // Iceberg's Gregorian calendar includes 0000-02-29; Doris cannot use it in a range key.
        int hour = Math.toIntExact(java.time.temporal.ChronoUnit.HOURS.between(
                java.time.LocalDateTime.of(1970, 1, 1, 0, 0),
                java.time.LocalDateTime.of(0, 2, 28, 23, 0)));
        append(table, "last-february-hour.parquet", hour);
        Assertions.assertFalse(IcebergMvPartitionSnapshot.load(table, -1).isSupported());
    }

    @Test
    void rejectsUnpartitionedDeleteFilesWithoutOldDataFiles() {
        Table table = table(PartitionSpec.unpartitioned());
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec())
                .ofEqualityDeletes(1).withPath("global-delete.parquet").withFormat(FileFormat.PARQUET)
                .withRecordCount(1).withFileSizeInBytes(100).build()).commit();
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        Assertions.assertFalse(IcebergMvPartitionSnapshot.qualifies(table, -1));
        Assertions.assertFalse(IcebergMvPartitionSnapshot.load(table, -1).isSupported());
    }

    @Test
    void retainsCompatibleDeleteOnlyPartitions() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        PartitionData data = new PartitionData(table.spec().partitionType());
        data.set(0, 100);
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec())
                .ofEqualityDeletes(1).withPath("partition-delete.parquet").withPartition(data)
                .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(100).build()).commit();
        table.updateSpec().removeField("event_date").addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 200);
        IcebergMvPartitionSnapshot snapshot = IcebergMvPartitionSnapshot.load(table, -1);
        Assertions.assertTrue(snapshot.isSupported());
        Assertions.assertEquals(Arrays.asList("100", "200"), snapshot.getPartitions().stream()
                .map(IcebergMvPartitionSnapshot.Partition::getValue).sorted().collect(Collectors.toList()));
    }

    @Test
    void doesNotHideUnsupportedNullLayoutBehindACompatiblePartition() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).bucket("event_date", 4).build());
        DataFile oldFile = append(table, "bucket-null.parquet", null);
        table.updateSpec().removeField("event_date_bucket").addField(Expressions.day("event_date")).commit();
        append(table, "day-null.parquet", null);
        Assertions.assertFalse(IcebergMvPartitionSnapshot.qualifies(table, -1));
        table.newDelete().deleteFile(oldFile).commit();
        Assertions.assertTrue(IcebergMvPartitionSnapshot.qualifies(table, -1));
        Assertions.assertEquals(1, IcebergMvPartitionSnapshot.load(table, -1).getPartitions().size());
    }

    @Test
    void rejectsTimestampIdentityAndChangedSourceIds() {
        Table timestamp = table(PartitionSpec.builderFor(SCHEMA).identity("event_time").build());
        Assertions.assertFalse(IcebergMvPartitionSnapshot.qualifies(timestamp, -1));
        Table changed = table(PartitionSpec.builderFor(SCHEMA).day("event_date").build());
        changed.updateSpec().removeField("event_date_day").addField(Expressions.day("other_date")).commit();
        Assertions.assertFalse(IcebergMvPartitionSnapshot.qualifies(changed, -1));
    }

    @Test
    void sourceRenameKeepsTheSameFieldIdentity() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        append(table, "identity.parquet", -1);
        table.updateSchema().renameColumn("event_date", "renamed_date").commit();
        IcebergMvPartitionSnapshot snapshot = IcebergMvPartitionSnapshot.load(table, -1);
        Assertions.assertTrue(snapshot.isSupported());
        Assertions.assertEquals("-1", snapshot.getPartitions().get(0).getValue());
        Assertions.assertEquals("day", snapshot.getPartitions().get(0).getRangeTransform());
    }

    @Test
    void rejectsAnUnsupportedDefaultEvenIfAllLiveFilesAreCompatible() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).day("event_date").build());
        append(table, "day.parquet", 100);
        table.updateSpec().removeField("event_date_day").commit();
        Assertions.assertFalse(IcebergMvPartitionSnapshot.qualifies(table, -1));
        Assertions.assertFalse(IcebergMvPartitionSnapshot.load(table, -1).isSupported());
    }

    @Test
    void ioFailureCannotPublishThePartitionsReadBeforeIt() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        append(table, "identity.parquet", 100);
        table.updateSpec().removeField("event_date").addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 200);
        List<org.apache.iceberg.ManifestFile> manifests = table.currentSnapshot().allManifests(table.io());
        Assertions.assertEquals(2, manifests.size());
        String failedPath = manifests.get(1).path();
        FileIO delegate = table.io();
        FileIO failing = new FileIO() {
            @Override
            public InputFile newInputFile(String path) {
                if (failedPath.equals(path)) {
                    throw new org.apache.iceberg.exceptions.NotFoundException("injected missing manifest");
                }
                return delegate.newInputFile(path);
            }

            @Override
            public OutputFile newOutputFile(String path) {
                return delegate.newOutputFile(path);
            }

            @Override
            public void deleteFile(String path) {
                delegate.deleteFile(path);
            }
        };
        Table failingTable = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(),
                new Class<?>[] {Table.class}, (proxy, method, args) -> {
                    if ("io".equals(method.getName())) {
                        return failing;
                    }
                    try {
                        return method.invoke(table, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        Assertions.assertThrows(org.apache.iceberg.exceptions.NotFoundException.class,
                () -> IcebergMvPartitionSnapshot.load(failingTable, -1));
    }

    @Test
    void unknownManifestCountsRequireInspectingLiveEntries() {
        Table table = table(PartitionSpec.unpartitioned());
        DataFile oldFile = append(table, "unpartitioned.parquet", null);
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        Assertions.assertFalse(IcebergMvPartitionSnapshot.qualifies(withUnknownManifestCounts(table), -1));
        table.newDelete().deleteFile(oldFile).commit();
        Table unknownCounts = withUnknownManifestCounts(table);
        Assertions.assertTrue(IcebergMvPartitionSnapshot.qualifies(unknownCounts, -1));
        Assertions.assertEquals(1, IcebergMvPartitionSnapshot.load(unknownCounts, -1).getPartitions().size());
    }

    @Test
    void nestedDateIdentityCannotBeBoundToAnUnrelatedTopLevelColumn() {
        Schema nested = new Schema(
                Types.NestedField.optional(1, "event_date", Types.DateType.get()),
                Types.NestedField.optional(2, "payload", Types.StructType.of(
                        Types.NestedField.optional(3, "event_date", Types.DateType.get()))));
        Table table = table(nested, PartitionSpec.builderFor(nested).identity("payload.event_date").build());
        // MV range keys bind top-level columns; the matching leaf name does not identify that column.
        Assertions.assertFalse(IcebergMvPartitionSnapshot.qualifies(table, -1));
        Assertions.assertFalse(IcebergMvPartitionSnapshot.load(table, -1).isSupported());
    }

    @Test
    void dateIdentityRejectsSourceNamesThatCannotBeBoundUnambiguously() {
        for (String name : Arrays.asList("a,b", " event_date", "event_date ")) {
            Schema schema = new Schema(
                    Types.NestedField.optional(1, name, Types.DateType.get()),
                    Types.NestedField.optional(2, "a", Types.DateType.get()),
                    Types.NestedField.optional(3, "b", Types.DateType.get()));
            Table table = table(schema, PartitionSpec.builderFor(schema).identity(name).build());
            Assertions.assertFalse(IcebergMvPartitionSnapshot.qualifies(table, -1), name);
        }
    }

    private static Table withUnknownManifestCounts(Table table) {
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    if ("currentSnapshot".equals(method.getName())) {
                        org.apache.iceberg.Snapshot snapshot = table.currentSnapshot();
                        return Proxy.newProxyInstance(Table.class.getClassLoader(),
                                new Class<?>[] {org.apache.iceberg.Snapshot.class}, (ignored, snapshotMethod, values) -> {
                                    if ("allManifests".equals(snapshotMethod.getName())) {
                                        List<org.apache.iceberg.ManifestFile> manifests = new java.util.ArrayList<>();
                                        for (org.apache.iceberg.ManifestFile manifest : snapshot.allManifests(table.io())) {
                                            manifests.add((org.apache.iceberg.ManifestFile) Proxy.newProxyInstance(
                                                    Table.class.getClassLoader(),
                                                    new Class<?>[] {org.apache.iceberg.ManifestFile.class},
                                                    (unused, manifestMethod, parameters) -> {
                                                        switch (manifestMethod.getName()) {
                                                            case "addedFilesCount":
                                                            case "existingFilesCount":
                                                                return null;
                                                            case "hasAddedFiles":
                                                            case "hasExistingFiles":
                                                                return true;
                                                            default:
                                                                return invoke(manifestMethod, manifest, parameters);
                                                        }
                                                    }));
                                        }
                                        return manifests;
                                    }
                                    return invoke(snapshotMethod, snapshot, values);
                                });
                    }
                    return invoke(method, table, args);
                });
    }

    private static Object invoke(java.lang.reflect.Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

}
