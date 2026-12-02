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

import org.apache.doris.connector.iceberg.IcebergCatalogOps.CatalogBackedIcebergCatalogOps;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

public class IcebergLineageDdlKnownBugsTest {
    private static final TableIdentifier IDENTIFIER = TableIdentifier.of("db", "events");
    private static final IcebergTableHandle HANDLE = new IcebergTableHandle("db", "events");

    @Test
    public void currentV3SchemaRejectsReservedRowLineageColumns() throws Exception {
        for (String name : Arrays.asList(
                "_row_id", "_ROW_ID", "_last_updated_sequence_number", "_LAST_UPDATED_SEQUENCE_NUMBER")) {
            try (InMemoryCatalog catalog = catalog()) {
                createTable(catalog, name, "3");
                IcebergConnectorMetadata metadata = metadata(catalog);

                DorisConnectorException latest = Assertions.assertThrows(DorisConnectorException.class,
                        () -> metadata.getTableSchema(null, HANDLE));
                Assertions.assertTrue(latest.getMessage().contains(name), latest.getMessage());
                Assertions.assertTrue(latest.getMessage().contains("reserved row lineage column"), latest.getMessage());

                ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(null, HANDLE).orElseThrow();
                DorisConnectorException pinned = Assertions.assertThrows(DorisConnectorException.class,
                        () -> metadata.getTableSchema(null, HANDLE, pin));
                Assertions.assertEquals(latest.getMessage(), pinned.getMessage());
            }
        }
    }

    @Test
    public void currentV2SchemaAcceptsPhysicalRowId() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            createTable(catalog, "_ROW_ID", "2");
            IcebergConnectorMetadata metadata = metadata(catalog);
            assertVisibleColumn(metadata.getTableSchema(null, HANDLE), "_ROW_ID");
        }
    }

    @Test
    public void historicalV2SchemaRemainsReadableAfterRenameAndUpgrade() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, "_row_id", "2");
            table.newAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath("s3://bucket/db/events/old.parquet")
                    .withFileSizeInBytes(1).withRecordCount(1).build()).commit();
            long historicalId = table.currentSnapshot().snapshotId();
            table.updateSchema().renameColumn("_row_id", "source_id").commit();
            table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();

            IcebergConnectorMetadata metadata = metadata(catalog);
            assertVisibleColumn(metadata.getTableSchema(null, HANDLE), "source_id");
            ConnectorMvccSnapshot historical = metadata.resolveTimeTravel(
                    null, HANDLE, ConnectorTimeTravelSpec.snapshotId(Long.toString(historicalId))).orElseThrow();
            ConnectorTableSchema historicalSchema = metadata.getTableSchema(null, HANDLE, historical);
            assertVisibleColumn(historicalSchema, "id");
            assertVisibleColumn(historicalSchema, "_row_id");
        }
    }

    private static Table createTable(InMemoryCatalog catalog, String name, String formatVersion) {
        return catalog.createTable(IDENTIFIER, new Schema(
                        Types.NestedField.optional(1, "id", Types.LongType.get()),
                        Types.NestedField.optional(2, name, Types.LongType.get())),
                PartitionSpec.unpartitioned(), Collections.singletonMap(TableProperties.FORMAT_VERSION, formatVersion));
    }

    private static void assertVisibleColumn(ConnectorTableSchema schema, String name) {
        Assertions.assertTrue(schema.getColumns().stream()
                .anyMatch(column -> column.isVisible() && column.getName().equals(name)),
                "Expected visible column " + name);
    }

    private static InMemoryCatalog catalog() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("repro", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static IcebergConnectorMetadata metadata(InMemoryCatalog catalog) {
        return new IcebergConnectorMetadata(new CatalogBackedIcebergCatalogOps(catalog),
                IcebergCatalogProperties.of(Collections.singletonMap(
                        IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST)),
                new RecordingConnectorContext());
    }
}
