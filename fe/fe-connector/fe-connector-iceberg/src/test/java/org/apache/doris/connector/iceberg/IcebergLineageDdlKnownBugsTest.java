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
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.Map;

public class IcebergLineageDdlKnownBugsTest {
    private static final TableIdentifier IDENTIFIER = TableIdentifier.of("db", "events");
    private static final IcebergTableHandle HANDLE = new IcebergTableHandle("db", "events");

    @ParameterizedTest
    @ValueSource(strings = {"_row_id", "_ROW_ID", "_last_updated_sequence_number", "_Last_Updated_Sequence_Number"})
    public void upgradeRejectsConflictsAtomically(String name) {
        InMemoryCatalog catalog = catalog();
        createV2(catalog, name);
        IcebergConnectorMetadata metadata = metadata(catalog);
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.setTableProperties(null, HANDLE, Map.of("format-version", "3", "marker", "changed")));
        Assertions.assertTrue(error.getMessage().contains("reserved row lineage column: " + name));
        Table unchanged = catalog.loadTable(IDENTIFIER);
        Assertions.assertEquals(2, IcebergWriterHelper.getFormatVersion(unchanged));
        Assertions.assertFalse(unchanged.properties().containsKey("marker"));
        assertUniqueColumnName(metadata, name);
        Assertions.assertTrue(metadata.getTableSchema(null, HANDLE).getColumns().get(0).isVisible());
    }

    @ParameterizedTest
    @ValueSource(strings = {"_Row_Id", "_last_updated_sequence_number"})
    public void externalUpgradeRejectsAmbiguousSchemaAndHandles(String name) {
        InMemoryCatalog catalog = catalog();
        Table table = createV2(catalog, name);
        table.updateProperties().set("format-version", "3").commit();
        IcebergConnectorMetadata metadata = metadata(catalog);
        Assertions.assertThrows(DorisConnectorException.class, () -> metadata.getTableSchema(null, HANDLE));
        Assertions.assertThrows(DorisConnectorException.class, () -> metadata.getColumnHandles(null, HANDLE));
    }

    @Test
    public void renameBeforeUpgradeLeavesOnlyTheHistoricalSchemaAmbiguous() {
        InMemoryCatalog catalog = catalog();
        Table table = createV2(catalog, "_row_id");
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath("first.parquet")
                .withFileSizeInBytes(10).withRecordCount(1).build()).commit();
        table.manageSnapshots().createTag("before", table.currentSnapshot().snapshotId()).commit();
        table.updateSchema().renameColumn("_row_id", "business_id").commit();
        IcebergConnectorMetadata metadata = metadata(catalog);
        metadata.setTableProperties(null, HANDLE, Map.of("format-version", "3"));
        assertUniqueColumnName(metadata, "_row_id");
        assertUniqueColumnName(metadata, "_last_updated_sequence_number");
        Assertions.assertTrue(metadata.getColumnHandles(null, HANDLE).containsKey("business_id"));
        ConnectorMvccSnapshot tag = metadata.resolveTimeTravel(null, HANDLE,
                ConnectorTimeTravelSpec.tag("before")).orElseThrow();
        Assertions.assertThrows(DorisConnectorException.class, () -> metadata.getTableSchema(null, HANDLE, tag));
        Assertions.assertThrows(DorisConnectorException.class, () -> metadata.getColumnHandles(null, HANDLE, tag));
    }

    private static Table createV2(InMemoryCatalog catalog, String name) {
        return catalog.createTable(IDENTIFIER, new Schema(
                Types.NestedField.optional(1, name, Types.LongType.get()),
                Types.NestedField.optional(2, "details", Types.StructType.of(
                        Types.NestedField.optional(3, "_row_id", Types.LongType.get())))),
                PartitionSpec.unpartitioned(), Collections.singletonMap("format-version", "2"));
    }

    private static void assertUniqueColumnName(IcebergConnectorMetadata metadata, String reservedName) {
        // A public schema must not contain both a physical user field and hidden metadata under one name.
        long matchingColumns = metadata.getTableSchema(null, HANDLE).getColumns().stream()
                .filter(column -> reservedName.equalsIgnoreCase(column.getName())).count();
        Assertions.assertEquals(1L, matchingColumns,
                "The connector exposed duplicate physical and hidden columns named " + reservedName);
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
