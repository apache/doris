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

package org.apache.doris.connector.hms;

import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

class HmsTableInfoRelationKindTest {
    private static final String VIRTUAL_VIEW = "VIRTUAL_VIEW";

    @Test
    void markersFindHiveViewsWithoutFailingOnAMalformedEntry() {
        HmsTableInfo hiveView = relation("hive_view", VIRTUAL_VIEW, Map.of());
        HmsTableInfo icebergView = relation("iceberg_view", VIRTUAL_VIEW,
                Map.of("table_type", "ICEBERG-VIEW", "metadata_location", "hdfs://warehouse/v/metadata.json"));
        HmsTableInfo missingLocation =
                relation("missing_location", VIRTUAL_VIEW, Map.of("table_type", "iceberg-view"));
        HmsTableInfo tableMarkedAsView =
                relation("table_marked_as_view", VIRTUAL_VIEW, Map.of("table_type", "ICEBERG"));

        Assertions.assertTrue(hiveView.isMarkedHiveView());
        Assertions.assertFalse(icebergView.isMarkedHiveView());
        Assertions.assertFalse(missingLocation.isMarkedHiveView());
        Assertions.assertFalse(tableMarkedAsView.isMarkedHiveView());
        Assertions.assertFalse(relation("hive_table", "EXTERNAL_TABLE", Map.of()).isMarkedHiveView());

        // The markers agree with the full classification wherever it succeeds, and opening a malformed entry still
        // fails loudly.
        Assertions.assertEquals(HmsTableInfo.RelationKind.HIVE_VIEW, hiveView.getRelationKind());
        Assertions.assertEquals(HmsTableInfo.RelationKind.ICEBERG_VIEW, icebergView.getRelationKind());
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                missingLocation::getRelationKind).getMessage().contains("metadata_location"));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                tableMarkedAsView::getRelationKind).getMessage().contains("Conflicting HMS types"));
    }

    @Test
    void rawMarkersFollowTheListingRules() {
        // WHY (review F-09): one listing pass classifies entries on the raw metastore fields, without converting
        // their columns: an Iceberg view by HiveCatalog.listViews' rule (ICEBERG-VIEW in any case), a Hive view as
        // a VIRTUAL_VIEW without an Iceberg table_type. MUTATION: drop the VIRTUAL_VIEW or marker test -> red.
        Assertions.assertTrue(HmsTableInfo.isMarkedIcebergView(VIRTUAL_VIEW, Map.of("table_type", "iceberg-view")));
        Assertions.assertFalse(HmsTableInfo.isMarkedIcebergView("EXTERNAL_TABLE",
                Map.of("table_type", "ICEBERG-VIEW")));
        Assertions.assertFalse(HmsTableInfo.isMarkedIcebergView(VIRTUAL_VIEW, null));
        Assertions.assertTrue(HmsTableInfo.isMarkedHiveView(VIRTUAL_VIEW, null));
        Assertions.assertFalse(HmsTableInfo.isMarkedHiveView(VIRTUAL_VIEW, Map.of("table_type", "ICEBERG-VIEW")));
        Assertions.assertFalse(HmsTableInfo.isMarkedHiveView(VIRTUAL_VIEW, Map.of("table_type", "ICEBERG")));
        Assertions.assertFalse(HmsTableInfo.isMarkedHiveView("MATERIALIZED_VIEW", Map.of()));
    }

    @Test
    void hiveViewDefinitionNeedsItsText() {
        // WHY (review F-22): the Hive and Iceberg connectors build a Hive view's definition with one helper; a view
        // without text fails with its name instead of producing an empty body.
        HmsTableInfo view = HmsTableInfo.builder().dbName("db").tableName("hv").tableType(VIRTUAL_VIEW)
                .parameters(Map.of()).viewOriginalText("SELECT 9").viewExpandedText("SELECT 9 AS h").build();
        ConnectorViewDefinition definition = HmsViewText.toViewDefinition(view, "hive", List.of());
        Assertions.assertEquals("SELECT 9 AS h", definition.getSql());
        Assertions.assertEquals("hive", definition.getDialect());
        HmsTableInfo blank = HmsTableInfo.builder().dbName("db").tableName("hv").tableType(VIRTUAL_VIEW)
                .parameters(Map.of()).viewExpandedText(" ").build();
        Assertions.assertEquals("Hive view db.hv has no view definition text", Assertions.assertThrows(
                DorisConnectorException.class, () -> HmsViewText.toViewDefinition(blank, "hive", List.of()))
                .getMessage());
    }

    private static HmsTableInfo relation(String name, String hmsType, Map<String, String> parameters) {
        return HmsTableInfo.builder().dbName("db").tableName(name).tableType(hmsType).parameters(parameters).build();
    }
}
