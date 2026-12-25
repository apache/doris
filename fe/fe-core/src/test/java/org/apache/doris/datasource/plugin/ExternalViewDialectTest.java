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

package org.apache.doris.datasource.plugin;

import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.ConnectorViewMetadata.Representation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

public class ExternalViewDialectTest {
    private static final Representation SPARK = new Representation("sql", "spark", "SELECT 7");
    private static final Representation DORIS = new Representation("sql", "DoRiS", "SELECT 42");

    @Test
    public void dorisWinsRegardlessOfOrderingOrEngine() {
        ExternalViewDialect.Selection selected = ExternalViewDialect.select(view(List.of(SPARK, DORIS)), Set.of());
        Assertions.assertEquals("DoRiS", selected.label());
        Assertions.assertEquals("SELECT 42", selected.sql());
    }

    @Test
    public void fallbackRequiresAnEnabledConverter() {
        Assertions.assertNull(ExternalViewDialect.select(view(List.of(SPARK)), Set.of()).sql());
        Assertions.assertEquals("SELECT 7", ExternalViewDialect.select(view(List.of(SPARK)), Set.of("spark")).sql());
    }

    @Test
    public void malformedRepresentationsDoNotFallBack() {
        Assertions.assertTrue(ExternalViewDialect.select(
                view(List.of(DORIS, new Representation("sql", "doris", "SELECT 2"))), Set.of())
                .diagnostic().contains("duplicate SQL dialect"));
        Assertions.assertTrue(ExternalViewDialect.select(
                view(List.of(DORIS, new Representation("sql", "", "SELECT 2"))), Set.of())
                .diagnostic().contains("empty dialect"));
        Assertions.assertTrue(ExternalViewDialect.select(view(List.of()), Set.of()).diagnostic()
                .contains("no executable SQL representation"));
    }

    @Test
    public void storedDorisReadsTheDorisSqlUnderTheSelectionRules() {
        // ALTER VIEW ... ADD/MODIFY DIALECT asks what Doris SQL a view stores, under the same rules as a read.
        ExternalViewDialect.Selection stored = ExternalViewDialect.storedDoris(view(List.of(SPARK, DORIS)));
        Assertions.assertEquals("DoRiS", stored.label());
        Assertions.assertEquals("SELECT 42", stored.sql());
        Assertions.assertNull(stored.diagnostic());
        // None stored: no diagnostic, unlike select, and no translator is considered.
        ExternalViewDialect.Selection none = ExternalViewDialect.storedDoris(view(List.of(SPARK)));
        Assertions.assertNull(none.sql());
        Assertions.assertNull(none.diagnostic());
        Assertions.assertEquals("View v: duplicate SQL dialect Spark", ExternalViewDialect.storedDoris(
                view(List.of(SPARK, new Representation("sql", "Spark", "SELECT 8")))).diagnostic());
    }

    @Test
    public void legacyDefinitionStillWorks() {
        ConnectorViewMetadata legacy = ConnectorViewMetadata.unversioned(ConnectorViewMetadata.Kind.LEGACY, "db",
                "v", new ConnectorViewDefinition("SELECT 7", "spark", List.of()));
        Assertions.assertEquals("SELECT 7", ExternalViewDialect.select(legacy, Set.of()).sql());
    }

    private static ConnectorViewMetadata view(List<Representation> representations) {
        return new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v", List.of("ns"),
                List.of(), representations, new ConnectorViewMetadata.Version("uuid", 2, 1, "opaque",
                        Map.of("engine-name", "Spark")), null, List.of("ns"), null, Map.of(),
                List.of("spark"), null, false);
    }
}
