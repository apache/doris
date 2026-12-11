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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.ConnectorViewMetadata.Representation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

class ShowCreateViewCommandTest {

    private static ConnectorViewMetadata icebergView(List<Representation> representations) {
        return new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v", List.of("db"), List.of(),
                representations, new ConnectorViewMetadata.Version("uuid", 2, 0, "rev", Map.of()), null,
                List.of("db"), null, Map.of(), List.of("spark"), null, false);
    }

    @Test
    void showViewDialectsListsEveryStoredSqlAndMarksTheOneDorisRuns() {
        // WHY (review F-04): in dialect mode SHOW CREATE fails for a view without Doris SQL, so SHOW VIEW DIALECTS
        // is where its stored SQL stays readable: one row per representation, with its SQL, the one Doris runs
        // marked, and the view's diagnostic on every row. MUTATION: one row per view or no SQL -> red.
        Assertions.assertEquals(List.of(
                        List.of("v", "ICEBERG_VIEW", "2", "spark", "false", "SELECT 7", ""),
                        List.of("v", "ICEBERG_VIEW", "2", "DoRiS", "true", "SELECT 42", "")),
                ShowCreateViewCommand.dialectRows("v", icebergView(List.of(
                        new Representation("sql", "spark", "SELECT 7"),
                        new Representation("sql", "DoRiS", "SELECT 42")))));

        List<List<String>> sparkOnly = ShowCreateViewCommand.dialectRows("v", icebergView(List.of(
                new Representation("sql", "spark", "SELECT 7"), new Representation("substrait", null, null))));
        Assertions.assertEquals(2, sparkOnly.size());
        Assertions.assertEquals(List.of("v", "ICEBERG_VIEW", "2", "spark", "false", "SELECT 7"),
                sparkOnly.get(0).subList(0, 6));
        Assertions.assertEquals(List.of("<substrait>", "false", ""), sparkOnly.get(1).subList(3, 6));
        Assertions.assertTrue(sparkOnly.get(0).get(6).contains("no executable SQL representation"));
        Assertions.assertEquals(sparkOnly.get(0).get(6), sparkOnly.get(1).get(6));

        // Without dialect mode the stored definition is the SQL Doris runs.
        Assertions.assertEquals(List.of(List.of("v", "LEGACY", "", "spark", "true", "SELECT 7", "")),
                ShowCreateViewCommand.dialectRows("v", ConnectorViewMetadata.unversioned(
                        ConnectorViewMetadata.Kind.LEGACY, "db", "v",
                        new ConnectorViewDefinition("SELECT 7", "spark", List.of()))));
    }
}
