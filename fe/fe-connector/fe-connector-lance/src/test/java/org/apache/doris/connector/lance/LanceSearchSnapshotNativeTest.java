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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.search.ConnectorSearchFunction;
import org.apache.doris.connector.spi.search.ConnectorSearchRequest;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class LanceSearchSnapshotNativeTest {
    private static final String FIXTURES = "docker/thirdparties/docker-compose/iceberg/scripts/preinstalled_data/lance/";

    @TempDir
    Path warehouse;

    @Test
    void searchesPinSelectorsBeforeBindingHistoricalColumns() throws Exception {
        LanceNativeTestSupport.requireNativeLibraries();
        LanceNativeTestSupport.copyDataset(FIXTURES + "search_snapshot.lance", warehouse);
        LanceNativeTestSupport.copyDataset(FIXTURES + "search_snapshot_evolved.lance", warehouse);
        Map<String, String> properties = map("type", "lance", "warehouse", warehouse.toString());
        try (LanceConnector connector = (LanceConnector) new LanceConnectorProvider()
                .create(properties, new LanceTestContext())) {
            for (ConnectorSearchFunction function : ConnectorSearchFunction.values()) {
                Assertions.assertEquals(7, search(connector, function, "search_snapshot", "vec", map())
                        .getTable().getVersion().getAsLong());
                Assertions.assertEquals(2, search(connector, function, "search_snapshot", "vec", map("version", "2"))
                        .getTable().getVersion().getAsLong());
                Assertions.assertEquals(5, search(connector, function, "search_snapshot", "vec", map("tag", "rel"))
                        .getTable().getVersion().getAsLong());
                LanceSearchTableHandle branch = search(connector, function, "search_snapshot", "vec",
                        map("branch", "dev", "version", "4"));
                Assertions.assertEquals(4, branch.getTable().getVersion().getAsLong());
                Assertions.assertEquals("dev", branch.getTable().getBranch().get());
                Assertions.assertEquals(2, search(connector, function, "search_snapshot", "vec",
                        map("timestamp", "2026-09-29 14:51:53")).getTable().getVersion().getAsLong());
            }
            Assertions.assertEquals("vec", search(connector, ConnectorSearchFunction.VECTOR_SEARCH,
                    "search_snapshot_evolved", "vec", map("version", "2"))
                    .getRequest().getSearchQuery().getVectorSearch().getColumn());
            Assertions.assertEquals("embedding", search(connector, ConnectorSearchFunction.VECTOR_SEARCH,
                    "search_snapshot_evolved", "embedding", map("version", "4"))
                    .getRequest().getSearchQuery().getVectorSearch().getColumn());
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> search(connector, ConnectorSearchFunction.VECTOR_SEARCH, "search_snapshot_evolved",
                            "embedding", map("version", "2")));
            try (Dataset dataset = Dataset.open(warehouse.resolve("search_snapshot.lance").toString())) {
                dataset.tags().update("rel", 1);
            }
            Assertions.assertEquals(1, search(connector, ConnectorSearchFunction.VECTOR_SEARCH,
                    "search_snapshot", "vec", map("tag", "rel")).getTable().getVersion().getAsLong());
        }
    }

    private static LanceSearchTableHandle search(LanceConnector connector, ConnectorSearchFunction function,
            String table, String column, Map<String, String> selectors) {
        LanceTestSession session = new LanceTestSession();
        LanceConnectorMetadata metadata = (LanceConnectorMetadata) connector.getMetadata(session);
        Map<String, String> arguments = function == ConnectorSearchFunction.VECTOR_SEARCH
                ? map("column", column, "query_vector", "[0, 1, 2, 3]", "use_index", "false")
                : map("column", "body", "query", "lance");
        arguments.putAll(selectors);
        return (LanceSearchTableHandle) metadata.prepareSearch(session,
                metadata.getTableHandle(session, "default", table).get(),
                new ConnectorSearchRequest(function, arguments, Collections.emptySet())).getScanHandle();
    }

    private static Map<String, String> map(String... pairs) {
        Map<String, String> result = new HashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            result.put(pairs[i], pairs[i + 1]);
        }
        return result;
    }
}
