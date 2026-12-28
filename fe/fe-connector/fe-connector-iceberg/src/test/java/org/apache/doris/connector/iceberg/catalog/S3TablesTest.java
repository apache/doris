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

package org.apache.doris.connector.iceberg.catalog;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import software.amazon.s3tables.iceberg.S3TablesCatalog;

import java.io.IOException;
import java.util.Map;

public class S3TablesTest {

    @Test
    @EnabledIfEnvironmentVariable(named = "DORIS_TEST_S3_TABLES_WAREHOUSE", matches = ".+")
    public void testS3TablesCatalog() throws IOException {
        // An opted-in run must reach a known nonempty table. An empty listing can also mean wrong permissions.
        Namespace namespace = Namespace.of(required("DORIS_TEST_S3_TABLES_NAMESPACE"));
        TableIdentifier id = TableIdentifier.of(namespace, required("DORIS_TEST_S3_TABLES_TABLE"));
        try (S3TablesCatalog catalog = new S3TablesCatalog()) {
            catalog.initialize("s3tables", Map.of("client.region", required("DORIS_TEST_S3_TABLES_REGION"),
                    "warehouse", required("DORIS_TEST_S3_TABLES_WAREHOUSE")));
            Assertions.assertTrue(catalog.listNamespaces().contains(namespace));
            Assertions.assertTrue(catalog.listTables(namespace).contains(id));
            Table table = catalog.loadTable(id);
            Assertions.assertNotNull(table.currentSnapshot());
            try (CloseableIterable<FileScanTask> files = table.newScan().planFiles()) {
                Assertions.assertTrue(files.iterator().hasNext(), "Expected at least one data file");
            }
        }
    }

    private static String required(String variable) {
        String value = System.getenv(variable);
        Assertions.assertTrue(value != null && !value.isBlank(), "Missing " + variable);
        return value;
    }
}
