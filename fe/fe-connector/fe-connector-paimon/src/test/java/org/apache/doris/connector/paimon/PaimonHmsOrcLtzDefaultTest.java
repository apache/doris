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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.client.ClientPool;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.format.OrcOptions;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.hive.HiveCatalog;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.types.DataTypes;
import org.apache.thrift.TException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

class PaimonHmsOrcLtzDefaultTest {
    private static final String LEGACY = OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE.key();
    private static final Identifier TABLE = Identifier.create("db", "events");

    @Test
    void existingHmsStorageRetainsItsEncodingAndSchema(@TempDir Path warehouse) throws Exception {
        int index = 0;
        for (String format : List.of("orc", "parquet")) {
            for (String legacy : Arrays.asList(null, "true", "false")) {
                for (String locationMode : List.of("statement", "inherited", "default")) {
                    Path database = warehouse.resolve("db_" + index++);
                    Path location = locationMode.equals("default") ? database.resolve("events")
                            : database.resolve("existing");
                    FileSystemSchemaManager manager = manager(location);
                    Schema.Builder stored = Schema.newBuilder().column("id", DataTypes.INT())
                            .option("file.format", format);
                    if (legacy != null) {
                        stored.option(LEGACY, legacy);
                    }
                    long schemaId = manager.createTable(stored.build()).id();
                    Path sidecar = location.resolve("schema/schema-" + schemaId);
                    byte[] before = Files.readAllBytes(sidecar);
                    Map<String, String> catalogOptions = new HashMap<>();
                    Map<String, String> statementOptions = new HashMap<>();
                    statementOptions.put("file.format", format);
                    if (locationMode.equals("inherited")) {
                        catalogOptions.put("table-default.path", location.toUri().toString());
                    } else if (locationMode.equals("statement")) {
                        statementOptions.put("location", location.toUri().toString());
                        catalogOptions.put("table-default.path", database.resolve("unused").toUri().toString());
                    } else {
                        catalogOptions.put("table.type", "EXTERNAL");
                    }
                    AtomicReference<Table> created = new AtomicReference<>();
                    try (HiveCatalog catalog = catalog(database, catalogOptions, created)) {
                        Schema schema = schema(statementOptions);
                        new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog).createTable(TABLE, schema, false);
                        Assertions.assertNotNull(created.get(), locationMode);
                        Assertions.assertEquals(schemaId, manager.latest().get().id());
                        Assertions.assertEquals(legacy, manager.latest().get().options().get(LEGACY));
                        Assertions.assertArrayEquals(before, Files.readAllBytes(sidecar));
                    }
                }
            }
        }
    }

    @Test
    void newHmsStorageUsesPortableDefaultAndHonorsExplicitPolicies(@TempDir Path warehouse) throws Exception {
        int index = 0;
        for (String catalogPolicy : Arrays.asList(null, "true", "false")) {
            for (String tablePolicy : Arrays.asList(null, "true", "false")) {
                Path database = warehouse.resolve("db_" + index++);
                Map<String, String> options = new HashMap<>();
                if (catalogPolicy != null) {
                    options.put("table-default." + LEGACY, catalogPolicy);
                }
                Map<String, String> statement = new HashMap<>(Map.of("file.format", "orc"));
                if (tablePolicy != null) {
                    statement.put(LEGACY, tablePolicy);
                }
                try (HiveCatalog catalog = catalog(database, options, new AtomicReference<>())) {
                    new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog)
                            .createTable(TABLE, schema(statement), false);
                    String expected = tablePolicy != null ? tablePolicy
                            : catalogPolicy != null ? catalogPolicy : "false";
                    Assertions.assertEquals(expected, manager(database.resolve("events"))
                            .latest().get().options().get(LEGACY));
                }
            }
        }
    }

    @Test
    void existingHmsMaterializedTableRetainsStoredSchema(@TempDir Path warehouse) throws Exception {
        Path location = warehouse.resolve("existing");
        FileSystemSchemaManager manager = manager(location);
        long schemaId = manager.createTable(Schema.newBuilder().column("id", DataTypes.INT())
                .option("type", "materialized-table").build()).id();
        AtomicReference<Table> created = new AtomicReference<>();
        try (HiveCatalog catalog = catalog(warehouse.resolve("db"), Map.of(), created)) {
            new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog).createTable(TABLE,
                    schema(Map.of("type", "materialized-table", "location", location.toUri().toString())), false);
            Assertions.assertNotNull(created.get());
            Assertions.assertEquals(schemaId, manager.latest().get().id());
            Assertions.assertFalse(manager.latest().get().options().containsKey(LEGACY));
        }
    }

    @Test
    void hmsFormatTableSkipsUnrelatedPaimonSchemaSidecars(@TempDir Path warehouse) throws Exception {
        Path location = warehouse.resolve("format_table");
        Path sidecar = location.resolve("schema/schema-0");
        Files.createDirectories(sidecar.getParent());
        Files.writeString(sidecar, "unrelated format table sidecar");
        AtomicReference<Table> created = new AtomicReference<>();
        try (HiveCatalog catalog = catalog(warehouse.resolve("db"), Map.of("format-table.enabled", "true"), created)) {
            new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog).createTable(TABLE,
                    schema(Map.of("type", "format-table", "file.format", "parquet", "location", location.toUri().toString())),
                    false);
            Assertions.assertNotNull(created.get());
            Assertions.assertEquals("unrelated format table sidecar", Files.readString(sidecar));
        }
    }

    @Test
    void hmsFormatTablePreservesLegacyOrcInstantOnReopen(@TempDir Path warehouse) throws Exception {
        PaimonOrcLtzDefaultTest.runJvm(warehouse, "Asia/Shanghai", "register-legacy-hms");
    }

    static void verifyLegacyRegistration(Path warehouse) throws Exception {
        Path location = Files.createDirectory(warehouse.resolve("raw"));
        Timestamp instant = PaimonOrcLtzDefaultTest.writeLegacyOrc(location, LocalFileIO.create());
        for (String catalogPolicy : Arrays.asList(null, "true")) {
            for (String tablePolicy : Arrays.asList(null, "false")) {
                AtomicReference<Table> created = new AtomicReference<>();
                Map<String, String> defaults = new HashMap<>(Map.of("format-table.enabled", "true"));
                if (catalogPolicy != null) {
                    defaults.put("table-default." + LEGACY, catalogPolicy);
                }
                Map<String, String> properties = new HashMap<>(Map.of("type", "format-table",
                        "file.format", "orc", "location", location.toUri().toString()));
                if (tablePolicy != null) {
                    properties.put(LEGACY, tablePolicy);
                }
                try (HiveCatalog catalog = catalog(warehouse.resolve("db"), defaults, created)) {
                    Schema schema = PaimonSchemaBuilder.build(ConnectorCreateTableRequest.builder()
                            .dbName("db").tableName("events")
                            .columns(List.of(new ConnectorColumn("ltz", ConnectorType.of("TIMESTAMPTZ", 6, 0),
                                    null, true, null)))
                            .properties(properties).build());
                    new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog).createTable(TABLE, schema, false);
                    String expected = tablePolicy == null ? catalogPolicy : tablePolicy;
                    FormatTable reopened = (FormatTable) catalog.getTable(TABLE);
                    Assertions.assertEquals(expected, created.get().getParameters().get(LEGACY));
                    Assertions.assertEquals(expected, reopened.options().get(LEGACY));
                    if (expected == null) {
                        PaimonOrcLtzDefaultTest.assertLegacyInstant(reopened, instant);
                    }
                }
            }
        }
    }

    private static Schema schema(Map<String, String> options) {
        return PaimonSchemaBuilder.build(ConnectorCreateTableRequest.builder()
                .dbName("db").tableName("events")
                .columns(List.of(new ConnectorColumn("id", ConnectorType.of("INT"), null, true, null)))
                .properties(options).build());
    }

    private static FileSystemSchemaManager manager(Path location) {
        return new FileSystemSchemaManager(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(location.toUri()));
    }

    private static HiveCatalog catalog(Path database, Map<String, String> defaults,
            AtomicReference<Table> created) throws Exception {
        Files.createDirectories(database);
        Options options = Options.fromMap(new HashMap<>(defaults));
        options.set("warehouse", database.getParent().toUri().toString());
        options.set("lock.enabled", "false");
        HiveConf conf = new HiveConf();
        // HiveCatalog reads its default external/managed policy from HiveConf, not CatalogContext options.
        if (defaults.containsKey("table.type")) {
            conf.set("table.type", defaults.get("table.type"));
        }
        HiveCatalog catalog = new HiveCatalog(LocalFileIO.create(), conf, null,
                CatalogContext.create(options, conf), database.getParent().toUri().toString());
        IMetaStoreClient client = (IMetaStoreClient) Proxy.newProxyInstance(
                PaimonHmsOrcLtzDefaultTest.class.getClassLoader(), new Class<?>[] {IMetaStoreClient.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "getDatabase":
                            return new Database("db", null, database.toUri().toString(), Map.of());
                        case "getTable":
                            Table registered = created.get();
                            if (registered == null) {
                                throw new NoSuchObjectException("Table has not been registered");
                            }
                            return registered.deepCopy();
                        case "tableExists":
                            return created.get() != null;
                        case "createTable":
                            created.set((Table) args[0]);
                            return null;
                        default:
                            return null;
                    }
                });
        Field clients = HiveCatalog.class.getDeclaredField("clients");
        clients.setAccessible(true);
        clients.set(catalog, new ClientPool<IMetaStoreClient, TException>() {
            @Override
            public <R> R run(Action<R, IMetaStoreClient, TException> action)
                    throws TException, InterruptedException {
                return action.run(client);
            }

            @Override
            public void execute(ExecuteAction<IMetaStoreClient, TException> action)
                    throws TException, InterruptedException {
                action.run(client);
            }
        });
        return catalog;
    }
}
