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

import org.apache.doris.filesystem.FileSystemType;
import org.apache.doris.filesystem.properties.BackendStorageKind;
import org.apache.doris.filesystem.properties.BackendStorageProperties;
import org.apache.doris.filesystem.properties.HadoopStorageProperties;
import org.apache.doris.filesystem.properties.StorageKind;
import org.apache.doris.filesystem.properties.StorageProperties;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.RESTTokenFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class PaimonStorageSettingsTest {
    private static final String LOCATION = "s3a://warehouse/db.db/t";
    private static final StorageProperties TYPED = typedS3(Map.of());
    private static final Map<String, String> TYPED_PROPERTIES = TYPED.toBackendProperties().get().toMap();
    private static final Map<String, String> TYPED_HADOOP =
            TYPED.toHadoopProperties().get().toHadoopConfigurationMap();

    @Test
    public void tablesWithoutS3aKeysKeepTheTypedProperties() {
        Assertions.assertEquals(TYPED_PROPERTIES, backendProperties(Map.of(
                "s3.endpoint", "http://typed:9000", "hadoop.username", "user", "fs.defaultFS", "s3a://warehouse")));
        // Without a catalog, without a table, and with a data token of a REST catalog.
        Configuration conf = hadoopConf(Map.of("fs.s3a.endpoint", "http://hadoop:9000"));
        FileStoreTable restTable = table(LOCATION, CatalogContext.create(
                Options.fromMap(Map.of(RESTTokenFileIO.DATA_TOKEN_ENABLED.key(), "true")), conf));
        for (Table table : new Table[] {table(LOCATION, (CatalogContext) null), null, restTable}) {
            Assertions.assertEquals(TYPED_PROPERTIES, PaimonStorageSettings.backendProperties(
                    List.of(TYPED), table, new Path(LOCATION)));
        }
    }

    @Test
    public void everySpellingOfAnS3aKeyReplacesTheTypedValue() {
        Map<String, String> expected = new HashMap<>(TYPED_PROPERTIES);
        expected.put("AWS_ENDPOINT", "http://hadoop:9000");
        for (String prefix : List.of("fs.s3a.", "fs.s3a.bucket.warehouse.", "paimon.s3.", "paimon.s3a.",
                "paimon.fs.s3.", "paimon.fs.oss.")) {
            Configuration conf = hadoopConf(Map.of(prefix + "endpoint", " http://hadoop:9000 "));
            Assertions.assertEquals(expected, backendProperties(LOCATION, conf), prefix);
            Assertions.assertEquals(expected, backendProperties("s3://warehouse/t", conf), prefix);
        }
    }

    @Test
    public void formatTablesAreTranslatedToo() {
        FormatTable table = FormatTable.builder().fileIO(LocalFileIO.create()).identifier(Identifier.create("db", "t"))
                .rowType(RowType.of(DataTypes.INT())).partitionKeys(Collections.emptyList()).location(LOCATION)
                .format(FormatTable.Format.CSV).options(Collections.emptyMap()).catalogContext(CatalogContext.create(
                        new Options(), hadoopConf(Map.of("fs.s3a.endpoint", "http://hadoop:9000")))).build();
        Assertions.assertEquals("http://hadoop:9000", PaimonStorageSettings.backendProperties(
                List.of(TYPED), table, PaimonStorageSettings.location(table)).get("AWS_ENDPOINT"));
    }

    @Test
    public void settingsOfTheBucketWin() {
        FileStoreTable table = table(LOCATION, hadoopConf(Map.of("fs.s3a.endpoint", "http://common:9000",
                "fs.s3a.bucket.warehouse.endpoint", "http://own:9000",
                "fs.s3a.bucket.other.endpoint", "http://other:9000")));
        Map<String, String> endpoints = Map.of("warehouse", "http://own:9000", "other", "http://other:9000",
                "third", "http://common:9000");
        endpoints.forEach((bucket, endpoint) -> Assertions.assertEquals(endpoint,
                PaimonStorageSettings.backendProperties(
                        List.of(TYPED), table, new Path("s3a://" + bucket + "/file")).get("AWS_ENDPOINT")));
    }

    @Test
    public void siteFilesCountToo() {
        Configuration conf = hadoopConf(Map.of());
        conf.addResource(new ByteArrayInputStream(("<configuration><property>"
                + "<name>fs.s3a.bucket.warehouse.endpoint</name><value>http://site:9000</value>"
                + "</property></configuration>").getBytes(StandardCharsets.UTF_8)));
        Assertions.assertEquals("http://site:9000", backendProperties(LOCATION, conf).get("AWS_ENDPOINT"));
        Assertions.assertEquals("http://site:9000", PaimonStorageSettings.writerOptions(
                table(LOCATION, conf), TYPED_HADOOP).get("fs.s3a.bucket.warehouse.endpoint"));
    }

    @Test
    public void writersGetTheSettingsOfEveryBucket() {
        // The files of a table can be in several buckets, so the common settings stay as they are.
        Map<String, String> options = new HashMap<>(TYPED_HADOOP);
        options.put("fs.s3a.endpoint", "http://common:9000");
        options.put("fs.s3a.bucket.warehouse.endpoint", "http://own:9000");
        FileStoreTable table = table(LOCATION, hadoopConf(options));
        options.putAll(TYPED_PROPERTIES);
        Map<String, String> expected = new HashMap<>(options);
        expected.put("AWS_ENDPOINT", "http://common:9000");
        Assertions.assertEquals(expected, PaimonStorageSettings.writerOptions(table, options));
    }

    @Test
    public void bareEndpointGetsTheProtocolThatS3aUses() {
        String ssl = "fs.s3a.connection.ssl.enabled";
        Assertions.assertEquals("http://hadoop:9000",
                backendProperties(Map.of("fs.s3a.endpoint", "hadoop:9000", ssl, " False ")).get("AWS_ENDPOINT"));
        Assertions.assertEquals("https://hadoop:9000", backendProperties(
                Map.of("fs.s3a.endpoint", "https://hadoop:9000", ssl, "false")).get("AWS_ENDPOINT"));
        // HTTPS is the default of both.
        Assertions.assertEquals("hadoop:9000",
                backendProperties(Map.of("fs.s3a.endpoint", "hadoop:9000", ssl, "true")).get("AWS_ENDPOINT"));
        // Without an endpoint, S3A uses the one of AWS.
        Assertions.assertFalse(backendProperties(
                Map.of("fs.s3a.endpoint", " ", ssl, "false")).containsKey("AWS_ENDPOINT"));
    }

    @Test
    public void regionAndPathStyleAreTranslated() {
        Map<String, String> properties = backendProperties(Map.of(
                "fs.s3a.endpoint.region", "eu-west-1", "fs.s3a.path.style.access", " TRUE "));
        Assertions.assertEquals("eu-west-1", properties.get("AWS_REGION"));
        Assertions.assertEquals("true", properties.get("use_path_style"));
        // S3A finds the region itself if there is none, BE needs one.
        Assertions.assertEquals(TYPED_PROPERTIES, backendProperties(Map.of("fs.s3a.endpoint.region", "")));
        // S3A takes a value that is no boolean for false, BE rejects it.
        FileStoreTable table = table(LOCATION, hadoopConf(Map.of("fs.s3a.path.style.access", "maybe")));
        Assertions.assertEquals("false", PaimonStorageSettings.backendProperties(
                List.of(typedS3(Map.of("use_path_style", "true"))), table, table.location()).get("use_path_style"));
    }

    @Test
    public void staticKeysReplaceTheTypedIdentity() {
        List<StorageProperties> temporary = List.of(typedS3(Map.of("AWS_TOKEN", "typed-token")));
        FileStoreTable table = table(LOCATION, hadoopConf(
                Map.of("fs.s3a.access.key", "hadoop-ak", "fs.s3a.secret.key", "hadoop-sk")));
        Map<String, String> properties = PaimonStorageSettings.backendProperties(temporary, table, table.location());
        Assertions.assertEquals("hadoop-ak", properties.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("hadoop-sk", properties.get("AWS_SECRET_KEY"));
        Assertions.assertFalse(properties.containsKey("AWS_TOKEN"), "the token belongs to the typed keys");
        Map<String, String> options = PaimonStorageSettings.writerOptions(table, Map.of(
                "AWS_ACCESS_KEY", "typed-ak", "AWS_SECRET_KEY", "typed-sk", "AWS_TOKEN", "typed-token",
                "fs.s3a.access.key", "typed-ak", "fs.s3a.session.token", "typed-token"));
        Assertions.assertEquals("hadoop-ak", options.get("fs.s3a.access.key"));
        Assertions.assertFalse(options.containsKey("fs.s3a.session.token"), "the token belongs to the typed keys");
        // Without new keys the typed token stays.
        table = table(LOCATION, hadoopConf(Map.of("fs.s3a.endpoint", "http://hadoop:9000")));
        Assertions.assertEquals("typed-token", PaimonStorageSettings.backendProperties(
                temporary, table, table.location()).get("AWS_TOKEN"));
    }

    @Test
    public void onlyCredentialsThatS3aUsesArePassedOn() {
        Map<String, String> catalog = new HashMap<>(Map.of("fs.s3a.access.key", "hadoop-ak",
                "fs.s3a.secret.key", "hadoop-sk", "fs.s3a.session.token", "hadoop-token"));
        // The typed keys select SimpleAWSCredentialsProvider, which ignores a session token.
        Map<String, String> properties = backendProperties(catalog);
        Assertions.assertEquals("hadoop-ak", properties.get("AWS_ACCESS_KEY"));
        Assertions.assertFalse(properties.containsKey("AWS_TOKEN"));

        catalog.put("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider");
        properties = backendProperties(catalog);
        Assertions.assertEquals("hadoop-ak", properties.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("hadoop-sk", properties.get("AWS_SECRET_KEY"));
        Assertions.assertEquals("hadoop-token", properties.get("AWS_TOKEN"));

        catalog.put("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.auth.IAMInstanceCredentialsProvider");
        Assertions.assertEquals(TYPED_PROPERTIES, backendProperties(catalog));

        // One key alone is no identity.
        Configuration conf = hadoopConf(Map.of("fs.s3a.access.key", "hadoop-ak"));
        conf.unset("fs.s3a.secret.key");
        Assertions.assertEquals(TYPED_PROPERTIES, backendProperties(LOCATION, conf));
    }

    @Test
    public void locationsOutsideS3aKeepTheTypedProperties() {
        Map<String, String> hadoop = Map.of("fs.s3a.endpoint", "http://hadoop:9000");
        Map<String, String> writerOptions = new HashMap<>(hadoop);
        writerOptions.putAll(TYPED_PROPERTIES);
        for (String location : List.of("oss://warehouse/t", "hdfs://nn:8020/t", "file:/tmp/t", "/tmp/t")) {
            FileStoreTable table = table(location, hadoopConf(hadoop));
            Assertions.assertEquals(TYPED_PROPERTIES, PaimonStorageSettings.backendProperties(
                    List.of(TYPED), table, table.location()), location);
            // External files of the table can still be in S3.
            Assertions.assertEquals(writerOptions, PaimonStorageSettings.writerOptions(table, writerOptions), location);
        }
        // The catalog can replace S3A itself.
        Assertions.assertEquals(TYPED_PROPERTIES, backendProperties(Map.of(
                "fs.s3a.endpoint", "http://hadoop:9000", "fs.s3a.impl", "com.example.OtherFileSystem")));
    }

    private static Map<String, String> backendProperties(Map<String, String> catalog) {
        return backendProperties(LOCATION, hadoopConf(catalog));
    }

    private static Map<String, String> backendProperties(String location, Configuration conf) {
        FileStoreTable table = table(location, conf);
        return PaimonStorageSettings.backendProperties(List.of(TYPED), table, PaimonStorageSettings.location(table));
    }

    /** Returns the configuration that a filesystem catalog with the storage of typedS3 and these properties uses. */
    private static Configuration hadoopConf(Map<String, String> catalog) {
        return PaimonCatalogFactory.buildHadoopConfiguration(catalog, TYPED_HADOOP);
    }

    private static FileStoreTable table(String location, Configuration conf) {
        return table(location, CatalogContext.create(new Options(), conf));
    }

    private static FileStoreTable table(String location, CatalogContext context) {
        TableSchema schema = new TableSchema(0, Collections.singletonList(DataTypes.FIELD(0, "id", DataTypes.INT())),
                0, Collections.emptyList(), Collections.emptyList(), Collections.emptyMap(), "");
        return FileStoreTableFactory.create(LocalFileIO.create(), new Path(location), schema, new CatalogEnvironment(
                Identifier.create("db", "t"), null, null, null, null, context, false, false));
    }

    /** Creates a table in the bucket warehouse of a filesystem catalog. Its files are under {@code directory}. */
    static FileStoreTable createTable(java.nio.file.Path directory, Map<String, String> catalogProperties,
            Schema schema) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(), new Path("s3a://warehouse" + directory),
                CatalogContext.create(new Options(), hadoopConf(catalogProperties)))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, schema, false);
            return (FileStoreTable) catalog.getTable(id);
        }
    }

    /** The two forms of a storage with a typed endpoint and static keys, as S3FileSystemProperties derives them. */
    static StorageProperties typedS3(Map<String, String> moreBackend) {
        Map<String, String> backend = new HashMap<>(Map.of("AWS_ENDPOINT", "http://typed:9000",
                "AWS_REGION", "us-east-1", "AWS_ACCESS_KEY", "typed-ak", "AWS_SECRET_KEY", "typed-sk",
                "AWS_MAX_CONNECTIONS", "100", "use_path_style", "false", "AWS_CREDENTIALS_PROVIDER_TYPE", "DEFAULT"));
        backend.putAll(moreBackend);
        String s3a = "org.apache.hadoop.fs.s3a.S3AFileSystem";
        Map<String, String> hadoop = Map.of("fs.s3.impl", s3a, "fs.s3a.impl", s3a,
                "fs.s3a.endpoint", "http://typed:9000", "fs.s3a.endpoint.region", "us-east-1",
                "fs.s3a.access.key", "typed-ak", "fs.s3a.secret.key", "typed-sk",
                "fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
                "fs.s3a.path.style.access", "false", "fs.oss.impl", "com.aliyun.jindodata.oss.JindoOssFileSystem");
        return new StorageProperties() {
            @Override
            public String providerName() {
                return "S3";
            }

            @Override
            public StorageKind kind() {
                return StorageKind.OBJECT_STORAGE;
            }

            @Override
            public FileSystemType type() {
                return FileSystemType.S3;
            }

            @Override
            public Map<String, String> rawProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> matchedProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Optional<BackendStorageProperties> toBackendProperties() {
                return Optional.of(new BackendStorageProperties() {
                    @Override
                    public BackendStorageKind backendKind() {
                        return BackendStorageKind.S3_COMPATIBLE;
                    }

                    @Override
                    public Map<String, String> toMap() {
                        return Collections.unmodifiableMap(backend);
                    }
                });
            }

            @Override
            public Optional<HadoopStorageProperties> toHadoopProperties() {
                return Optional.of(() -> hadoop);
            }
        };
    }
}
